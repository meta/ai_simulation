/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <atomic>
#include <cstddef>
#include <set>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "packsim/kernel/pdes/ObjectAllocator.h"

namespace packsim::pdes {

namespace {

// Pooled object that counts live instances. Each test uses its own `kTag`, so
// each gets its own shared list, which `ObjectAllocator` keeps per type.
template <int kTag>
struct Counted {
  Counted() noexcept {
    ++numLive;
  }
  Counted(const Counted&) = delete;
  Counted& operator=(const Counted&) = delete;
  ~Counted() {
    --numLive;
  }
  void reset() noexcept {
    ++numResets;
  }

  // Instances constructed and not yet destroyed.
  static inline size_t numLive = 0;
  // Calls to reset() across all instances.
  static inline size_t numResets = 0;
};

// As `Counted`, but with atomic counters: the concurrent test constructs
// and destroys instances on several threads, where plain counters would
// race and lose counts.
template <int kTag>
struct CountedAtomic {
  CountedAtomic() noexcept {
    ++numLive;
  }
  CountedAtomic(const CountedAtomic&) = delete;
  CountedAtomic& operator=(const CountedAtomic&) = delete;
  ~CountedAtomic() {
    --numLive;
  }
  void reset() noexcept {
    ++numResets;
  }

  static inline std::atomic<size_t> numLive{0};
  static inline std::atomic<size_t> numResets{0};
};

// Pop `count` objects from `allocator`.
template <typename T>
std::vector<T*> popMany(detail::ObjectAllocator<T>& allocator, size_t count) {
  std::vector<T*> objects;
  objects.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    objects.emplace_back(allocator.pop());
  }
  return objects;
}

// Push every object in `objects` back into `allocator`.
template <typename T>
void pushAll(detail::ObjectAllocator<T>& allocator, std::vector<T*>& objects) {
  for (auto*& object : objects) {
    allocator.push(object);
  }
}

} // namespace

TEST(ObjectAllocator, PopReusesSpareBeforeAllocating) {
  using T = Counted<0>;
  detail::ObjectAllocator<T> allocator;
  T* first = allocator.pop();
  T* const firstAddress = first;
  allocator.push(first);

  T* reused = allocator.pop();

  EXPECT_EQ(reused, firstAddress);
  EXPECT_EQ(T::numLive, 1u);
  EXPECT_EQ(T::numResets, 1u);
  EXPECT_EQ(first, nullptr) << "push() must clear the caller's pointer";
  allocator.push(reused);
}

TEST(ObjectAllocator, KeepsSparesUpToMaxSpareOnItsOwnThread) {
  using T = Counted<1>;
  using Allocator = detail::ObjectAllocator<T>;
  // Two allocators on one thread stand in for two threads' pools: they share
  // only the per-type shared list.
  Allocator scheduler;
  Allocator runner;
  auto objects = popMany(scheduler, Allocator::kMaxSpare);
  pushAll(runner, objects);

  T* fresh = scheduler.pop();

  // The runner kept all of its spares, so the scheduler had to allocate.
  EXPECT_EQ(T::numLive, Allocator::kMaxSpare + 1);
  scheduler.push(fresh);
}

TEST(ObjectAllocator, HandsSurplusToAnotherThreadWithoutDeletingIt) {
  using T = Counted<2>;
  using Allocator = detail::ObjectAllocator<T>;
  Allocator scheduler;
  Allocator runner;
  auto objects = popMany(scheduler, Allocator::kMaxSpare + 1);
  const std::set<T*> pushed(objects.begin(), objects.end());
  pushAll(runner, objects);

  // Past kMaxSpare the runner handed kBatchSize spares to the shared list;
  // the scheduler's empty pool takes that batch instead of allocating.
  auto reused = popMany(scheduler, Allocator::kBatchSize);

  EXPECT_EQ(T::numLive, Allocator::kMaxSpare + 1)
      << "no object may be deleted or allocated while moving between pools";
  for (T* object : reused) {
    EXPECT_TRUE(pushed.contains(object));
  }
  T* extra = scheduler.pop();
  EXPECT_EQ(T::numLive, Allocator::kMaxSpare + 2)
      << "one batch was moved, so the next pop allocates";
  EXPECT_FALSE(pushed.contains(extra));
  pushAll(scheduler, reused);
  scheduler.push(extra);
}

TEST(ObjectAllocator, ConcurrentPushesShareSurplusWithoutLosingObjects) {
  using T = CountedAtomic<3>;
  using Allocator = detail::ObjectAllocator<T>;
  // One allocator allocates every object. Each thread's pool deletes the
  // spares it keeps when it is destroyed, so after the join only the
  // batches handed to the shared list remain live.
  constexpr size_t kThreads = 4;
  constexpr size_t kPerThread = Allocator::kMaxSpare + 1;
  Allocator source;
  auto objects = popMany(source, kThreads * kPerThread);
  const std::set<T*> pushed(objects.begin(), objects.end());
  EXPECT_EQ(T::numLive.load(), kThreads * kPerThread);

  // Each thread pushes its share into its own pool, handing a batch to the
  // shared list; the pushes run concurrently, so they share the list's lock.
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (size_t t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      Allocator allocator;
      std::vector<T*> share(
          objects.begin() + static_cast<std::ptrdiff_t>(t * kPerThread),
          objects.begin() + static_cast<std::ptrdiff_t>((t + 1) * kPerThread));
      pushAll(allocator, share);
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  EXPECT_EQ(T::numLive.load(), kThreads * Allocator::kBatchSize)
      << "only the shared batches survive the pools' destruction";

  // The shared list holds one batch per thread. Draining it must return
  // those objects, each once, and allocate nothing.
  Allocator drainer;
  auto reused = popMany(drainer, kThreads * Allocator::kBatchSize);
  EXPECT_EQ(T::numLive.load(), kThreads * Allocator::kBatchSize);
  const std::set<T*> drained(reused.begin(), reused.end());
  EXPECT_EQ(drained.size(), reused.size()) << "no object was handed out twice";
  for (T* object : drained) {
    EXPECT_TRUE(pushed.contains(object));
  }
  pushAll(drainer, reused);
}

} // namespace packsim::pdes
