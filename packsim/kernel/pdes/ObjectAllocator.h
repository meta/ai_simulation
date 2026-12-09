/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <atomic>
#include <cstddef>
#include <utility>
#include <vector>

#include <folly/CppAttributes.h>
#include <folly/Synchronized.h>
#include <folly/logging/xlog.h>

namespace packsim::pdes::detail {

/**
 * One thread's spare objects of type `T`, backed by batches shared across
 * threads: pop() hands out a spare object, or a new one when there is none, and
 * push() resets an object and keeps it for reuse.
 *
 * An event goes back to the pool of the thread that runs it, which need not be
 * the thread that scheduled it. A thread that runs more cross-context events
 * than it schedules would otherwise keep every one while the threads that
 * schedule them keep allocating. So a pool holding more than `kMaxSpare` spares
 * hands `kBatchSize` of them to a shared list, and an empty pool takes a batch
 * from that list before allocating.
 *
 * NOTE: Not thread-safe apart from the shared list. The engine keeps its events
 * in one pool per thread (see EventPool). Spares are never deleted while the
 * process runs: an `Event` handle reads its event's `version` after the event
 * has been recycled, so an event's memory must stay valid for as long as a
 * handle to it may exist.
 */
template <typename T>
class ObjectAllocator {
 public:
  // Most spares a thread keeps before handing a batch to the shared list. At
  // 96 bytes per event, 4096 spares are about 384 KiB per thread.
  static constexpr size_t kMaxSpare = 4096;
  // Spares moved to or from the shared list at once.
  static constexpr size_t kBatchSize = 1024;

  ObjectAllocator() = default;

  ObjectAllocator(const ObjectAllocator&) = delete;
  ObjectAllocator(ObjectAllocator&&) = delete;
  ObjectAllocator& operator=(const ObjectAllocator&) = delete;
  ObjectAllocator& operator=(ObjectAllocator&&) = delete;

  /**
   * Take a spare object, refilling an empty pool from the shared list, or
   * allocate one if there is none.
   *
   * @return  The object, which the caller owns until it pushes it back.
   */
  T* FOLLY_NONNULL pop() {
    if (objects_.empty() && !takeSharedBatch()) {
      return new T();
    }
    T* ret = objects_.back();
    objects_.pop_back();
    return ret;
  }

  /**
   * Reset the object `ptr` points to, keep it in the pool and clear `ptr`. The
   * caller's pointer is cleared before anything can throw, so a failed append
   * (out of memory) leaks the object rather than leaving the caller holding a
   * reset one.
   *
   * @param ptr  Pointer to the object to recycle; must not be null.
   */
  void push(T*& ptr) {
    XCHECK(ptr != nullptr);
    T* const object = std::exchange(ptr, nullptr);
    object->reset();
    objects_.emplace_back(object);
    if (objects_.size() > kMaxSpare) {
      giveSharedBatch();
    }
  }

  ~ObjectAllocator() {
    for (auto& p : objects_) {
      delete p;
    }
  }

 private:
  // Batches of spares any thread may take; deleted at process exit.
  struct SharedSpares {
    SharedSpares() = default;
    SharedSpares(const SharedSpares&) = delete;
    SharedSpares& operator=(const SharedSpares&) = delete;
    SharedSpares(SharedSpares&&) = delete;
    SharedSpares& operator=(SharedSpares&&) = delete;
    ~SharedSpares() {
      // Hold the guard in a named variable: iterating over
      // `*batches.wlock()` directly would release the lock when the
      // temporary guard is destroyed, before the loop runs.
      auto batchesLocked = batches.wlock();
      for (auto& batch : *batchesLocked) {
        for (auto* p : batch) {
          delete p;
        }
      }
    }
    folly::Synchronized<std::vector<std::vector<T*>>> batches;
    // Batches in `batches`, read without the lock so an empty list costs a
    // pool no lock. Changed only while holding the lock.
    std::atomic<size_t> count{0};
  };

  // A shared library that inlines this gets its own list, which only shares
  // spares among the pools that library's code serves.
  static SharedSpares& sharedSpares() {
    /* library-local */ static SharedSpares spares;
    return spares;
  }

  // Move the newest `kBatchSize` spares to the shared list.
  void giveSharedBatch() {
    std::vector<T*> batch(objects_.end() - kBatchSize, objects_.end());
    objects_.resize(objects_.size() - kBatchSize);
    auto& shared = sharedSpares();
    auto batches = shared.batches.wlock();
    batches->emplace_back(std::move(batch));
    shared.count.store(batches->size(), std::memory_order_relaxed);
  }

  /**
   * Refill an empty pool with one batch from the shared list. Takes the lock
   * only when the list looked non-empty: a stale zero just means a new object
   * is allocated, as it would be with no shared list.
   *
   * @return  True if a batch was taken.
   */
  bool takeSharedBatch() {
    auto& shared = sharedSpares();
    if (shared.count.load(std::memory_order_relaxed) == 0) {
      return false;
    }
    auto batches = shared.batches.wlock();
    if (batches->empty()) {
      return false;
    }
    objects_ = std::move(batches->back());
    batches->pop_back();
    shared.count.store(batches->size(), std::memory_order_relaxed);
    return true;
  }

  // Spares ready for reuse; pop() takes the one pushed last.
  std::vector<T*> objects_;
};

} // namespace packsim::pdes::detail
