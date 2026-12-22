/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "packsim/kernel/pdes/FrameBarrier.h"

namespace packsim::pdes::detail {

namespace {
constexpr std::chrono::nanoseconds kNoPolling{0};
constexpr std::chrono::seconds kLongPolling{10};

// Each of `kThreads` threads writes the phase number to its own slot, then
// meets the others at `barrier`. After every meeting, each thread checks that
// every slot holds the phase just ended, so a barrier that released a thread
// early or lost a write shows up as a mismatch.
template <size_t kThreads>
bool everyThreadSeesEveryWriteOfEachPhase(
    FrameBarrier& barrier,
    const uint32_t numPhases) {
  std::array<uint32_t, kThreads> slots{};
  std::array<bool, kThreads> sawAllWrites{};
  std::vector<std::jthread> threads;
  threads.reserve(kThreads);
  for (size_t self = 0; self < kThreads; ++self) {
    threads.emplace_back([&, self] {
      bool ok = true;
      for (uint32_t phase = 1; phase <= numPhases; ++phase) {
        slots[self] = phase;
        barrier.arriveAndWait();
        for (size_t other = 0; other < kThreads; ++other) {
          ok = ok && slots[other] == phase;
        }
        // No thread writes the next phase's number before all have read.
        barrier.arriveAndWait();
      }
      sawAllWrites[self] = ok;
    });
  }
  threads.clear();
  for (const bool ok : sawAllWrites) {
    if (!ok) {
      return false;
    }
  }
  return true;
}
} // namespace

TEST(FrameBarrier, ArriveReturnsThePhaseTheArrivalBelongsTo) {
  FrameBarrier barrier(/*expected=*/2, kNoPolling);

  const uint32_t first = barrier.arrive();
  const uint32_t second = barrier.arrive();
  const uint32_t third = barrier.arrive();

  EXPECT_EQ(first, 0u);
  EXPECT_EQ(second, 0u);
  EXPECT_EQ(third, 1u);
}

TEST(FrameBarrier, WaitReturnsAtOnceForAPhaseThatEnded) {
  FrameBarrier barrier(/*expected=*/1, kLongPolling);

  const uint32_t phase = barrier.arrive();
  const auto waitStart = std::chrono::steady_clock::now();
  barrier.wait(phase);
  const auto waited = std::chrono::steady_clock::now() - waitStart;

  // A wait that polled out its budget would take all of kLongPolling.
  EXPECT_LT(waited, kLongPolling / 10);
  EXPECT_EQ(barrier.arrive(), phase + 1);
}

TEST(FrameBarrier, PollingWaitersSeeEveryWriteMadeBeforeEachPhaseEnded) {
  FrameBarrier barrier(/*expected=*/4, kLongPolling);

  EXPECT_TRUE(everyThreadSeesEveryWriteOfEachPhase<4>(barrier, 100));
}

TEST(
    FrameBarrier,
    WaitersWithoutAPollBudgetSeeEveryWriteMadeBeforeEachPhaseEnded) {
  FrameBarrier barrier(/*expected=*/4, kNoPolling);

  EXPECT_TRUE(everyThreadSeesEveryWriteOfEachPhase<4>(barrier, 100));
}

// The waiter arrives first and polls; the other thread only arrives, as the
// main thread does at the start barrier that the engine's workers poll.
TEST(FrameBarrier, ThreadThatOnlyArrivesReleasesAPollingWaiter) {
  FrameBarrier barrier(/*expected=*/2, kLongPolling);
  std::atomic<bool> arrived{false};
  std::atomic<bool> released{false};

  std::jthread waiter([&] {
    const uint32_t phase = barrier.arrive();
    arrived.store(true);
    barrier.wait(phase);
    released.store(true);
  });
  while (!arrived.load()) {
    std::this_thread::yield();
  }
  EXPECT_FALSE(released.load());
  void(barrier.arrive());
  waiter.join();

  EXPECT_TRUE(released.load());
}

// The waiter counts itself as sleeping before the other thread arrives, so the
// last arrival must make the wake-up call.
TEST(FrameBarrier, LastArrivalWakesAWaiterAlreadyAsleep) {
  FrameBarrier barrier(/*expected=*/2, kNoPolling);
  std::atomic<bool> released{false};

  std::jthread waiter([&] {
    barrier.arriveAndWait();
    released.store(true);
  });
  while (barrier.sleepers_.load() == 0) {
    std::this_thread::yield();
  }
  EXPECT_FALSE(released.load());
  void(barrier.arrive());
  waiter.join();

  EXPECT_TRUE(released.load());
}

// With a lost-CPU gap of zero, any two clock reads are a gap apart, so the
// waiter takes the clock read after its first round of polls as a lost CPU and
// sleeps, although its poll budget would last an hour.
TEST(FrameBarrier, WaiterSleepsAtTheFirstLostCpuGapBeforeItsPollBudgetEnds) {
  FrameBarrier barrier(
      /*expected=*/2,
      /*pollBudget=*/std::chrono::hours{1},
      /*lostCpuGap=*/std::chrono::nanoseconds{0});

  std::jthread waiter([&] { barrier.arriveAndWait(); });
  // The deadline only bounds the wait: the waiter sleeps right after its first
  // round of polls.
  const auto deadline = std::chrono::steady_clock::now() + kLongPolling;
  while (barrier.sleepers_.load() == 0 &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  const bool slept = barrier.sleepers_.load() > 0;
  void(barrier.arrive());
  waiter.join();

  EXPECT_TRUE(slept) << "the waiter kept polling with a lost-CPU gap of zero";
}

} // namespace packsim::pdes::detail
