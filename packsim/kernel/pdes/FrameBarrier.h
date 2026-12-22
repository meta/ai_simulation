/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <thread>

#include <folly/lang/Align.h>
#include <folly/portability/Asm.h>
#include <folly/portability/GTestProd.h>
#include <folly/synchronization/AtomicNotification.h>

namespace packsim::pdes::detail {

/**
 * Reusable barrier for a fixed number of threads that polls before it sleeps.
 *
 * Each phase ends when `expected` arrivals have been made in it; the last
 * arrival starts the next phase, which releases every thread waiting on the
 * phase that ended. A waiter polls the phase for up to `pollBudget`, and at
 * least 64 times, then sleeps in the kernel until the phase changes. Between
 * rounds of 64 polls it yields its CPU to any other thread that is ready to
 * run. It also stops polling, and sleeps, when `kLostCpuGap` or more passes
 * between two consecutive clock reads, which it takes when it starts to wait
 * and after each round: the thread lost its CPU in between, to another thread
 * or to a CPU quota, and polling longer would take CPU time from the threads
 * it waits for.
 *
 * The engine's threads meet at a barrier twice per frame. The kernel wakes
 * sleeping waiters one after another, so with many workers the last one to
 * wake starts the frame well after the barrier opened; a polling waiter sees
 * the new phase without a wake-up from the kernel.
 *
 * NOTE: Thread-safe. A thread arrives at most once per phase and waits only
 * on a phase it arrived in. It arrives again only after the phase it arrived
 * in has ended, and that end must happen before its next arrival: the thread
 * waited on that phase, or on a later phase of another barrier that the
 * threads released here arrive at. `arrive()` reads the phase with a relaxed
 * load and relies on this.
 */
class FrameBarrier {
 public:
  /**
   * @param expected    Arrivals that end a phase; at least 1.
   * @param pollBudget  How long a waiter polls before it sleeps.
   */
  FrameBarrier(uint32_t expected, std::chrono::nanoseconds pollBudget) noexcept
      : FrameBarrier(expected, pollBudget, kLostCpuGap) {}

  FrameBarrier(const FrameBarrier&) = delete;
  FrameBarrier(FrameBarrier&&) = delete;
  FrameBarrier& operator=(const FrameBarrier&) = delete;
  FrameBarrier& operator=(FrameBarrier&&) = delete;
  ~FrameBarrier() = default;

  /**
   * Arrive in the current phase without waiting. The arrival that completes
   * the phase starts the next one and releases the waiters.
   *
   * @return  The phase this arrival belongs to, to pass to `wait()`.
   */
  [[nodiscard]] uint32_t arrive() noexcept {
    // The phase cannot end before this arrival, so the value read is the
    // phase this arrival belongs to.
    const uint32_t phase = phase_.load(std::memory_order_relaxed);
    // The acquire half makes the last arrival see every write the others made
    // before they arrived, and the release of the phase below passes those
    // writes on to every waiter.
    if (arrived_.fetch_add(1, std::memory_order_acq_rel) + 1 == expected_) {
      // Reset before the phase advances: a released thread may arrive in the
      // next phase as soon as it sees the new phase.
      arrived_.store(0, std::memory_order_relaxed);
      phase_.store(phase + 1, std::memory_order_seq_cst);
      // Paired with the sleepers' increment in wait(): either this load sees
      // the sleeper, or the sleeper's next load of the phase sees the new one.
      if (sleepers_.load(std::memory_order_seq_cst) > 0) {
        folly::atomic_notify_all(&phase_);
      }
    }
    return phase;
  }

  /**
   * Wait until phase `phase` has ended; return at once if it already has.
   *
   * @param phase  A phase returned by this thread's `arrive()`.
   */
  void wait(const uint32_t phase) noexcept {
    const auto pollStart = std::chrono::steady_clock::now();
    auto lastClockRead = pollStart;
    while (true) {
      for (int poll = 0; poll < kPollsPerRound; ++poll) {
        if (phase_.load(std::memory_order_acquire) != phase) {
          return;
        }
        folly::asm_volatile_pause();
      }
      const auto now = std::chrono::steady_clock::now();
      if (now - pollStart >= pollBudget_ ||
          now - lastClockRead >= lostCpuGap_) {
        break;
      }
      lastClockRead = now;
      // Without the yield, waiters on a host whose CPUs are all busy keep the
      // threads they wait for from running, and a run can take hundreds of
      // times longer.
      std::this_thread::yield();
    }

    sleepers_.fetch_add(1, std::memory_order_seq_cst);
    while (phase_.load(std::memory_order_seq_cst) == phase) {
      folly::atomic_wait(&phase_, phase);
    }
    sleepers_.fetch_sub(1, std::memory_order_relaxed);
  }

  /**
   * Arrive in the current phase and wait until it ends.
   */
  void arriveAndWait() noexcept {
    wait(arrive());
  }

 private:
  // Takes the lost-CPU gap in place of `kLostCpuGap`, for the test that pins
  // it.
  FrameBarrier(
      uint32_t expected,
      std::chrono::nanoseconds pollBudget,
      std::chrono::nanoseconds lostCpuGap) noexcept
      : expected_(expected), pollBudget_(pollBudget), lostCpuGap_(lostCpuGap) {}

  // Polls in a round. After each round, a waiter reads the clock and, while the
  // poll budget lasts, yields its CPU.
  static constexpr int kPollsPerRound = 64;

  // A round of polls and a yield that finds no other thread to run take a few
  // microseconds, so a gap this long between two rounds means that the waiter
  // lost its CPU.
  static constexpr std::chrono::microseconds kLostCpuGap{100};

  // Arrivals that end a phase.
  const uint32_t expected_;

  // How long a waiter polls before it sleeps.
  const std::chrono::nanoseconds pollBudget_;

  // A gap at least this long between two consecutive clock reads in `wait()`
  // means that the waiter lost its CPU.
  const std::chrono::nanoseconds lostCpuGap_;

  // Arrivals in the current phase. Every arrival writes it, so it has a cache
  // line of its own, apart from the phase that the waiters poll.
  alignas(folly::hardware_destructive_interference_size)
      std::atomic<uint32_t> arrived_{0};

  // The current phase: the last arrival of a phase advances it, and the
  // waiters poll it.
  alignas(folly::hardware_destructive_interference_size)
      std::atomic<uint32_t> phase_{0};

  // Waiters sleeping in the kernel. The last arrival of a phase makes the
  // wake-up call only when there is one.
  std::atomic<uint32_t> sleepers_{0};

  FOLLY_GTEST_FRIEND_TEST(FrameBarrier, LastArrivalWakesAWaiterAlreadyAsleep);
  FOLLY_GTEST_FRIEND_TEST(
      FrameBarrier,
      WaiterSleepsAtTheFirstLostCpuGapBeforeItsPollBudgetEnds);
};

} // namespace packsim::pdes::detail
