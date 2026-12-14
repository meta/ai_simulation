/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <chrono>

#include <folly/CppAttributes.h>
#include <folly/Function.h>
#include <folly/container/F14Map.h>
#include <libsoftmetaroce/Timer.h>

#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"

namespace packsim::lsmr {

/**
 * Runs one host's lsmr timeouts as events on the host's context. A timeout
 * fires once its delay has passed in simulated time, never inside the call
 * that armed it. Timeouts due at the same instant fire in the order they were
 * armed, except that one armed while the engine is stopped fires after every
 * one armed while it runs.
 *
 * Limitation: lsmr's Timer interface passes each delay in whole microseconds,
 * and lsmr rounds its pacing waits and retransmission timeouts up to a whole
 * number of microseconds. A 300 ns pacing wait, for example, lasts 1 us.
 *
 * Example usage:
 *
 *      SimTimer timers(ctx, [&](folly::FunctionRef<void()> expiry) {
 *        const SimClockSource::Scope scope(ctx);
 *        expiry(); // then drain the executor, send, and poll completions
 *      });
 *      timers.scheduleTimeout(std::chrono::microseconds(5), &callback);
 *
 * NOTE: Not thread-safe. lsmr arms and cancels only on the host's context,
 * where the events also run.
 */
class SimTimer final : public libsoftmetaroce::Timer {
 public:
  // Runs one call into lsmr together with the steps that follow every such
  // call on a host: draining its executor, sending, and collecting
  // completions. It runs the call inside a SimClockSource::Scope for the
  // host, because lsmr's callbacks read the clock.
  using RunCallFn = folly::Function<void(folly::FunctionRef<void()>)>;

  /**
   * @param ctx          The host's context, which outlives the timer.
   * @param runCallFn    The function that runs each expired callback.
   *
   * @throw              std::invalid_argument if `runCallFn` is null.
   */
  SimTimer(SimContext& ctx, RunCallFn runCallFn);

  // Cancels every pending timeout.
  ~SimTimer() override;

  SimTimer(const SimTimer&) = delete;
  SimTimer& operator=(const SimTimer&) = delete;
  SimTimer(SimTimer&&) = delete;
  SimTimer& operator=(SimTimer&&) = delete;

  /**
   * Arms `callback` as Timer::scheduleTimeout describes.
   *
   * @param newTimeoutUs    How long after now the callback fires.
   * @param callback        The callback, which the caller keeps alive until
   *                        it has fired or been cancelled.
   *
   * @throw                 std::invalid_argument if `callback` is null.
   */
  void scheduleTimeout(
      const std::chrono::microseconds& newTimeoutUs,
      Callback* FOLLY_NULLABLE callback) override;
  void cancelCallback(Callback* FOLLY_NULLABLE callback) noexcept override;

  /**
   * Returns at once: every callback runs on the caller's context, so none is
   * running during the call.
   */
  void fenceCallbacks() noexcept override {}

 private:
  void arm(
      const std::chrono::microseconds& delay,
      Callback* FOLLY_NONNULL callback);
  void fire(Callback* FOLLY_NONNULL callback);
  void runCallFn(folly::FunctionRef<void()> call);

  SimContext& ctx_;
  RunCallFn runCallFn_;
  // The pending timeouts, keyed by callback address. Only the destructor
  // iterates them, and the order in which it cancels them does not affect
  // the run.
  folly::F14FastMap<Callback*, Scheduler::EventHandle> pending_;
};

} // namespace packsim::lsmr
