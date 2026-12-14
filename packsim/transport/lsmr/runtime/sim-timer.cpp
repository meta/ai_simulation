/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/lsmr/runtime/sim-timer.h"

#include <algorithm>
#include <stdexcept>
#include <utility>

#include "packsim/kernel/time.h"

namespace packsim::lsmr {

SimTimer::SimTimer(SimContext& ctx, RunCallFn runCallFn)
    : ctx_(ctx), runCallFn_(std::move(runCallFn)) {
  if (!runCallFn_) {
    throw std::invalid_argument("a SimTimer needs a run-call function");
  }
}

SimTimer::~SimTimer() {
  for (const auto& [_, event] : pending_) {
    event.cancel();
  }
}

void SimTimer::scheduleTimeout(
    const std::chrono::microseconds& newTimeoutUs,
    Callback* FOLLY_NULLABLE callback) {
  if (callback == nullptr) {
    throw std::invalid_argument("lsmr armed a null timeout callback");
  }
  arm(newTimeoutUs, callback);
}

void SimTimer::cancelCallback(Callback* FOLLY_NULLABLE callback) noexcept {
  if (auto it = pending_.find(callback); it != pending_.end()) {
    it->second.cancel();
    pending_.erase(it);
  }
}

void SimTimer::arm(
    const std::chrono::microseconds& delay,
    Callback* FOLLY_NONNULL callback) {
  // Re-arming replaces the pending expiry, as folly's timer wheel does.
  cancelCallback(callback);
  // A negative delay expires at once, as it does on folly's timer wheel.
  const auto delayUs = std::max(delay, std::chrono::microseconds::zero());
  pending_.emplace(
      callback,
      ctx_.schedule(
          Time::fromUs(static_cast<uint64_t>(delayUs.count())),
          [this, callback] { fire(callback); }));
}

void SimTimer::fire(Callback* FOLLY_NONNULL callback) {
  pending_.erase(callback);
  runCallFn([callback] { callback->timeoutExpired(); });
}

void SimTimer::runCallFn(folly::FunctionRef<void()> call) {
  runCallFn_(call);
}

} // namespace packsim::lsmr
