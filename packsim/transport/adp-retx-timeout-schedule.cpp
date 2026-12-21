/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/adp-retx-timeout-schedule.h"

#include <limits>

namespace packsim {

namespace {

// Where saturating arithmetic stops.
constexpr Duration kLongestDuration{std::numeric_limits<uint64_t>::max()};

// base << shift, saturating at kLongestDuration.
Duration shiftSaturating(const Duration base, const unsigned shift) noexcept {
  if (shift >= std::numeric_limits<uint64_t>::digits ||
      base.getFs() > kLongestDuration.getFs() >> shift) {
    return kLongestDuration;
  }
  return Duration(base.getFs() << shift);
}

} // namespace

Duration AdpRetxTimeoutSchedule::totalBudget(
    const AdpRetxTimeoutProfile& profile) noexcept {
  if (!profile.qpTotalTimeout) {
    return shiftSaturating(profile.timeBase, profile.retxTotalTimeoutExp);
  }
  const uint64_t maxTimeoutFs = profile.maxTimeout.getFs();
  if (profile.retryCnt != 0 &&
      maxTimeoutFs > kLongestDuration.getFs() / profile.retryCnt) {
    return kLongestDuration;
  }
  return Duration(maxTimeoutFs * profile.retryCnt);
}

} // namespace packsim
