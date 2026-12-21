/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/adp-retx-timeout-schedule.h"

#include <algorithm>
#include <bit>
#include <cstddef>
#include <limits>
#include <stdexcept>
#include <utility>

#include <fmt/format.h>

namespace packsim {

namespace {

// Where saturating arithmetic stops.
constexpr Duration kLongestDuration{std::numeric_limits<uint64_t>::max()};
// Shortest timeout and time base the NIC accepts, and the most ranges it
// holds, per its adaptive retransmission documentation.
constexpr Duration kMinTimeout = Duration::fromUs(4);
constexpr size_t kMaxRanges = 4;
// Exponents are 8-bit fields.
constexpr unsigned kMaxExponent = std::numeric_limits<uint8_t>::max();
// A queue pair's retry count is a 3-bit field (InfiniBand's retry_cnt).
constexpr unsigned kMaxRetryCnt = 7;
// Exponent steps that quarter and halve a timeout.
constexpr int kQuarterStep = 2;
constexpr int kHalfStep = 1;
// Highest decMode; the NIC reserves the values above it.
constexpr auto kMaxDecMode = static_cast<uint8_t>(AdpRetxDecMode::TO_LOW_BOUND);

// base << shift, saturating at kLongestDuration.
Duration shiftSaturating(const Duration base, const unsigned shift) noexcept {
  if (shift >= std::numeric_limits<uint64_t>::digits ||
      base.getFs() > kLongestDuration.getFs() >> shift) {
    return kLongestDuration;
  }
  return Duration(base.getFs() << shift);
}

// Throw std::invalid_argument naming the field unless min <= value <= max.
template <typename... TArgs>
void requireWithin(
    const uint64_t value,
    const uint64_t min,
    const uint64_t max,
    fmt::format_string<TArgs...> field,
    TArgs&&... fieldArgs) {
  if (value < min || value > max) {
    throw std::invalid_argument(
        fmt::format(
            "Invalid AdpRetx timeout setting: {} is {}; it must be in [{}, {}]",
            fmt::format(field, std::forward<TArgs>(fieldArgs)...),
            value,
            min,
            max));
  }
}

// Highest exponent of a range.
unsigned topExponent(const AdpRetxTimeoutRange& range) noexcept {
  return range.lowBound + range.size;
}

// The exponent that forward progress lowers `exponent` to under `range`'s
// decMode, never below its lowBound.
uint8_t loweredExponent(
    const AdpRetxTimeoutRange& range,
    const uint8_t exponent) noexcept {
  switch (range.decMode) {
    case AdpRetxDecMode::TO_DIV_4:
      return static_cast<uint8_t>(
          std::max<int>(range.lowBound, exponent - kQuarterStep));
    case AdpRetxDecMode::TO_DIV_2:
      return static_cast<uint8_t>(
          std::max<int>(range.lowBound, exponent - kHalfStep));
    case AdpRetxDecMode::TO_LOW_BOUND:
      break;
  }
  return range.lowBound;
}

} // namespace

void AdpRetxTimeoutSchedule::validate(const AdpRetxTimeoutProfile& profile) {
  const uint64_t timeBaseUs = profile.timeBase.getUs();
  if (Duration::fromUs(timeBaseUs) != profile.timeBase ||
      !std::has_single_bit(timeBaseUs) || profile.timeBase < kMinTimeout) {
    throw std::invalid_argument(
        fmt::format(
            "Invalid AdpRetx timeout setting: timeBase {} is not a power-of-two "
            "number of microseconds of at least {}",
            profile.timeBase,
            kMinTimeout));
  }
  if (profile.maxTimeout < kMinTimeout) {
    throw std::invalid_argument(
        fmt::format(
            "Invalid AdpRetx timeout setting: maxTimeout {} is below {}",
            profile.maxTimeout,
            kMinTimeout));
  }
  requireWithin(profile.initRangeSize, 1, UINT8_MAX, "initRangeSize");
  const unsigned initTop = profile.initLowBound + profile.initRangeSize - 1;
  requireWithin(initTop, 0, kMaxExponent, "initLowBound + initRangeSize - 1");
  requireWithin(profile.retryCnt, 1, kMaxRetryCnt, "retryCnt");
  const std::vector<AdpRetxTimeoutRange>& ranges = profile.ranges;
  requireWithin(ranges.size(), 1, kMaxRanges, "the number of ranges");
  requireWithin(
      profile.startRangeIndex, 0, ranges.size() - 1, "startRangeIndex");
  for (size_t i = 0; i < ranges.size(); ++i) {
    const AdpRetxTimeoutRange& range = ranges[i];
    if (i > 0) {
      const unsigned previousTop = topExponent(ranges[i - 1]);
      requireWithin(
          range.lowBound,
          previousTop + 1,
          kMaxExponent,
          "ranges[{}].lowBound (ranges[{}] tops out at {})",
          i,
          i - 1,
          previousTop);
    }
    requireWithin(
        topExponent(range), 0, kMaxExponent, "ranges[{}].lowBound + size", i);
    requireWithin(range.retryNum, 1, UINT16_MAX, "ranges[{}].retryNum", i);
    const auto decMode = static_cast<uint32_t>(range.decMode);
    requireWithin(decMode, 0, kMaxDecMode, "ranges[{}].decMode", i);
    requireWithin(range.prevRangeIndex, 0, i, "ranges[{}].prevRangeIndex", i);
  }
}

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

AdpRetxTimeoutSchedule::AdpRetxTimeoutSchedule(
    const AdpRetxTimeoutProfile& profile,
    const uint8_t initExponent)
    : profile_(&profile), exponent_(initExponent) {
  validate(profile);
  const unsigned initTop = profile.initLowBound + profile.initRangeSize - 1;
  requireWithin(initExponent, profile.initLowBound, initTop, "initExponent");
}

Duration AdpRetxTimeoutSchedule::currentTimeout() const noexcept {
  return std::min(
      shiftSaturating(profile_->timeBase, exponent_), profile_->maxTimeout);
}

void AdpRetxTimeoutSchedule::onTimeout() noexcept {
  const std::vector<AdpRetxTimeoutRange>& ranges = profile_->ranges;
  if (!rangeIndex_.has_value()) {
    // The initial timeout serves once on its own; the range counts from zero.
    const auto holder = std::ranges::find_if(ranges, [this](const auto& range) {
      return range.lowBound <= exponent_ && exponent_ <= topExponent(range);
    });
    if (holder == ranges.end()) {
      rangeIndex_ = profile_->startRangeIndex;
      exponent_ = ranges[profile_->startRangeIndex].lowBound;
    } else {
      rangeIndex_ = static_cast<uint8_t>(holder - ranges.begin());
    }
    return;
  }
  const AdpRetxTimeoutRange& range = ranges[*rangeIndex_];
  if (++timeoutsAtExponent_ < range.retryNum) {
    return;
  }
  timeoutsAtExponent_ = 0;
  if (exponent_ < topExponent(range)) {
    ++exponent_;
  } else if (*rangeIndex_ + 1U < ranges.size()) {
    ++*rangeIndex_;
    exponent_ = ranges[*rangeIndex_].lowBound;
  }
}

void AdpRetxTimeoutSchedule::onForwardProgress() noexcept {
  if (!rangeIndex_.has_value()) {
    return;
  }
  const AdpRetxTimeoutRange& range = profile_->ranges[*rangeIndex_];
  exponent_ = loweredExponent(range, exponent_);
  if (exponent_ == range.lowBound && range.prevRangeIndex < *rangeIndex_) {
    rangeIndex_ = range.prevRangeIndex;
  }
  timeoutsAtExponent_ = 0;
}

} // namespace packsim
