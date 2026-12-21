/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <optional>
#include <vector>

#include <folly/memory/not_null.h>

#include "packsim/kernel/duration.h"

namespace packsim {

// How forward progress lowers the exponent in a range, in the NIC's encoding.
enum class AdpRetxDecMode : int32_t {
  // Quarter the timeout: exponent - 2.
  TO_DIV_4 = 0,
  // Halve the timeout: exponent - 1.
  TO_DIV_2 = 1,
  // Drop to the range's lowBound.
  TO_LOW_BOUND = 2,
};

// Exponents [lowBound, lowBound + size]; exponent g times out after
// timeBase << g.
struct AdpRetxTimeoutRange {
  // Lowest exponent, e.g. 8.
  uint8_t lowBound{0};
  // Highest exponent minus lowBound; the highest is at most 255.
  uint8_t size{0};
  // Timeouts in a row at one exponent before the next; at least 1.
  uint16_t retryNum{0};
  // How forward progress lowers the exponent in this range.
  AdpRetxDecMode decMode{AdpRetxDecMode::TO_DIV_4};
  // Range to step down to from lowBound; at most this range's index.
  uint8_t prevRangeIndex{0};
};

// Profile of adaptive retransmission (AdpRetx), a NIC's back-off of the
// retransmission timeout of its RC (reliable connected) queue pairs (QPs).
struct AdpRetxTimeoutProfile {
  // Unit of every exponent: a power-of-two number of microseconds, >= 4 us.
  Duration timeBase;
  // Lowest initial exponent.
  uint8_t initLowBound{0};
  // Number of initial exponents, at least 1; the highest is at most 255.
  uint8_t initRangeSize{0};
  // Range the first timeout enters when the initial exponent is in none.
  uint8_t startRangeIndex{0};
  // One to four ranges, each starting above the previous range's top.
  std::vector<AdpRetxTimeoutRange> ranges;
  // Cap on one timeout, the QP's ACK timeout; at least 4 us.
  Duration maxTimeout;
  // Whether the total budget is maxTimeout * retryCnt, not
  // timeBase << retxTotalTimeoutExp.
  bool qpTotalTimeout{false};
  // The QP's retry count, 1 to 7 (a 3-bit field).
  uint8_t retryCnt{0};
  // Exponent of the total budget when qpTotalTimeout is false.
  uint8_t retxTotalTimeoutExp{0};
};

/**
 * Retransmission timeout of one QP under AdpRetx: timeBase << exponent, capped
 * at maxTimeout. The initial exponent serves one timeout on its own; then the
 * schedule enters the range holding it, or else restarts at the start range's
 * lowBound. Each exponent in a range serves retryNum timeouts in a row; past a
 * range's top comes the next range's lowBound, and the last top holds.
 * After a timeout, forward progress lowers the exponent by the range's
 * decMode, not below lowBound, from where it steps to prevRangeIndex and keeps
 * the exponent, so the next escalation can come out shorter (see
 * onForwardProgress()).
 *
 * Example usage:
 *
 *      AdpRetxTimeoutSchedule::validate(profile);  // when the config loads
 *      const Duration budget = AdpRetxTimeoutSchedule::totalBudget(profile);
 *      AdpRetxTimeoutSchedule schedule(profile, initExponent);
 *      armTimer(schedule.currentTimeout());
 *      schedule.onTimeout();  // the timer expired without forward progress
 *      armTimer(schedule.currentTimeout());
 */
class AdpRetxTimeoutSchedule {
 public:
  /**
   * Check a profile against the bounds the NIC and this schedule accept.
   *
   * @param profile  The profile to check.
   *
   * @throw std::invalid_argument naming the first field out of bounds.
   */
  static void validate(const AdpRetxTimeoutProfile& profile);

  /**
   * Time without forward progress after which the QP fails.
   *
   * @param profile  The profile.
   *
   * @return         maxTimeout * retryCnt or timeBase << retxTotalTimeoutExp,
   *                 saturated at the longest Duration.
   */
  static Duration totalBudget(const AdpRetxTimeoutProfile& profile) noexcept;

  /**
   * Start a QP's schedule at `initExponent`, before any timeout.
   *
   * @param profile       The profile; must outlive the schedule.
   * @param initExponent  Exponent of the first timeout, drawn by the caller.
   *
   * @throw std::invalid_argument if the profile fails validate() or
   *        initExponent is not one of its initial exponents.
   */
  AdpRetxTimeoutSchedule(
      const AdpRetxTimeoutProfile& profile,
      uint8_t initExponent);
  // A temporary profile would not outlive the schedule.
  AdpRetxTimeoutSchedule(AdpRetxTimeoutProfile&&, uint8_t) = delete;
  AdpRetxTimeoutSchedule(const AdpRetxTimeoutProfile&&, uint8_t) = delete;

  // Exponent of the next timeout.
  uint8_t currentExponent() const noexcept {
    return exponent_;
  }

  // The next timeout to arm: timeBase << currentExponent(), up to maxTimeout.
  Duration currentTimeout() const noexcept;

  /** Advance once the armed timeout has expired without forward progress. */
  void onTimeout() noexcept;

  /**
   * Lower the timeout after an ACK that acknowledges new packets. At its
   * range's lowest exponent the schedule continues in the range's
   * prevRangeIndex and keeps the exponent, which then lies above that range's
   * top, so the next escalation goes on to the range after prevRangeIndex, as
   * the NIC's description of the algorithm reads: with the adjacent range as
   * prevRangeIndex it re-arms the same exponent; with a range skipped it arms
   * that range's lowest, which can be shorter.
   */
  void onForwardProgress() noexcept;

  // Whether a timeout has expired since construction.
  bool isEscalated() const noexcept {
    return rangeIndex_.has_value();
  }

 private:
  // The profile the schedule follows.
  folly::not_null<const AdpRetxTimeoutProfile*> profile_;
  // Exponent of the next timeout.
  uint8_t exponent_;
  // Range the schedule is in; unset until the first timeout.
  std::optional<uint8_t> rangeIndex_;
  // Timeouts in a row at exponent_; forward progress restarts the count.
  uint16_t timeoutsAtExponent_{0};
};

} // namespace packsim
