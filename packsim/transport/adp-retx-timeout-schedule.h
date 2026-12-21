/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <vector>

#include "packsim/kernel/duration.h"

namespace packsim {

// Exponents [lowBound, lowBound + size]; exponent g times out after
// timeBase << g.
struct AdpRetxTimeoutRange {
  // Lowest exponent, e.g. 8.
  uint8_t lowBound{0};
  // Highest exponent minus lowBound; the highest is at most 255.
  uint8_t size{0};
  // Timeouts in a row at one exponent before the next; at least 1.
  uint16_t retryNum{0};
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
 * Retransmission timeout of one QP under AdpRetx.
 *
 * Example usage:
 *
 *      AdpRetxTimeoutSchedule::validate(profile);  // when the config loads
 *      const Duration budget = AdpRetxTimeoutSchedule::totalBudget(profile);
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
};

} // namespace packsim
