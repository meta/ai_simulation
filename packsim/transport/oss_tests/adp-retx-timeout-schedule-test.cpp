/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <limits>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include "packsim/kernel/duration.h"
#include "packsim/transport/adp-retx-timeout-schedule.h"

namespace packsim {

namespace {

constexpr Duration kLongestDuration{std::numeric_limits<uint64_t>::max()};

// A 4 us time base, the first range's lowBound as the only initial exponent,
// and no cap short of the longest Duration.
AdpRetxTimeoutProfile makeProfile(std::vector<AdpRetxTimeoutRange> ranges) {
  AdpRetxTimeoutProfile profile;
  profile.timeBase = Duration::fromUs(4);
  profile.initLowBound = ranges.front().lowBound;
  profile.initRangeSize = 1;
  profile.ranges = std::move(ranges);
  profile.maxTimeout = kLongestDuration;
  profile.retryCnt = 1;
  return profile;
}

// The sample profile of the NIC's adaptive retransmission documentation:
// initial exponents 0 and 1, one range of exponents 0 to 2 used once each, and
// the QP's budget.
AdpRetxTimeoutProfile makeSampleProfile() {
  AdpRetxTimeoutProfile profile =
      makeProfile({{.lowBound = 0, .size = 2, .retryNum = 1}});
  profile.initRangeSize = 2;
  profile.qpTotalTimeout = true;
  return profile;
}

} // namespace

TEST(AdpRetxTimeoutScheduleTest, QpTotalBudgetIsMaxTimeoutTimesRetryCnt) {
  AdpRetxTimeoutProfile profile = makeSampleProfile();
  profile.maxTimeout = Duration::fromMs(1);
  profile.retryCnt = 3;
  EXPECT_EQ(AdpRetxTimeoutSchedule::totalBudget(profile), Duration::fromMs(3));
}

TEST(AdpRetxTimeoutScheduleTest, QpTotalBudgetSaturatesOnlyPastTheLongest) {
  AdpRetxTimeoutProfile profile = makeSampleProfile();
  profile.retryCnt = 2;
  // (2^63 - 1) fs twice is 2^64 - 2 fs, one short of the longest Duration.
  profile.maxTimeout = Duration(kLongestDuration.getFs() / 2);
  EXPECT_EQ(
      AdpRetxTimeoutSchedule::totalBudget(profile),
      Duration(kLongestDuration.getFs() - 1));
  profile.maxTimeout += Duration(1);
  EXPECT_EQ(AdpRetxTimeoutSchedule::totalBudget(profile), kLongestDuration);
}

TEST(AdpRetxTimeoutScheduleTest, RetxTotalBudgetIsTimeBaseShifted) {
  AdpRetxTimeoutProfile profile = makeSampleProfile();
  profile.qpTotalTimeout = false;
  profile.retxTotalTimeoutExp = 10;
  EXPECT_EQ(
      AdpRetxTimeoutSchedule::totalBudget(profile), Duration::fromUs(4'096));
}

TEST(AdpRetxTimeoutScheduleTest, RetxTotalBudgetSaturatesPastTheLongest) {
  AdpRetxTimeoutProfile profile = makeSampleProfile();
  profile.qpTotalTimeout = false;
  // 4 us is 4e9 fs: 4e9 * 2^32 fs fits in 64 bits, 4e9 * 2^33 fs does not.
  profile.retxTotalTimeoutExp = 32;
  EXPECT_EQ(
      AdpRetxTimeoutSchedule::totalBudget(profile),
      Duration(17'179'869'184'000'000'000ULL));
  profile.retxTotalTimeoutExp = 33;
  EXPECT_EQ(AdpRetxTimeoutSchedule::totalBudget(profile), kLongestDuration);
}

TEST(AdpRetxTimeoutScheduleTest, RetxTotalBudgetSaturatesOnAShiftPastAllBits) {
  AdpRetxTimeoutProfile profile = makeSampleProfile();
  profile.qpTotalTimeout = false;
  profile.retxTotalTimeoutExp = 255;
  EXPECT_EQ(AdpRetxTimeoutSchedule::totalBudget(profile), kLongestDuration);
}

} // namespace packsim
