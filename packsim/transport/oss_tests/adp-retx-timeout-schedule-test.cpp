/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "packsim/kernel/duration.h"
#include "packsim/transport/adp-retx-timeout-schedule.h"

using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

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

// Exponents 8 to 10 used twice each, then 11 to 13 three times each.
AdpRetxTimeoutProfile makeTwoRangeProfile() {
  return makeProfile(
      {{.lowBound = 8, .size = 2, .retryNum = 2},
       {.lowBound = 11, .size = 2, .retryNum = 3}});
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

class AdpRetxTimeoutProfileValidationTest : public testing::Test {
 protected:
  // Expect validate() to reject profile_ with `message` in its error.
  void expectRejected(const std::string& message) const {
    EXPECT_THAT(
        [this] { AdpRetxTimeoutSchedule::validate(profile_); },
        ThrowsMessage<std::invalid_argument>(HasSubstr(message)));
  }

  // Valid until a test breaks one field.
  AdpRetxTimeoutProfile profile_ = makeTwoRangeProfile();
};

TEST_F(AdpRetxTimeoutProfileValidationTest, AcceptsAValidProfile) {
  EXPECT_NO_THROW(AdpRetxTimeoutSchedule::validate(profile_));
}

TEST_F(AdpRetxTimeoutProfileValidationTest, RejectsTimeBaseNotAPowerOfTwo) {
  profile_.timeBase = Duration::fromUs(12);
  expectRejected(
      "timeBase 12us is not a power-of-two number of microseconds of at "
      "least 4us");
}

TEST_F(AdpRetxTimeoutProfileValidationTest, RejectsTimeBaseOfFractionalUs) {
  profile_.timeBase = Duration::fromNs(4'096);
  expectRejected("timeBase 4.096us is not a power-of-two number");
}

TEST_F(AdpRetxTimeoutProfileValidationTest, RejectsTimeBaseBelowFourUs) {
  profile_.timeBase = Duration::fromUs(2);
  expectRejected("timeBase 2us is not a power-of-two number");
}

TEST_F(AdpRetxTimeoutProfileValidationTest, RejectsMaxTimeoutBelowFourUs) {
  profile_.maxTimeout = Duration::fromUs(2);
  expectRejected("maxTimeout 2us is below 4us");
}

TEST_F(AdpRetxTimeoutProfileValidationTest, RejectsEmptyInitialExponents) {
  profile_.initRangeSize = 0;
  expectRejected("initRangeSize is 0; it must be in [1, 255]");
}

TEST_F(AdpRetxTimeoutProfileValidationTest, RejectsInitialExponentAbove255) {
  profile_.initLowBound = 250;
  profile_.initRangeSize = 7;
  expectRejected(
      "initLowBound + initRangeSize - 1 is 256; it must be in [0, 255]");
}

TEST_F(AdpRetxTimeoutProfileValidationTest, RejectsZeroRetryCnt) {
  profile_.retryCnt = 0;
  expectRejected("retryCnt is 0; it must be in [1, 7]");
}

TEST_F(AdpRetxTimeoutProfileValidationTest, RejectsRetryCntAbove7) {
  profile_.retryCnt = 8;
  expectRejected("retryCnt is 8; it must be in [1, 7]");
}

TEST_F(AdpRetxTimeoutProfileValidationTest, RejectsNoRanges) {
  profile_.ranges.clear();
  expectRejected("the number of ranges is 0; it must be in [1, 4]");
}

TEST_F(AdpRetxTimeoutProfileValidationTest, RejectsMoreThanFourRanges) {
  profile_.ranges.resize(5);
  expectRejected("the number of ranges is 5; it must be in [1, 4]");
}

TEST_F(AdpRetxTimeoutProfileValidationTest, RejectsStartRangeIndexPastRanges) {
  profile_.startRangeIndex = 2;
  expectRejected("startRangeIndex is 2; it must be in [0, 1]");
}

TEST_F(AdpRetxTimeoutProfileValidationTest, RejectsRangeOverlappingTheLast) {
  profile_.ranges[1].lowBound = 10;
  expectRejected(
      "ranges[1].lowBound (ranges[0] tops out at 10) is 10; it must be in "
      "[11, 255]");
}

TEST_F(AdpRetxTimeoutProfileValidationTest, RejectsRangeTopAbove255) {
  profile_.ranges[1].lowBound = 250;
  profile_.ranges[1].size = 6;
  expectRejected("ranges[1].lowBound + size is 256; it must be in [0, 255]");
}

TEST_F(AdpRetxTimeoutProfileValidationTest, RejectsZeroRetryNum) {
  profile_.ranges[0].retryNum = 0;
  expectRejected("ranges[0].retryNum is 0; it must be in [1, 65535]");
}

} // namespace packsim
