/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstddef>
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
  AdpRetxTimeoutProfile profile = makeProfile(
      {{.lowBound = 0,
        .size = 2,
        .retryNum = 1,
        .decMode = AdpRetxDecMode::TO_DIV_2}});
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

// Exponents 6 to 8, each used 1000 times in a row.
AdpRetxTimeoutProfile makeLongRetryProfile() {
  return makeProfile(
      {{.lowBound = 6,
        .size = 2,
        .retryNum = 1000,
        .decMode = AdpRetxDecMode::TO_LOW_BOUND}});
}

// Exponents 8 to 10, then 11 to 15, used once each and lowered by decMode;
// range 1 steps down to range 0.
AdpRetxTimeoutProfile makeProgressProfile(const AdpRetxDecMode decMode) {
  return makeProfile(
      {{.lowBound = 8, .size = 2, .retryNum = 1, .decMode = decMode},
       {.lowBound = 11, .size = 4, .retryNum = 1, .decMode = decMode}});
}

// Timeouts the schedule arms, the initial one first, as `count` expire.
std::vector<Duration> armedTimeouts(
    AdpRetxTimeoutSchedule& schedule,
    const size_t count) {
  std::vector<Duration> timeouts;
  timeouts.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    timeouts.emplace_back(schedule.currentTimeout());
    schedule.onTimeout();
  }
  return timeouts;
}

// Exponents the schedule arms, the initial one first, as `count` expire.
std::vector<int> armedExponents(
    AdpRetxTimeoutSchedule& schedule,
    const size_t count) {
  std::vector<int> exponents;
  exponents.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    exponents.emplace_back(schedule.currentExponent());
    schedule.onTimeout();
  }
  return exponents;
}

// Exponents after each of `count` forward progress events.
std::vector<int> exponentsAfterProgress(
    AdpRetxTimeoutSchedule& schedule,
    const size_t count) {
  std::vector<int> exponents;
  exponents.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    schedule.onForwardProgress();
    exponents.emplace_back(schedule.currentExponent());
  }
  return exponents;
}

// A schedule on a progress profile that has climbed to exponent 15.
AdpRetxTimeoutSchedule makeClimbedSchedule(
    const AdpRetxTimeoutProfile& profile) {
  AdpRetxTimeoutSchedule schedule(profile, /*initExponent=*/8);
  armedExponents(schedule, /*count=*/8);
  return schedule;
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

TEST_F(AdpRetxTimeoutProfileValidationTest, RejectsReservedDecMode) {
  profile_.ranges[0].decMode = static_cast<AdpRetxDecMode>(3);
  expectRejected("ranges[0].decMode is 3; it must be in [0, 2]");
}

// A thrift enum value past 8 bits is kept whole, not wrapped onto a valid mode.
TEST_F(AdpRetxTimeoutProfileValidationTest, RejectsDecModeAbove255) {
  profile_.ranges[0].decMode = static_cast<AdpRetxDecMode>(256);
  expectRejected("ranges[0].decMode is 256; it must be in [0, 2]");
}

TEST_F(AdpRetxTimeoutProfileValidationTest, RejectsPrevRangeIndexAboveOwn) {
  profile_.ranges[0].prevRangeIndex = 1;
  expectRejected("ranges[0].prevRangeIndex is 1; it must be in [0, 0]");
}

TEST(AdpRetxTimeoutScheduleTest, RejectsAnInvalidProfile) {
  AdpRetxTimeoutProfile profile = makeSampleProfile();
  profile.retryCnt = 0;
  EXPECT_THAT(
      [&profile] { AdpRetxTimeoutSchedule(profile, /*initExponent=*/0); },
      ThrowsMessage<std::invalid_argument>(HasSubstr("retryCnt is 0")));
}

TEST(AdpRetxTimeoutScheduleTest, RejectsInitialExponentOutsideTheProfile) {
  const AdpRetxTimeoutProfile profile = makeSampleProfile();
  EXPECT_THAT(
      [&profile] { AdpRetxTimeoutSchedule(profile, /*initExponent=*/2); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("initExponent is 2; it must be in [0, 1]")));
}

TEST(AdpRetxTimeoutScheduleTest, TwoRangeProfileClimbsBothRanges) {
  const AdpRetxTimeoutProfile profile = makeTwoRangeProfile();
  AdpRetxTimeoutSchedule schedule(profile, /*initExponent=*/8);
  // The initial timeout, then each exponent retryNum times.
  const std::vector<int> expected{
      8, 8, 8, 9, 9, 10, 10, 11, 11, 11, 12, 12, 12, 13, 13, 13};
  EXPECT_EQ(armedExponents(schedule, expected.size()), expected);
}

TEST(AdpRetxTimeoutScheduleTest, TwoRangeProfileWaits187MsOverSixteenTimeouts) {
  const AdpRetxTimeoutProfile profile = makeTwoRangeProfile();
  AdpRetxTimeoutSchedule schedule(profile, /*initExponent=*/8);
  Duration total;
  for (const Duration timeout : armedTimeouts(schedule, /*count=*/16)) {
    total += timeout;
  }
  // 4 us * (3 * 256 + 2 * (512 + 1024) + 3 * (2048 + 4096 + 8192)).
  EXPECT_EQ(total, Duration::fromUs(187'392));
}

TEST(AdpRetxTimeoutScheduleTest, SampleProfileFromExponentZeroDoubles) {
  const AdpRetxTimeoutProfile profile = makeSampleProfile();
  AdpRetxTimeoutSchedule schedule(profile, /*initExponent=*/0);
  const std::vector<Duration> expected{
      Duration::fromUs(4),
      Duration::fromUs(4),
      Duration::fromUs(8),
      Duration::fromUs(16),
      Duration::fromUs(16)};
  EXPECT_EQ(armedTimeouts(schedule, expected.size()), expected);
}

TEST(AdpRetxTimeoutScheduleTest, SampleProfileFromExponentOneDoubles) {
  const AdpRetxTimeoutProfile profile = makeSampleProfile();
  AdpRetxTimeoutSchedule schedule(profile, /*initExponent=*/1);
  const std::vector<Duration> expected{
      Duration::fromUs(8),
      Duration::fromUs(8),
      Duration::fromUs(16),
      Duration::fromUs(16)};
  EXPECT_EQ(armedTimeouts(schedule, expected.size()), expected);
}

TEST(AdpRetxTimeoutScheduleTest, InitialExponentServesOncePlusRetryNumTimes) {
  const AdpRetxTimeoutProfile profile = makeLongRetryProfile();
  AdpRetxTimeoutSchedule schedule(profile, /*initExponent=*/6);
  std::vector<Duration> expected(1 + 1'000, Duration::fromUs(256));
  expected.emplace_back(Duration::fromUs(512));
  EXPECT_EQ(armedTimeouts(schedule, expected.size()), expected);
}

TEST(AdpRetxTimeoutScheduleTest, InitialExponentInNoRangeRestartsAtStartRange) {
  AdpRetxTimeoutProfile profile = makeProfile(
      {{.lowBound = 5, .size = 1, .retryNum = 2},
       {.lowBound = 8, .size = 1, .retryNum = 2}});
  profile.initLowBound = 2;
  profile.startRangeIndex = 1;
  AdpRetxTimeoutSchedule schedule(profile, /*initExponent=*/2);
  // Exponent 2 serves once, then range 1 from its lowBound.
  const std::vector<int> expected{2, 8, 8, 9, 9, 9};
  EXPECT_EQ(armedExponents(schedule, expected.size()), expected);
}

TEST(AdpRetxTimeoutScheduleTest, MaxTimeoutCapsEachTimeout) {
  AdpRetxTimeoutProfile profile = makeSampleProfile();
  profile.maxTimeout = Duration::fromUs(10);
  AdpRetxTimeoutSchedule schedule(profile, /*initExponent=*/0);
  const std::vector<Duration> expected{
      Duration::fromUs(4),
      Duration::fromUs(4),
      Duration::fromUs(8),
      Duration::fromUs(10),
      Duration::fromUs(10)};
  EXPECT_EQ(armedTimeouts(schedule, expected.size()), expected);
}

TEST(AdpRetxTimeoutScheduleTest, TimeoutSaturatesAtTheLongestDuration) {
  const AdpRetxTimeoutProfile profile =
      makeProfile({{.lowBound = 32, .size = 223, .retryNum = 1}});
  AdpRetxTimeoutSchedule schedule(profile, /*initExponent=*/32);
  // 4e9 fs * 2^32 fits in 64 bits and serves twice; exponents 33 to 255
  // saturate, and 255 holds.
  std::vector<Duration> expected(226, kLongestDuration);
  expected[0] = expected[1] = Duration(17'179'869'184'000'000'000ULL);
  EXPECT_EQ(armedTimeouts(schedule, expected.size()), expected);
  EXPECT_EQ(schedule.currentExponent(), 255);
}

TEST(AdpRetxTimeoutScheduleTest, EscalatesOnTheFirstTimeout) {
  const AdpRetxTimeoutProfile profile = makeSampleProfile();
  AdpRetxTimeoutSchedule schedule(profile, /*initExponent=*/0);
  EXPECT_FALSE(schedule.isEscalated());
  schedule.onTimeout();
  EXPECT_TRUE(schedule.isEscalated());
}

TEST(AdpRetxTimeoutScheduleTest, HalvingProgressStepsDownOneExponentAtATime) {
  const AdpRetxTimeoutProfile profile =
      makeProgressProfile(AdpRetxDecMode::TO_DIV_2);
  AdpRetxTimeoutSchedule schedule = makeClimbedSchedule(profile);
  // Range 1's lowBound, 11, hands over to range 0, which stops at 8.
  const std::vector<int> expected{14, 13, 12, 11, 10, 9, 8, 8};
  EXPECT_EQ(exponentsAfterProgress(schedule, expected.size()), expected);
}

TEST(
    AdpRetxTimeoutScheduleTest,
    QuarteringProgressStepsDownTwoExponentsAtATime) {
  const AdpRetxTimeoutProfile profile =
      makeProgressProfile(AdpRetxDecMode::TO_DIV_4);
  AdpRetxTimeoutSchedule schedule = makeClimbedSchedule(profile);
  const std::vector<int> expected{13, 11, 9, 8, 8};
  EXPECT_EQ(exponentsAfterProgress(schedule, expected.size()), expected);
}

TEST(AdpRetxTimeoutScheduleTest, LowBoundProgressDropsRangeByRange) {
  const AdpRetxTimeoutProfile profile =
      makeProgressProfile(AdpRetxDecMode::TO_LOW_BOUND);
  AdpRetxTimeoutSchedule schedule = makeClimbedSchedule(profile);
  const std::vector<int> expected{11, 8, 8};
  EXPECT_EQ(exponentsAfterProgress(schedule, expected.size()), expected);
}

TEST(AdpRetxTimeoutScheduleTest, RangeThatIsItsOwnPreviousStaysAtItsLowBound) {
  AdpRetxTimeoutProfile profile =
      makeProgressProfile(AdpRetxDecMode::TO_LOW_BOUND);
  profile.ranges[1].prevRangeIndex = 1;
  AdpRetxTimeoutSchedule schedule = makeClimbedSchedule(profile);
  const std::vector<int> expected{11, 11};
  EXPECT_EQ(exponentsAfterProgress(schedule, expected.size()), expected);
}

TEST(
    AdpRetxTimeoutScheduleTest,
    StepDownToTheAdjacentRangeReArmsTheSameTimeout) {
  AdpRetxTimeoutProfile profile =
      makeProgressProfile(AdpRetxDecMode::TO_LOW_BOUND);
  profile.initLowBound = 11;
  AdpRetxTimeoutSchedule schedule(profile, /*initExponent=*/11);
  schedule.onTimeout();
  schedule.onForwardProgress();

  EXPECT_EQ(armedExponents(schedule, /*count=*/2), (std::vector<int>{11, 11}));
}

TEST(AdpRetxTimeoutScheduleTest, StepDownPastARangeCanShortenTheNextTimeout) {
  AdpRetxTimeoutProfile profile = makeProfile(
      {{.lowBound = 8,
        .size = 2,
        .retryNum = 1,
        .decMode = AdpRetxDecMode::TO_LOW_BOUND},
       {.lowBound = 11,
        .size = 1,
        .retryNum = 1,
        .decMode = AdpRetxDecMode::TO_LOW_BOUND},
       {.lowBound = 13,
        .size = 2,
        .retryNum = 1,
        .decMode = AdpRetxDecMode::TO_LOW_BOUND,
        .prevRangeIndex = 0}});
  profile.initLowBound = 13;
  AdpRetxTimeoutSchedule schedule(profile, /*initExponent=*/13);
  schedule.onTimeout();
  schedule.onForwardProgress();

  EXPECT_EQ(armedExponents(schedule, /*count=*/2), (std::vector<int>{13, 11}));
}

TEST(AdpRetxTimeoutScheduleTest, ProgressBeforeAnyTimeoutChangesNothing) {
  AdpRetxTimeoutProfile profile =
      makeProgressProfile(AdpRetxDecMode::TO_LOW_BOUND);
  profile.initRangeSize = 2;
  AdpRetxTimeoutSchedule schedule(profile, /*initExponent=*/9);
  schedule.onForwardProgress();
  EXPECT_EQ(schedule.currentExponent(), 9);
  EXPECT_FALSE(schedule.isEscalated());
}

TEST(AdpRetxTimeoutScheduleTest, ProgressRestartsTheRetryCount) {
  const AdpRetxTimeoutProfile profile = makeTwoRangeProfile();
  AdpRetxTimeoutSchedule schedule(profile, /*initExponent=*/8);
  armedExponents(schedule, /*count=*/2);
  schedule.onForwardProgress();
  // Without the restart, exponent 8 would serve only once more.
  EXPECT_EQ(armedExponents(schedule, /*count=*/3), (std::vector<int>{8, 8, 9}));
}

TEST(AdpRetxTimeoutScheduleTest, LowBoundProgressUndoesLongRetries) {
  const AdpRetxTimeoutProfile profile = makeLongRetryProfile();
  AdpRetxTimeoutSchedule schedule(profile, /*initExponent=*/6);
  armedExponents(schedule, /*count=*/1 + 1'000);
  ASSERT_EQ(schedule.currentTimeout(), Duration::fromUs(512));
  schedule.onForwardProgress();
  EXPECT_EQ(schedule.currentTimeout(), Duration::fromUs(256));
}

} // namespace packsim
