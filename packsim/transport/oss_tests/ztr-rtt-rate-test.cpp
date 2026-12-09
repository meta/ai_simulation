/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/ztr-rtt-rate.h"

#include <cstdint>
#include <optional>
#include <string>

#include <gtest/gtest.h>

#include "packsim/kernel/duration.h"
#include "packsim/kernel/time.h"
#include "packsim/transport/oss_tests/ztr-rtt-rate-test-params.h"

namespace packsim {

namespace {

using Defaults = ZtrRttRateTestParams;

} // namespace

class ZtrRttRateTest : public ::testing::Test {
 protected:
  // Request a probe and put it on the wire, both at `sentAt`.
  void sendProbe(const Time sentAt) {
    const auto request = rate_.takeProbeRequest(sentAt);
    ASSERT_TRUE(request.has_value());
    probeId_ = request->probeId;
    ASSERT_TRUE(rate_.onProbeSent(probeId_, sentAt).has_value());
  }

  ZtrRttRate rate_{Defaults::defaults()};
  uint32_t probeId_{0};
};

TEST_F(ZtrRttRateTest, TargetRttAtFullRateIsTheCongestionThreshold) {
  EXPECT_DOUBLE_EQ(
      static_cast<double>(Duration::fromUs(15).getFs()),
      rate_.targetRttFs(1.0));
}

TEST_F(ZtrRttRateTest, TargetRttAtAQuarterOfTheRateRisesByAlpha) {
  // 1 / sqrt(1 / 4) - 1 = 1.
  EXPECT_DOUBLE_EQ(
      static_cast<double>(Duration::fromUs(15).getFs()) *
          (1 + Defaults::kAlpha),
      rate_.targetRttFs(0.25));
}

TEST_F(ZtrRttRateTest, OnlyOneProbeIsRequestedAtATime) {
  const Time now = Time::fromUs(3);

  EXPECT_EQ(
      (ZtrRttRate::ProbeRequest{
          .probeId = 1, .timeoutAt = now + Duration::fromMs(1)}),
      rate_.takeProbeRequest(now));
  EXPECT_EQ(std::nullopt, rate_.takeProbeRequest(now));
}

TEST_F(ZtrRttRateTest, NoProbeIsRequestedWhileOneWaitsForItsEcho) {
  sendProbe(Time::fromUs(1));

  EXPECT_EQ(std::nullopt, rate_.takeProbeRequest(Time::fromUs(2)));
}

TEST_F(ZtrRttRateTest, TheTimeoutFiresOneProbeTimeoutAfterTheProbeLeft) {
  const auto request = rate_.takeProbeRequest(Time::fromUs(1));
  ASSERT_TRUE(request.has_value());

  EXPECT_EQ(
      std::optional{Time::fromUs(3) + Duration::fromMs(1)},
      rate_.onProbeSent(request->probeId, Time::fromUs(3)));
}

TEST_F(ZtrRttRateTest, TheTimeoutDropsTheProbeAndKeepsTheRate) {
  sendProbe(Time::fromUs(1));

  rate_.onProbeTimeout(probeId_);

  EXPECT_EQ(1u, rate_.counters().probeTimeout);
  EXPECT_EQ(1.0, rate_.rate());
  EXPECT_TRUE(rate_.takeProbeRequest(Time::fromMs(2)).has_value());
}

TEST_F(ZtrRttRateTest, ARequestedProbeThatNeverLeavesTimesOut) {
  const auto request = rate_.takeProbeRequest(Time::fromUs(1));
  ASSERT_TRUE(request.has_value());

  rate_.onProbeTimeout(request->probeId);

  EXPECT_EQ(1u, rate_.counters().probeTimeout);
  const auto next = rate_.takeProbeRequest(request->timeoutAt);
  ASSERT_TRUE(next.has_value());
  EXPECT_EQ(2u, next->probeId);
}

TEST_F(ZtrRttRateTest, AProbeThatLeavesAfterItsRequestTimedOutIsIgnored) {
  const auto request = rate_.takeProbeRequest(Time::fromUs(1));
  ASSERT_TRUE(request.has_value());
  rate_.onProbeTimeout(request->probeId);

  EXPECT_EQ(
      std::nullopt, rate_.onProbeSent(request->probeId, request->timeoutAt));
  EXPECT_TRUE(rate_.takeProbeRequest(request->timeoutAt).has_value());
}

TEST_F(ZtrRttRateTest, ATimeoutOfAnEarlierProbeKeepsTheCurrentOne) {
  const auto first = rate_.takeProbeRequest(Time::fromUs(1));
  ASSERT_TRUE(first.has_value());
  rate_.onProbeTimeout(first->probeId);
  const auto second = rate_.takeProbeRequest(first->timeoutAt);
  ASSERT_TRUE(second.has_value());

  rate_.onProbeTimeout(first->probeId);

  EXPECT_EQ(1u, rate_.counters().probeTimeout);
  EXPECT_TRUE(rate_.onProbeSent(second->probeId, first->timeoutAt).has_value());
}

TEST_F(ZtrRttRateTest, AnEarlierProbeThatLeavesKeepsTheRequestedOne) {
  const auto first = rate_.takeProbeRequest(Time::fromUs(1));
  ASSERT_TRUE(first.has_value());
  rate_.onProbeTimeout(first->probeId);
  const auto second = rate_.takeProbeRequest(first->timeoutAt);
  ASSERT_TRUE(second.has_value());

  EXPECT_EQ(std::nullopt, rate_.onProbeSent(first->probeId, first->timeoutAt));
  EXPECT_TRUE(rate_.onProbeSent(second->probeId, first->timeoutAt).has_value());
}

} // namespace packsim
