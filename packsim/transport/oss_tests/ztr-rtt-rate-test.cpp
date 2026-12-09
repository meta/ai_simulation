/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/ztr-rtt-rate.h"

#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "packsim/kernel/duration.h"
#include "packsim/kernel/time.h"
#include "packsim/transport/oss_tests/ztr-rtt-rate-test-params.h"

namespace packsim {

namespace {

using ::testing::HasSubstr;
using ::testing::ThrowsMessage;
using Defaults = ZtrRttRateTestParams;

// Just above the target delay at full rate, the congestion threshold of 15 us.
constexpr uint64_t kJustAboveTargetNs = 15'010;

// BW_G * `delay`, in bytes.
double bytesIn(const Duration delay) {
  return static_cast<double>(delay.getFs()) * Defaults::kBandwidthBytesPerFs;
}

} // namespace

class ZtrRttRateTest : public ::testing::Test {
 protected:
  // Request a probe and put it on the wire, both at `sentAt`.
  void sendProbe(const Time sentAt) {
    const auto request = rate_.takeProbeRequest(sentAt);
    ASSERT_TRUE(request.has_value());
    probeId_ = request->probeId;
    sentAt_ = sentAt;
    ASSERT_TRUE(rate_.onProbeSent(probeId_, sentAt).has_value());
  }

  // Deliver the echo of the last probe sent, `rtt` after it left.
  void receiveEcho(const Duration rtt) {
    rate_.onRttSample(probeId_, rtt, sentAt_ + rtt);
  }

  // Send a probe at `sentAt` and deliver its echo `rtt` later.
  void probe(const Time sentAt, const Duration rtt) {
    sendProbe(sentAt);
    receiveEcho(rtt);
  }

  // Lower the rate to RATE_ON_FIRST_CONGESTION with a probe of 300 us, which
  // also makes the delay D 300 us.
  void congestFirst() {
    probe(Time::fromUs(0), Duration::fromUs(300));
  }

  ZtrRttRate rate_{Defaults::defaults()};
  uint32_t probeId_{0};
  Time sentAt_;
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

TEST_F(ZtrRttRateTest, TheNextProbeIsRequestedOnceTheEchoArrives) {
  probe(Time::fromUs(1), Duration::fromUs(5));

  const auto request = rate_.takeProbeRequest(Time::fromUs(7));

  ASSERT_TRUE(request.has_value());
  EXPECT_EQ(2u, request->probeId);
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

TEST_F(ZtrRttRateTest, TheEchoOfTheOutstandingProbeIsUsed) {
  sendProbe(Time::fromUs(1));

  EXPECT_TRUE(
      rate_.onRttSample(probeId_, Duration::fromUs(5), Time::fromUs(6)));
}

TEST_F(ZtrRttRateTest, AnEchoAfterItsTimeoutChangesNothing) {
  sendProbe(Time::fromUs(1));
  rate_.onProbeTimeout(probeId_);

  EXPECT_FALSE(
      rate_.onRttSample(probeId_, Duration::fromUs(100), Time::fromUs(101)));

  EXPECT_EQ(1.0, rate_.rate());
  EXPECT_EQ(std::nullopt, rate_.lastDelay());
  EXPECT_EQ(ZtrRttRate::Counters{.probeTimeout = 1}, rate_.counters());
}

TEST_F(ZtrRttRateTest, AnEchoOfAnEarlierProbeChangesNothing) {
  probe(Time::fromUs(1), Duration::fromUs(5));
  sendProbe(Time::fromUs(10));

  rate_.onRttSample(probeId_ - 1, Duration::fromUs(100), Time::fromUs(110));

  EXPECT_EQ(1.0, rate_.rate());
  EXPECT_EQ(std::optional{Duration::fromUs(5)}, rate_.lastDelay());
}

TEST_F(ZtrRttRateTest, ATimeoutOfAnEarlierProbeChangesNothing) {
  probe(Time::fromUs(1), Duration::fromUs(5));
  sendProbe(Time::fromUs(10));

  rate_.onProbeTimeout(probeId_ - 1);

  EXPECT_EQ(ZtrRttRate::Counters{.ai = 1}, rate_.counters());
  EXPECT_TRUE(
      rate_.onRttSample(probeId_, Duration::fromUs(5), Time::fromUs(15)));
}

TEST_F(ZtrRttRateTest, TheFirstSampleSetsTheDelay) {
  probe(Time::fromUs(1), Duration::fromUs(5));

  EXPECT_EQ(std::optional{Duration::fromUs(5)}, rate_.lastDelay());
}

TEST_F(ZtrRttRateTest, ASampleBelowTheTargetKeepsFullRate) {
  probe(Time::fromUs(1), Duration::fromUs(5));

  EXPECT_EQ(1.0, rate_.rate());
  EXPECT_EQ(ZtrRttRate::Counters{.ai = 1}, rate_.counters());
}

TEST_F(ZtrRttRateTest, ASampleAboveTheTargetDecreasesByMaxDec) {
  probe(Time::fromUs(1), Duration::fromUs(20));

  EXPECT_DOUBLE_EQ(Defaults::kMaxDec, rate_.rate());
  EXPECT_EQ(ZtrRttRate::Counters{.dec = 1}, rate_.counters());
}

TEST_F(ZtrRttRateTest, AMuchLongerSampleStillDecreasesByOneMaxDecStep) {
  probe(Time::fromUs(1), Duration::fromUs(20));

  probe(Time::fromUs(100), Duration::fromUs(200));

  EXPECT_DOUBLE_EQ(Defaults::kMaxDec * Defaults::kMaxDec, rate_.rate());
}

TEST_F(ZtrRttRateTest, TheDecreaseRuleRaisesTheRateByAtMostMaxInc) {
  congestFirst();

  // maxDec * W / (d * BW_G) = 0.97 * 0.0625 * 300 / 20 is far above
  // maxInc * r.
  probe(Time::fromUs(400), Duration::fromUs(20));

  EXPECT_DOUBLE_EQ(
      Defaults::kMaxInc * Defaults::kRateOnFirstCongestion, rate_.rate());
  EXPECT_EQ(1u, rate_.counters().dec);
}

TEST_F(ZtrRttRateTest, AnIncreaseAddsAiBytesToTheWindow) {
  const Duration delay = Duration::fromNs(kJustAboveTargetNs);
  // Rule 3 lowers the rate to maxDec, so that the next sample, just below the
  // target at that rate, increases it from W / D.
  probe(Time::fromUs(0), delay);

  probe(Time::fromUs(100), delay);

  EXPECT_DOUBLE_EQ(
      Defaults::kMaxDec + Defaults::kAiBytes / bytesIn(delay), rate_.rate());
  EXPECT_EQ(1u, rate_.counters().ai);
}

TEST_F(ZtrRttRateTest, AnIncreaseAddsHaiBytesOnceTheHaiPeriodHasPassed) {
  const Duration delay = Duration::fromNs(kJustAboveTargetNs);
  probe(Time::fromUs(0), delay);
  probe(Time::fromUs(100), delay);
  const double rateBefore = rate_.rate();

  // The decrease 15.01 us in was the last, over 7 ms before this echo.
  probe(Time::fromUs(7'020), delay);

  EXPECT_DOUBLE_EQ(
      rateBefore + Defaults::kHaiBytes / bytesIn(delay), rate_.rate());
  EXPECT_EQ(1u, rate_.counters().hai);
}

TEST_F(ZtrRttRateTest, AnIncreaseRaisesTheRateByAtMostMaxInc) {
  // Two samples of 100 us lower the rate to maxDec^2, so that maxInc * r is
  // below 1, and make D 100 us.
  probe(Time::fromUs(0), Duration::fromUs(100));
  probe(Time::fromUs(200), Duration::fromUs(100));

  // (W + ai) / (d * BW_G) is about 20 * r, far above maxInc * r.
  probe(Time::fromUs(400), Duration::fromUs(5));

  EXPECT_DOUBLE_EQ(
      Defaults::kMaxInc * Defaults::kMaxDec * Defaults::kMaxDec, rate_.rate());
}

TEST_F(ZtrRttRateTest, ASampleBelowTheThresholdLowersTheRateByAtMostMaxDec) {
  probe(Time::fromUs(0), Duration::fromUs(5));

  // The delay doubles, so (W + ai) / (d * BW_G) is about r / 2, below
  // maxDec * r.
  probe(Time::fromUs(100), Duration::fromUs(10));

  EXPECT_DOUBLE_EQ(Defaults::kMaxDec, rate_.rate());
  EXPECT_EQ(ZtrRttRate::Counters{.ai = 2}, rate_.counters());
}

TEST_F(ZtrRttRateTest, HaiStartsWhenExactlyTheHaiPeriodHasPassed) {
  // The decrease is at the echo of 20 us; the next echo comes 7 ms later.
  probe(Time::fromUs(0), Duration::fromUs(20));
  const Time lastDecreaseAt = Time::fromUs(20);

  probe(
      lastDecreaseAt + Duration::fromMs(7) - Duration::fromUs(5),
      Duration::fromUs(5));

  EXPECT_EQ(1u, rate_.counters().hai);
}

TEST_F(ZtrRttRateTest, AiHoldsUntilTheHaiPeriodHasPassed) {
  probe(Time::fromUs(0), Duration::fromUs(20));
  const Time lastDecreaseAt = Time::fromUs(20);

  // One femtosecond short of 7 ms.
  probe(
      lastDecreaseAt + Duration::fromMs(7) - Duration::fromUs(5) - Duration(1),
      Duration::fromUs(5));

  EXPECT_EQ(0u, rate_.counters().hai);
  EXPECT_EQ(1u, rate_.counters().ai);
}

TEST_F(ZtrRttRateTest, ASampleAtOrBelowTheThresholdSkipsTheSevereRules) {
  // A max delay under the threshold makes 12 us severe but not congested.
  ZtrRttRate::Params params = Defaults::defaults();
  params.maxDelay = Duration::fromUs(10);
  rate_ = ZtrRttRate(params);

  probe(Time::fromUs(0), Duration::fromUs(12));

  EXPECT_EQ(1.0, rate_.rate());
  EXPECT_EQ(ZtrRttRate::Counters{.ai = 1}, rate_.counters());
}

TEST_F(ZtrRttRateTest, TheFirstSevereSampleSetsRateOnFirstCongestion) {
  congestFirst();

  EXPECT_DOUBLE_EQ(Defaults::kRateOnFirstCongestion, rate_.rate());
  EXPECT_EQ(ZtrRttRate::Counters{.firstCongestion = 1}, rate_.counters());
}

TEST_F(ZtrRttRateTest, FirstCongestionSetsItsRateEvenAboveTheCurrentRate) {
  ZtrRttRate::Params params = Defaults::defaults();
  params.rateOnFirstCongestion = 0.99;
  rate_ = ZtrRttRate(params);
  probe(Time::fromUs(0), Duration::fromUs(20));
  ASSERT_DOUBLE_EQ(Defaults::kMaxDec, rate_.rate());

  probe(Time::fromUs(100), Duration::fromUs(300));

  EXPECT_DOUBLE_EQ(0.99, rate_.rate());
}

TEST_F(ZtrRttRateTest, FirstCongestionRunsOncePerQueuePair) {
  congestFirst();

  probe(Time::fromUs(400), Duration::fromUs(300));

  EXPECT_EQ(
      (ZtrRttRate::Counters{.hyperDec = 1, .firstCongestion = 1}),
      rate_.counters());
}

TEST_F(ZtrRttRateTest, ASevereSampleAfterFirstCongestionHasNoMaxDecFloor) {
  congestFirst();

  probe(Time::fromUs(400), Duration::fromUs(600));

  // maxDec * W / (d * BW_G), with W = r * 300 us * BW_G.
  EXPECT_DOUBLE_EQ(
      Defaults::kMaxDec * Defaults::kRateOnFirstCongestion * 300 / 600,
      rate_.rate());
}

TEST_F(ZtrRttRateTest, TheHyperDecreaseRaisesTheRateByAtMostMaxInc) {
  congestFirst();

  // maxDec * W / (d * BW_G) = 0.97 * 0.0625 * 300 / 260 is above maxInc * r.
  probe(Time::fromUs(400), Duration::fromUs(260));

  EXPECT_DOUBLE_EQ(
      Defaults::kMaxInc * Defaults::kRateOnFirstCongestion, rate_.rate());
  EXPECT_EQ(1u, rate_.counters().hyperDec);
}

TEST_F(ZtrRttRateTest, ASevereSampleKeepsTheMaxDecFloorWhenTheFloorIsEnabled) {
  ZtrRttRate::Params params = Defaults::defaults();
  params.isHyperDecFloorEnabled = true;
  rate_ = ZtrRttRate(params);
  congestFirst();

  probe(Time::fromUs(400), Duration::fromUs(600));

  // The window over the delay would halve r; the floor keeps maxDec * r.
  EXPECT_DOUBLE_EQ(
      Defaults::kMaxDec * Defaults::kRateOnFirstCongestion, rate_.rate());
  EXPECT_EQ(
      (ZtrRttRate::Counters{.hyperDec = 1, .firstCongestion = 1}),
      rate_.counters());
}

TEST_F(ZtrRttRateTest, FirstCongestionRestartsTheHaiPeriod) {
  probe(Time::fromUs(0), Duration::fromUs(5));
  probe(Time::fromMs(5), Duration::fromUs(300));

  // 8 ms after the first sample, but under 7 ms after first congestion.
  probe(Time::fromMs(8), Duration::fromUs(5));

  EXPECT_EQ(0u, rate_.counters().hai);
  EXPECT_EQ(2u, rate_.counters().ai);
}

TEST_F(ZtrRttRateTest, TheHyperDecreaseRestartsTheHaiPeriod) {
  congestFirst();
  probe(Time::fromMs(5), Duration::fromUs(300));

  // Over 7 ms after first congestion, but under 7 ms after the hyper decrease.
  probe(Time::fromMs(8), Duration::fromUs(5));

  EXPECT_EQ(0u, rate_.counters().hai);
  EXPECT_EQ(1u, rate_.counters().ai);
}

TEST_F(ZtrRttRateTest, TxDecDecreasesByMaxDecOnceTheProbeOutlivesTheTarget) {
  sendProbe(Time::fromUs(0));

  EXPECT_TRUE(rate_.onTxEvent(Time::fromUs(16)));

  EXPECT_DOUBLE_EQ(Defaults::kMaxDec, rate_.rate());
  EXPECT_EQ(ZtrRttRate::Counters{.txDec = 1}, rate_.counters());
}

TEST_F(ZtrRttRateTest, TxDecWaitsUntilTheProbeIsOlderThanTheTarget) {
  sendProbe(Time::fromUs(0));

  EXPECT_FALSE(rate_.onTxEvent(Time::fromUs(15)));

  EXPECT_EQ(1.0, rate_.rate());
}

TEST_F(ZtrRttRateTest, TxDecDecreasesOncePerProbe) {
  sendProbe(Time::fromUs(0));
  ASSERT_TRUE(rate_.onTxEvent(Time::fromUs(16)));

  EXPECT_FALSE(rate_.onTxEvent(Time::fromUs(40)));

  EXPECT_EQ(1u, rate_.counters().txDec);
}

TEST_F(ZtrRttRateTest, TxDecRunsAgainForTheNextProbe) {
  sendProbe(Time::fromUs(0));
  ASSERT_TRUE(rate_.onTxEvent(Time::fromUs(16)));
  rate_.onProbeTimeout(probeId_);
  sendProbe(Time::fromMs(1));

  EXPECT_TRUE(rate_.onTxEvent(Time::fromMs(1) + Duration::fromUs(40)));

  EXPECT_EQ(
      (ZtrRttRate::Counters{.txDec = 2, .probeTimeout = 1}), rate_.counters());
}

TEST_F(ZtrRttRateTest, TxDecDoesNothingWhenDisabled) {
  ZtrRttRate::Params params = Defaults::defaults();
  params.isTxDecEnabled = false;
  rate_ = ZtrRttRate(params);
  sendProbe(Time::fromUs(0));

  EXPECT_FALSE(rate_.onTxEvent(Time::fromUs(100)));

  EXPECT_EQ(1.0, rate_.rate());
}

TEST_F(ZtrRttRateTest, TxDecCanBeTheFirstUpdate) {
  sendProbe(Time::fromUs(0));

  ASSERT_TRUE(rate_.onTxEvent(Time::fromUs(16)));

  EXPECT_EQ(std::optional{Duration::fromUs(16)}, rate_.lastDelay());
}

TEST_F(ZtrRttRateTest, TxDecMakesTheDelayTheProbeAgeWhenThatIsLonger) {
  probe(Time::fromUs(0), Duration::fromUs(5));
  sendProbe(Time::fromMs(1));

  ASSERT_TRUE(rate_.onTxEvent(Time::fromMs(1) + Duration::fromUs(40)));

  EXPECT_EQ(std::optional{Duration::fromUs(40)}, rate_.lastDelay());
}

TEST_F(ZtrRttRateTest, TxDecKeepsTheDelayWhenThatIsLonger) {
  congestFirst();
  sendProbe(Time::fromMs(1));

  // With d = D = 300 us, rule 2 cuts r by maxDec; with the 260 us wait alone
  // it would not cut r at all.
  ASSERT_TRUE(rate_.onTxEvent(Time::fromMs(1) + Duration::fromUs(260)));

  EXPECT_DOUBLE_EQ(
      Defaults::kMaxDec * Defaults::kRateOnFirstCongestion, rate_.rate());
  EXPECT_EQ(std::optional{Duration::fromUs(300)}, rate_.lastDelay());
}

TEST_F(ZtrRttRateTest, TheEchoAfterATxDecIsStillJudged) {
  sendProbe(Time::fromUs(0));
  ASSERT_TRUE(rate_.onTxEvent(Time::fromUs(16)));

  receiveEcho(Duration::fromUs(20));

  EXPECT_DOUBLE_EQ(Defaults::kMaxDec * Defaults::kMaxDec, rate_.rate());
  EXPECT_EQ((ZtrRttRate::Counters{.dec = 1, .txDec = 1}), rate_.counters());
}

TEST_F(ZtrRttRateTest, TxDecOnASevereAgeAppliesFirstCongestion) {
  sendProbe(Time::fromUs(0));

  ASSERT_TRUE(rate_.onTxEvent(Time::fromUs(300)));

  EXPECT_DOUBLE_EQ(Defaults::kRateOnFirstCongestion, rate_.rate());
  EXPECT_EQ(
      (ZtrRttRate::Counters{.txDec = 1, .firstCongestion = 1}),
      rate_.counters());
}

TEST_F(ZtrRttRateTest, FirstCongestionOnATxEventOnlyLowersTheRate) {
  ZtrRttRate::Params params = Defaults::defaults();
  params.rateOnFirstCongestion = 0.99;
  rate_ = ZtrRttRate(params);
  probe(Time::fromUs(0), Duration::fromUs(20));
  ASSERT_DOUBLE_EQ(Defaults::kMaxDec, rate_.rate());
  sendProbe(Time::fromUs(100));

  ASSERT_TRUE(rate_.onTxEvent(Time::fromUs(400)));

  EXPECT_DOUBLE_EQ(Defaults::kMaxDec, rate_.rate());
  EXPECT_EQ(
      (ZtrRttRate::Counters{.dec = 1, .txDec = 1, .firstCongestion = 1}),
      rate_.counters());
}

TEST_F(ZtrRttRateTest, TxDecOnASevereAgeAfterFirstCongestionIsAHyperDec) {
  congestFirst();
  sendProbe(Time::fromMs(1));

  ASSERT_TRUE(rate_.onTxEvent(Time::fromMs(1) + Duration::fromUs(600)));

  EXPECT_DOUBLE_EQ(
      Defaults::kMaxDec * Defaults::kRateOnFirstCongestion * 300 / 600,
      rate_.rate());
  EXPECT_EQ(1u, rate_.counters().hyperDec);
}

TEST_F(ZtrRttRateTest, TxDecNeverTakesTheRateBelowTheMinimum) {
  congestFirst();
  probe(Time::fromMs(1), Duration::fromMs(300));
  probe(Time::fromSec(1), Duration::fromSec(300));
  ASSERT_DOUBLE_EQ(ZtrRttRate::kMinRate, rate_.rate());
  sendProbe(Time::fromSec(400));

  ASSERT_TRUE(rate_.onTxEvent(Time::fromSec(400) + Duration::fromMs(2)));

  EXPECT_DOUBLE_EQ(ZtrRttRate::kMinRate, rate_.rate());
}

TEST_F(ZtrRttRateTest, TxDecRestartsTheHaiPeriod) {
  probe(Time::fromUs(0), Duration::fromUs(5));
  sendProbe(Time::fromMs(5));
  ASSERT_TRUE(rate_.onTxEvent(Time::fromMs(5) + Duration::fromUs(40)));
  rate_.onProbeTimeout(probeId_);

  // 8 ms after the first sample, but under 7 ms after the TX_DEC.
  probe(Time::fromMs(8), Duration::fromUs(5));

  EXPECT_EQ(
      (ZtrRttRate::Counters{.txDec = 1, .ai = 2, .probeTimeout = 1}),
      rate_.counters());
}

TEST_F(ZtrRttRateTest, TxDecWaitsForTheProbeToLeave) {
  ASSERT_TRUE(rate_.takeProbeRequest(Time::fromUs(0)).has_value());

  EXPECT_FALSE(rate_.onTxEvent(Time::fromUs(100)));

  EXPECT_EQ(1.0, rate_.rate());
}

TEST_F(ZtrRttRateTest, TxDecDoesNothingOnceTheEchoHasArrived) {
  probe(Time::fromUs(0), Duration::fromUs(5));

  EXPECT_FALSE(rate_.onTxEvent(Time::fromUs(100)));

  EXPECT_EQ(ZtrRttRate::Counters{.ai = 1}, rate_.counters());
}

TEST_F(ZtrRttRateTest, TxDecBeforeTheProbeLeftThrows) {
  sendProbe(Time::fromUs(10));

  EXPECT_THAT(
      [&] { rate_.onTxEvent(Time::fromUs(5)); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("Time difference is negative")));
}

TEST_F(
    ZtrRttRateTest,
    TxDecOnASevereAgeKeepsTheMaxDecFloorWhenTheFloorIsEnabled) {
  ZtrRttRate::Params params = Defaults::defaults();
  params.isHyperDecFloorEnabled = true;
  rate_ = ZtrRttRate(params);
  congestFirst();
  sendProbe(Time::fromMs(1));

  ASSERT_TRUE(rate_.onTxEvent(Time::fromMs(1) + Duration::fromUs(600)));

  EXPECT_DOUBLE_EQ(
      Defaults::kMaxDec * Defaults::kRateOnFirstCongestion, rate_.rate());
  EXPECT_EQ(1u, rate_.counters().hyperDec);
}

TEST_F(ZtrRttRateTest, TheRateNeverFallsBelowTheMinimum) {
  congestFirst();

  probe(Time::fromMs(1), Duration::fromMs(300));
  probe(Time::fromSec(1), Duration::fromSec(300));

  EXPECT_DOUBLE_EQ(ZtrRttRate::kMinRate, rate_.rate());
}

} // namespace packsim
