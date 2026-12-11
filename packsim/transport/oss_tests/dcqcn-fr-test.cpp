/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include <folly/lang/Hint.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/nic_config_types.h"
#include "packsim/kernel/data-rate.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/duration.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/transport/congestion-control.h"
#include "packsim/transport/oss_tests/dcqcn-test-fixture.h"

namespace packsim {

using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

class DcqcnFrAiTest : public DcqcnTestBase {
 public:
  void SetUp() override {
    makeController(
        /*minRateMbps=*/0.5,
        /*src=*/FlexDeviceId({1, 20}),
        /*dst=*/FlexDeviceId({1, 10}));
  }
};

// Test for CNP->FR->AI->AI
TEST_P(DcqcnFrAiTest, TestCnpFrAi) {
  const DataRate lineRate("200Gbps");
  EXPECT_EQ(cc_->currentRate(), lineRate);
  EXPECT_EQ(cc_->targetRate(), lineRate);
  auto alpha = cfg_.rpInitialAlpha().value() / 1024;
  EXPECT_EQ(cc_->alpha(), alpha);
  auto oldCurrRate = cc_->currentRate();
  auto oldAlpha = cc_->alpha();
  cc_->onCongestionSignal();
  EXPECT_EQ(cc_->alpha(), oldAlpha);
  auto scaledAlpha = alpha / 2.0;
  auto updatedCurrRate = DataRate((1 - scaledAlpha) * oldCurrRate.getBps());
  EXPECT_EQ(cc_->currentRate(), updatedCurrRate);
  EXPECT_EQ(cc_->targetRate(), oldCurrRate);
  EXPECT_EQ(cc_->rpStage(), RpStageType::FAST_RECOVERY); // in FR
  EXPECT_EQ(cc_->numRateIncreaseEvents(), 0); // reset stage counts for time
  simCtx_.schedule(
      Time::fromUs(cfg_.rpTimerReset().value() + 1),
      &DcqcnFrAiTest::checkExpectedTimeStage,
      this,
      (1));
  auto updCurrRate =
      DataRate(updatedCurrRate.getBps() / 2 + cc_->targetRate().getBps() / 2);
  auto updTarRate = oldCurrRate;
  simCtx_.schedule(
      Time::fromUs(cfg_.rpTimerReset().value() + 1),
      &DcqcnFrAiTest::checkExpectedRates,
      this,
      updCurrRate,
      updTarRate); // FR phase
  simCtx_.schedule(
      Time::fromUs(2 * cfg_.rpTimerReset().value() + 1),
      &DcqcnFrAiTest::checkExpectedTimeStage,
      this,
      (2));
  // AI phase: the target is already the line rate, which caps it.
  updTarRate = lineRate;
  updCurrRate = DataRate(updCurrRate.getBps() / 2 + updTarRate.getBps() / 2);
  simCtx_.schedule(
      Time::fromUs(2 * cfg_.rpTimerReset().value() + 1),
      &DcqcnFrAiTest::checkExpectedRates,
      this,
      updCurrRate,
      updTarRate);
  simCtx_.schedule(
      Time::fromUs(3 * cfg_.rpTimerReset().value() + 1),
      &DcqcnFrAiTest::checkExpectedTimeStage,
      this,
      (3));
  updTarRate = lineRate; // AI phase, still capped
  updCurrRate = DataRate(updCurrRate.getBps() / 2 + updTarRate.getBps() / 2);
  simCtx_.schedule(
      Time::fromUs(3 * cfg_.rpTimerReset().value() + 1),
      &DcqcnFrAiTest::checkExpectedRates,
      this,
      updCurrRate,
      updTarRate);
  scheduler_.run(Time::fromMs(1.0));
}

// A CNP cuts the rate to at least rpMinRate, which must not exceed the line
// rate.
TEST(DcqcnConstructionTest, MinRateAboveTheNicSpeedIsRejected) {
  Scheduler scheduler;
  SimContext simCtx{&scheduler, 0};
  NoopCongestionControlSocket socket;
  packsim::thrift::DcqcnConfig cfg;
  cfg.rpMinRate() = 300'000;

  EXPECT_THAT(
      [&] {
        DcqcnCongestionControl cc(
            socket,
            simCtx,
            cfg,
            FlexDeviceId({1, 20}),
            FlexDeviceId({1, 10}),
            /*nicSpeed=*/DataRate("200Gbps"),
            /*smtu=*/4096,
            /*encapBytes=*/58);
      },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "DcqcnConfig.rpMinRate 300000 Mbps must be at least 0.000001 Mbps "
          "(1 bps) and at most the NIC speed of 200000 Mbps")));
}

// A minimum of 0 would let a run of CNPs cut the rate to 0 bps.
TEST(DcqcnConstructionTest, MinRateOfZeroIsRejected) {
  Scheduler scheduler;
  SimContext simCtx{&scheduler, 0};
  NoopCongestionControlSocket socket;
  packsim::thrift::DcqcnConfig cfg;
  cfg.rpMinRate() = 0;

  EXPECT_THAT(
      [&] {
        DcqcnCongestionControl cc(
            socket,
            simCtx,
            cfg,
            FlexDeviceId({1, 20}),
            FlexDeviceId({1, 10}),
            /*nicSpeed=*/DataRate("200Gbps"),
            /*smtu=*/4096,
            /*encapBytes=*/58);
      },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "DcqcnConfig.rpMinRate 0 Mbps must be at least 0.000001 Mbps")));
}

// The alpha-update period is truncated to whole microseconds, so 0.5 us would
// be a zero-period timer.
TEST(DcqcnConstructionTest, AlphaUpdatePeriodUnderOneMicrosecondIsRejected) {
  packsim::thrift::DcqcnConfig cfg;
  cfg.dcqcnEnable() = true;
  cfg.rpDceTcpRtt() = 0.5;

  EXPECT_THAT(
      [&] { DcqcnCongestionControl::validateConfig(cfg, DataRate("200Gbps")); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("DcqcnConfig.rpDceTcpRtt 0.5 us must be at least 1 us")));
}

// Without dcqcnEnable the alpha-update timer never runs.
TEST(DcqcnConstructionTest, AlphaUpdatePeriodIsNotCheckedWithoutDcqcnEnable) {
  packsim::thrift::DcqcnConfig cfg;
  cfg.dcqcnEnable() = false;
  cfg.rpDceTcpRtt() = 0.5;

  EXPECT_NO_THROW(
      DcqcnCongestionControl::validateConfig(cfg, DataRate("200Gbps")));
}

// The rate-increase timer starts at the first CNP even without dcqcnEnable.
TEST(DcqcnConstructionTest, RateIncreasePeriodUnderOneMicrosecondIsRejected) {
  packsim::thrift::DcqcnConfig cfg;
  cfg.dcqcnEnable() = false;
  cfg.rpTimerReset() = 0.5;

  EXPECT_THAT(
      [&] { DcqcnCongestionControl::validateConfig(cfg, DataRate("200Gbps")); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("DcqcnConfig.rpTimerReset 0.5 us must be at least 1 us")));
}

// The bound is exclusive: `Duration::fromUs` takes only lengths below it.
TEST(DcqcnConstructionTest, RateIncreasePeriodAtTheUpperBoundIsRejected) {
  packsim::thrift::DcqcnConfig cfg;
  cfg.rpTimerReset() = static_cast<double>(Duration::getUsUpperBound());

  EXPECT_THAT(
      [&] { DcqcnCongestionControl::validateConfig(cfg, DataRate("200Gbps")); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "DcqcnConfig.rpTimerReset 18446744073 us must be at least 1 us and "
          "below 18446744073 us")));
}

TEST(DcqcnConstructionTest, AlphaUpdatePeriodAtTheUpperBoundIsRejected) {
  packsim::thrift::DcqcnConfig cfg;
  cfg.dcqcnEnable() = true;
  cfg.rpDceTcpRtt() = static_cast<double>(Duration::getUsUpperBound());

  EXPECT_THAT(
      [&] { DcqcnCongestionControl::validateConfig(cfg, DataRate("200Gbps")); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "DcqcnConfig.rpDceTcpRtt 18446744073 us must be at least 1 us and "
          "below 18446744073 us")));
}

// Drives a controller with clamped targets (rpClampTgtRate) through two CNPs,
// so the target drops below the line rate, then one fast-recovery tick (which
// moves it to active increase, rpThreshold being 1) and one active-increase
// tick, and records the rates after each tick.
class DcqcnActiveIncreaseTest : public ::testing::Test {
 protected:
  static constexpr uint64_t kMbpsToBps = 1'000'000;

  struct Rates {
    DataRate target;
    DataRate current;
  };

  void runCnpCnpFrAi(const double aiRateMbps) {
    cfg_.dcqcnEnable() = true;
    cfg_.rpClampTgtRate() = true;
    cfg_.rpAiRate() = aiRateMbps;
    cc_ = std::make_unique<DcqcnCongestionControl>(
        socket_,
        simCtx_,
        cfg_,
        FlexDeviceId({1, 20}),
        FlexDeviceId({1, 10}),
        lineRate_,
        /*smtu=*/4096,
        /*encapBytes=*/58);
    // The second CNP comes after rpRateReduceMonitorPeriod (4 us), so it cuts
    // again, and restarts the rate-increase timer from its own time.
    const auto timerPeriodUs = static_cast<uint64_t>(*cfg_.rpTimerReset());
    constexpr uint64_t kSecondCnpUs = 10;
    cc_->onCongestionSignal();
    simCtx_.schedule(
        Time::fromUs(kSecondCnpUs), [this] { cc_->onCongestionSignal(); });
    simCtx_.schedule(Time::fromUs(kSecondCnpUs + timerPeriodUs + 1), [this] {
      afterFr_ = Rates{cc_->targetRate(), cc_->currentRate()};
      stageAfterFr_ = cc_->rpStage();
    });
    simCtx_.schedule(
        Time::fromUs(kSecondCnpUs + 2 * timerPeriodUs + 1),
        [this] { afterAi_ = Rates{cc_->targetRate(), cc_->currentRate()}; });
    scheduler_.run(Time::fromUs(kSecondCnpUs + 2 * timerPeriodUs + 2));
  }

  const DataRate lineRate_{"200Gbps"};
  Scheduler scheduler_;
  SimContext simCtx_{&scheduler_, 0};
  NoopCongestionControlSocket socket_;
  packsim::thrift::DcqcnConfig cfg_{PreNvidiaDcqcnDefaults::buildConfig()};
  std::unique_ptr<DcqcnCongestionControl> cc_;
  Rates afterFr_;
  Rates afterAi_;
  RpStageType stageAfterFr_{RpStageType::FAST_RECOVERY};
};

TEST_F(DcqcnActiveIncreaseTest, ActiveIncreaseRaisesTheTargetByTheAiRate) {
  constexpr double kAiRateMbps = 1000;

  runCnpCnpFrAi(kAiRateMbps);

  ASSERT_EQ(stageAfterFr_, RpStageType::AI) << "precondition: FR moved to AI";
  ASSERT_LT(
      afterFr_.target.getBps() +
          static_cast<uint64_t>(kAiRateMbps) * kMbpsToBps,
      lineRate_.getBps())
      << "precondition: the increase stays below the line rate";
  const DataRate expectedTarget(
      afterFr_.target.getBps() +
      static_cast<uint64_t>(kAiRateMbps) * kMbpsToBps);
  EXPECT_EQ(afterAi_.target, expectedTarget);
  EXPECT_EQ(
      afterAi_.current,
      DataRate(afterFr_.current.getBps() / 2 + expectedTarget.getBps() / 2));
}

TEST_F(DcqcnActiveIncreaseTest, ActiveIncreaseStopsTheTargetAtTheLineRate) {
  constexpr double kAiRateMbps = 150'000;

  runCnpCnpFrAi(kAiRateMbps);

  ASSERT_EQ(stageAfterFr_, RpStageType::AI) << "precondition: FR moved to AI";
  ASSERT_GT(
      afterFr_.target.getBps() +
          static_cast<uint64_t>(kAiRateMbps) * kMbpsToBps,
      lineRate_.getBps())
      << "precondition: the increase would pass the line rate";
  EXPECT_EQ(afterAi_.target, lineRate_);
  EXPECT_EQ(
      afterAi_.current,
      DataRate(afterFr_.current.getBps() / 2 + lineRate_.getBps() / 2));
}

INSTANTIATE_TEST_SUITE_P(
    DcqcnFrAiTestSweep,
    DcqcnFrAiTest,
    ::testing::Values(80));

// One step of a byte-counter scenario and the state the reaction point holds
// after it. The expected values come from an independent Python model of the
// DOCA "DCQCN CC Algorithm" page, run with the same events and parameters.
struct RpStep {
  enum class Event : uint8_t { CNP, BYTES_SENT, NONE };
  uint64_t atUs;
  Event event;
  uint32_t payloadBytes;
  double currRateBps;
  double targetRateBps;
  uint32_t timerEvents;
  uint32_t byteEvents;
};

// The byte counter on a 200 Gbps NIC: an event per 1024 payload bytes
// (rpByteReset 16), AI 5 Mbps, threshold 1, alpha fixed at 1023/1024 (no
// dcqcnEnable), and the rate-increase timer every 300 us from the last cut.
// Every scenario starts with a cut, a byte-counter event and a second cut,
// which sets the target to the current rate, so increases are not capped.
class DcqcnByteCounterTest : public ::testing::Test {
 protected:
  // C++ rates are whole bps and each half of an average is truncated; every
  // average halves the error, so it stays below 3 bps.
  static constexpr double kRateToleranceBps = 3.0;
  static constexpr RpStep::Event kCnp = RpStep::Event::CNP;
  static constexpr RpStep::Event kBytes = RpStep::Event::BYTES_SENT;
  static constexpr RpStep::Event kNone = RpStep::Event::NONE;

  void makeController(const bool byteCntEnable) {
    cfg_.byteCntEnable() = byteCntEnable;
    cfg_.rpByteReset() = 16;
    cfg_.rpAiRate() = 5;
    cc_ = std::make_unique<DcqcnCongestionControl>(
        socket_,
        simCtx_,
        cfg_,
        FlexDeviceId({1, 20}),
        FlexDeviceId({1, 10}),
        DataRate("200Gbps"),
        /*smtu=*/4096,
        /*encapBytes=*/58);
  }

  // Run the warm-up and then `steps`, checking the state after every step.
  void runSteps(const std::vector<RpStep>& steps) {
    std::vector<RpStep> allSteps{
        {10, kCnp, 0, 100097656250.0, 200000000000.0, 0, 0},
        {20, kBytes, 1024, 150048828125.0, 200000000000.0, 0, 1},
        {30, kCnp, 0, 75097680091.858, 150048828125.0, 0, 0}};
    allSteps.insert(allSteps.end(), steps.begin(), steps.end());
    for (const RpStep& step : allSteps) {
      simCtx_.schedule(
          Time::fromUs(step.atUs), [this, step] { applyAndCheck(step); });
    }
    scheduler_.run(Time::fromUs(allSteps.back().atUs + 1));
  }

  void applyAndCheck(const RpStep& step) {
    SCOPED_TRACE(::testing::Message() << "at " << step.atUs << " us");
    if (step.event == RpStep::Event::CNP) {
      cc_->onCongestionSignal();
    } else if (step.event == RpStep::Event::BYTES_SENT) {
      // As the socket does: ask for the quota, then send within it.
      ASSERT_EQ(cc_->adjustQuota(step.payloadBytes), step.payloadBytes);
      cc_->onBytesSent(step.payloadBytes);
    }
    EXPECT_NEAR(
        cc_->currentRate().getBps(), step.currRateBps, kRateToleranceBps);
    EXPECT_EQ(cc_->rateLimit(), cc_->currentRate());
    EXPECT_NEAR(
        cc_->targetRate().getBps(), step.targetRateBps, kRateToleranceBps);
    EXPECT_EQ(cc_->numRateIncreaseEvents(), step.timerEvents);
    EXPECT_EQ(cc_->numByteRateIncreaseEvents(), step.byteEvents);
  }

  Scheduler scheduler_;
  SimContext simCtx_{&scheduler_, 0};
  // Declared before cc_ so it outlives the controller holding a reference.
  NoopCongestionControlSocket socket_;
  packsim::thrift::DcqcnConfig cfg_{PreNvidiaDcqcnDefaults::buildConfig()};
  std::unique_ptr<DcqcnCongestionControl> cc_;
};

TEST_F(DcqcnByteCounterTest, BytesMoveFastRecoveryToActiveIncrease) {
  makeController(/*byteCntEnable=*/true);

  runSteps({
      // FR: the average with the unchanged target.
      {40, kBytes, 1024, 112573254108.429, 150048828125.0, 0, 1},
      // AI: the byte count reached the threshold, so the target rises 5 Mbps.
      {50, kBytes, 1024, 131313541116.714, 150053828125.0, 0, 2},
  });

  EXPECT_EQ(cc_->rpStage(), RpStageType::AI);
}

TEST_F(DcqcnByteCounterTest, BothCountersAtThresholdStartHyperIncrease) {
  makeController(/*byteCntEnable=*/true);

  runSteps({
      {40, kBytes, 1024, 112573254108.429, 150048828125.0, 0, 1},
      // The timer tick at 330 us is AI: only the byte count was at threshold.
      {331, kNone, 0, 131313541116.714, 150053828125.0, 1, 1},
      // HAI: both counts were at threshold, so the target rises 50 Mbps.
      {340, kBytes, 1024, 140708684620.857, 150103828125.0, 1, 2},
  });

  EXPECT_EQ(cc_->rpStage(), RpStageType::HYPER_INCREASE);
}

TEST_F(DcqcnByteCounterTest, CutClearsTheCountsAndTheBytesCounted) {
  makeController(/*byteCntEnable=*/true);

  runSteps({
      {40, kBytes, 1024, 112573254108.429, 150048828125.0, 0, 1},
      {50, kBytes, 1000, 112573254108.429, 150048828125.0, 0, 1},
      // The byte count was 1, so the target becomes the current rate.
      {60, kCnp, 0, 56341594463.447, 112573254108.429, 0, 0},
      // The 1000 bytes before the cut no longer count: 24 more are no event.
      {70, kBytes, 24, 56341594463.447, 112573254108.429, 0, 0},
      {80, kBytes, 1000, 84457424285.938, 112573254108.429, 0, 1},
  });
}

TEST_F(DcqcnByteCounterTest, OnlyPayloadBytesCount) {
  makeController(/*byteCntEnable=*/true);

  // Three 300-byte packets take 1074 bytes with their 58-byte headers but
  // carry 900 payload bytes, so they are no event; 124 more payload bytes are.
  runSteps({
      {40, kBytes, 300, 75097680091.858, 150048828125.0, 0, 0},
      {41, kBytes, 300, 75097680091.858, 150048828125.0, 0, 0},
      {42, kBytes, 300, 75097680091.858, 150048828125.0, 0, 0},
      {43, kBytes, 124, 112573254108.429, 150048828125.0, 0, 1},
  });
}

TEST_F(DcqcnByteCounterTest, OneSendOfTwoResetsRaisesTwiceUpToTheLineRate) {
  makeController(/*byteCntEnable=*/true);

  // A cut with both counts at 0 keeps the target at the line rate and the
  // tick at 300 us is FR, so the send is a capped AI, then a capped HAI.
  cc_->onCongestionSignal();
  simCtx_.schedule(Time::fromUs(301), [this] {
    ASSERT_EQ(cc_->adjustQuota(2048), 2048);
    cc_->onBytesSent(/*dataBytes=*/2048);
  });
  scheduler_.run(Time::fromUs(302));

  EXPECT_EQ(cc_->numByteRateIncreaseEvents(), 2);
  EXPECT_EQ(cc_->rpStage(), RpStageType::HYPER_INCREASE);
  EXPECT_EQ(cc_->targetRate(), DataRate("200Gbps"));
  EXPECT_NEAR(cc_->currentRate().getBps(), 187512207031.25, kRateToleranceBps);
}

TEST_F(DcqcnByteCounterTest, WithoutByteCntEnableBytesRaiseNothing) {
  makeController(/*byteCntEnable=*/false);
  cc_->onCongestionSignal();
  const DataRate cutRate = cc_->currentRate();
  scheduler_.run(Time::fromUs(20));
  ASSERT_EQ(cc_->adjustQuota(4096), 4096);

  cc_->onBytesSent(/*dataBytes=*/4096);

  EXPECT_EQ(cc_->currentRate(), cutRate);
  EXPECT_EQ(cc_->numByteRateIncreaseEvents(), 0);
}

TEST(DcqcnConstructionTest, ByteResetBelowOneUnitIsRejected) {
  packsim::thrift::DcqcnConfig cfg;
  cfg.byteCntEnable() = true;
  cfg.rpByteReset() = 0;

  EXPECT_THAT(
      [&cfg] {
        DcqcnCongestionControl::validateConfig(cfg, DataRate("200Gbps"));
      },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("DcqcnConfig.rpByteReset 0 must be at least 1")));
}

TEST(DcqcnConstructionTest, NegativeHaiRateIsRejected) {
  packsim::thrift::DcqcnConfig cfg;
  cfg.byteCntEnable() = true;
  cfg.rpHaiRate() = -1;

  EXPECT_THAT(
      [&cfg] {
        DcqcnCongestionControl::validateConfig(cfg, DataRate("200Gbps"));
      },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("DcqcnConfig.rpHaiRate -1 Mbps must be at least 0")));
}

} // namespace packsim
