/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/nic_config_types.h"
#include "packsim/kernel/data-rate.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/transport/congestion-control.h"
#include "packsim/transport/oss_tests/dcqcn-test-fixture.h"

namespace packsim {

using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

class DcqcnIdleTimersTest : public ::testing::Test {
 protected:
  static packsim::thrift::DcqcnConfig buildConfig(
      const bool timersRunWhileLimited,
      const uint32_t rateReduceMonitorPeriodUs,
      const bool dcqcnEnable) {
    auto cfg = PreNvidiaDcqcnDefaults::buildConfig();
    cfg.dcqcnEnable() = dcqcnEnable;
    cfg.rpTimersRunWhileLimited() = timersRunWhileLimited;
    cfg.rpRateReduceMonitorPeriod() = rateReduceMonitorPeriodUs;
    return cfg;
  }

  void makeController(
      const bool timersRunWhileLimited,
      const uint32_t rateReduceMonitorPeriodUs = 4,
      const bool dcqcnEnable = true) {
    cc_ = std::make_unique<DcqcnCongestionControl>(
        socket_,
        simCtx_,
        buildConfig(
            timersRunWhileLimited, rateReduceMonitorPeriodUs, dcqcnEnable),
        /*src=*/FlexDeviceId({1, 10}),
        /*dst=*/FlexDeviceId({1, 20}),
        lineRate_,
        /*smtu=*/kSmtuBytes,
        /*encapBytes=*/kEncapBytes);
  }

  void SetUp() override {
    constexpr int64_t kOneMicrosecondFs = 1'000'000'000;
    scheduler_.setLookaheadTimeFs(kOneMicrosecondFs);
  }

  void sendNextMessage() {
    const size_t quota = cc_->adjustQuota(kSmtuBytes);
    ASSERT_GT(quota, 0u);
    cc_->onBytesSent(static_cast<uint32_t>(quota));
  }

  // Message 1 ends with one CNP, which cuts at once; then the QP is idle.
  void cutThenGoIdle() {
    cc_->onCongestionSignal();
    cc_->cancelTimers();
  }

  // A CNP cut from `rate` with `alpha`, as `DataRate` holds whole bps.
  static DataRate cutRate(const DataRate& rate, const double alpha) {
    return DataRate(
        static_cast<uint64_t>(
            static_cast<double>(rate.getBps()) * (1 - alpha / 2.0)));
  }

  // `rate` after `numTicks` rate-increase ticks toward `target`: fast recovery
  // halves the gap at the first tick, then each tick also raises the target by
  // rpAiRate up to the line rate (DCQCN paper; rpThreshold 1). Whole bps: the
  // reference model's real-valued rates differ by at most 1 bps.
  DataRate rateAfterTicks(DataRate rate, DataRate target, uint32_t numTicks)
      const {
    for (uint32_t tick = 0; tick < numTicks; ++tick) {
      if (tick > 0) {
        target = std::min(DataRate(target.getBps() + kAiRateBps), lineRate_);
      }
      rate = DataRate(rate.getBps() / 2 + target.getBps() / 2);
    }
    return rate;
  }

  DataRate expectedRateAfterTicks(const uint32_t numTicks) const {
    return rateAfterTicks(
        cutRate(lineRate_, kInitialAlpha), lineRate_, numTicks);
  }

  static constexpr uint32_t kSmtuBytes = 4096;
  static constexpr uint32_t kEncapBytes = 58;
  // Thrift defaults: rpDceTcpG 1019 / 1024; rpInitialAlpha 1023 / 2^(rpGd - 1)
  // with rpGd 11; rpTimerReset 300 us; rpAiRate 1 Mbps.
  static constexpr double kG = 1019.0 / 1024.0;
  static constexpr double kInitialAlpha = 1023.0 / 1024.0;
  static constexpr uint64_t kRateIncreasePeriodUs = 300;
  static constexpr uint64_t kAiRateBps = 1'000'000;

  DataRate lineRate_{"400Gbps"};
  Scheduler scheduler_;
  SimContext simCtx_{&scheduler_, 0};
  // Declared before cc_ so it outlives the controller holding a reference.
  NoopCongestionControlSocket socket_;
  std::unique_ptr<DcqcnCongestionControl> cc_;
};

TEST_F(DcqcnIdleTimersTest, IdleLimitedQpRecoversBeforeItsNextMessage) {
  makeController(/*timersRunWhileLimited=*/true);
  cutThenGoIdle();
  // Message 2 at 1 ms: 3 rate ticks; alpha raised once, then 999 decays.
  scheduler_.runUntil(Time::fromNs(1'000'500));
  sendNextMessage();

  EXPECT_EQ(cc_->numRateIncreaseEvents(), 3u);
  EXPECT_EQ(cc_->currentRate(), expectedRateAfterTicks(3));
  const double expectedAlpha =
      std::pow(kG, 999) * ((1 - kG) + kG * kInitialAlpha);
  EXPECT_NEAR(cc_->alpha(), expectedAlpha, 1e-12);
}

TEST_F(DcqcnIdleTimersTest, FalseFreezesAnIdleLimitedQp) {
  makeController(/*timersRunWhileLimited=*/false);
  cutThenGoIdle();

  scheduler_.runUntil(Time::fromNs(1'000'500));

  EXPECT_EQ(cc_->numRateIncreaseEvents(), 0u);
  EXPECT_EQ(cc_->currentRate(), expectedRateAfterTicks(0));
  EXPECT_DOUBLE_EQ(cc_->alpha(), kInitialAlpha);
}

TEST_F(DcqcnIdleTimersTest, TimersStopOnceBackAtLineRate) {
  makeController(/*timersRunWhileLimited=*/true);
  cutThenGoIdle();

  // Returns once the timers stop, 1 bps short of this even line rate.
  scheduler_.run();
  const uint32_t numTicks = cc_->numRateIncreaseEvents();
  EXPECT_EQ(cc_->currentRate(), expectedRateAfterTicks(numTicks));
  EXPECT_EQ(cc_->currentRate().getBps(), lineRate_.getBps() - 1);
  EXPECT_EQ(
      scheduler_.timeNow(), Time::fromUs(kRateIncreasePeriodUs * numTicks));
}

TEST_F(DcqcnIdleTimersTest, TimersAlsoStopAtAnOddLineRate) {
  lineRate_ = DataRate(133'333'333'333);
  makeController(/*timersRunWhileLimited=*/true);
  cutThenGoIdle();
  // Returns: averaging settles 2 bps short of this rate, and the timers stop.
  scheduler_.run();
  EXPECT_EQ(cc_->currentRate().getBps(), lineRate_.getBps() - 2);
}

TEST_F(DcqcnIdleTimersTest, CnpThatDoesNotCutLetsTheTimersStopAgain) {
  // A 20 ms monitor window: the timers stop at 11.4 ms, inside it.
  makeController(/*timersRunWhileLimited=*/true, 20'000);
  cutThenGoIdle();
  scheduler_.runUntil(Time::fromUs(12'000));
  ASSERT_EQ(cc_->numRateIncreaseEvents(), 38u);

  // A CNP inside the window does not cut; the next rate tick stops both again.
  cc_->onCongestionSignal();
  scheduler_.runUntil(Time::fromUs(12'301));
  const double alphaAfterStop = cc_->alpha();
  scheduler_.run();

  EXPECT_EQ(cc_->numRateIncreaseEvents(), 39u);
  EXPECT_EQ(cc_->currentRate().getBps(), lineRate_.getBps() - 1);
  EXPECT_EQ(cc_->alpha(), alphaAfterStop);
}

TEST_F(
    DcqcnIdleTimersTest,
    WithoutDcqcnEnableACnpThatDoesNotCutRestartsNothing) {
  makeController(/*timersRunWhileLimited=*/true, 20'000, /*dcqcnEnable=*/false);
  cutThenGoIdle();
  scheduler_.runUntil(Time::fromUs(12'000));
  ASSERT_EQ(cc_->numRateIncreaseEvents(), 38u);
  cc_->onCongestionSignal();
  scheduler_.run();
  EXPECT_EQ(cc_->numRateIncreaseEvents(), 38u);
  EXPECT_EQ(cc_->currentRate().getBps(), lineRate_.getBps() - 1);
}

TEST_F(DcqcnIdleTimersTest, SendingAgainKeepsTimersRunningAtLineRate) {
  makeController(/*timersRunWhileLimited=*/true);
  cutThenGoIdle();
  scheduler_.runUntil(Time::fromNs(1'000'500));
  sendNextMessage();

  // Back at the line rate by 11.4 ms, but sending: the timers run on.
  scheduler_.runUntil(Time::fromNs(30'000'500));
  EXPECT_EQ(cc_->numRateIncreaseEvents(), 100u);
  EXPECT_LE(lineRate_.getBps() - cc_->currentRate().getBps(), 1u);

  cc_->cancelTimers();
  scheduler_.run();
  EXPECT_EQ(cc_->numRateIncreaseEvents(), 100u);
}

TEST_F(DcqcnIdleTimersTest, CnpAfterTheStopStartsTheTimersAgain) {
  makeController(/*timersRunWhileLimited=*/true);
  cutThenGoIdle();
  scheduler_.run();
  const Time stoppedAt = scheduler_.timeNow();
  const DataRate rateAtStop = cc_->currentRate();
  const double alphaAtStop = cc_->alpha();

  // A late CNP restarts alpha from alphaAtStop, not from rpInitialAlpha.
  cc_->onCongestionSignal();
  scheduler_.runUntil(stoppedAt + Time::fromNs(100'500));
  const double expectedAlpha = std::pow(kG, 99) * ((1 - kG) + kG * alphaAtStop);
  EXPECT_NEAR(cc_->alpha(), expectedAlpha, expectedAlpha * 1e-12);

  // Alpha was about 1e-24: the cut leaves the target 1 bps short, and the
  // second tick, active increase, brings it back and stops the timers again.
  scheduler_.run();
  EXPECT_EQ(cc_->numRateIncreaseEvents(), 2u);
  EXPECT_EQ(
      cc_->currentRate(),
      rateAfterTicks(cutRate(rateAtStop, alphaAtStop), rateAtStop, 2));
}

// With byteCntEnable, every rate-increase tick goes through the byte counter's
// increase; an idle QP's timers still stop once it is back at the line rate.
// Expected values from an independent model of the reaction point with
// NVIDIA's defaults, integer rates and the timers running while limited (the
// diff's test plan gives the model and the run): the window cut at 4 us, then
// 38 increases, the last at 11,404 us, 1 bps short of 400 Gb/s, where both
// timers stop with alpha 5.746354457740256e-25. At 11,404 us an alpha tick and
// the rate tick fall together: the model takes the alpha tick first, the
// controller the rate tick, so the controller stops one alpha decay earlier.
TEST_F(DcqcnIdleTimersTest, TimersStopWithTheByteCounterOn) {
  packsim::thrift::DcqcnConfig cfg;
  cfg.dcqcnEnable() = true;
  cfg.byteCntEnable() = true;
  cfg.rpTimersRunWhileLimited() = true;
  cfg.rpAlphaFromFirstCnp() = true;
  cfg.rpCutAtPeriodEnd() = true;
  cfg.rpAiRate() = 5;
  cfg.rpMinRate() = 1;
  cc_ = std::make_unique<DcqcnCongestionControl>(
      socket_,
      simCtx_,
      cfg,
      /*src=*/FlexDeviceId({1, 10}),
      /*dst=*/FlexDeviceId({1, 20}),
      lineRate_,
      /*smtu=*/kSmtuBytes,
      /*encapBytes=*/kEncapBytes);
  cc_->onCongestionSignal();
  scheduler_.runUntil(Time::fromUs(5));
  cc_->cancelTimers();

  scheduler_.runUntil(Time::fromUs(20'000));
  const double alphaAtStop = cc_->alpha();
  scheduler_.runUntil(Time::fromUs(21'000));

  EXPECT_EQ(cc_->numRateIncreaseEvents(), 38u);
  EXPECT_EQ(cc_->currentRate().getBps(), lineRate_.getBps() - 1);
  const double expectedAlphaAtStop = 5.746354457740256e-25 / kG;
  EXPECT_NEAR(alphaAtStop, expectedAlphaAtStop, expectedAlphaAtStop * 1e-9);
  EXPECT_EQ(cc_->alpha(), alphaAtStop);
}

TEST(DcqcnIdleTimersConfigTest, RejectsNoActiveIncrease) {
  packsim::thrift::DcqcnConfig cfg;
  cfg.rpTimersRunWhileLimited() = true;
  cfg.rpAiRate() = 0;

  EXPECT_THAT(
      [&] { DcqcnCongestionControl::validateConfig(cfg, DataRate("400Gbps")); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "DcqcnConfig.rpAiRate 0 Mbps must be at least 0.000001 Mbps (1 bps) with rpTimersRunWhileLimited")));
}

} // namespace packsim
