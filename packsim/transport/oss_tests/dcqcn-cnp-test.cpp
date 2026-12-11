/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cmath>
#include <cstdint>

#include <folly/logging/xlog.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/nic_config_types.h"
#include "packsim/kernel/data-rate.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/time.h"
#include "packsim/transport/oss_tests/dcqcn-test-fixture.h"

namespace packsim {

class DcqcnCnpTest : public DcqcnTestBase {
 public:
  void SetUp() override {
    makeController(
        /*minRateMbps=*/1.0,
        /*src=*/FlexDeviceId({1, 10}),
        /*dst=*/FlexDeviceId({1, 20}));
  }

  // Deliver one CNP and assert the reaction point cut the rate, clamped the
  // target to the pre-CNP rate, and re-entered fast recovery.
  void sendCnpAndCheck() {
    const auto oldCurrRate = cc_->currentRate();
    const auto oldAlpha = cc_->alpha();
    XLOGF(
        DBG,
        "At time={}, CNP send from test, old curr rate={}, alpha={}, g={}",
        simCtx_.nowNs(),
        oldCurrRate.getBps(),
        oldAlpha,
        (dceG_ / 1024.0));
    cc_->onCongestionSignal();
    EXPECT_EQ(cc_->alpha(), oldAlpha);
    const auto scaledAlpha = oldAlpha / 2.0;
    const auto updCurrRateFr =
        DataRate((1 - scaledAlpha) * oldCurrRate.getBps());
    EXPECT_EQ(cc_->currentRate(), updCurrRateFr);
    EXPECT_EQ(cc_->targetRate(), oldCurrRate);
    EXPECT_EQ(cc_->rpStage(), RpStageType::FAST_RECOVERY); // in FR
    EXPECT_EQ(cc_->numRateIncreaseEvents(), 0); // reset stage counts for time
  }
};

TEST_P(DcqcnCnpTest, TestDefaults) {
  EXPECT_EQ(cfg_.dcqcnEnable().value(), true);
  EXPECT_EQ(cfg_.rpDceTcpRtt().value(), 1);
  EXPECT_EQ(cfg_.rpDceTcpG().value(), 1019);
  EXPECT_EQ(cfg_.rpInitialAlpha().value(), 1023);
}

TEST_P(DcqcnCnpTest, TestFrToCnp) {
  EXPECT_EQ(cc_->currentRate(), DataRate("200Gbps"));
  EXPECT_EQ(cc_->targetRate(), DataRate("200Gbps"));
  XLOGF(DBG, "At time={}, check alpha", simCtx_.nowNs(), cc_->alpha());
  auto alphaFrac =
      cfg_.rpInitialAlpha().value() / std::pow(2, (cfg_.rpGd().value() - 1));
  EXPECT_EQ(cc_->alpha(), alphaFrac);
  EXPECT_EQ(cc_->rpStage(), RpStageType::FAST_RECOVERY); // in FR
  checkExpectedTimeStage(0);
  simCtx_.schedule(
      Time::fromUs(cfg_.rpTimerReset().value() + 1),
      &DcqcnCnpTest::checkExpectedTimeStage,
      this,
      (1));

  auto updTarRate = cc_->currentRate().getBps();
  auto updCurrRate = DataRate(
      cc_->currentRate().getBps() / 2 + cc_->targetRate().getBps() / 2);
  simCtx_.schedule(
      Time::fromUs(cfg_.rpTimerReset().value() + 1),
      &DcqcnCnpTest::checkExpectedRates,
      this,
      updCurrRate,
      DataRate(updTarRate)); // FR phase

  // FR->FR due to CNP
  simCtx_.schedule(
      Time::fromUs(cfg_.rpTimerReset().value() + 5),
      &DcqcnCnpTest::sendCnpAndCheck,
      this);
  scheduler_.run(Time::fromMs(1.0));
}

// A default DcqcnConfig carries NVIDIA's DCQCN defaults (DOCA 3.6, DCQCN CC
// Parameters) in DcqcnConfig's units where NVIDIA publishes one; whole packets
// follow the DCQCN paper, and the timers keep running while a QP is limited.
TEST(DcqcnConfigDefaultsTest, FollowNvidiaDefaults) {
  const packsim::thrift::DcqcnConfig cfg;
  EXPECT_EQ(*cfg.npMinTimeBetweenCnpsUs(), 4);
  EXPECT_FALSE(*cfg.npCnpPacingPerQp());
  EXPECT_EQ(*cfg.rpDceTcpG(), 1019);
  EXPECT_EQ(*cfg.rpDceTcpRtt(), 1);
  EXPECT_EQ(*cfg.rpInitialAlpha(), 1023);
  EXPECT_EQ(*cfg.rpMinDecFac(), 50);
  EXPECT_EQ(*cfg.rpMinRate(), 1);
  EXPECT_EQ(*cfg.rpGd(), 11);
  EXPECT_EQ(*cfg.rpRateReduceMonitorPeriod(), 4);
  EXPECT_FALSE(*cfg.rpClampTgtRate());
  EXPECT_EQ(*cfg.rpTimerReset(), 300);
  EXPECT_EQ(*cfg.rpByteReset(), 32767);
  EXPECT_EQ(*cfg.rpThreshold(), 1);
  EXPECT_EQ(*cfg.rpAiRate(), 5);
  EXPECT_EQ(*cfg.rpHaiRate(), 50);
  EXPECT_TRUE(*cfg.byteCntEnable());
  EXPECT_TRUE(*cfg.rpWholePackets());
  EXPECT_TRUE(*cfg.rpAlphaFromFirstCnp());
  EXPECT_TRUE(*cfg.rpCutAtPeriodEnd());
  EXPECT_TRUE(*cfg.rpTimersRunWhileLimited());
}

INSTANTIATE_TEST_SUITE_P(
    DcqcnCnpTestSweep,
    DcqcnCnpTest,
    ::testing::Values(80));

} // namespace packsim
