/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/ztr-rtt-congestion-control.h"

#include <cstdint>
#include <string>

#include <gtest/gtest.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/roce_v2_config_types.h"
#include "packsim/kernel/data-rate.h"
#include "packsim/transport/oss_tests/ztr-rtt-rate-test-params.h"
#include "packsim/transport/ztr-rtt-rate.h"

namespace packsim {

namespace {

using Defaults = ZtrRttRateTestParams;

constexpr uint32_t kEncapBytes = 102;

} // namespace

TEST(ZtrRttCcConfigTest, TheDefaultsAreThePublicIntegerEncodings) {
  const packsim::thrift::ZtrRttCcConfig cfg;

  EXPECT_EQ(6553u, *cfg.alphaFxp16());
  EXPECT_EQ(63570u, *cfg.maxDecFxp16());
  EXPECT_EQ(69468u, *cfg.maxIncFxp16());
  EXPECT_EQ(9u, *cfg.aiBytesPer100Gbps());
  EXPECT_EQ(300u, *cfg.haiBytesPer100Gbps());
  EXPECT_EQ(7'000'000u, *cfg.haiPeriodNs());
  EXPECT_EQ(15'000u, *cfg.congestionDelayThresholdNs());
  EXPECT_EQ(250'000u, *cfg.maxDelayNs());
  EXPECT_EQ(65536u, *cfg.rateOnFirstCongestionFxp20());
  EXPECT_TRUE(*cfg.txDecEnabled());
  EXPECT_EQ(0u, *cfg.bandwidthGbps());
  EXPECT_EQ(1'000'000u, *cfg.probeTimeoutNs());
}

TEST(ZtrRttCcConfigTest, ThePacerHoldsOneSendTurnAndRefreshesEveryNanosecond) {
  const packsim::thrift::ZtrRttCcConfig cfg;

  // 16 packets of 4096 bytes, each with kEncapBytes of headers.
  EXPECT_EQ(16 * (4096 + kEncapBytes), *cfg.rateLimiterBucketSizeBytes());
  EXPECT_EQ(1u, *cfg.rateLimiterRefreshPeriodNs());
}

TEST(ZtrRttCcConfigTest, TheDefaultsDecodeToThePublicValuesAtTheLineRate) {
  const ZtrRttRate::Params expected = Defaults::defaults();

  const ZtrRttRate::Params params = ZtrRttCongestionControl::decodeParams(
      packsim::thrift::ZtrRttCcConfig{}, DataRate("800Gbps"));

  EXPECT_EQ(expected.alpha, params.alpha);
  EXPECT_EQ(expected.maxDec, params.maxDec);
  EXPECT_EQ(expected.maxInc, params.maxInc);
  EXPECT_EQ(expected.aiBytes, params.aiBytes);
  EXPECT_EQ(expected.haiBytes, params.haiBytes);
  EXPECT_EQ(expected.haiPeriod, params.haiPeriod);
  EXPECT_EQ(expected.congestionDelayThreshold, params.congestionDelayThreshold);
  EXPECT_EQ(expected.maxDelay, params.maxDelay);
  EXPECT_EQ(expected.rateOnFirstCongestion, params.rateOnFirstCongestion);
  EXPECT_EQ(expected.isTxDecEnabled, params.isTxDecEnabled);
  EXPECT_EQ(expected.probeTimeout, params.probeTimeout);
  EXPECT_EQ(expected.bandwidthBytesPerFs, params.bandwidthBytesPerFs);
}

TEST(ZtrRttCcConfigTest, AiAndHaiScaleWithBandwidth) {
  const ZtrRttRate::Params params = ZtrRttCongestionControl::decodeParams(
      packsim::thrift::ZtrRttCcConfig{}, DataRate("400Gbps"));

  // 9 and 300 bytes per 100 Gbps.
  EXPECT_EQ(36.0, params.aiBytes);
  EXPECT_EQ(1200.0, params.haiBytes);
}

TEST(ZtrRttCcConfigTest, BandwidthIsTheLineRateWhenUnset) {
  const packsim::thrift::ZtrRttCcConfig cfg;

  EXPECT_EQ(
      DataRate("800Gbps"),
      ZtrRttCongestionControl::resolveBandwidth(cfg, DataRate("800Gbps")));
}

TEST(ZtrRttCcConfigTest, BandwidthIsTheConfiguredRateWhenSet) {
  packsim::thrift::ZtrRttCcConfig cfg;
  cfg.bandwidthGbps() = 400;

  EXPECT_EQ(
      DataRate("400Gbps"),
      ZtrRttCongestionControl::resolveBandwidth(cfg, DataRate("800Gbps")));
}

} // namespace packsim
