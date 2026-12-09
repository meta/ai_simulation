/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <string>

#include <gtest/gtest.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/roce_v2_config_types.h"

namespace packsim {

namespace {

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

} // namespace packsim
