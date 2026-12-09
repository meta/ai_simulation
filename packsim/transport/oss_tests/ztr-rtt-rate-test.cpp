/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/ztr-rtt-rate.h"

#include <string>

#include <gtest/gtest.h>

#include "packsim/kernel/duration.h"
#include "packsim/transport/oss_tests/ztr-rtt-rate-test-params.h"

namespace packsim {

namespace {

using Defaults = ZtrRttRateTestParams;

} // namespace

class ZtrRttRateTest : public ::testing::Test {
 protected:
  ZtrRttRate rate_{Defaults::defaults()};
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

} // namespace packsim
