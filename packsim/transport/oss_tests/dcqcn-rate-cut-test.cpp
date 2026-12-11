/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <initializer_list>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include <fmt/core.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/nic_config_types.h"
#include "packsim/kernel/data-rate.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/transport/congestion-control.h"
#include "packsim/transport/oss_tests/dcqcn-test-fixture.h"

namespace packsim {

using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

// One CNP to a controller at the 200 Gbps line rate: the rate it cuts to.
// The expected rates are `line * max(1 - alpha / Gd, 1 - rpMinDecFac / 100)`
// with alpha = rpInitialAlpha / 1024, worked out by hand.
class DcqcnRateCutTest : public ::testing::Test {
 protected:
  DataRate rateAfterOneCnp(const packsim::thrift::DcqcnConfig& cfg) {
    cc_ = std::make_unique<DcqcnCongestionControl>(
        socket_,
        simCtx_,
        cfg,
        FlexDeviceId({1, 10}),
        FlexDeviceId({1, 20}),
        DataRate("200Gbps"),
        /*smtu=*/4096,
        /*encapBytes=*/58);
    cc_->onCongestionSignal();
    return cc_->currentRate();
  }

  static packsim::thrift::DcqcnConfig buildConfig(
      const int32_t rpGd,
      const double rpInitialAlpha) {
    auto cfg = PreNvidiaDcqcnDefaults::buildConfig();
    cfg.rpGd() = rpGd;
    cfg.rpInitialAlpha() = rpInitialAlpha;
    return cfg;
  }

  Scheduler scheduler_;
  SimContext simCtx_{&scheduler_, 0};
  NoopCongestionControlSocket socket_;
  std::unique_ptr<DcqcnCongestionControl> cc_;
};

TEST_F(DcqcnRateCutTest, Gd2CutsByHalfOfAlpha) {
  // alpha 1023/1024: 200 Gbps * (1 - 1023/2048).
  EXPECT_EQ(
      rateAfterOneCnp(buildConfig(/*rpGd=*/11, /*rpInitialAlpha=*/1023)),
      DataRate(100'097'656'250));
}

TEST_F(DcqcnRateCutTest, Gd1CutsByAlpha) {
  // alpha 256/1024 whatever rpGd is: 200 Gbps * (1 - 0.25).
  EXPECT_EQ(
      rateAfterOneCnp(buildConfig(/*rpGd=*/10, /*rpInitialAlpha=*/256)),
      DataRate(150'000'000'000));
}

TEST_F(DcqcnRateCutTest, MinDecFacKeepsHalfTheRateWhenAlphaIsNearOne) {
  // Gd 1 and alpha 1023/1024 would keep 1/1024 of the rate; rpMinDecFac 50
  // keeps half.
  EXPECT_EQ(
      rateAfterOneCnp(buildConfig(/*rpGd=*/10, /*rpInitialAlpha=*/1023)),
      DataRate(100'000'000'000));
}

TEST_F(DcqcnRateCutTest, MinDecFac10TakesAtMostTenPercentOff) {
  auto cfg = buildConfig(/*rpGd=*/10, /*rpInitialAlpha=*/1023);
  cfg.rpMinDecFac() = 10;
  EXPECT_EQ(rateAfterOneCnp(cfg), DataRate(180'000'000'000));
}

TEST_F(DcqcnRateCutTest, MinDecFac0LeavesTheRateUnchanged) {
  auto cfg = buildConfig(/*rpGd=*/10, /*rpInitialAlpha=*/1023);
  cfg.rpMinDecFac() = 0;
  EXPECT_EQ(rateAfterOneCnp(cfg), DataRate("200Gbps"));
}

TEST_F(DcqcnRateCutTest, MinDecFac100SetsNoLimit) {
  // 200 Gbps * (1 - 1023/1024).
  auto cfg = buildConfig(/*rpGd=*/10, /*rpInitialAlpha=*/1023);
  cfg.rpMinDecFac() = 100;
  EXPECT_EQ(rateAfterOneCnp(cfg), DataRate(195'312'500));
}

TEST(DcqcnValidateRateCutConfigTest, RejectsRpGdOtherThan10Or11) {
  for (const int32_t rpGd : {9, 12}) {
    packsim::thrift::DcqcnConfig cfg;
    cfg.rpGd() = rpGd;
    EXPECT_THAT(
        [&cfg] {
          DcqcnCongestionControl::validateConfig(cfg, DataRate("200Gbps"));
        },
        ThrowsMessage<std::invalid_argument>(HasSubstr(
            fmt::format("DcqcnConfig.rpGd {} must be 10 or 11", rpGd))));
  }
}

TEST(DcqcnValidateRateCutConfigTest, RejectsRpInitialAlphaOutside0To1024) {
  for (const double rpInitialAlpha : {-1.0, 1025.0}) {
    packsim::thrift::DcqcnConfig cfg;
    cfg.rpInitialAlpha() = rpInitialAlpha;
    EXPECT_THAT(
        [&cfg] {
          DcqcnCongestionControl::validateConfig(cfg, DataRate("200Gbps"));
        },
        ThrowsMessage<std::invalid_argument>(HasSubstr(
            fmt::format(
                "DcqcnConfig.rpInitialAlpha {} must be 0 to 1024",
                rpInitialAlpha))));
  }
}

TEST(DcqcnValidateRateCutConfigTest, RejectsRpMinDecFacOutside0To100) {
  for (const int32_t minDecFac : {-1, 101}) {
    packsim::thrift::DcqcnConfig cfg;
    cfg.rpMinDecFac() = minDecFac;
    EXPECT_THAT(
        [&cfg] {
          DcqcnCongestionControl::validateConfig(cfg, DataRate("200Gbps"));
        },
        ThrowsMessage<std::invalid_argument>(HasSubstr(
            fmt::format(
                "DcqcnConfig.rpMinDecFac {} must be 0 to 100", minDecFac))));
  }
}

} // namespace packsim
