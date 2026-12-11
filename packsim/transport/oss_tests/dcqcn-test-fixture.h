/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include <gtest/gtest.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/config_types.h"
#include "packsim/if/gen-cpp2/nic_config_types.h"
#include "packsim/kernel/data-rate.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/duration.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/transport/congestion-control.h"

namespace packsim {

// Inert socket: the DCQCN reaction-point suites drive the rate machine
// directly and never exercise the CNP-emission or send-wakeup paths.
class NoopCongestionControlSocket final : public CongestionControlSocket {
 public:
  void emitCongestionNotification() override {}
  void emitPortPacedCongestionNotification(uint16_t, Duration) override {}
  void wakeupForSend() override {}
};

/**
 * The DcqcnConfig defaults from before they followed NVIDIA's DCQCN defaults
 * (DOCA 3.6): the CNP answering and rate machine that the suites built on it
 * were written against, each suite then setting only what it tests.
 */
class PreNvidiaDcqcnDefaults {
 public:
  static packsim::thrift::DcqcnConfig buildConfig() {
    packsim::thrift::DcqcnConfig cfg;
    cfg.npMinTimeBetweenCnpsUs() = 0;
    cfg.rpMinRate() = 1.5;
    cfg.rpAiRate() = 1;
    cfg.byteCntEnable() = false;
    cfg.rpWholePackets() = false;
    cfg.rpAlphaFromFirstCnp() = false;
    cfg.rpCutAtPeriodEnd() = false;
    cfg.rpTimersRunWhileLimited() = false;
    return cfg;
  }
};

/**
 * Shared scaffolding for the DCQCN reaction-point suites (dcqcn-cnp-test,
 * dcqcn-fr-test): a simulation context, an inert socket, and the controller
 * under test. Subclasses call makeController() from SetUp() with the endpoints
 * and minimum rate their scenario needs.
 */
class DcqcnTestBase : public ::testing::TestWithParam<double> {
 public:
  void checkExpectedTimeStage(uint32_t timeStage) {
    EXPECT_EQ(timeStage, cc_->numRateIncreaseEvents());
  }

  void checkExpectedRates(
      const DataRate& expCurrRate,
      const DataRate& expTarRate) {
    EXPECT_EQ(expCurrRate, cc_->currentRate());
    EXPECT_EQ(expCurrRate, cc_->rateLimit());
    EXPECT_EQ(expTarRate, cc_->targetRate());
  }

 protected:
  // Minimal DCQCN config; every other field keeps its pre-NVIDIA default.
  static packsim::thrift::DcqcnConfig buildConfig(const double minRateMbps) {
    auto cfg = PreNvidiaDcqcnDefaults::buildConfig();
    cfg.dcqcnEnable() = true;
    cfg.rpRateReduceMonitorPeriod() = 2000;
    cfg.rpMinRate() = minRateMbps;
    return cfg;
  }

  void makeController(
      const double minRateMbps,
      const FlexDeviceId& src,
      const FlexDeviceId& dst) {
    cfg_ = buildConfig(minRateMbps);
    cc_ = std::make_unique<DcqcnCongestionControl>(
        socket_,
        simCtx_,
        cfg_,
        src,
        dst,
        /*nicSpeed=*/DataRate("200Gbps"),
        /*smtu=*/kSmtuBytes,
        /*encapBytes=*/kEncapBytes);
    dceG_ = cfg_.rpDceTcpG().value();
    rpInitialAlpha_ = cfg_.rpInitialAlpha().value();
    rpGd_ = cfg_.rpGd().value();
  }

  static constexpr uint32_t kSmtuBytes = 4096;
  static constexpr uint32_t kEncapBytes = 58;

  Scheduler scheduler_;
  SimContext simCtx_{&scheduler_, 0};
  // Declared before cc_ so it outlives the controller holding a reference.
  NoopCongestionControlSocket socket_;
  packsim::thrift::DcqcnConfig cfg_;
  std::unique_ptr<DcqcnCongestionControl> cc_;
  double dceG_{};
  double rpGd_{};
  uint32_t rpInitialAlpha_{};
};

} // namespace packsim
