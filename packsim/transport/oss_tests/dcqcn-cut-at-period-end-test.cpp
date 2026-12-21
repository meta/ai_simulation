/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <stddef.h>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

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

namespace {
constexpr double kLineRateBps = 200e9;
// The controller keeps rates in whole bits per second.
constexpr double kRateToleranceBps = 4.0;

// The reaction point's state at one instant.
struct RpState {
  uint64_t atNs;
  double rateBps;
  double alpha;
};

// When a CNP that arrives as a window ends runs among the events of that
// instant: the window's end, then the cut that end schedules.
enum class TiedCnpOrder : uint8_t {
  BEFORE_WINDOW_END = 0,
  BETWEEN_WINDOW_END_AND_CUT = 1,
  AFTER_CUT = 2,
};

// CNPs at `cnpAtNs`, then one at `tiedCnpAtNs` as a window ends;
// `betweenFromNs` is inside that window, not before the CNP that opened it.
struct CnpPlan {
  std::vector<uint64_t> cnpAtNs;
  uint64_t tiedCnpAtNs;
  uint64_t betweenFromNs;
};

// Windows from [0, 4) us stop at [12, 16) us, which sees no CNP, until the CNP
// at 21.5 us; none of these CNPs ties with an alpha update (whole us).
const CnpPlan kPlan{
    .cnpAtNs = {0, 2'500, 5'500, 9'500, 21'500},
    .tiedCnpAtNs = 25'500,
    .betweenFromNs = 21'500};

// The CNP at 0.5 us cuts at 4.5 us; the window [4.5, 8.5) us sees no CNP, and
// the CNP at 8.5 us arrives as it ends, so it opens [8.5, 12.5) us.
const CnpPlan kEmptyWindowPlan{
    .cnpAtNs = {500},
    .tiedCnpAtNs = 8'500,
    .betweenFromNs = 6'500};

// kPlan's states from an independent event-driven reference model (see the
// diff's test plan), same parameters: cuts at 4, 8, 12 (each after that
// instant's alpha update), 25.5 and 29.5 us; increases at 329.5 and 629.5 us.
const std::vector<RpState> kExpectedGd2{
    {250, 200000000000.0, 0.9990234375},
    {4250, 101067568595.73674, 0.9893243140426327},
    {8250, 51798246582.03657, 0.974977882584156},
    {12250, 26911530140.182907, 0.9609096092640432},
    {16250, 26911530140.182907, 0.9422788557681246},
    {25250, 26911530140.182907, 0.9064813697439426},
    {25750, 14714129788.493711, 0.9064813697439426},
    {29750, 8138991829.7449045, 0.8937175426970193},
    {33750, 8138991829.7449045, 0.8763895535995652},
    {329750, 104069495914.87245, 0.20581095730324886},
    {629750, 152034747957.43622, 0.04739545563607628},
};

// kExpectedGd2's samples just before and just after the cut at 25.5 us, the
// instant of kPlan's tied CNP.
constexpr size_t kBeforeTiedCutSample = 5;
constexpr size_t kAfterTiedCutSample = 6;

} // namespace

// rpCutAtPeriodEnd with dcqcnEnable, a 4 us monitor period, a 1 Mbps minimum
// rate and the pre-NVIDIA defaults (Gd 2) for everything else.
class DcqcnCutAtPeriodEndTest : public ::testing::Test {
 protected:
  void makeController() {
    auto cfg = PreNvidiaDcqcnDefaults::buildConfig();
    cfg.dcqcnEnable() = true;
    cfg.rpCutAtPeriodEnd() = true;
    cfg.rpRateReduceMonitorPeriod() = 4;
    cfg.rpMinRate() = 1.0;
    cc_ = std::make_unique<DcqcnCongestionControl>(
        socket_,
        simCtx_,
        cfg,
        FlexDeviceId({1, 10}),
        FlexDeviceId({1, 20}),
        DataRate("200Gbps"),
        /*smtu=*/4096,
        /*encapBytes=*/58);
  }

  void sendCnpAt(const uint64_t atNs) {
    simCtx_.schedule(Time::fromNs(atNs) - simCtx_.now(), [this] {
      cc_->onCongestionSignal();
    });
  }

  // The tied CNP records the rate it sees, so a test can tell whether it ran
  // after the cut of its instant.
  void receiveTiedCnp() {
    tiedCnpRateBps_ = static_cast<double>(cc_->currentRate().getBps());
    cc_->onCongestionSignal();
  }

  void sendTiedCnpAt(const uint64_t atNs) {
    simCtx_.schedule(
        Time::fromNs(atNs) - simCtx_.now(), [this] { receiveTiedCnp(); });
  }

  // Same-instant events of one context run in the order they were scheduled,
  // and a window's end schedules its cut when it runs.
  void sendCnps(const CnpPlan& plan, const TiedCnpOrder order) {
    simCtx_.scheduleNow([this, plan, order] {
      for (const uint64_t atNs : plan.cnpAtNs) {
        sendCnpAt(atNs);
      }
      if (order == TiedCnpOrder::BEFORE_WINDOW_END) {
        sendTiedCnpAt(plan.tiedCnpAtNs);
        return;
      }
      // Runs after the window's end is scheduled, and before its cut is.
      simCtx_.schedule(Time::fromNs(plan.betweenFromNs), [this, plan, order] {
        if (order == TiedCnpOrder::BETWEEN_WINDOW_END_AND_CUT) {
          sendTiedCnpAt(plan.tiedCnpAtNs);
          return;
        }
        // The event scheduled here runs between the window's end and its cut,
        // so the CNP that it schedules for the same instant runs after the
        // cut.
        simCtx_.schedule(
            Time::fromNs(plan.tiedCnpAtNs) - simCtx_.now(),
            [this] { simCtx_.scheduleNow([this] { receiveTiedCnp(); }); });
      });
    });
  }

  // Record the controller's state at `atNs` into `states_`; the target rate
  // stays at the line rate in these scenarios.
  void recordAt(const uint64_t atNs) {
    simCtx_.schedule(Time::fromNs(atNs), [this, atNs] {
      EXPECT_EQ(cc_->targetRate(), DataRate("200Gbps")) << "at " << atNs;
      states_.emplace_back(
          atNs, static_cast<double>(cc_->currentRate().getBps()), cc_->alpha());
    });
  }

  // Send kPlan, record the state at each expected sample, and compare.
  void expectStatesMatch(
      const std::vector<RpState>& expected,
      const TiedCnpOrder order) {
    sendCnps(kPlan, order);
    for (const auto& sample : expected) {
      recordAt(sample.atNs);
    }
    scheduler_.run(Time::fromUs(700));
    ASSERT_EQ(states_.size(), expected.size());
    for (size_t i = 0; i < expected.size(); ++i) {
      EXPECT_NEAR(states_[i].rateBps, expected[i].rateBps, kRateToleranceBps)
          << "at " << expected[i].atNs << " ns";
      EXPECT_DOUBLE_EQ(states_[i].alpha, expected[i].alpha)
          << "at " << expected[i].atNs << " ns";
    }
    // The cut at the tied instant lowers the rate, so the tied CNP sees the
    // lower rate only if it runs after the cut.
    ASSERT_TRUE(tiedCnpRateBps_.has_value());
    const size_t seenSample = order == TiedCnpOrder::AFTER_CUT
        ? kAfterTiedCutSample
        : kBeforeTiedCutSample;
    EXPECT_NEAR(
        *tiedCnpRateBps_, expected[seenSample].rateBps, kRateToleranceBps);
  }

  // Send kEmptyWindowPlan: no cut as the empty window ends at 8.5 us, one cut
  // as the window the tied CNP opened ends at 12.5 us.
  void expectEmptyWindowTiedCnpCuts(const TiedCnpOrder order) {
    makeController();
    sendCnps(kEmptyWindowPlan, order);
    recordAt(8'250);
    recordAt(8'750);
    recordAt(12'750);
    scheduler_.run(Time::fromUs(20));
    ASSERT_EQ(states_.size(), 3);
    EXPECT_EQ(states_[1].rateBps, states_[0].rateBps);
    EXPECT_LT(states_[2].rateBps, states_[1].rateBps);
  }

  Scheduler scheduler_;
  SimContext simCtx_{&scheduler_, 0};
  NoopCongestionControlSocket socket_;
  std::unique_ptr<DcqcnCongestionControl> cc_;
  std::vector<RpState> states_;
  std::optional<double> tiedCnpRateBps_;
};

TEST_F(DcqcnCutAtPeriodEndTest, MatchesReferenceModelWithGd2) {
  makeController();
  expectStatesMatch(kExpectedGd2, TiedCnpOrder::BEFORE_WINDOW_END);
}

TEST_F(DcqcnCutAtPeriodEndTest, CnpBetweenWindowEndAndCutFallsInNextWindow) {
  makeController();
  expectStatesMatch(kExpectedGd2, TiedCnpOrder::BETWEEN_WINDOW_END_AND_CUT);
}

TEST_F(DcqcnCutAtPeriodEndTest, CnpAfterTheCutFallsInNextWindow) {
  makeController();
  expectStatesMatch(kExpectedGd2, TiedCnpOrder::AFTER_CUT);
}

TEST_F(DcqcnCutAtPeriodEndTest, TiedCnpBeforeAnEmptyWindowEndsOpensTheNext) {
  expectEmptyWindowTiedCnpCuts(TiedCnpOrder::BEFORE_WINDOW_END);
}

TEST_F(DcqcnCutAtPeriodEndTest, TiedCnpBetweenAnEmptyWindowEndAndCutOpensNext) {
  expectEmptyWindowTiedCnpCuts(TiedCnpOrder::BETWEEN_WINDOW_END_AND_CUT);
}

TEST_F(DcqcnCutAtPeriodEndTest, TiedCnpAfterAnEmptyWindowEndsOpensTheNext) {
  expectEmptyWindowTiedCnpCuts(TiedCnpOrder::AFTER_CUT);
}

TEST_F(DcqcnCutAtPeriodEndTest, CancelTimersDropsThePendingCut) {
  makeController();
  sendCnpAt(0);
  simCtx_.schedule(Time::fromUs(1), [this] { cc_->cancelTimers(); });
  recordAt(5'000);
  // A later CNP opens a new window, which cuts when it ends.
  sendCnpAt(10'000);
  recordAt(13'500);
  recordAt(14'500);

  scheduler_.run(Time::fromUs(20));

  ASSERT_EQ(states_.size(), 3);
  EXPECT_EQ(states_[0].rateBps, kLineRateBps);
  EXPECT_EQ(states_[1].rateBps, kLineRateBps);
  EXPECT_LT(states_[2].rateBps, kLineRateBps);
}

} // namespace packsim
