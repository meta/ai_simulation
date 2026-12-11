/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <utility>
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
// rpInitialAlpha / 1024 and rpDceTcpG / 1024 at the thrift defaults.
constexpr double kInitialAlpha = 1023.0 / 1024.0;
constexpr double kG = 1019.0 / 1024.0;
// The controller truncates its rates to whole bits per second at every cut
// and increase; the reference model keeps the fractions.
constexpr double kRateToleranceBps = 16.0;

// The reaction point's state after an event at `atNs`: a CNP, or only a look.
struct ReferenceStep {
  uint64_t atNs;
  bool isCnp;
  double alpha;
  double currentRateBps;
  double targetRateBps;
  uint32_t numRateIncreaseEvents;
};

// Computed by an independent model of the reaction point that sets alpha at
// the first CNP and updates it every rpDceTcpRtt from then on, as NVIDIA's
// DOCA DCQCN pages describe, and cuts at a CNP no sooner than
// rpRateReduceMonitorPeriod after the last cut, at the pre-NVIDIA DcqcnConfig
// defaults (PreNvidiaDcqcnDefaults) and a 200 Gbps line rate. The diff's test
// plan gives the model. No event ties with an alpha tick, a monitor-window end
// or a rate-increase tick.
constexpr std::array<ReferenceStep, 12> kReferenceTrace{{
    // Before any CNP: alpha has not decayed and no timer has run.
    {999900, false, 0.9990234375, 200000000000, 200000000000, 0},
    // First CNP: cut by alpha / 2 with the initial alpha.
    {1000500, true, 0.9990234375, 100097656250, 200000000000, 0},
    // Inside the 4 us monitor window: no cut.
    {1002700, true, 0.9941501384600997, 100097656250, 200000000000, 0},
    {1004000, false, 0.99417870223715, 100097656250, 200000000000, 0},
    // After the window: second cut, with the decayed alpha.
    {1005300, true, 0.9893243140426327, 50583133697, 200000000000, 0},
    {1006100, true, 0.9893764414154713, 50583133697, 200000000000, 0},
    // After one fast-recovery tick.
    {1350000, false, 0.18460536616081355, 125291566848, 200000000000, 1},
    // A tick ran since the last cut, so the target takes the current rate.
    {1400900, true, 0.14382352102788704, 116281629699, 125291566848, 0},
    {1750000, false, 0.02694665006886581, 120786598273, 125291566848, 1},
    // After an active-increase tick: target + rpAiRate.
    {2050000, false, 0.0062054458840012545, 123039582561, 125292566848, 2},
    {2100200, true, 0.004858300357477237, 122740700937, 123039582561, 0},
    {2500000, false, 0.0013783718121827564, 122890141749, 123039582561, 1},
}};

// The controller's state, read at one time.
struct ObservedState {
  double alpha;
  uint64_t currentRateBps;
  uint64_t targetRateBps;
  uint32_t numRateIncreaseEvents;
};
} // namespace

class DcqcnAlphaFromFirstCnpTest : public ::testing::Test {
 protected:
  // Build the controller from cfg_, which each case sets first.
  void makeController() {
    cc_ = std::make_unique<DcqcnCongestionControl>(
        socket_,
        simCtx_,
        cfg_,
        FlexDeviceId({1, 10}),
        FlexDeviceId({1, 20}),
        DataRate("200Gbps"),
        /*smtu=*/4096,
        /*encapBytes=*/58);
  }

  // Run `action` at `atNs`.
  void runAt(const uint64_t atNs, std::function<void()> action) {
    simCtx_.schedule(Time::fromNs(atNs), std::move(action));
  }

  // Record the controller's state at `atNs` into `state`.
  void recordAt(const uint64_t atNs, std::optional<ObservedState>& state) {
    runAt(atNs, [this, &state] {
      state = ObservedState{
          .alpha = cc_->alpha(),
          .currentRateBps = cc_->currentRate().getBps(),
          .targetRateBps = cc_->targetRate().getBps(),
          .numRateIncreaseEvents = cc_->numRateIncreaseEvents()};
    });
  }

  Scheduler scheduler_;
  SimContext simCtx_{&scheduler_, 0};
  NoopCongestionControlSocket socket_;
  packsim::thrift::DcqcnConfig cfg_{PreNvidiaDcqcnDefaults::buildConfig()};
  std::unique_ptr<DcqcnCongestionControl> cc_;
};

TEST_F(DcqcnAlphaFromFirstCnpTest, MatchesTheReferenceModelAfterEveryEvent) {
  cfg_.dcqcnEnable() = true;
  cfg_.rpAlphaFromFirstCnp() = true;
  makeController();
  std::vector<std::optional<ObservedState>> observed(kReferenceTrace.size());
  for (size_t i = 0; i < kReferenceTrace.size(); ++i) {
    if (kReferenceTrace[i].isCnp) {
      runAt(kReferenceTrace[i].atNs, [this] { cc_->onCongestionSignal(); });
    }
    recordAt(kReferenceTrace[i].atNs, observed[i]);
  }

  scheduler_.run(Time::fromNs(kReferenceTrace.back().atNs + 1));

  for (size_t i = 0; i < kReferenceTrace.size(); ++i) {
    const auto& expected = kReferenceTrace[i];
    SCOPED_TRACE(::testing::Message() << "at " << expected.atNs << " ns");
    ASSERT_TRUE(observed[i].has_value());
    EXPECT_DOUBLE_EQ(observed[i]->alpha, expected.alpha);
    EXPECT_NEAR(
        observed[i]->currentRateBps,
        expected.currentRateBps,
        kRateToleranceBps);
    EXPECT_NEAR(
        observed[i]->targetRateBps, expected.targetRateBps, kRateToleranceBps);
    EXPECT_EQ(
        observed[i]->numRateIncreaseEvents, expected.numRateIncreaseEvents);
  }
}

TEST_F(DcqcnAlphaFromFirstCnpTest, FalseStartsBothTimersAtCreation) {
  cfg_.dcqcnEnable() = true;
  cfg_.rpAlphaFromFirstCnp() = false;
  makeController();
  std::optional<ObservedState> after100AlphaTicks;
  std::optional<ObservedState> after3RateIncreaseTicks;
  recordAt(100'500, after100AlphaTicks);
  recordAt(900'500, after3RateIncreaseTicks);

  scheduler_.run(Time::fromNs(900'501));

  ASSERT_TRUE(after100AlphaTicks.has_value());
  EXPECT_NEAR(
      after100AlphaTicks->alpha, kInitialAlpha * std::pow(kG, 100), 1e-12);
  ASSERT_TRUE(after3RateIncreaseTicks.has_value());
  EXPECT_EQ(after3RateIncreaseTicks->numRateIncreaseEvents, 3);
}

TEST_F(DcqcnAlphaFromFirstCnpTest, FirstCnpAfterIdleStartsTheAlphaTimer) {
  // The QP goes idle before any CNP; the first CNP still starts the alpha
  // timer, and going idle again stops it.
  cfg_.dcqcnEnable() = true;
  cfg_.rpAlphaFromFirstCnp() = true;
  makeController();
  std::optional<ObservedState> threeTicksAfterCnp;
  std::optional<ObservedState> threeUsAfterSecondIdle;
  runAt(5'000, [this] { cc_->cancelTimers(); });
  runAt(10'500, [this] { cc_->onCongestionSignal(); });
  recordAt(13'700, threeTicksAfterCnp);
  runAt(13'800, [this] { cc_->cancelTimers(); });
  recordAt(16'800, threeUsAfterSecondIdle);

  scheduler_.run(Time::fromNs(16'801));

  // Ticks at 11.5, 12.5 and 13.5 us; only the first period saw the CNP.
  const double alphaAfterThreeTicks = (kG * kInitialAlpha + (1 - kG)) * kG * kG;
  ASSERT_TRUE(threeTicksAfterCnp.has_value());
  EXPECT_DOUBLE_EQ(threeTicksAfterCnp->alpha, alphaAfterThreeTicks);
  ASSERT_TRUE(threeUsAfterSecondIdle.has_value());
  EXPECT_DOUBLE_EQ(threeUsAfterSecondIdle->alpha, alphaAfterThreeTicks);
}

TEST_F(DcqcnAlphaFromFirstCnpTest, NoEffectWithoutDcqcnEnable) {
  // Without dcqcnEnable alpha never updates, and the first CNP starts the
  // rate-increase timer, with or without rpAlphaFromFirstCnp.
  cfg_.dcqcnEnable() = false;
  cfg_.rpAlphaFromFirstCnp() = true;
  makeController();
  std::optional<ObservedState> tenUsAfterCnp;
  std::optional<ObservedState> onePeriodAfterCnp;
  runAt(10'000, [this] { cc_->onCongestionSignal(); });
  recordAt(20'000, tenUsAfterCnp);
  recordAt(311'000, onePeriodAfterCnp);

  scheduler_.run(Time::fromNs(311'001));

  ASSERT_TRUE(tenUsAfterCnp.has_value());
  EXPECT_EQ(tenUsAfterCnp->alpha, kInitialAlpha);
  ASSERT_TRUE(onePeriodAfterCnp.has_value());
  EXPECT_EQ(onePeriodAfterCnp->numRateIncreaseEvents, 1);
}

} // namespace packsim
