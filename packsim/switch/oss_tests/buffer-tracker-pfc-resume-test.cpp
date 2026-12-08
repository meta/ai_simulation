/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <optional>
#include <stdexcept>

#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/switch_config_types.h"
#include "packsim/packet/pfc.h"
#include "packsim/switch/buffer-tracker.h"

using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

namespace packsim {

namespace {
constexpr uint32_t kResumeOffsetCells = 10;
// The shared cells every PG below held when it paused.
constexpr uint32_t kPausedSharedCells = 600;

packsim::thrift::PriorityGroupBufferConfig buildPgConfig(const double alpha) {
  packsim::thrift::PriorityGroupBufferConfig pgCfg;
  pgCfg.dynamicSharing() = true;
  pgCfg.alpha() = alpha;
  pgCfg.resumeOffsetCells() = kResumeOffsetCells;
  return pgCfg;
}

// The state of a paused, statically shared PG with resumeOffsetCells
// `offsetCells` after it checks for resume holding `usedSharedCells` shared
// cells while the buffer has `freeSharedCells` free.
PfcState checkStaticResume(
    const uint32_t usedSharedCells,
    const uint32_t freeSharedCells,
    const uint32_t offsetCells) {
  packsim::thrift::PriorityGroupBufferConfig pgCfg;
  pgCfg.dynamicSharing() = false;
  pgCfg.resumeOffsetCells() = offsetCells;
  QueueTracker pg(/*simCtx=*/nullptr, pgCfg);
  SwitchStats bufferStats{.availSharedCells = freeSharedCells};
  pg.bufferStats = &bufferStats;
  pg.pfcState = PfcState::XOFF;
  pg.stats.usedSharedCells = usedSharedCells;
  pg.updatePfc();
  return pg.pfcState;
}
} // namespace

// A paused PG with alpha `GetParam()` that has emptied its headroom checks
// whether to resume. Each test sets the buffer's free shared cells F so that
// the PG's shared limit, floor(alpha * F), is a chosen number of cells.
class PfcResumeAtSharedLimitTest : public ::testing::TestWithParam<double> {
 protected:
  // The state of a PG with resumeOffsetCells `offsetCells`, unset for
  // std::nullopt, after it checks for resume holding `usedSharedCells` shared
  // cells under a shared limit of `limitCells`, an even number so that F is
  // whole for both alphas.
  PfcState checkResume(
      const uint32_t usedSharedCells,
      const uint32_t limitCells,
      const std::optional<uint32_t> offsetCells = kResumeOffsetCells) {
    auto pgCfg = buildPgConfig(GetParam());
    pgCfg.resumeOffsetCells().from_optional(offsetCells);
    QueueTracker pg(/*simCtx=*/nullptr, pgCfg);
    bufferStats_.availSharedCells =
        static_cast<uint32_t>(limitCells / GetParam());
    pg.bufferStats = &bufferStats_;
    pg.pfcState = PfcState::XOFF;
    pg.stats.watermarkXoffSharedCells = kPausedSharedCells;
    pg.stats.usedSharedCells = usedSharedCells;
    pg.updatePfc();
    return pg.pfcState;
  }

  SwitchStats bufferStats_;
};

TEST_P(PfcResumeAtSharedLimitTest, ResumesUnderALimitTheDrainedPoolRaised) {
  // 595 cells is more than 590, 10 below the 600 it paused at, but at most
  // 990, 10 below its limit.
  EXPECT_EQ(checkResume(595, 1000), PfcState::XON);
}

TEST_P(PfcResumeAtSharedLimitTest, StaysPausedUnderALimitAFullPoolCut) {
  // 500 cells is at most 590, and the limit of 504 exceeds it, but it is more
  // than 494, 10 below the limit.
  EXPECT_EQ(checkResume(500, 504), PfcState::XOFF);
}

TEST_P(PfcResumeAtSharedLimitTest, ResumesExactlyTheOffsetBelowIt) {
  EXPECT_EQ(checkResume(990, 1000), PfcState::XON);
}

TEST_P(PfcResumeAtSharedLimitTest, StaysPausedOneCellAboveThat) {
  EXPECT_EQ(checkResume(991, 1000), PfcState::XOFF);
}

TEST_P(PfcResumeAtSharedLimitTest, ALimitBelowTheOffsetResumesOnceEmpty) {
  EXPECT_EQ(checkResume(0, 6), PfcState::XON);
}

TEST_P(PfcResumeAtSharedLimitTest, ALimitBelowTheOffsetHoldsOneCellPaused) {
  EXPECT_EQ(checkResume(1, 6), PfcState::XOFF);
}

TEST_P(PfcResumeAtSharedLimitTest, AZeroOffsetStaysPausedAtTheLimit) {
  EXPECT_EQ(checkResume(1000, 1000, /*offsetCells=*/0), PfcState::XOFF);
}

TEST_P(PfcResumeAtSharedLimitTest, AZeroOffsetResumesOneCellBelowIt) {
  EXPECT_EQ(checkResume(999, 1000, /*offsetCells=*/0), PfcState::XON);
}

TEST_P(PfcResumeAtSharedLimitTest, AZeroOffsetResumesOnceEmptyUnderAZeroLimit) {
  EXPECT_EQ(checkResume(0, 0, /*offsetCells=*/0), PfcState::XON);
}

TEST_P(
    PfcResumeAtSharedLimitTest,
    AZeroOffsetHoldsOneCellPausedUnderAZeroLimit) {
  EXPECT_EQ(checkResume(1, 0, /*offsetCells=*/0), PfcState::XOFF);
}

TEST_P(PfcResumeAtSharedLimitTest, NoOffsetStaysPausedAtTheLimit) {
  EXPECT_EQ(
      checkResume(1000, 1000, /*offsetCells=*/std::nullopt), PfcState::XOFF);
}

TEST_P(PfcResumeAtSharedLimitTest, NoOffsetResumesOneCellBelowIt) {
  EXPECT_EQ(
      checkResume(999, 1000, /*offsetCells=*/std::nullopt), PfcState::XON);
}

INSTANTIATE_TEST_SUITE_P(
    AlphasBelowAndAboveOne,
    PfcResumeAtSharedLimitTest,
    ::testing::Values(0.5, 2.0));

TEST(PfcResumeConfigTest, StaysPausedWhileHeadroomIsUsed) {
  QueueTracker pg(/*simCtx=*/nullptr, buildPgConfig(/*alpha=*/1));
  SwitchStats bufferStats{.availSharedCells = 1000};
  pg.bufferStats = &bufferStats;
  pg.pfcState = PfcState::XOFF;
  pg.stats.usedHdrmCells = 1;

  pg.updatePfc();

  EXPECT_EQ(pg.pfcState, PfcState::XOFF);
}

TEST(PfcResumeConfigTest, AStaticPgWithNoResumeFieldStaysPaused) {
  QueueTracker pg(
      /*simCtx=*/nullptr, packsim::thrift::PriorityGroupBufferConfig{});
  SwitchStats bufferStats{.availSharedCells = 1000};
  pg.bufferStats = &bufferStats;
  pg.pfcState = PfcState::XOFF;

  pg.updatePfc();

  EXPECT_EQ(pg.pfcState, PfcState::XOFF);
}

TEST(PfcResumeConfigTest, XonHystCellsIsReadAsTheResumeOffset) {
  packsim::thrift::PriorityGroupBufferConfig pgCfg;
  pgCfg.xonHystCells() = kResumeOffsetCells;

  const QueueTracker pg(/*simCtx=*/nullptr, pgCfg);

  EXPECT_EQ(pg.resumeOffsetCells, kResumeOffsetCells);
}

TEST(PfcResumeConfigTest, SettingXonHystCellsAndAnOffsetThrows) {
  auto pgCfg = buildPgConfig(/*alpha=*/1);
  pgCfg.xonHystCells() = kResumeOffsetCells;

  EXPECT_THAT(
      [&pgCfg] { const QueueTracker pg(/*simCtx=*/nullptr, pgCfg); },
      ThrowsMessage<std::runtime_error>(HasSubstr(
          "xonHystCells and resumeOffsetCells cannot be set at the same time")));
}

// A statically shared PG's limit is its shared cells plus the free ones.
TEST(PfcResumeStaticPgTest, ResumesOnceTheFreeCellsReachTheOffset) {
  EXPECT_EQ(checkStaticResume(50, 10, kResumeOffsetCells), PfcState::XON);
}

TEST(PfcResumeStaticPgTest, StaysPausedOneFreeCellShort) {
  EXPECT_EQ(checkStaticResume(50, 9, kResumeOffsetCells), PfcState::XOFF);
}

TEST(PfcResumeStaticPgTest, ALimitBelowTheOffsetResumesOnceEmpty) {
  EXPECT_EQ(checkStaticResume(0, 5, kResumeOffsetCells), PfcState::XON);
}

TEST(PfcResumeStaticPgTest, AZeroOffsetResumesWithOneFreeCell) {
  EXPECT_EQ(checkStaticResume(50, 1, /*offsetCells=*/0), PfcState::XON);
}

TEST(PfcResumeStaticPgTest, AZeroOffsetStaysPausedWithNoFreeCell) {
  EXPECT_EQ(checkStaticResume(50, 0, /*offsetCells=*/0), PfcState::XOFF);
}

TEST(PfcResumeStaticPgTest, AZeroOffsetResumesOnceEmptyUnderAZeroLimit) {
  EXPECT_EQ(checkStaticResume(0, 0, /*offsetCells=*/0), PfcState::XON);
}

} // namespace packsim
