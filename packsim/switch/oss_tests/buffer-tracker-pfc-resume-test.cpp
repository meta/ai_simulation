/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <stdexcept>

#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/switch_config_types.h"
#include "packsim/packet/pfc.h"
#include "packsim/switch/buffer-tracker.h"

using packsim::thrift::PfcResumeOffsetBase;
using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

namespace packsim {

namespace {
constexpr uint32_t kResumeOffsetCells = 10;
// The shared cells every PG below held when it paused.
constexpr uint32_t kPausedSharedCells = 600;

packsim::thrift::PriorityGroupBufferConfig buildPgConfig(
    const double alpha,
    const PfcResumeOffsetBase base) {
  packsim::thrift::PriorityGroupBufferConfig pgCfg;
  pgCfg.dynamicSharing() = true;
  pgCfg.alpha() = alpha;
  pgCfg.resumeOffsetCells() = kResumeOffsetCells;
  pgCfg.resumeOffsetBase() = base;
  return pgCfg;
}
} // namespace

// A paused PG with alpha `GetParam()` that has emptied its headroom checks
// whether to resume. Each test sets the buffer's free shared cells F so that
// the PG's shared limit, floor(alpha * F), is a chosen number of cells.
class PfcResumeOffsetBaseTest : public ::testing::TestWithParam<double> {
 protected:
  // The PG's PFC state after it checks for resume holding `usedSharedCells`
  // shared cells under a shared limit of `limitCells`, an even number so that
  // F is whole for both alphas.
  PfcState checkResume(
      const PfcResumeOffsetBase base,
      const uint32_t usedSharedCells,
      const uint32_t limitCells) {
    QueueTracker pg(/*simCtx=*/nullptr, buildPgConfig(GetParam(), base));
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

TEST_P(
    PfcResumeOffsetBaseTest,
    SharedLimitResumesUnderALimitTheDrainedPoolRaised) {
  // 595 cells is more than 590, 10 below the 600 it paused at, but at most
  // 990, 10 below its limit.
  EXPECT_EQ(
      checkResume(PfcResumeOffsetBase::SHARED_LIMIT, 595, 1000), PfcState::XON);
}

TEST_P(PfcResumeOffsetBaseTest, SharedCellsAtPauseStaysPausedUnderThatLimit) {
  EXPECT_EQ(
      checkResume(PfcResumeOffsetBase::SHARED_CELLS_AT_PAUSE, 595, 1000),
      PfcState::XOFF);
}

TEST_P(PfcResumeOffsetBaseTest, SharedLimitStaysPausedUnderALimitAFullPoolCut) {
  // 500 cells is at most 590, and the limit of 504 exceeds it, but it is more
  // than 494, 10 below the limit.
  EXPECT_EQ(
      checkResume(PfcResumeOffsetBase::SHARED_LIMIT, 500, 504), PfcState::XOFF);
}

TEST_P(PfcResumeOffsetBaseTest, SharedCellsAtPauseResumesUnderThatLimit) {
  EXPECT_EQ(
      checkResume(PfcResumeOffsetBase::SHARED_CELLS_AT_PAUSE, 500, 504),
      PfcState::XON);
}

TEST_P(PfcResumeOffsetBaseTest, SharedLimitResumesExactlyTheOffsetBelowIt) {
  EXPECT_EQ(
      checkResume(PfcResumeOffsetBase::SHARED_LIMIT, 990, 1000), PfcState::XON);
}

TEST_P(PfcResumeOffsetBaseTest, SharedLimitStaysPausedOneCellAboveThat) {
  EXPECT_EQ(
      checkResume(PfcResumeOffsetBase::SHARED_LIMIT, 991, 1000),
      PfcState::XOFF);
}

TEST_P(PfcResumeOffsetBaseTest, SharedLimitBelowTheOffsetResumesOnceEmpty) {
  EXPECT_EQ(
      checkResume(PfcResumeOffsetBase::SHARED_LIMIT, 0, 6), PfcState::XON);
}

TEST_P(PfcResumeOffsetBaseTest, SharedLimitBelowTheOffsetHoldsOneCellPaused) {
  EXPECT_EQ(
      checkResume(PfcResumeOffsetBase::SHARED_LIMIT, 1, 6), PfcState::XOFF);
}

INSTANTIATE_TEST_SUITE_P(
    AlphasBelowAndAboveOne,
    PfcResumeOffsetBaseTest,
    ::testing::Values(0.5, 2.0));

TEST(PfcResumeOffsetBaseConfigTest, SharedLimitStaysPausedWhileHeadroomIsUsed) {
  QueueTracker pg(
      /*simCtx=*/nullptr,
      buildPgConfig(/*alpha=*/1, PfcResumeOffsetBase::SHARED_LIMIT));
  SwitchStats bufferStats{.availSharedCells = 1000};
  pg.bufferStats = &bufferStats;
  pg.pfcState = PfcState::XOFF;
  pg.stats.usedHdrmCells = 1;

  pg.updatePfc();

  EXPECT_EQ(pg.pfcState, PfcState::XOFF);
}

// A PG left at the default base, with alpha 1, so its shared limit is F.
class PfcResumeUnsetBaseTest : public ::testing::Test {
 protected:
  // The PG's PFC state after it checks for resume holding `usedSharedCells`
  // shared cells under a shared limit of `limitCells`.
  PfcState checkResume(
      const uint32_t usedSharedCells,
      const uint32_t limitCells) {
    packsim::thrift::PriorityGroupBufferConfig pgCfg;
    pgCfg.resumeOffsetCells() = kResumeOffsetCells;
    QueueTracker pg(/*simCtx=*/nullptr, pgCfg);
    bufferStats_.availSharedCells = limitCells;
    pg.bufferStats = &bufferStats_;
    pg.pfcState = PfcState::XOFF;
    pg.stats.watermarkXoffSharedCells = kPausedSharedCells;
    pg.stats.usedSharedCells = usedSharedCells;
    pg.updatePfc();
    return pg.pfcState;
  }

  SwitchStats bufferStats_;
};

TEST_F(PfcResumeUnsetBaseTest, CountsDownFromThePause) {
  // 500 cells is at most 590, and the limit of 504 exceeds it; under
  // SHARED_LIMIT it would stay paused, being more than 494.
  EXPECT_EQ(checkResume(500, 504), PfcState::XON);
}

TEST_F(PfcResumeUnsetBaseTest, StaysPausedWhileItsLimitIsNotAboveItsCells) {
  // 500 cells is at most 590, but the limit of 500 does not exceed it.
  EXPECT_EQ(checkResume(500, 500), PfcState::XOFF);
}

TEST(PfcResumeOffsetBaseConfigTest, SharedLimitWithoutAnOffsetThrows) {
  auto pgCfg = buildPgConfig(/*alpha=*/1, PfcResumeOffsetBase::SHARED_LIMIT);
  pgCfg.resumeOffsetCells().reset();

  EXPECT_THAT(
      [&pgCfg] { const QueueTracker pg(/*simCtx=*/nullptr, pgCfg); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("resumeOffsetBase SHARED_LIMIT needs resumeOffsetCells")));
}

TEST(PfcResumeOffsetBaseConfigTest, SharedLimitWithoutDynamicSharingThrows) {
  auto pgCfg = buildPgConfig(/*alpha=*/1, PfcResumeOffsetBase::SHARED_LIMIT);
  pgCfg.dynamicSharing() = false;

  EXPECT_THAT(
      [&pgCfg] { const QueueTracker pg(/*simCtx=*/nullptr, pgCfg); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("resumeOffsetBase SHARED_LIMIT needs dynamicSharing")));
}

TEST(PfcResumeOffsetBaseConfigTest, UnknownBaseThrows) {
  const auto pgCfg = buildPgConfig(
      /*alpha=*/1, static_cast<PfcResumeOffsetBase>(7));

  EXPECT_THAT(
      [&pgCfg] { const QueueTracker pg(/*simCtx=*/nullptr, pgCfg); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("resumeOffsetBase 7 is not a PfcResumeOffsetBase value")));
}

} // namespace packsim
