/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <iterator>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "packsim/kernel/duration.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/transport/adp-retx-timeout-schedule.h"
#include "packsim/transport/adp-retx.h"
#include "packsim/transport/error-recovery.h"
#include "packsim/transport/retransmit-queue.h"
#include "packsim/transport/roce-send-info.h"

using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

namespace packsim {

namespace {

// Records when the recovery asks the socket to send.
class WakeupRecordingSocket final : public ErrorRecoverySocket {
 public:
  explicit WakeupRecordingSocket(SimContext& simCtx) : simCtx_(&simCtx) {}

  void emitNackPacket(uint32_t, uint32_t, std::optional<uint8_t>) override {
    ++nackCalls;
  }

  void wakeupForSend() override {
    wakeupTimes.emplace_back(simCtx_->now());
  }

  std::vector<Time> wakeupTimes;
  uint32_t nackCalls{0};

 private:
  SimContext* simCtx_;
};

RoceSendInfo makeSendInfo(
    const uint32_t psn,
    const uint32_t sequenceNum,
    const bool isLastPkt) {
  RoceSendInfo info;
  info.psn = psn;
  info.packetSize = 100;
  info.sequenceNum = sequenceNum;
  info.isLastPkt = isLastPkt;
  return info;
}

// A 4 us base, a first exponent of 0, and one range of exponents 0..2 with one
// try each: the first exponent once, then 4, 8 and 16 us, then 16 us again.
AdpRetxTimeoutProfile makeProfile() {
  return AdpRetxTimeoutProfile{
      .timeBase = Duration::fromUs(4),
      .initLowBound = 0,
      .initRangeSize = 1,
      .startRangeIndex = 0,
      .ranges = {AdpRetxTimeoutRange{.lowBound = 0, .size = 2, .retryNum = 1}},
      .maxTimeout = Duration::fromMs(1),
      .qpTotalTimeout = true,
      .retryCnt = 1,
      .retxTotalTimeoutExp = 0,
  };
}

} // namespace

class AdpRetxTest : public ::testing::Test {
 protected:
  // Schedules PSNs 1-3; PSN 2 ends message 10 and PSN 3 ends message 11.
  void SetUp() override {
    recovery_.onPacketScheduled(makeSendInfo(1, 10, /*isLastPkt=*/false));
    recovery_.onPacketScheduled(makeSendInfo(2, 10, /*isLastPkt=*/true));
    recovery_.onPacketScheduled(makeSendInfo(3, 11, /*isLastPkt=*/true));
  }

  Scheduler scheduler_;
  SimContext simCtx_{&scheduler_, 0};
  WakeupRecordingSocket socket_{simCtx_};
  const AdpRetxTimeoutProfile profile_{makeProfile()};
  AdpRetx recovery_{profile_, socket_, simCtx_, /*initExponent=*/0};
};

TEST_F(AdpRetxTest, CountsTheMostPacketsHeldUnacknowledged) {
  recovery_.onAck(/*psn=*/2);
  recovery_.onPacketScheduled(makeSendInfo(4, 12, /*isLastPkt=*/true));

  EXPECT_EQ(recovery_.maxUnackedPkts(), 3u);
}

TEST_F(AdpRetxTest, AckBeforeAnyMessageEndsIsStale) {
  EXPECT_TRUE(recovery_.onAck(/*psn=*/1).isStale);
}

TEST_F(AdpRetxTest, AckReturnsTheCumulativeCompletionWatermark) {
  const AckResult result = recovery_.onAck(/*psn=*/3);

  EXPECT_FALSE(result.isStale);
  EXPECT_EQ(result.nextIncompleteSeqNum, 12u);
}

TEST_F(AdpRetxTest, AckReportsEveryPsnBelowTheNextAsAcknowledged) {
  EXPECT_EQ(recovery_.onAck(/*psn=*/1).ackedBelowPsn, 2u);
}

TEST_F(AdpRetxTest, CoalescedAckCoversEveryPsnBelowItsOwn) {
  ASSERT_TRUE(recovery_.supportsAckCoalescing());

  const AckResult result = recovery_.onCoalescedAck(/*nextPsn=*/3);

  EXPECT_EQ(result.nextIncompleteSeqNum, 11u);
  EXPECT_EQ(result.ackedBelowPsn, 3u);
}

TEST_F(AdpRetxTest, RepeatedAckKeepsTheWatermark) {
  recovery_.onAck(/*psn=*/2);

  const AckResult result = recovery_.onAck(/*psn=*/1);

  EXPECT_EQ(result.nextIncompleteSeqNum, 11u);
}

TEST_F(AdpRetxTest, WatermarkDoesNotRegressWhenALaterMessageEndsFirst) {
  recovery_.onPacketScheduled(makeSendInfo(4, 15, /*isLastPkt=*/true));
  recovery_.onPacketScheduled(makeSendInfo(5, 13, /*isLastPkt=*/true));

  const AckResult result = recovery_.onAck(/*psn=*/5);

  EXPECT_EQ(result.nextIncompleteSeqNum, 16u);
}

TEST_F(AdpRetxTest, AckBeyondTheSentPsnsThrows) {
  EXPECT_THAT(
      [this] { recovery_.onAck(/*psn=*/4); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("Retransmit queue empty during ACK processing")));
}

TEST_F(AdpRetxTest, RetransmissionsAreNotQueuedAgain) {
  RoceSendInfo retransmit = makeSendInfo(1, 10, /*isLastPkt=*/false);
  retransmit.isRetransmit = true;
  recovery_.onPacketScheduled(retransmit);

  // PSNs 1-3 are queued once each, so an ACK of PSN 4 finds the queue empty; a
  // queued copy of PSN 1 would fail the PSN check instead.
  EXPECT_EQ(recovery_.onAck(/*psn=*/3).nextIncompleteSeqNum, 12u);
  EXPECT_THAT(
      [this] { recovery_.onAck(/*psn=*/4); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("Retransmit queue empty during ACK processing")));
}

TEST_F(AdpRetxTest, NothingIsDueForRetransmissionBeforeATimeout) {
  EXPECT_FALSE(recovery_.hasRetransmitPending());
  EXPECT_TRUE(recovery_.getRetransmitBatch(/*quota=*/1000).packets.empty());
}

TEST_F(AdpRetxTest, ReceiverAcknowledgesADuplicateAgain) {
  uint32_t expectedPsn = 5;

  EXPECT_EQ(
      recovery_.checkPsn(expectedPsn, /*receivedPsn=*/4, /*oooSupport=*/false),
      PsnAction::ACK_DUPLICATE);
  EXPECT_EQ(expectedPsn, 5u);
}

TEST_F(AdpRetxTest, ReceiverDropsAPacketPastAGap) {
  uint32_t expectedPsn = 5;

  EXPECT_EQ(
      recovery_.checkPsn(expectedPsn, /*receivedPsn=*/6, /*oooSupport=*/false),
      PsnAction::DROP);
  EXPECT_EQ(expectedPsn, 5u);
}

TEST_F(AdpRetxTest, ReceiverAcceptsTheExpectedPsn) {
  uint32_t expectedPsn = 5;

  EXPECT_EQ(
      recovery_.checkPsn(expectedPsn, /*receivedPsn=*/5, /*oooSupport=*/false),
      PsnAction::ACCEPT);
  EXPECT_EQ(expectedPsn, 6u);
}

TEST_F(AdpRetxTest, PacketsPastAGapAreKeptUntilItFills) {
  uint32_t expectedPsn = 5;

  EXPECT_EQ(
      recovery_.checkPsn(expectedPsn, /*receivedPsn=*/7, /*oooSupport=*/true),
      PsnAction::BUFFER_WITHOUT_ACK);
  EXPECT_EQ(
      recovery_.checkPsn(expectedPsn, /*receivedPsn=*/7, /*oooSupport=*/true),
      PsnAction::DROP);
  EXPECT_EQ(
      recovery_.checkPsn(expectedPsn, /*receivedPsn=*/6, /*oooSupport=*/true),
      PsnAction::BUFFER_WITHOUT_ACK);
  EXPECT_EQ(expectedPsn, 5u);
  EXPECT_EQ(
      recovery_.checkPsn(expectedPsn, /*receivedPsn=*/5, /*oooSupport=*/true),
      PsnAction::ACCEPT);
  EXPECT_EQ(expectedPsn, 8u);
}

TEST_F(AdpRetxTest, OnlyTheNewestCoveredAckIsReleased) {
  recovery_.deferAck(/*seqNum=*/10, /*psn=*/7);
  recovery_.deferAck(/*seqNum=*/11, /*psn=*/9);
  recovery_.deferAck(/*seqNum=*/12, /*psn=*/12);

  using Acks = std::vector<std::pair<uint32_t, uint32_t>>;
  EXPECT_EQ(
      recovery_.takeReadyDeferredAcks(/*expectedPsn=*/10), (Acks{{11, 9}}));
  EXPECT_EQ(recovery_.takeReadyDeferredAcks(/*expectedPsn=*/10), Acks{});
  EXPECT_EQ(
      recovery_.takeReadyDeferredAcks(/*expectedPsn=*/13), (Acks{{12, 12}}));
}

TEST_F(AdpRetxTest, AckPsnIsCumulative) {
  EXPECT_EQ(
      recovery_.adjustAckPsn(/*requestedAckPsn=*/3, /*expectedPsn=*/6), 5u);
}

TEST_F(AdpRetxTest, NackIsIgnored) {
  recovery_.onNack(/*expectedPsn=*/1, /*rnrBackoffIdx=*/std::nullopt);

  EXPECT_FALSE(recovery_.hasRetransmitPending());
}

TEST_F(AdpRetxTest, TimeoutResendsEveryUnackedPacketFromTheOldest) {
  scheduler_.runUntil(Time::fromUs(5));

  EXPECT_EQ(socket_.wakeupTimes, std::vector<Time>{Time::fromUs(4)});
  const RetransmitBatch batch = recovery_.getRetransmitBatch(/*quota=*/1000);
  std::vector<uint32_t> psns;
  psns.reserve(batch.packets.size());
  for (const auto& info : batch.packets) {
    psns.emplace_back(info.psn);
  }
  EXPECT_EQ(psns, (std::vector<uint32_t>{1, 2, 3}));
  const ErrorRecovery::RetransmitStats stats = recovery_.getRetransmitStats();
  EXPECT_EQ(stats.retxPkts, 3u);
  EXPECT_EQ(stats.retxBytes, 300u);
  EXPECT_EQ(stats.retxByTimer, 3u);
  EXPECT_EQ(recovery_.timeouts(), 1u);
}

TEST_F(AdpRetxTest, RepeatedTimeoutsEscalateTheTimeout) {
  scheduler_.runUntil(Time::fromUs(49));

  const std::vector<Time> expected{
      Time::fromUs(4),
      Time::fromUs(8),
      Time::fromUs(16),
      Time::fromUs(32),
      Time::fromUs(48)};
  EXPECT_EQ(socket_.wakeupTimes, expected);
}

TEST_F(AdpRetxTest, AckOfEveryPacketStopsRetransmission) {
  simCtx_.schedule(Time::fromUs(2), [this] { recovery_.onAck(/*psn=*/3); });

  scheduler_.runUntil(Time::fromUs(100));

  EXPECT_TRUE(socket_.wakeupTimes.empty());
  EXPECT_EQ(recovery_.timeouts(), 0u);
}

TEST_F(AdpRetxTest, ProgressPushingTheDeadlineBackOnlyReArms) {
  simCtx_.schedule(Time::fromUs(1), [this] { recovery_.onAck(/*psn=*/1); });
  simCtx_.schedule(Time::fromUs(2), [this] { recovery_.onAck(/*psn=*/2); });

  scheduler_.runUntil(Time::fromUs(7));

  // The deadline moved from 4 to 2 + 4 = 6 us. Besides the two ACKs, the timer
  // ran twice: at 4 us it re-armed, at 6 us it timed out.
  EXPECT_EQ(socket_.wakeupTimes, std::vector<Time>{Time::fromUs(6)});
  EXPECT_EQ(scheduler_.getTotalEvents(), 4u);
}

TEST_F(AdpRetxTest, ProgressAfterTimeoutsFiresAtTheLoweredTimeout) {
  // Timeouts at 4, 8 and 16 us leave 16 us pending until 32 us; progress at
  // 17 us lowers the timeout to 4 us, due at 21 us.
  simCtx_.schedule(Time::fromUs(17), [this] { recovery_.onAck(/*psn=*/1); });

  scheduler_.runUntil(Time::fromUs(22));

  const std::vector<Time> expected{
      Time::fromUs(4), Time::fromUs(8), Time::fromUs(16), Time::fromUs(21)};
  EXPECT_EQ(socket_.wakeupTimes, expected);
}

TEST_F(AdpRetxTest, RestartAfterIdleTimesTheCurrentTimeout) {
  // Everything is acknowledged at 17 us, lowering the timeout to 4 us while
  // the event for 32 us is pending; a send at 18 us is due at 22 us.
  simCtx_.schedule(Time::fromUs(17), [this] { recovery_.onAck(/*psn=*/3); });
  simCtx_.schedule(Time::fromUs(18), [this] {
    recovery_.onPacketScheduled(makeSendInfo(4, 12, /*isLastPkt=*/true));
  });

  scheduler_.runUntil(Time::fromUs(23));

  const std::vector<Time> expected{
      Time::fromUs(4), Time::fromUs(8), Time::fromUs(16), Time::fromUs(22)};
  EXPECT_EQ(socket_.wakeupTimes, expected);
}

// With a 16 us cap and two tries the budget is 32 us: timeouts at 4, 8 and
// 16 us, then the queue pair fails at 32 us unless an ACK makes progress.
class AdpRetxBudgetTest : public ::testing::Test {
 protected:
  void SetUp() override {
    recovery_.onPacketScheduled(makeSendInfo(1, 10, /*isLastPkt=*/false));
    recovery_.onPacketScheduled(makeSendInfo(2, 10, /*isLastPkt=*/true));
  }

  static AdpRetxTimeoutProfile makeBudgetProfile() {
    AdpRetxTimeoutProfile profile = makeProfile();
    profile.maxTimeout = Duration::fromUs(16);
    profile.retryCnt = 2;
    return profile;
  }

  Scheduler scheduler_;
  SimContext simCtx_{&scheduler_, 0};
  WakeupRecordingSocket socket_{simCtx_};
  const AdpRetxTimeoutProfile profile_{makeBudgetProfile()};
  AdpRetx recovery_{profile_, socket_, simCtx_, /*initExponent=*/0};
};

TEST_F(AdpRetxBudgetTest, NoProgressForTheBudgetFailsTheQueuePair) {
  scheduler_.runUntil(Time::fromUs(100));

  const std::vector<Time> expected{
      Time::fromUs(4), Time::fromUs(8), Time::fromUs(16)};
  EXPECT_EQ(socket_.wakeupTimes, expected);
  EXPECT_TRUE(recovery_.isFailed());
  EXPECT_FALSE(recovery_.hasRetransmitPending());
}

TEST_F(AdpRetxBudgetTest, ProgressRestartsTheBudget) {
  simCtx_.schedule(Time::fromUs(20), [this] { recovery_.onAck(/*psn=*/1); });

  scheduler_.runUntil(Time::fromUs(40));

  EXPECT_FALSE(recovery_.isFailed());
}

TEST_F(AdpRetxBudgetTest, NewSendDoesNotRestartTheBudget) {
  simCtx_.schedule(Time::fromUs(20), [this] {
    recovery_.onPacketScheduled(makeSendInfo(3, 11, /*isLastPkt=*/true));
  });

  scheduler_.runUntil(Time::fromUs(33));

  EXPECT_TRUE(recovery_.isFailed());
}

TEST_F(AdpRetxTest, RnrRequestDropsThePacketWithoutANack) {
  recovery_.onSendRnrRequested(/*psn=*/7);

  EXPECT_EQ(recovery_.rnrDrops(), 1u);
  EXPECT_EQ(socket_.nackCalls, 0u);
}

} // namespace packsim
