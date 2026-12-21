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

#include "packsim/kernel/duration.h"
#include "packsim/transport/adp-retx-timeout-schedule.h"
#include "packsim/transport/adp-retx.h"
#include "packsim/transport/error-recovery.h"
#include "packsim/transport/roce-send-info.h"

using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

namespace packsim {

namespace {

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
// try each.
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

  const AdpRetxTimeoutProfile profile_{makeProfile()};
  AdpRetx recovery_{profile_, /*initExponent=*/0};
};

TEST_F(AdpRetxTest, AckBeforeAnyMessageEndsIsStale) {
  EXPECT_TRUE(recovery_.onAck(/*psn=*/1).isStale);
}

TEST_F(AdpRetxTest, AckReturnsTheCumulativeCompletionWatermark) {
  const AckResult result = recovery_.onAck(/*psn=*/3);

  EXPECT_FALSE(result.isStale);
  EXPECT_EQ(result.nextIncompleteSeqNum, 12u);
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

TEST_F(AdpRetxTest, AckPsnIsCumulative) {
  EXPECT_EQ(
      recovery_.adjustAckPsn(/*requestedAckPsn=*/3, /*expectedPsn=*/6), 5u);
}

TEST_F(AdpRetxTest, NackIsIgnored) {
  recovery_.onNack(/*expectedPsn=*/1, /*rnrBackoffIdx=*/std::nullopt);

  EXPECT_FALSE(recovery_.hasRetransmitPending());
}

} // namespace packsim
