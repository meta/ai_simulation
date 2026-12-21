/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <stddef.h>
#include <cstdint>
#include <limits>
#include <optional>
#include <stdexcept>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "packsim/transport/retransmit-queue.h"
#include "packsim/transport/roce-send-info.h"

using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

namespace packsim {

namespace {

RoceSendInfo makeSendInfo(
    const uint32_t psn,
    const uint32_t packetSize,
    const bool isLastPkt) {
  RoceSendInfo info;
  info.psn = psn;
  info.packetSize = packetSize;
  info.isLastPkt = isLastPkt;
  return info;
}

std::vector<uint32_t> psnsOf(const RetransmitBatch& batch) {
  std::vector<uint32_t> psns;
  psns.reserve(batch.packets.size());
  for (const auto& info : batch.packets) {
    psns.emplace_back(info.psn);
  }
  return psns;
}

class RetransmitQueueTest : public ::testing::Test {
 protected:
  // Queues PSNs 1-4 of 100 bytes each; PSN 2 and PSN 4 end a message.
  void SetUp() override {
    for (uint32_t psn = 1; psn <= 4; ++psn) {
      queue_.push(
          makeSendInfo(psn, /*packetSize=*/100, /*isLastPkt=*/psn % 2 == 0));
    }
  }

  RetransmitQueue queue_;
};

} // namespace

TEST_F(RetransmitQueueTest, PushLeavesNothingPending) {
  EXPECT_FALSE(queue_.hasPending());
  EXPECT_TRUE(queue_.takeBatch(/*quota=*/1000).packets.empty());
}

TEST_F(RetransmitQueueTest, RewindHandsOutFromTheIndexUpToTheQuota) {
  queue_.rewind(/*index=*/1, /*packetLimit=*/UINT32_MAX);

  const auto batch = queue_.takeBatch(/*quota=*/200);

  ASSERT_EQ(batch.packets.size(), 2u);
  EXPECT_EQ(psnsOf(batch), (std::vector<uint32_t>{2, 3}));
  EXPECT_EQ(batch.totalBytes, 200);
  EXPECT_TRUE(batch.packets.front().isRetransmit);
  EXPECT_FALSE(batch.packets.front().callbackOnSend);
  EXPECT_TRUE(batch.packets.back().callbackOnSend);
  EXPECT_TRUE(queue_.hasPending());
}

TEST_F(RetransmitQueueTest, PacketLimitCapsTheBatch) {
  queue_.rewind(/*index=*/0, /*packetLimit=*/1);

  EXPECT_EQ(
      psnsOf(queue_.takeBatch(/*quota=*/1000)), (std::vector<uint32_t>{1}));
  EXPECT_FALSE(queue_.hasPending());
}

TEST_F(RetransmitQueueTest, OversizedFirstPacketIsStillTaken) {
  queue_.rewind(/*index=*/0, /*packetLimit=*/UINT32_MAX);

  EXPECT_EQ(psnsOf(queue_.takeBatch(/*quota=*/50)), (std::vector<uint32_t>{1}));
}

TEST_F(RetransmitQueueTest, PopFrontKeepsTheCursorOnTheSamePacket) {
  queue_.rewind(/*index=*/2, /*packetLimit=*/UINT32_MAX);

  EXPECT_EQ(queue_.popFront().psn, 1);

  EXPECT_EQ(queue_.front().psn, 2);
  EXPECT_EQ(
      psnsOf(queue_.takeBatch(/*quota=*/1000)), (std::vector<uint32_t>{3, 4}));
}

TEST_F(RetransmitQueueTest, PushDropsAPendingRetransmission) {
  queue_.rewind(/*index=*/0, /*packetLimit=*/UINT32_MAX);

  queue_.push(makeSendInfo(/*psn=*/5, /*packetSize=*/100, /*isLastPkt=*/true));

  EXPECT_FALSE(queue_.hasPending());
}

TEST_F(RetransmitQueueTest, PopFrontOnAnEmptyQueueThrows) {
  for (int i = 0; i < 4; ++i) {
    queue_.popFront();
  }

  EXPECT_TRUE(queue_.empty());
  EXPECT_THAT(
      [this] { queue_.popFront(); },
      ThrowsMessage<std::runtime_error>(HasSubstr("nothing to pop")));
}

TEST_F(RetransmitQueueTest, PopAckedRemovesTheOldestPacket) {
  EXPECT_EQ(queue_.popAcked(/*psn=*/1).psn, 1u);
  EXPECT_EQ(queue_.front().psn, 2u);
}

TEST_F(RetransmitQueueTest, PopAckedOfAnotherPsnThrows) {
  EXPECT_THAT(
      [&] { queue_.popAcked(/*psn=*/2); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("Retransmit queue PSN mismatch: expected 2, got 1")));
}

TEST(RetransmitQueueSeqNumTest, SeqNumAfterIsTheNextMessage) {
  RoceSendInfo info = makeSendInfo(/*psn=*/1, /*packetSize=*/100, true);
  info.sequenceNum = 5;
  EXPECT_EQ(RetransmitQueue::seqNumAfter(info), 6u);
}

TEST(RetransmitQueueSeqNumTest, SeqNumAfterTheLastSequenceNumberThrows) {
  RoceSendInfo info = makeSendInfo(/*psn=*/1, /*packetSize=*/100, true);
  info.sequenceNum = std::numeric_limits<uint32_t>::max();
  EXPECT_THAT(
      [&] { RetransmitQueue::seqNumAfter(info); },
      ThrowsMessage<std::runtime_error>(HasSubstr("wrapped around")));
}

TEST(RetransmitQueueEmptyTest, PopAckedOnAnEmptyQueueThrows) {
  RetransmitQueue queue;
  EXPECT_THAT(
      [&] { queue.popAcked(/*psn=*/1); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("Retransmit queue empty during ACK processing")));
}

TEST_F(RetransmitQueueTest, CursorPastTheEndThrows) {
  queue_.rewind(/*index=*/5, /*packetLimit=*/UINT32_MAX);

  EXPECT_THAT(
      [this] { queue_.takeBatch(/*quota=*/1000); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("Retransmit pointer exceeds queue size")));
}

TEST_F(RetransmitQueueTest, FindsTheNewestPacketThatAsksForAnAck) {
  EXPECT_TRUE(queue_.anyAsksForAck());
  EXPECT_EQ(queue_.findNewestAskingForAck(), std::optional<size_t>{3});
}

TEST(RetransmitQueueNoAckTest, NoPacketAsksForAnAck) {
  RetransmitQueue queue;
  queue.push(makeSendInfo(/*psn=*/1, /*packetSize=*/100, /*isLastPkt=*/false));

  EXPECT_FALSE(queue.anyAsksForAck());
  EXPECT_EQ(queue.findNewestAskingForAck(), std::nullopt);
}

} // namespace packsim
