/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <stdexcept>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "packsim/if/gen-cpp2/workload_types.h"
#include "packsim/kernel/device-id.h"
#include "packsim/transport/transport.h"
#include "packsim/workloads/parallel_qp/channel.h"
#include "packsim/workloads/parallel_qp/params.h"

namespace packsim {

using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

// A channel of rank 0 to rank 1 whose messages are 128 KiB. Rank r's NIC k
// has the address {10 * (r + 1) + k}.
class ChannelNicTest : public ::testing::Test {
 protected:
  static constexpr uint32_t kMessageSizeBytes = 131072;
  static constexpr uint32_t kFirstLocalQPN = 100;
  static constexpr uint32_t kFirstRemoteQPN = 200;

  void SetUp() override {
    smcb_ = [this](Message* msg) { sentMsgs_.emplace_back(msg); };
    rmcb_ = [this](Message* msg) { postedRecvs_.emplace_back(msg); };
  }

  // The one field of the address of rank `rank`'s NIC `nicIdx`.
  static uint32_t getNicAddress(const uint32_t rank, const uint32_t nicIdx) {
    return 10 * (rank + 1) + nicIdx;
  }

  void setNumNics(const uint32_t rank, const uint32_t numNics) {
    auto& nicIds = rankToIdList_[rank];
    nicIds.clear();
    for (uint32_t nicIdx = 0; nicIdx < numNics; ++nicIdx) {
      nicIds.emplace_back(/*count=*/1, getNicAddress(rank, nicIdx));
    }
  }

  Channel& makeChannel(const uint32_t numQPsPerChannel) {
    std::vector<workload::thrift::QPNPair> qpList;
    qpList.reserve(numQPsPerChannel);
    for (uint32_t qpNum = 0; qpNum < numQPsPerChannel; ++qpNum) {
      auto& qpnPair = qpList.emplace_back();
      qpnPair.local() = kFirstLocalQPN + qpNum;
      qpnPair.remote() = kFirstRemoteQPN + qpNum;
    }
    const ChannelParams params{
        .smcb = smcb_,
        .rmcb = rmcb_,
        .numChannels = 1,
        .numQPsPerChannel = numQPsPerChannel,
        .messageSizeBytes = kMessageSizeBytes,
        .workloadId = 0,
        .workload = &workload_,
        .rankToIdList = rankToIdList_,
        .qpPairMap = qpPairMap_,
        .rank = 0,
    };
    return channel_.emplace(params, qpList);
  }

  // Send `sizeBytes` from rank 0 to rank 1, acknowledging every message in
  // the order the channel posts them, so each QP posts all of its messages.
  void sendAndAckAll(Channel& channel, const uint32_t sizeBytes) {
    channel.send(
        /*fromRank=*/0,
        /*toRank=*/1,
        sizeBytes,
        /*chunkId=*/0,
        /*channelId=*/0,
        /*sendDelayNs=*/0,
        /*writeImm=*/false,
        /*write=*/false,
        /*writeImmData=*/0);
    for (size_t i = 0; i < sentMsgs_.size(); ++i) {
      channel.requestAcked(sentMsgs_[i]);
    }
  }

  workload::thrift::Workload workload_;
  std::map<uint32_t, std::vector<std::vector<uint32_t>>> rankToIdList_;
  workload::thrift::QPNPairMapMap qpPairMap_;
  ChannelParams::SubmitMessageFn smcb_;
  ChannelParams::SubmitMessageFn rmcb_;
  std::optional<Channel> channel_;
  std::vector<Message*> sentMsgs_;
  std::vector<Message*> postedRecvs_;
};

TEST_F(ChannelNicTest, MessagesUseTheNicOfTheirQpAtBothRanks) {
  // Arrange
  setNumNics(/*rank=*/0, /*numNics=*/2);
  setNumNics(/*rank=*/1, /*numNics=*/2);
  Channel& channel = makeChannel(/*numQPsPerChannel=*/4);

  // Act
  sendAndAckAll(channel, /*sizeBytes=*/8 * kMessageSizeBytes);

  // Assert: QP q sends from rank 0's NIC q % 2 to rank 1's NIC q % 2, and so
  // does each message it posts once the one before is acknowledged.
  ASSERT_EQ(sentMsgs_.size(), 8);
  for (const Message* msg : sentMsgs_) {
    const uint32_t nicIdx = (msg->localQPN - kFirstLocalQPN) % 2;
    EXPECT_EQ(msg->endpointId, nicIdx);
    EXPECT_EQ(msg->dstEndpointId, nicIdx);
    EXPECT_EQ(
        msg->srcIdx,
        FlexDeviceId(std::vector<uint32_t>{getNicAddress(0, nicIdx)}));
    EXPECT_EQ(
        msg->dstIdx,
        FlexDeviceId(std::vector<uint32_t>{getNicAddress(1, nicIdx)}));
  }
}

TEST_F(ChannelNicTest, ReceivesUseTheNicOfTheirQpAtBothRanks) {
  // Arrange
  setNumNics(/*rank=*/0, /*numNics=*/2);
  setNumNics(/*rank=*/1, /*numNics=*/2);
  Channel& channel = makeChannel(/*numQPsPerChannel=*/4);

  // Act: post the receives of a transfer from rank 1 to rank 0.
  channel.recv(
      /*fromRank=*/1,
      /*toRank=*/0,
      /*sizeBytes=*/4 * kMessageSizeBytes,
      /*chunkId=*/0,
      /*channelId=*/0);

  // Assert: QP q receives from rank 1's NIC q % 2 on rank 0's NIC q % 2.
  ASSERT_EQ(postedRecvs_.size(), 4);
  for (const Message* msg : postedRecvs_) {
    const uint32_t nicIdx = (msg->localQPN - kFirstLocalQPN) % 2;
    EXPECT_EQ(msg->endpointId, nicIdx);
    EXPECT_EQ(msg->dstEndpointId, nicIdx);
    EXPECT_EQ(
        msg->srcIdx,
        FlexDeviceId(std::vector<uint32_t>{getNicAddress(1, nicIdx)}));
    EXPECT_EQ(
        msg->dstIdx,
        FlexDeviceId(std::vector<uint32_t>{getNicAddress(0, nicIdx)}));
  }
}

TEST_F(ChannelNicTest, RanksWithDifferentNicCountsAreRejected) {
  // Arrange
  setNumNics(/*rank=*/0, /*numNics=*/2);
  setNumNics(/*rank=*/1, /*numNics=*/1);
  Channel& channel = makeChannel(/*numQPsPerChannel=*/2);

  // Act + Assert
  EXPECT_THAT(
      [&] { sendAndAckAll(channel, /*sizeBytes=*/kMessageSizeBytes); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload 0: rank 0 has 2 NIC addresses in rankToIdList and rank 1 "
          "has 1, but a channel needs at least one, the same number at both "
          "ranks")));
}

using ChannelNicDeathTest = ChannelNicTest;

TEST_F(ChannelNicDeathTest, ASenderMissingFromRankToIdListAborts) {
  // Arrange
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  setNumNics(/*rank=*/1, /*numNics=*/2);
  Channel& channel = makeChannel(/*numQPsPerChannel=*/2);

  // Act + Assert
  EXPECT_DEATH(
      sendAndAckAll(channel, /*sizeBytes=*/kMessageSizeBytes),
      "Rank 0 not found in rankToIdList");
}

TEST_F(ChannelNicDeathTest, AReceiverMissingFromRankToIdListAborts) {
  // Arrange
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  setNumNics(/*rank=*/0, /*numNics=*/2);
  Channel& channel = makeChannel(/*numQPsPerChannel=*/2);

  // Act + Assert
  EXPECT_DEATH(
      sendAndAckAll(channel, /*sizeBytes=*/kMessageSizeBytes),
      "Rank 1 not found in rankToIdList");
}

TEST_F(ChannelNicTest, RanksWithoutNicAddressesAreRejected) {
  // Arrange
  setNumNics(/*rank=*/0, /*numNics=*/0);
  setNumNics(/*rank=*/1, /*numNics=*/0);
  Channel& channel = makeChannel(/*numQPsPerChannel=*/2);

  // Act + Assert
  EXPECT_THAT(
      [&] { sendAndAckAll(channel, /*sizeBytes=*/kMessageSizeBytes); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload 0: rank 0 has 0 NIC addresses in rankToIdList and rank 1 "
          "has 0, but a channel needs at least one")));
}

} // namespace packsim
