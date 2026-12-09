/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstddef>
#include <cstdint>
#include <iterator>
#include <map>
#include <optional>
#include <ostream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <folly/ConstexprMath.h>
#include <folly/container/F14Map.h>
#include <folly/container/HeterogeneousAccess.h>
#include <folly/lang/Hint.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/workload_types.h"
#include "packsim/kernel/device-id.h"
#include "packsim/transport/transport.h"
#include "packsim/workloads/parallel_qp/channel.h"
#include "packsim/workloads/parallel_qp/channel_manager.h"
#include "packsim/workloads/parallel_qp/params.h"

namespace packsim {

using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

namespace {

// A message a channel posts: the NIC it uses at both ranks, the index of its
// QP in the channel, and its size.
struct ChannelBlock {
  uint32_t nicIdx;
  uint32_t qpNum;
  uint32_t sizeBytes;

  bool operator==(const ChannelBlock&) const = default;
};

void PrintTo(const ChannelBlock& block, std::ostream* os) {
  *os << "{nic " << block.nicIdx << ", qp " << block.qpNum << ", "
      << block.sizeBytes << " B}";
}

// One transfer from rank 0 to rank 1 and the blocks it must be cut into.
struct NicSplitCase {
  std::string name;
  uint32_t sizeBytes;
  uint32_t numQPsPerChannel;
  uint32_t numNics;
  // Workload.nicWeightsPctMap entry of rank pair (0, 1), as building the
  // simulation fills it from nicWeightsPct; none for an even split.
  std::optional<std::vector<int16_t>> weightsPct;
  // In the order a transfer is cut into them.
  std::vector<ChannelBlock> expected;
};

void PrintTo(const NicSplitCase& nicSplitCase, std::ostream* os) {
  *os << nicSplitCase.name;
}

} // namespace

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

  void setNicWeightsPct(const std::vector<int16_t>& weightsPct) {
    (*workload_.nicWeightsPctMap())[0][1] = weightsPct;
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

  // Arrange the case's ranks, weights and channel.
  Channel& makeChannelFor(const NicSplitCase& nicSplitCase) {
    setNumNics(/*rank=*/0, nicSplitCase.numNics);
    setNumNics(/*rank=*/1, nicSplitCase.numNics);
    if (nicSplitCase.weightsPct.has_value()) {
      setNicWeightsPct(*nicSplitCase.weightsPct);
    }
    return makeChannel(nicSplitCase.numQPsPerChannel);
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

  static ChannelBlock toBlock(const Message& msg) {
    return {
        .nicIdx = msg.endpointId,
        .qpNum = msg.localQPN - kFirstLocalQPN,
        .sizeBytes = msg.sizeBytes};
  }

  // The messages each QP sent, in the order it sent them.
  std::map<uint32_t, std::vector<ChannelBlock>> getSentByQp() const {
    std::map<uint32_t, std::vector<ChannelBlock>> sentByQp;
    for (const Message* msg : sentMsgs_) {
      const auto block = toBlock(*msg);
      sentByQp[block.qpNum].emplace_back(block);
    }
    return sentByQp;
  }

  std::vector<ChannelBlock> getPostedRecvBlocks() const {
    std::vector<ChannelBlock> blocks;
    blocks.reserve(postedRecvs_.size());
    for (const Message* msg : postedRecvs_) {
      blocks.emplace_back(toBlock(*msg));
    }
    return blocks;
  }

  // Each QP sends its blocks in transfer order, so that is the order per QP.
  static std::map<uint32_t, std::vector<ChannelBlock>> groupByQp(
      const std::vector<ChannelBlock>& blocks) {
    std::map<uint32_t, std::vector<ChannelBlock>> blocksByQp;
    for (const auto& block : blocks) {
      blocksByQp[block.qpNum].emplace_back(block);
    }
    return blocksByQp;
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

class ChannelNicSplitTest : public ChannelNicTest,
                            public ::testing::WithParamInterface<NicSplitCase> {
};

TEST_P(ChannelNicSplitTest, SendCutsTheTransferAsTheReferenceModel) {
  // Arrange
  const auto& nicSplitCase = GetParam();
  Channel& channel = makeChannelFor(nicSplitCase);

  // Act
  sendAndAckAll(channel, nicSplitCase.sizeBytes);

  // Assert
  EXPECT_EQ(getSentByQp(), groupByQp(nicSplitCase.expected));
  EXPECT_TRUE(channel.hasSendCompleted());
}

TEST_P(ChannelNicSplitTest, RecvPostsTheBlocksTheSenderSends) {
  // Arrange
  const auto& nicSplitCase = GetParam();
  Channel& channel = makeChannelFor(nicSplitCase);

  // Act
  channel.recv(
      /*fromRank=*/0,
      /*toRank=*/1,
      nicSplitCase.sizeBytes,
      /*chunkId=*/0,
      /*channelId=*/0);

  // Assert
  EXPECT_EQ(getPostedRecvBlocks(), nicSplitCase.expected);
}

// The expected blocks come from a reference model written apart from the
// channel, in Python with the standard library, that follows NCCL v2.32-1's
// net_ib literally (src/transport/net_ib/p2p.cc, ncclIbMultiSend, with one QP
// per device; src/transport/net_ib/common.h, ncclIbComputeLbWeights):
//   - an even split weighs each of M devices 100 / M, the last one also
//     taking what that leaves of 100;
//   - a request of S bytes gives device d, in device order,
//       min(S - offset, DIVUP(DIVUP(S * w[d], 100), 128) * 128) bytes,
//     offset being what the devices before it took;
//   - a channel request (step) is M messages of channelMessageSizeBytes, the
//     last step what is left; block i of the transfer goes on QP i % N, which
//     uses NIC (i % N) % M, and a block of 0 bytes is not sent.
// So block k of every step lands on NIC k, and with M = 1 the blocks are
// messages of channelMessageSizeBytes on QP i % N, the last one shorter.
INSTANTIATE_TEST_SUITE_P(
    ReferenceModel,
    ChannelNicSplitTest,
    ::testing::Values(
        // Even weights [50, 50]: every message stays 128 KiB.
        NicSplitCase{
            .name = "EvenSplitTwoNicsTwoQps",
            .sizeBytes = 4 * 131072,
            .numQPsPerChannel = 2,
            .numNics = 2,
            .weightsPct = std::nullopt,
            .expected =
                {{0, 0, 131072},
                 {1, 1, 131072},
                 {0, 0, 131072},
                 {1, 1, 131072}}},
        // Half of the 100000 B last step is 50000 B, rounded up to 50048.
        NicSplitCase{
            .name = "EvenSplitShortLastStepRoundsUpTo128B",
            .sizeBytes = 2 * 262144 + 100000,
            .numQPsPerChannel = 2,
            .numNics = 2,
            .weightsPct = std::nullopt,
            .expected =
                {{0, 0, 131072},
                 {1, 1, 131072},
                 {0, 0, 131072},
                 {1, 1, 131072},
                 {0, 0, 50048},
                 {1, 1, 49952}}},
        // NIC 0's half of the 100 B last step rounds up past the whole step,
        // so it is capped at 100 B and NIC 1 sends nothing.
        NicSplitCase{
            .name = "EvenSplitTinyLastStepLeavesNicOneNothing",
            .sizeBytes = 262144 + 100,
            .numQPsPerChannel = 2,
            .numNics = 2,
            .weightsPct = std::nullopt,
            .expected = {{0, 0, 131072}, {1, 1, 131072}, {0, 0, 100}}},
        // Even weights over 3 NICs are [33, 33, 34]: 33% of the 384 KiB step
        // is 129761.28 B, rounded up to 129792, and NIC 2 takes the rest.
        NicSplitCase{
            .name = "ThreeNicsLastNicTakesLeftoverWeight",
            .sizeBytes = 3 * 131072,
            .numQPsPerChannel = 3,
            .numNics = 3,
            .weightsPct = std::nullopt,
            .expected = {{0, 0, 129792}, {1, 1, 129792}, {2, 2, 133632}}},
        // 42% of a 256 KiB step is 110100.48 B, rounded up to 110208.
        NicSplitCase{
            .name = "Weights42To58TwoQpsWithAShortLastStep",
            .sizeBytes = 2 * 262144 + 100000,
            .numQPsPerChannel = 2,
            .numNics = 2,
            .weightsPct = std::vector<int16_t>{42, 58},
            .expected =
                {{0, 0, 110208},
                 {1, 1, 151936},
                 {0, 0, 110208},
                 {1, 1, 151936},
                 {0, 0, 42112},
                 {1, 1, 57888}}},
        NicSplitCase{
            .name = "Weights33To67FourQpsWithAShortLastStep",
            .sizeBytes = 3 * 262144 + 50000,
            .numQPsPerChannel = 4,
            .numNics = 2,
            .weightsPct = std::vector<int16_t>{33, 67},
            .expected =
                {{0, 0, 86528},
                 {1, 1, 175616},
                 {0, 2, 86528},
                 {1, 3, 175616},
                 {0, 0, 86528},
                 {1, 1, 175616},
                 {0, 2, 16512},
                 {1, 3, 33488}}},
        NicSplitCase{
            .name = "Weights42To58EightQps",
            .sizeBytes = 4 * 262144,
            .numQPsPerChannel = 8,
            .numNics = 2,
            .weightsPct = std::vector<int16_t>{42, 58},
            .expected =
                {{0, 0, 110208},
                 {1, 1, 151936},
                 {0, 2, 110208},
                 {1, 3, 151936},
                 {0, 4, 110208},
                 {1, 5, 151936},
                 {0, 6, 110208},
                 {1, 7, 151936}}},
        // NIC 0's share of the 100 B last step rounds up past the whole step,
        // so NIC 1 gets nothing and sends nothing.
        NicSplitCase{
            .name = "TinyLastStepLeavesNicOneNothing",
            .sizeBytes = 262144 + 100,
            .numQPsPerChannel = 2,
            .numNics = 2,
            .weightsPct = std::vector<int16_t>{42, 58},
            .expected = {{0, 0, 110208}, {1, 1, 151936}, {0, 0, 100}}},
        NicSplitCase{
            .name = "OneNicKeepsMessagesOfChannelMessageSize",
            .sizeBytes = 2 * 131072 + 65536,
            .numQPsPerChannel = 2,
            .numNics = 1,
            .weightsPct = std::nullopt,
            .expected = {{0, 0, 131072}, {0, 1, 131072}, {0, 0, 65536}}}),
    [](const ::testing::TestParamInfo<NicSplitCase>& info) {
      return info.param.name;
    });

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

// Weights are per rank pair: rank 0's weights toward rank 2 leave its
// transfers to rank 1 split evenly.
TEST_F(ChannelNicTest, ARankPairWithoutWeightsSplitsEvenly) {
  // Arrange
  setNumNics(/*rank=*/0, /*numNics=*/2);
  setNumNics(/*rank=*/1, /*numNics=*/2);
  (*workload_.nicWeightsPctMap())[0][2] = {30, 70};
  Channel& channel = makeChannel(/*numQPsPerChannel=*/2);

  // Act
  sendAndAckAll(channel, /*sizeBytes=*/4 * kMessageSizeBytes);

  // Assert
  const std::map<uint32_t, std::vector<ChannelBlock>> expected{
      {0, {{0, 0, 131072}, {0, 0, 131072}}},
      {1, {{1, 1, 131072}, {1, 1, 131072}}}};
  EXPECT_EQ(getSentByQp(), expected);
}

// ChannelManager gives each of its numChannels channels an equal share of a
// message, the last channel the remainder, and each channel cuts its share
// over the NICs on its own: QP q of every channel uses NIC q % M. The expected
// blocks come from the same reference model, applied to each share.
class ChannelManagerNicTest : public ChannelNicTest {
 protected:
  static constexpr uint32_t kNumChannels = 2;
  static constexpr uint32_t kNumQPsPerChannel = 2;

  // Give rank pair (0, 1) the QPs of all kNumChannels channels.
  void addChannelQps() {
    for (uint32_t qpNum = 0; qpNum < kNumChannels * kNumQPsPerChannel;
         ++qpNum) {
      auto& qpnPair = qpPairMap_[0][1].emplace_back();
      qpnPair.local() = kFirstLocalQPN + qpNum;
      qpnPair.remote() = kFirstRemoteQPN + qpNum;
    }
  }
};

TEST_F(ChannelManagerNicTest, EachChannelCutsItsShareOverTheNics) {
  // Arrange: rank 0 sends rank 1 over 2 channels of 2 QPs, 2 NICs per rank.
  setNumNics(/*rank=*/0, /*numNics=*/2);
  setNumNics(/*rank=*/1, /*numNics=*/2);
  setNicWeightsPct({42, 58});
  addChannelQps();
  // Blocks by (channel, QP of the channel), copied when sent: the manager
  // frees each block once it is acknowledged, after rewriting the size of a
  // message's last one.
  std::map<std::pair<uint32_t, uint32_t>, std::vector<ChannelBlock>> sent;
  std::vector<Message*> toAck;
  smcb_ = [&](Message* msg) {
    const uint32_t qpNum =
        msg->localQPN - kFirstLocalQPN - msg->channelID * kNumQPsPerChannel;
    sent[{msg->channelID, qpNum}].emplace_back(
        msg->endpointId, qpNum, msg->sizeBytes);
    toAck.emplace_back(msg);
  };
  ChannelManager manager(
      ChannelParams{
          .smcb = smcb_,
          .rmcb = rmcb_,
          .numChannels = kNumChannels,
          .numQPsPerChannel = kNumQPsPerChannel,
          .messageSizeBytes = kMessageSizeBytes,
          .workloadId = 0,
          .workload = &workload_,
          .rankToIdList = rankToIdList_,
          .qpPairMap = qpPairMap_,
          .rank = 0});
  manager.setOnRequestAckedCallback([](Message*) {});
  manager.setOnRequestReceivedCallback([](Message*) {});

  // Act: shares of 362144 and 362145 B, each a 256 KiB step and a short one.
  manager.send(
      /*fromRank=*/0,
      /*toRank=*/1,
      /*sizeBytes=*/2 * (262144 + 100000) + 1,
      /*chunkId=*/0,
      /*sendDelayNs=*/0,
      /*writeImm=*/false,
      /*write=*/false,
      /*writeImmData=*/0);
  for (size_t i = 0; i < toAck.size(); ++i) {
    manager.requestAcked(toAck[i]);
  }

  // Assert
  const std::map<std::pair<uint32_t, uint32_t>, std::vector<ChannelBlock>>
      expected{
          {{0, 0}, {{0, 0, 110208}, {0, 0, 42112}}},
          {{0, 1}, {{1, 1, 151936}, {1, 1, 57888}}},
          {{1, 0}, {{0, 0, 110208}, {0, 0, 42112}}},
          {{1, 1}, {{1, 1, 151936}, {1, 1, 57889}}}};
  EXPECT_EQ(sent, expected);
}

} // namespace packsim
