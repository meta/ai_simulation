/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <array>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <limits>
#include <map>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "packsim/if/gen-cpp2/nic_config_types.h"
#include "packsim/if/gen-cpp2/results_types.h"
#include "packsim/kernel/time.h"
#include "packsim/packet/pfc.h"
#include "packsim/packet/ptr/PacketPtr.h"
#include "packsim/packet/roce.h"
#include "packsim/transport/oss_tests/roce-transport-sim-fixture.h"
#include "packsim/transport/roce-base.h"
#include "packsim/transport/roce-constants.h"
#include "packsim/transport/transport.h"

namespace packsim {

using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

namespace {
// Payload bytes of one full packet.
constexpr auto kPacketBytes = static_cast<uint32_t>(kMaxRdmaPayload);
// The longest a loopback runs.
constexpr uint64_t kRunLimitNs = 10'000'000;
// The QPN (queue pair number) of both sockets, local and remote, at either NIC.
constexpr uint32_t kQpn = 0;
// How much longer than kWireDelayNs the second iteration's PSN 1 takes to
// arrive, in the tests where it holds back that queue pair's own ACK, in ns.
constexpr uint64_t kSecondPsn1DelayNs = 30'000;
// When the second iteration posts its SEND in the tests where the late ACK must
// arrive before it, in ns.
constexpr uint64_t kSecondPostAfterLateAckNs = 20'000;
// NicConfig.ackCoalescingFactor's default, which turns coalescing off.
constexpr int32_t kNoAckCoalescing = std::numeric_limits<int32_t>::max();
} // namespace

// One SEND between two RoCEv2 transports over a loopback wire.
class RoceAckCoalescingTest : public RoceTransportSimTest {
 protected:
  // Each ACK the receiver sent, in order: the PSN it acknowledges and whether
  // it is a coalesced ACK.
  using Acks = std::vector<std::pair<uint32_t, bool>>;

  /**
   * Send a SEND of each of @p sizesBytes, in order, and run the loopback. The
   * receiver keeps the default NicConfig.ackCoalescingFactor: it answers the
   * requests the sender's factor adds all the same.
   *
   * @param sizesBytes  Each SEND's size in bytes.
   * @param factor      The sender's NicConfig.ackCoalescingFactor.
   *
   * @return            The ACKs the receiver sent.
   */
  Acks send(const std::vector<uint32_t>& sizesBytes, const int32_t factor) {
    const packsim::thrift::NicConfig dstNicCfg = nicCfg_;
    nicCfg_.ackCoalescingFactor() = factor;
    RoceTransportBase src(&simCtx_, srcId_, &nicCfg_, roceCfg_);
    RoceTransportBase dst(&simCtx_, dstId_, &dstNicCfg, dstRoceCfg_);
    Acks acks;
    src.setSendPacketFn([this, &src, &dst](const PacketPtr& pkt) {
      const uint32_t psn = pkt.as<RocePacket>()->psn;
      dataSentNs_.try_emplace(psn, simCtx_.nowNs());
      const auto it = extraDelayNs_.find(psn);
      return deliver(src, dst, pkt, it == extraDelayNs_.end() ? 0 : it->second);
    });
    dst.setSendPacketFn([this, &src, &dst, &acks](const PacketPtr& pkt) {
      const RocePacket& roce = *pkt.as<RocePacket>();
      acks.emplace_back(roce.psn, roce.isCoalescedAck);
      lastAckArrivalNs_ = simCtx_.nowNs() + kWireDelayNs;
      if (roce.isCoalescedAck && !firstCoalescedAckArrivalNs_.has_value()) {
        firstCoalescedAckArrivalNs_ = lastAckArrivalNs_;
      }
      return deliver(dst, src, pkt);
    });
    src.setOnPfcStateChangedCallback([](uint8_t, PfcState) {});
    dst.setOnPfcStateChangedCallback([](uint8_t, PfcState) {});
    std::vector<Message> sends(sizesBytes.size() + postOnFirstAckBytes_.size());
    for (size_t i = 0; i < sends.size(); ++i) {
      sends[i].sizeBytes = i < sizesBytes.size()
          ? sizesBytes[i]
          : postOnFirstAckBytes_[i - sizesBytes.size()];
      sends[i].srcIdx = srcId_;
      sends[i].dstIdx = dstId_;
    }
    Socket* srcSocket = nullptr;
    src.setOnMessageAckedCallback([&, this](Message*) {
      if (ackedNs_ == 0) {
        for (size_t i = sizesBytes.size(); i < sends.size(); ++i) {
          srcSocket->send(&sends[i]);
        }
      }
      ackedNs_ = simCtx_.nowNs();
    });
    dst.setOnMessageReceivedCallback([](Message*) {});
    srcSocket = src.connect(dstId_, 1234, kQpn, kQpn);
    Socket* const dstSocket = dst.connect(srcId_, 2345, kQpn, kQpn);
    std::vector<Message> recvs = sends;
    simCtx_.scheduleNow([&] {
      for (Message& recv : recvs) {
        dstSocket->recv(&recv);
      }
      for (size_t i = 0; i < sizesBytes.size(); ++i) {
        srcSocket->send(&sends[i]);
      }
    });
    scheduler_.run(Time::fromNs(kRunLimitNs));
    srcRecvdAckPkts_ = *srcSocket->getStats().recvdAckPkts();
    return acks;
  }

  /**
   * Run two iterations of a DAG that sends one SEND each, as a node runs them:
   * the sender unregisters its queue pair (Transport::unregisterSocket) once
   * its SEND is acknowledged, or as its last packet leaves with
   * isSenderDoneOnLastPacket_, the receiver once it has the SEND, and the
   * second iteration finds queue pairs by the same numbers again.
   *
   * @param sizesBytes    Each iteration's SEND size in bytes.
   * @param secondPostNs  When the second iteration posts its SEND, in ns.
   * @param factor        The sender's NicConfig.ackCoalescingFactor.
   *
   * @return              Whether the second SEND was acknowledged.
   */
  bool sendTwoIterations(
      const std::array<uint32_t, 2>& sizesBytes,
      const uint64_t secondPostNs,
      const int32_t factor) {
    const packsim::thrift::NicConfig dstNicCfg = nicCfg_;
    nicCfg_.ackCoalescingFactor() = factor;
    RoceTransportBase src(&simCtx_, srcId_, &nicCfg_, roceCfg_);
    RoceTransportBase dst(&simCtx_, dstId_, &dstNicCfg, dstRoceCfg_);
    bool isFirstIteration = true;
    Socket* firstReceiver = nullptr;
    const auto endFirstIteration = [&] {
      isFirstIteration = false;
      src.unregisterSocket(dstId_, kQpn);
    };
    src.setSendPacketFn([&, this](const PacketPtr& pkt) {
      const RocePacket& roce = *pkt.as<RocePacket>();
      const auto& delaysNs =
          isFirstIteration ? extraDelayNs_ : secondExtraDelayNs_;
      const auto it = delaysNs.find(roce.psn);
      if (!isFirstIteration) {
        secondDataSentNs_.try_emplace(roce.psn, simCtx_.nowNs());
      } else if (isSenderDoneOnLastPacket_ && roce.isLastPkt()) {
        simCtx_.scheduleNow(endFirstIteration);
      }
      return deliver(src, dst, pkt, it == delaysNs.end() ? 0 : it->second);
    });
    dst.setSendPacketFn([&, this](const PacketPtr& pkt) {
      const bool isLate = !isFirstIteration &&
          pkt.as<RocePacket>()->conn == firstReceiver->getConnection();
      if (isLate && !lateAckArrivalNs_.has_value()) {
        lateAckArrivalNs_ =
            simCtx_.nowNs() + kWireDelayNs + lateAckExtraDelayNs_;
        lateAckPsn_ = pkt.as<RocePacket>()->psn;
        isLateAckCoalesced_ = pkt.as<RocePacket>()->isCoalescedAck;
      }
      return deliver(dst, src, pkt, isLate ? lateAckExtraDelayNs_ : 0);
    });
    src.setOnPfcStateChangedCallback([](uint8_t, PfcState) {});
    dst.setOnPfcStateChangedCallback([](uint8_t, PfcState) {});
    std::array<Message, 2> sends;
    for (size_t i = 0; i < sends.size(); ++i) {
      sends[i].sizeBytes = sizesBytes[i];
      sends[i].srcIdx = srcId_;
      sends[i].dstIdx = dstId_;
    }
    std::array<Message, 2> recvs = sends;
    bool isSecondAcked = false;
    src.setOnMessageAckedCallback([&, this](Message* msg) {
      if (msg == &sends[0]) {
        endFirstIteration();
        return;
      }
      isSecondAcked = true;
      secondAckedNs_ = simCtx_.nowNs();
    });
    dst.setOnMessageReceivedCallback([&](Message* msg) {
      if (msg == &recvs[0]) {
        dst.unregisterSocket(srcId_, kQpn);
      }
    });
    const auto post = [&](const size_t i) {
      Socket* const receiver = dst.findOrMakeSocket(srcId_, kQpn, kQpn);
      receiver->recv(&recvs[i]);
      src.findOrMakeSocket(dstId_, kQpn, kQpn)->send(&sends[i]);
      return receiver;
    };
    simCtx_.scheduleNow([&] { firstReceiver = post(0); });
    simCtx_.schedule(Time::fromNs(secondPostNs), [&] { post(1); });
    scheduler_.run(Time::fromNs(kRunLimitNs));
    const packsim::thrift::NicSummary summary = src.getNicStatsSummaryResults();
    auto roceV2Stats = summary.nicStats()->transport()->roceV2();
    srcStaleAckPkts_ =
        roceV2Stats.has_value() ? roceV2Stats->staleAckPkts().value_or(0) : 0;
    return isSecondAcked;
  }

  // The receiver's transport config.
  RoceTransportConfig dstRoceCfg_;
  // SENDs the sender posts from its first completion, as a collective does.
  std::vector<uint32_t> postOnFirstAckBytes_;

  // How much longer than kWireDelayNs the data packet with each PSN takes to
  // arrive, in ns; none for the rest. In sendTwoIterations, the first
  // iteration's packets only.
  std::map<uint32_t, uint64_t> extraDelayNs_;
  // The same for the second iteration's packets in sendTwoIterations.
  std::map<uint32_t, uint64_t> secondExtraDelayNs_;
  // How much longer than kWireDelayNs each packet takes that the first
  // iteration's receiver sends after the sender's first iteration ends, in ns.
  uint64_t lateAckExtraDelayNs_{0};
  // In sendTwoIterations, when the first packet the first iteration's receiver
  // sends after the sender's first iteration ends reaches the sender, in ns.
  std::optional<uint64_t> lateAckArrivalNs_;
  // That packet's PSN, and whether it is a coalesced ACK.
  uint32_t lateAckPsn_{0};
  bool isLateAckCoalesced_{false};
  // In sendTwoIterations, whether the sender's first iteration ends as its
  // SEND's last packet leaves instead of once the SEND is acknowledged, as a
  // rank ends whose workload does not wait for the ACK of a notification it
  // sent (WorkloadRank::notify, WorkloadRank::checkNotifyAcked).
  bool isSenderDoneOnLastPacket_{false};
  // When the sender saw the second iteration's SEND acknowledged, in ns.
  uint64_t secondAckedNs_{0};
  // The ACKs the sender dropped as another socket's
  // (RoceV2TransportStats.staleAckPkts).
  uint64_t srcStaleAckPkts_{0};
  // When the sender saw its last SEND acked, in ns.
  uint64_t ackedNs_{0};
  // When the receiver's last ACK reached the sender, in ns.
  uint64_t lastAckArrivalNs_{0};
  // The ACKs the sender received.
  int64_t srcRecvdAckPkts_{0};
  // When the first coalesced ACK reached the sender, in ns.
  std::optional<uint64_t> firstCoalescedAckArrivalNs_;
  // When the sender sent each data packet, by PSN, in ns.
  std::map<uint32_t, uint64_t> dataSentNs_;
  // The same for the second iteration's data packets in sendTwoIterations.
  std::map<uint32_t, uint64_t> secondDataSentNs_;
  // The sender's transport config.
  RoceTransportConfig roceCfg_;
};

// PSNs 4 and 8 ask for coalesced ACKs, and PSN 10 for the message's own.
TEST_F(RoceAckCoalescingTest, EveryFactorthPacketAsksForACumulativeAck) {
  const Acks acks = send({10 * kPacketBytes}, /*factor=*/4);

  const Acks expected{{5, true}, {9, true}, {10, false}};
  EXPECT_EQ(acks, expected);
}

// The SEND completes when its last packet's ACK arrives, the last of the three.
TEST_F(RoceAckCoalescingTest, ACoalescedAckCompletesNoMessage) {
  send({10 * kPacketBytes}, /*factor=*/4);

  EXPECT_EQ(ackedNs_, lastAckArrivalNs_);
  EXPECT_EQ(srcRecvdAckPkts_, 3);
}

// PSN 4's request waits for PSN 3, which arrives after the last packet.
TEST_F(RoceAckCoalescingTest, ARequestWaitsForThePacketsBelowIt) {
  nicCfg_.outofOrderPktSupport() = true;
  extraDelayNs_[3] = 10'000;

  const Acks acks = send({6 * kPacketBytes}, /*factor=*/4);

  const Acks expected{{6, false}, {7, true}};
  EXPECT_EQ(acks, expected);
}

// PSN 1 arrives late and completes the requests of PSNs 2 and 4 together; PSN
// 6's waits for PSN 5, which arrives later still. PSN 8 ends the message, so it
// asks for the message's own ACK.
TEST_F(RoceAckCoalescingTest, OneAckAnswersEveryRequestBelowTheFirstGap) {
  nicCfg_.outofOrderPktSupport() = true;
  extraDelayNs_[1] = 10'000;
  extraDelayNs_[5] = 20'000;

  const Acks acks = send({8 * kPacketBytes}, /*factor=*/2);

  const Acks expected{{8, false}, {5, true}, {9, true}};
  EXPECT_EQ(acks, expected);
}

// The receiver's Go-Back-N would defer the requests' ACKs.
TEST_F(RoceAckCoalescingTest, AReceiverWithGoBackNAborts) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  dstRoceCfg_.errorRecovery = RoceTransportConfig::ErrorRecovery::GO_BACK_N;

  EXPECT_DEATH(send({2 * kPacketBytes}, /*factor=*/2), "needs the receiver's");
}

// With a window of 2, PSN 3 waits for the ACK that PSN 2 asks for.
TEST_F(RoceAckCoalescingTest, AFullWindowWaitsForACoalescedAck) {
  roceCfg_.maxUnackedPktsPerQp = 2;

  send({4 * kPacketBytes}, /*factor=*/2);

  ASSERT_TRUE(firstCoalescedAckArrivalNs_.has_value());
  EXPECT_GE(dataSentNs_.at(3), *firstCoalescedAckArrivalNs_);
}

// The control for the test above.
TEST_F(RoceAckCoalescingTest, WithoutAWindowDataDoesNotWaitForAnAck) {
  send({4 * kPacketBytes}, /*factor=*/2);

  ASSERT_TRUE(firstCoalescedAckArrivalNs_.has_value());
  EXPECT_LT(dataSentNs_.at(3), *firstCoalescedAckArrivalNs_);
}

// PSNs 1 to 4 fill the window, and PSN 4, which asks for the coalesced ACK, is
// held back. The first SEND's ACK leaves no sent message unacknowledged, which
// frees that SEND's two packets long before the coalesced ACK arrives.
TEST_F(RoceAckCoalescingTest, TheAckOfTheLastSentMessageOpensTheWindow) {
  nicCfg_.outofOrderPktSupport() = true;
  extraDelayNs_[4] = 10'000;
  roceCfg_.maxUnackedPktsPerQp = 4;

  send({2 * kPacketBytes, 4 * kPacketBytes}, /*factor=*/4);

  ASSERT_TRUE(firstCoalescedAckArrivalNs_.has_value());
  EXPECT_LT(dataSentNs_.at(5), *firstCoalescedAckArrivalNs_);
}

// The coalesced ACK for PSN 2 covers every PSN up to it, so a window no larger
// than the factor empties at each request.
TEST_F(RoceAckCoalescingTest, AWindowAsSmallAsTheFactorDoesNotStall) {
  roceCfg_.maxUnackedPktsPerQp = 2;

  send({6 * kPacketBytes}, /*factor=*/2);

  EXPECT_GT(ackedNs_, 0U) << "the SEND never completed";
}

// The first SEND's ACK frees only its own two packets: the second SEND, still
// partly sent, stays unacknowledged, so PSN 7 waits for the coalesced ACK.
TEST_F(RoceAckCoalescingTest, APartlySentMessageStaysUnacknowledged) {
  nicCfg_.outofOrderPktSupport() = true;
  extraDelayNs_[4] = 10'000;
  roceCfg_.maxUnackedPktsPerQp = 4;

  send({2 * kPacketBytes, 8 * kPacketBytes}, /*factor=*/4);

  ASSERT_TRUE(firstCoalescedAckArrivalNs_.has_value());
  EXPECT_GE(dataSentNs_.at(7), *firstCoalescedAckArrivalNs_);
}

// Six 1-byte SENDs take a packet each, so a window of 2 lets PSN 5 go only
// after an ACK for PSN 3 or 4 has come back.
TEST_F(RoceAckCoalescingTest, AWindowCountsPacketsNotBytes) {
  roceCfg_.maxUnackedPktsPerQp = 2;

  send(std::vector<uint32_t>(6, 1), /*factor=*/2);

  EXPECT_GE(dataSentNs_.at(5), dataSentNs_.at(3) + 2 * kWireDelayNs);
}

// With out-of-order delivery the first SEND's ACK comes before its late PSN 1
// and frees it too, so PSNs 3 and 4 leave while PSN 1 is still on the wire.
TEST_F(RoceAckCoalescingTest, AnEarlyMessageAckAlsoFreesItsLatePackets) {
  nicCfg_.outofOrderPktSupport() = true;
  extraDelayNs_[1] = 10'000;
  roceCfg_.maxUnackedPktsPerQp = 2;

  send({2 * kPacketBytes, 2 * kPacketBytes}, /*factor=*/2);

  EXPECT_LT(dataSentNs_.at(4), dataSentNs_.at(1) + kWireDelayNs + 10'000);
}

// SEND A's completion posts B and C at once. A's ACK opens the window before
// the completion runs, so B and C leave together.
TEST_F(RoceAckCoalescingTest, AnAckOpensTheWindowBeforeItsCompletions) {
  roceCfg_.maxUnackedPktsPerQp = 2;
  postOnFirstAckBytes_ = {1, 1};

  send({1}, /*factor=*/2);

  EXPECT_LT(dataSentNs_.at(3), dataSentNs_.at(2) + 2 * kWireDelayNs);
}

// The first SEND's ACK comes back before its late PSN 3 arrives, and PSN 3 then
// answers PSN 4's request with a coalesced ACK for PSN 7, which reaches the
// sender after both queue pairs have left and before the second iteration
// posts. The second iteration's queue pair reuses their number and has sent
// nothing, so taking that ACK would leave it more PSNs acknowledged than sent.
TEST_F(RoceAckCoalescingTest, ACoalescedAckOfAnEarlierIterationOpensNoWindow) {
  nicCfg_.outofOrderPktSupport() = true;
  extraDelayNs_[3] = 10'000;
  roceCfg_.maxUnackedPktsPerQp = 8;

  EXPECT_TRUE(sendTwoIterations(
      {6 * kPacketBytes, 2 * kPacketBytes},
      /*secondPostNs=*/kSecondPostAfterLateAckNs,
      /*factor=*/4))
      << "the second iteration's SEND never completed";
  ASSERT_TRUE(lateAckArrivalNs_.has_value());
  EXPECT_LT(*lateAckArrivalNs_, kSecondPostAfterLateAckNs);
  EXPECT_EQ(lateAckPsn_, 7U);
  EXPECT_TRUE(isLateAckCoalesced_);
  EXPECT_EQ(srcStaleAckPkts_, 1U);
}

// The same coalesced ACK for PSN 7 comes back 10 us late instead, when the
// second iteration's queue pair has sent PSNs 1 to 8 and waits for the ACK its
// PSN 4 or 8 asks for, which its late PSN 1 holds back. The late ACK
// acknowledges none of those PSNs, so PSN 9 still waits for that ACK.
TEST_F(RoceAckCoalescingTest, ACoalescedAckOfAnEarlierIterationAcksNoNewPsn) {
  nicCfg_.outofOrderPktSupport() = true;
  extraDelayNs_[3] = 10'000;
  secondExtraDelayNs_[1] = kSecondPsn1DelayNs;
  lateAckExtraDelayNs_ = 10'000;
  roceCfg_.maxUnackedPktsPerQp = 8;

  ASSERT_TRUE(sendTwoIterations(
      {6 * kPacketBytes, 12 * kPacketBytes},
      /*secondPostNs=*/12'000,
      /*factor=*/4));
  ASSERT_TRUE(lateAckArrivalNs_.has_value());
  EXPECT_GT(*lateAckArrivalNs_, secondDataSentNs_.at(8));
  EXPECT_LT(*lateAckArrivalNs_, secondDataSentNs_.at(1) + kSecondPsn1DelayNs);
  EXPECT_EQ(lateAckPsn_, 7U);
  EXPECT_TRUE(isLateAckCoalesced_);
  EXPECT_GT(
      secondDataSentNs_.at(9), secondDataSentNs_.at(1) + kSecondPsn1DelayNs);
}

// The sender's first iteration ends as its SEND's last packet leaves. The ACK
// of that SEND comes back 10 us late, after both queue pairs have left and
// before the second iteration posts, and finds no queue pair under their
// number. The queue pair it opens has sent nothing, and the second iteration
// takes it over.
TEST_F(
    RoceAckCoalescingTest,
    AnAckOfAnEarlierIterationThatFindsNoQueuePairIsDropped) {
  isSenderDoneOnLastPacket_ = true;
  lateAckExtraDelayNs_ = 10'000;

  EXPECT_TRUE(sendTwoIterations(
      {kPacketBytes, kPacketBytes},
      /*secondPostNs=*/kSecondPostAfterLateAckNs,
      kNoAckCoalescing));
  ASSERT_TRUE(lateAckArrivalNs_.has_value());
  EXPECT_LT(*lateAckArrivalNs_, kSecondPostAfterLateAckNs);
  EXPECT_EQ(lateAckPsn_, 1U);
  EXPECT_FALSE(isLateAckCoalesced_);
  EXPECT_EQ(srcStaleAckPkts_, 1U);
}

// The same late ACK comes back while the second iteration's SEND, whose
// sequence number is 0 too, waits for its own ACK, which its late PSN 1 holds
// back. The late ACK completes nothing.
TEST_F(
    RoceAckCoalescingTest,
    AnAckOfAnEarlierIterationCompletesNoLaterMessage) {
  isSenderDoneOnLastPacket_ = true;
  lateAckExtraDelayNs_ = 10'000;
  secondExtraDelayNs_[1] = kSecondPsn1DelayNs;

  ASSERT_TRUE(sendTwoIterations(
      {kPacketBytes, kPacketBytes}, /*secondPostNs=*/5'000, kNoAckCoalescing));
  ASSERT_TRUE(lateAckArrivalNs_.has_value());
  EXPECT_GT(*lateAckArrivalNs_, secondDataSentNs_.at(1));
  EXPECT_LT(*lateAckArrivalNs_, secondDataSentNs_.at(1) + kSecondPsn1DelayNs);
  EXPECT_GT(secondAckedNs_, secondDataSentNs_.at(1) + kSecondPsn1DelayNs);
  EXPECT_EQ(srcStaleAckPkts_, 1U);
}

TEST_F(RoceAckCoalescingTest, AWindowWithoutAFactorIsRejected) {
  roceCfg_.maxUnackedPktsPerQp = 4;

  EXPECT_THAT(
      [&] { RoceTransportBase(&simCtx_, srcId_, &nicCfg_, roceCfg_); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "RoceV2TransportConfig.maxUnackedPktsPerQp 4 needs "
          "NicConfig.ackCoalescingFactor set and at most 4, got 2147483647")));
}

TEST_F(RoceAckCoalescingTest, AFactorAboveTheWindowIsRejected) {
  nicCfg_.ackCoalescingFactor() = 8;
  roceCfg_.maxUnackedPktsPerQp = 4;

  EXPECT_THAT(
      [&] { RoceTransportBase(&simCtx_, srcId_, &nicCfg_, roceCfg_); },
      ThrowsMessage<std::invalid_argument>(HasSubstr("at most 4, got 8")));
}

TEST_F(RoceAckCoalescingTest, AFactorBelowOneIsRejected) {
  nicCfg_.ackCoalescingFactor() = 0;

  EXPECT_THAT(
      [&] { RoceTransportBase(&simCtx_, srcId_, &nicCfg_, {}); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "NicConfig.ackCoalescingFactor must be at least 1, got 0")));
}

TEST_F(RoceAckCoalescingTest, AFactorWithCreditFlowControlIsRejected) {
  nicCfg_.ackCoalescingFactor() = 4;
  RoceTransportConfig roceCfg;
  roceCfg.creditFlowControl = true;

  EXPECT_THAT(
      [&] { RoceTransportBase(&simCtx_, srcId_, &nicCfg_, roceCfg); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "4 needs RoceV2TransportConfig.creditFlowControl off and "
          "no loss recovery")));
}

TEST_F(RoceAckCoalescingTest, AFactorWithGoBackNIsRejected) {
  nicCfg_.ackCoalescingFactor() = 4;
  RoceTransportConfig roceCfg;
  roceCfg.errorRecovery = RoceTransportConfig::ErrorRecovery::GO_BACK_N;

  EXPECT_THAT(
      [&] { RoceTransportBase(&simCtx_, srcId_, &nicCfg_, roceCfg); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "4 needs RoceV2TransportConfig.creditFlowControl off and "
          "no loss recovery")));
}

} // namespace packsim
