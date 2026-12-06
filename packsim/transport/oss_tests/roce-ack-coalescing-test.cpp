/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstddef>
#include <cstdint>
#include <map>
#include <stdexcept>
#include <utility>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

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
    RoceTransportBase src(&simCtx_, srcId_, &nicCfg_, RoceTransportConfig{});
    RoceTransportBase dst(&simCtx_, dstId_, &dstNicCfg, dstRoceCfg_);
    Acks acks;
    src.setSendPacketFn([this, &src, &dst](const PacketPtr& pkt) {
      const auto it = extraDelayNs_.find(pkt.as<RocePacket>()->psn);
      const uint64_t extraNs = it == extraDelayNs_.end() ? 0 : it->second;
      src.onPacketSent(pkt, nullptr);
      simCtx_.schedule(
          Time::fromNs(kWireDelayNs + extraNs),
          &Transport::onPacketRcvd,
          &dst,
          pkt,
          nullptr);
      return true;
    });
    dst.setSendPacketFn([this, &src, &dst, &acks](const PacketPtr& pkt) {
      const RocePacket& roce = *pkt.as<RocePacket>();
      acks.emplace_back(roce.psn, roce.isCoalescedAck);
      lastAckArrivalNs_ = simCtx_.nowNs() + kWireDelayNs;
      return deliver(dst, src, pkt);
    });
    src.setOnPfcStateChangedCallback([](uint8_t, PfcState) {});
    dst.setOnPfcStateChangedCallback([](uint8_t, PfcState) {});
    src.setOnMessageAckedCallback(
        [this](Message*) { ackedNs_ = simCtx_.nowNs(); });
    dst.setOnMessageReceivedCallback([](Message*) {});
    Socket* const srcSocket = src.connect(dstId_, 1234, 0, 0);
    Socket* const dstSocket = dst.connect(srcId_, 2345, 0, 0);
    std::vector<Message> sends(sizesBytes.size());
    for (size_t i = 0; i < sends.size(); ++i) {
      sends[i].sizeBytes = sizesBytes[i];
      sends[i].srcIdx = srcId_;
      sends[i].dstIdx = dstId_;
    }
    std::vector<Message> recvs = sends;
    simCtx_.scheduleNow([srcSocket, dstSocket, &sends, &recvs] {
      for (size_t i = 0; i < sends.size(); ++i) {
        dstSocket->recv(&recvs[i]);
        srcSocket->send(&sends[i]);
      }
    });
    scheduler_.run(Time::fromNs(kRunLimitNs));
    srcRecvdAckPkts_ = *srcSocket->getStats().recvdAckPkts();
    return acks;
  }

  // The receiver's transport config.
  RoceTransportConfig dstRoceCfg_;

  // How much longer than kWireDelayNs the data packet with each PSN takes to
  // arrive, in ns; none for the rest.
  std::map<uint32_t, uint64_t> extraDelayNs_;
  // When the sender saw its last SEND acked, in ns.
  uint64_t ackedNs_{0};
  // When the receiver's last ACK reached the sender, in ns.
  uint64_t lastAckArrivalNs_{0};
  // The ACKs the sender received.
  int64_t srcRecvdAckPkts_{0};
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
