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
#include <set>
#include <utility>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "packsim/if/gen-cpp2/nic_config_types.h"
#include "packsim/if/gen-cpp2/transport_stats_types.h"
#include "packsim/kernel/duration.h"
#include "packsim/kernel/time.h"
#include "packsim/packet/pfc.h"
#include "packsim/packet/ptr/PacketPtr.h"
#include "packsim/packet/roce.h"
#include "packsim/transport/adp-retx-timeout-schedule.h"
#include "packsim/transport/oss_tests/roce-transport-sim-fixture.h"
#include "packsim/transport/roce-base.h"
#include "packsim/transport/roce-constants.h"
#include "packsim/transport/transport.h"

using ::testing::AnyOf;

namespace packsim {

// Two RoCEv2 transports on a loopback wire, both running adaptive
// retransmission with a first timeout of 32 us (4 us << 3).
class RoceAdpRetxTest : public RoceTransportSimTest {
 protected:
  void SetUp() override {
    RoceTransportSimTest::SetUp();
    dstNicCfg_ = nicCfg_;
    roceCfg_.errorRecovery = RoceTransportConfig::ErrorRecovery::ADP_RETX;
    roceCfg_.adpRetxProfile = AdpRetxTimeoutProfile{
        .timeBase = Duration::fromUs(4),
        .initLowBound = 3,
        .initRangeSize = 1,
        .ranges = {AdpRetxTimeoutRange{
            .lowBound = 3, .size = 2, .retryNum = 1}},
        .maxTimeout = Duration::fromMs(1),
        .qpTotalTimeout = true,
        .retryCnt = 7,
    };
  }

  /**
   * Send a SEND of each of @p sizesBytes, in order, and run the loopback. The
   * wire drops the first copy of each data packet whose PSN is in
   * droppedPsns_ and of each ACK in droppedAcks_, and every copy of each
   * data packet whose PSN is in alwaysDroppedPsns_.
   *
   * @param sizesBytes  Each SEND's size in bytes.
   *
   * @return            When the sender saw each SEND acknowledged, in ns; 0
   *                    for one it never saw acknowledged.
   */
  std::vector<uint64_t> send(const std::vector<uint32_t>& sizesBytes) {
    // The receiver sends no data, so it needs no window.
    RoceTransportConfig dstRoceCfg = roceCfg_;
    dstRoceCfg.maxUnackedPktsPerQp = 0;
    RoceTransportBase src(&simCtx_, srcId_, &nicCfg_, roceCfg_);
    RoceTransportBase dst(&simCtx_, dstId_, &dstNicCfg_, dstRoceCfg);
    std::set<uint32_t> droppedOnce;
    src.setSendPacketFn([&, this](const PacketPtr& pkt) {
      const uint32_t psn = pkt.as<RocePacket>()->psn;
      if (alwaysDroppedPsns_.contains(psn) ||
          (droppedPsns_.contains(psn) && droppedOnce.insert(psn).second)) {
        src.onPacketSent(pkt, nullptr);
        return true;
      }
      const auto delay = extraDelayNs_.find(psn);
      return deliver(
          src, dst, pkt, delay == extraDelayNs_.end() ? 0 : delay->second);
    });
    std::set<std::pair<uint32_t, bool>> ackDroppedOnce;
    dst.setSendPacketFn([&, this](const PacketPtr& pkt) {
      const RocePacket& roce = *pkt.as<RocePacket>();
      const std::pair<uint32_t, bool> ack{roce.psn, roce.isCoalescedAck};
      if (droppedAcks_.contains(ack) && ackDroppedOnce.insert(ack).second) {
        dst.onPacketSent(pkt, nullptr);
        return true;
      }
      return deliver(dst, src, pkt);
    });
    src.setOnPfcStateChangedCallback([](uint8_t, PfcState) {});
    dst.setOnPfcStateChangedCallback([](uint8_t, PfcState) {});
    std::vector<Message> sends(sizesBytes.size());
    for (size_t i = 0; i < sends.size(); ++i) {
      sends[i].sizeBytes = sizesBytes[i];
      sends[i].srcIdx = srcId_;
      sends[i].dstIdx = dstId_;
    }
    std::vector<Message> recvs = sends;
    std::vector<uint64_t> ackedNs(sends.size(), 0);
    src.setOnMessageAckedCallback([&, this](Message* msg) {
      ackedNs[static_cast<size_t>(msg - sends.data())] = simCtx_.nowNs();
    });
    dst.setOnMessageReceivedCallback([](Message*) {});
    Socket* const srcSocket = src.connect(dstId_, 1234, 0, 0);
    Socket* const dstSocket = dst.connect(srcId_, 2345, 0, 0);
    const auto postRecvs = [&] {
      for (Message& recv : recvs) {
        dstSocket->recv(&recv);
      }
    };
    simCtx_.scheduleNow([&] {
      if (recvPostDelayNs_ == 0) {
        postRecvs();
      }
      for (Message& sendMsg : sends) {
        srcSocket->send(&sendMsg);
      }
    });
    if (recvPostDelayNs_ > 0) {
      simCtx_.schedule(Duration::fromNs(recvPostDelayNs_), postRecvs);
    }
    scheduler_.run(Time::fromMs(1));
    const auto roceV2Stats =
        *src.getNicStatsSummaryResults().nicStats()->transport()->roceV2();
    retxPkts_ = *roceV2Stats.retxPkts();
    adpRetxStats_ =
        roceV2Stats.adpRetx().value_or(packsim::thrift::AdpRetxStats{});
    dstAdpRetxStats_ = dst.getNicStatsSummaryResults()
                           .nicStats()
                           ->transport()
                           ->roceV2()
                           ->adpRetx()
                           .value_or(packsim::thrift::AdpRetxStats{});
    return ackedNs;
  }

  // Coalesce ACKs every `factor` packets under a window of `window` packets.
  void coalesceAcks(const int32_t factor, const uint32_t window) {
    nicCfg_.ackCoalescingFactor() = factor;
    roceCfg_.maxUnackedPktsPerQp = window;
  }

  // The receiver's NIC config: no coalescing of its own.
  packsim::thrift::NicConfig dstNicCfg_;
  RoceTransportConfig roceCfg_;
  // Data packets whose first copy the wire drops, by PSN.
  std::set<uint32_t> droppedPsns_;
  // Data packets whose every copy the wire drops, by PSN.
  std::set<uint32_t> alwaysDroppedPsns_;
  // ACKs whose first copy the wire drops: the PSN and whether coalesced.
  std::set<std::pair<uint32_t, bool>> droppedAcks_;
  // How much longer than kWireDelayNs each data packet with these PSNs takes,
  // in ns.
  std::map<uint32_t, uint64_t> extraDelayNs_;
  // Packets the sender retransmitted.
  uint64_t retxPkts_{0};
  // The sender's and the receiver's adaptive retransmission counters.
  packsim::thrift::AdpRetxStats adpRetxStats_;
  packsim::thrift::AdpRetxStats dstAdpRetxStats_;
  // How long after the SENDs the receiver posts its receives, in ns.
  uint64_t recvPostDelayNs_{0};
};

// A SEND of 4 packets of kMaxRdmaPayload bytes each.
constexpr auto kFourPacketsBytes = static_cast<uint32_t>(4 * kMaxRdmaPayload);

TEST_F(RoceAdpRetxTest, ALosslessSendCompletesWithoutRetransmission) {
  const std::vector<uint64_t> ackedNs = send({kFourPacketsBytes});

  EXPECT_GT(ackedNs[0], 0u);
  EXPECT_LT(ackedNs[0], 32'000u);
  EXPECT_EQ(retxPkts_, 0u);
}

TEST_F(RoceAdpRetxTest, ALostPacketIsResentAfterTheFirstTimeout) {
  droppedPsns_ = {2};

  const std::vector<uint64_t> ackedNs = send({kFourPacketsBytes});

  // Nothing is acknowledged until the timeout resends the whole message.
  EXPECT_GT(ackedNs[0], 32'000u);
  EXPECT_LT(ackedNs[0], 33'000u);
  EXPECT_EQ(retxPkts_, 4u);
  EXPECT_EQ(*adpRetxStats_.timeouts(), 1u);
  EXPECT_EQ(*adpRetxStats_.maxUnackedPkts(), 4u);
  EXPECT_EQ(*adpRetxStats_.qpsFailed(), 0u);
}

// With three exponents in the initial window, the first timeout is one of
// 32, 64 and 128 us, and the resent message is acknowledged within 1 us.
TEST_F(RoceAdpRetxTest, TheFirstTimeoutComesFromTheInitialWindow) {
  roceCfg_.adpRetxProfile.initRangeSize = 3;
  droppedPsns_ = {2};

  const uint64_t ackedNs = send({kFourPacketsBytes})[0];

  EXPECT_THAT(ackedNs / 1'000, AnyOf(32u, 64u, 128u)) << ackedNs;
}

// The receive is posted 10 us late, so each of the SEND's 4 packets finds none:
// the receiver drops and counts them instead of sending an RNR NACK, and the
// timeout's resend completes the SEND.
TEST_F(RoceAdpRetxTest, ASendAheadOfItsReceiveIsDroppedThenResent) {
  recvPostDelayNs_ = 10'000;

  const std::vector<uint64_t> ackedNs = send({kFourPacketsBytes});

  EXPECT_GT(ackedNs[0], 32'000u);
  EXPECT_LT(ackedNs[0], 33'000u);
  EXPECT_EQ(*dstAdpRetxStats_.rnrDrops(), 4u);
}

// Every copy of PSN 2 is lost, so no ACK ever comes; the queue pair fails
// once its budget, a 64 us cap times two tries, runs out.
TEST_F(RoceAdpRetxTest, AQueuePairWithoutProgressFailsAfterItsBudget) {
  roceCfg_.adpRetxProfile.maxTimeout = Duration::fromUs(64);
  roceCfg_.adpRetxProfile.retryCnt = 2;
  alwaysDroppedPsns_ = {2};

  const std::vector<uint64_t> ackedNs = send({kFourPacketsBytes});

  EXPECT_EQ(ackedNs[0], 0u);
  EXPECT_EQ(*adpRetxStats_.qpsFailed(), 1u);
}

TEST_F(RoceAdpRetxTest, CoalescedAcksCarryAWindowedSend) {
  coalesceAcks(/*factor=*/4, /*window=*/8);

  const std::vector<uint64_t> ackedNs = send({8 * kFourPacketsBytes});

  EXPECT_GT(ackedNs[0], 0u);
  EXPECT_LT(ackedNs[0], 32'000u);
  EXPECT_EQ(retxPkts_, 0u);
}

// PSNs 1-8 fill the window and PSN 8 asks for the coalesced ACK that reads 9,
// every PSN below 9. Read as one less, it would leave PSN 16, the last, behind
// a full window with no ACK to come until a timeout.
TEST_F(RoceAdpRetxTest, ACoalescedAckOpensTheWholeWindow) {
  coalesceAcks(/*factor=*/8, /*window=*/8);

  const std::vector<uint64_t> ackedNs = send({4 * kFourPacketsBytes});

  EXPECT_GT(ackedNs[0], 0u);
  EXPECT_LT(ackedNs[0], 32'000u);
}

// With the window as large as the factor, PSNs 1-8 fill it and only the
// coalesced ACK of PSN 8 can open it. When that ACK is lost, the timeout
// resends PSNs 1-8; the receiver answers the duplicate request of PSN 8 with a
// plain ACK, which opens the window too.
TEST_F(RoceAdpRetxTest, APlainAckOpensTheWindowAfterALostCoalescedAck) {
  coalesceAcks(/*factor=*/8, /*window=*/8);
  droppedAcks_ = {{9, /*isCoalescedAck=*/true}};

  const std::vector<uint64_t> ackedNs = send({8 * kFourPacketsBytes});

  EXPECT_GT(ackedNs[0], 32'000u);
  EXPECT_GT(retxPkts_, 0u);
}

// The coalesced ACK of PSN 4 reads 5: it covers PSNs 1-4, which completes the
// first SEND (PSNs 1-3) whose own ACK is lost, and not the second (PSNs 4-5),
// whose last packet is lost until the timeout resends it.
TEST_F(RoceAdpRetxTest, ACoalescedAckCompletesEveryMessageBelowItsPsn) {
  coalesceAcks(/*factor=*/4, /*window=*/0);
  droppedPsns_ = {5};
  droppedAcks_ = {{3, /*isCoalescedAck=*/false}};

  const std::vector<uint64_t> ackedNs = send(
      {static_cast<uint32_t>(3 * kMaxRdmaPayload),
       static_cast<uint32_t>(2 * kMaxRdmaPayload)});

  EXPECT_GT(ackedNs[0], 0u);
  EXPECT_LT(ackedNs[0], 32'000u);
  EXPECT_GT(ackedNs[1], 32'000u);
}

// PSN 2 arrives 2 us after PSNs 3 and 4. With out-of-order support the
// receiver keeps them and acknowledges all four once PSN 2 is in.
TEST_F(RoceAdpRetxTest, OutOfOrderSupportKeepsPacketsPastALatePacket) {
  nicCfg_.outofOrderPktSupport() = true;
  dstNicCfg_.outofOrderPktSupport() = true;
  extraDelayNs_ = {{2, 2'000}};

  const std::vector<uint64_t> ackedNs = send({kFourPacketsBytes});

  EXPECT_GT(ackedNs[0], 0u);
  EXPECT_LT(ackedNs[0], 32'000u);
  EXPECT_EQ(retxPkts_, 0u);
}

// The same, delivered in order: the receiver drops PSNs 3 and 4 and the
// timeout resends them.
TEST_F(RoceAdpRetxTest, InOrderDeliveryResendsPacketsPastALatePacket) {
  extraDelayNs_ = {{2, 2'000}};

  const std::vector<uint64_t> ackedNs = send({kFourPacketsBytes});

  EXPECT_GT(ackedNs[0], 32'000u);
  EXPECT_GT(retxPkts_, 0u);
}

} // namespace packsim
