/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <set>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "packsim/kernel/duration.h"
#include "packsim/kernel/time.h"
#include "packsim/packet/pfc.h"
#include "packsim/packet/ptr/PacketPtr.h"
#include "packsim/packet/roce.h"
#include "packsim/transport/adp-retx-timeout-schedule.h"
#include "packsim/transport/oss_tests/roce-transport-sim-fixture.h"
#include "packsim/transport/roce-base.h"
#include "packsim/transport/transport.h"

using ::testing::AnyOf;

namespace packsim {

// Two RoCEv2 transports on a loopback wire, both running adaptive
// retransmission with a first timeout of 32 us (4 us << 3).
class RoceAdpRetxTest : public RoceTransportSimTest {
 protected:
  void SetUp() override {
    RoceTransportSimTest::SetUp();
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
   * Send one SEND of @p sizeBytes and run the loopback, dropping the first
   * copy of each data packet whose PSN is in droppedPsns_.
   *
   * @param sizeBytes  The SEND's size in bytes.
   *
   * @return           When the sender saw the SEND acknowledged, in ns; 0 if
   *                   it never was.
   */
  uint64_t send(const uint32_t sizeBytes) {
    RoceTransportBase src(&simCtx_, srcId_, &nicCfg_, roceCfg_);
    RoceTransportBase dst(&simCtx_, dstId_, &nicCfg_, roceCfg_);
    std::set<uint32_t> sentPsns;
    src.setSendPacketFn([&, this](const PacketPtr& pkt) {
      const uint32_t psn = pkt.as<RocePacket>()->psn;
      if (droppedPsns_.contains(psn) && sentPsns.insert(psn).second) {
        src.onPacketSent(pkt, nullptr);
        return true;
      }
      return deliver(src, dst, pkt);
    });
    dst.setSendPacketFn(wire(dst, src));
    src.setOnPfcStateChangedCallback([](uint8_t, PfcState) {});
    dst.setOnPfcStateChangedCallback([](uint8_t, PfcState) {});
    uint64_t ackedNs = 0;
    src.setOnMessageAckedCallback(
        [&, this](Message*) { ackedNs = simCtx_.nowNs(); });
    dst.setOnMessageReceivedCallback([](Message*) {});
    Message sendMsg;
    sendMsg.sizeBytes = sizeBytes;
    sendMsg.srcIdx = srcId_;
    sendMsg.dstIdx = dstId_;
    Message recvMsg = sendMsg;
    Socket* const srcSocket = src.connect(dstId_, 1234, 0, 0);
    Socket* const dstSocket = dst.connect(srcId_, 2345, 0, 0);
    simCtx_.scheduleNow([&] {
      dstSocket->recv(&recvMsg);
      srcSocket->send(&sendMsg);
    });
    scheduler_.run(Time::fromMs(1));
    retxPkts_ = *src.getNicStatsSummaryResults()
                     .nicStats()
                     ->transport()
                     ->roceV2()
                     ->retxPkts();
    return ackedNs;
  }

  RoceTransportConfig roceCfg_;
  // Data packets whose first copy the wire drops, by PSN.
  std::set<uint32_t> droppedPsns_;
  // Packets the sender retransmitted.
  uint64_t retxPkts_{0};
};

TEST_F(RoceAdpRetxTest, ALosslessSendCompletesWithoutRetransmission) {
  const uint64_t ackedNs = send(/*sizeBytes=*/16384);

  EXPECT_GT(ackedNs, 0u);
  EXPECT_LT(ackedNs, 32'000u);
  EXPECT_EQ(retxPkts_, 0u);
}

TEST_F(RoceAdpRetxTest, ALostPacketIsResentAfterTheFirstTimeout) {
  droppedPsns_ = {2};

  const uint64_t ackedNs = send(/*sizeBytes=*/16384);

  // Nothing is acknowledged until the timeout resends the whole message.
  EXPECT_GT(ackedNs, 32'000u);
  EXPECT_LT(ackedNs, 33'000u);
  EXPECT_EQ(retxPkts_, 4u);
}

// With three exponents in the initial window, the first timeout is one of
// 32, 64 and 128 us, and the resent message is acknowledged within 1 us.
TEST_F(RoceAdpRetxTest, TheFirstTimeoutComesFromTheInitialWindow) {
  roceCfg_.adpRetxProfile.initRangeSize = 3;
  droppedPsns_ = {2};

  const uint64_t ackedNs = send(/*sizeBytes=*/16384);

  EXPECT_THAT(ackedNs / 1'000, AnyOf(32u, 64u, 128u)) << ackedNs;
}

} // namespace packsim
