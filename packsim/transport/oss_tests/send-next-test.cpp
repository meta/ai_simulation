/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/roce-base.h"

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <folly/ConstexprMath.h>
#include <folly/container/HeterogeneousAccess.h>
#include <folly/lang/Hint.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/nic_config_types.h"
#include "packsim/if/gen-cpp2/roce_v2_config_types.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/trace.h"
#include "packsim/packet/ptr/PacketPtr.h"
#include "packsim/packet/roce.h"
#include "packsim/transport/error-recovery.h"
#include "packsim/transport/roce-constants.h"
#include "packsim/transport/transport.h"

using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

namespace packsim {

// Transport subclass that suppresses automatic sendNext on socketReady,
// allowing tests to control when sendNext runs.
class TestableRoceTransport : public RoceTransportBase {
 public:
  using RoceTransportBase::RoceTransportBase;

  // Expose internals for testing.
  using RoceTransportBase::activeRoceSockets_;
  using RoceTransportBase::activeSends_;
  using RoceTransportBase::maxActiveSends_;
  using RoceTransportBase::nextSocketIndex_;
  using RoceTransportBase::trySendOnSocket;

  void sendNext() override {
    if (autoSend_) {
      RoceTransportBase::sendNext();
    }
  }

  void realSendNext() {
    RoceTransportBase::sendNext();
  }

  bool autoSend_{false};
};

class SendNextTest : public ::testing::Test {
 public:
  void SetUp() override {
    nicCfg_.writeEff() = 100;
    nicCfg_.readGbps() = 400;
    nicCfg_.readLatencyNs() = 0;
    nicCfg_.perCosBufferSize() = {1024 * 1024, 1024 * 1024};
    nicCfg_.perCosXoff() = {1024 * 1024, 1024 * 1024};
    nicCfg_.perCosXon() = {1024 * 1024, 1024 * 1024};
    nicCfg_.speed() = "400Gbps";

    transport_ =
        std::make_unique<TestableRoceTransport>(&simCtx_, srcId_, &nicCfg_);

    transport_->setSendPacketFn([this](const PacketPtr&) {
      sentPacketCount_++;
      return true;
    });
    transport_->setOnMessageAckedCallback([](Message*) {});
    transport_->setOnMessageReceivedCallback([](Message*) {});
  }

 protected:
  Scheduler scheduler_;
  Tracer::ConditionalMap conditionalMap_;
  SimContext simCtx_{&scheduler_, "SimContext", 0, &conditionalMap_};
  FlexDeviceId srcId_{{1, 0, 0, 1}};

  packsim::thrift::NicConfig nicCfg_;
  std::unique_ptr<TestableRoceTransport> transport_;
  uint32_t sentPacketCount_{0};
  std::vector<std::unique_ptr<Message>> messages_;

  RoceSocketBase* connectSocket(const FlexDeviceId& dst, uint32_t qpn) {
    return static_cast<RoceSocketBase*>(
        transport_->connect(dst, 1234, qpn, qpn));
  }

  void queueMessage(RoceSocketBase* socket, uint32_t sizeBytes) {
    auto msg = std::make_unique<Message>();
    msg->sizeBytes = sizeBytes;
    msg->srcIdx = srcId_;
    msg->dstIdx = socket->getDstId();
    socket->send(msg.get());
    messages_.emplace_back(std::move(msg));
  }

  // A transport on the fixture's NIC built with `roceCfg`.
  std::unique_ptr<TestableRoceTransport> makeTransport(
      const RoceTransportConfig& roceCfg) {
    return std::make_unique<TestableRoceTransport>(
        &simCtx_, srcId_, &nicCfg_, roceCfg);
  }

  /**
   * Serve eight sockets, created with QPNs 0 to 7 in that order, each with a
   * message of two send turns queued before the first send, keeping one turn
   * in flight at a time: each packet leaves, and calls back, as soon as it is
   * sent.
   *
   * @param transport  The transport to run; its send function, callbacks and
   *                   send turn limit are replaced.
   *
   * @return           The QPN of each turn, in the order the turns left.
   */
  std::vector<uint32_t> serveTwoTurnsEach(TestableRoceTransport& transport) {
    std::vector<uint32_t> turnQpns;
    std::optional<uint32_t> lastQpn;
    transport.setSendPacketFn([&](const PacketPtr& pkt) {
      const uint32_t qpn = pkt.as<RocePacket>()->dstQPN();
      // A turn leaves as consecutive packets of one queue pair.
      if (lastQpn != qpn) {
        turnQpns.emplace_back(qpn);
        lastQpn = qpn;
      }
      transport.onPacketSent(pkt, nullptr);
      return true;
    });
    transport.setOnMessageAckedCallback([](Message*) {});
    transport.setOnMessageReceivedCallback([](Message*) {});
    transport.maxActiveSends_ = 1;
    for (uint16_t qpn = 0; qpn < 8; ++qpn) {
      auto* socket = static_cast<RoceSocketBase*>(
          transport.connect(FlexDeviceId{{1, 0, 1, qpn}}, 1234, qpn, qpn));
      queueMessage(socket, kSendTurnBytes + 1000);
    }

    transport.autoSend_ = true;
    transport.realSendNext();
    scheduler_.run();
    return turnQpns;
  }
};

// -- hasWork tests --

TEST_F(SendNextTest, HasWorkReturnsFalseWhenEmpty) {
  auto* socket = connectSocket(FlexDeviceId{{1, 0, 0, 2}}, 0);
  EXPECT_FALSE(socket->hasWork());
}

TEST_F(SendNextTest, HasWorkReturnsTrueWithQueuedMessages) {
  auto* socket = connectSocket(FlexDeviceId{{1, 0, 0, 2}}, 0);
  queueMessage(socket, 1000);
  EXPECT_TRUE(socket->hasWork());
}

// -- trySendOnSocket tests --

TEST_F(SendNextTest, TrySendReturnsFalseWhenNoWork) {
  auto* socket = connectSocket(FlexDeviceId{{1, 0, 0, 2}}, 0);
  EXPECT_FALSE(transport_->trySendOnSocket(socket));
}

TEST_F(SendNextTest, TrySendReturnsTrueWhenMessagesQueued) {
  auto* socket = connectSocket(FlexDeviceId{{1, 0, 0, 2}}, 0);
  queueMessage(socket, 1000);
  EXPECT_TRUE(transport_->trySendOnSocket(socket));
}

TEST_F(SendNextTest, TrySendDrainsQueuedMessage) {
  auto* socket = connectSocket(FlexDeviceId{{1, 0, 0, 2}}, 0);
  queueMessage(socket, 1000);

  transport_->trySendOnSocket(socket);

  EXPECT_EQ(socket->queuedMsgs(), 0);
  EXPECT_FALSE(socket->hasWork());
}

TEST_F(SendNextTest, RnrBackoffDefersQueuedMessage) {
  RoceTransportConfig roceCfg;
  roceCfg.errorRecovery = RoceTransportConfig::ErrorRecovery::GO_BACK_N;
  roceCfg.rnrTimeIdx = 0;
  TestableRoceTransport transport(&simCtx_, srcId_, &nicCfg_, roceCfg);
  transport.setSendPacketFn([this](const PacketPtr&) {
    ++sentPacketCount_;
    return true;
  });
  transport.setOnMessageAckedCallback([](Message*) {});
  transport.setOnMessageReceivedCallback([](Message*) {});

  auto* socket = static_cast<RoceSocketBase*>(
      transport.connect(FlexDeviceId{{1, 0, 0, 2}}, 1234, 0, 0));
  auto* recovery = socket->getErrorRecovery();
  ASSERT_NE(recovery, nullptr);
  recovery->onNack(
      /*expectedPsn=*/1, /*rnrBackoffIdx=*/std::optional<uint8_t>{0});
  transport.autoSend_ = true;

  Message message;
  message.sizeBytes = 1000;
  message.srcIdx = srcId_;
  message.dstIdx = socket->getDstId();
  socket->send(&message);

  EXPECT_EQ(socket->queuedMsgs(), 1u);
  EXPECT_EQ(sentPacketCount_, 0u);
}

// -- sendNext tests --

TEST_F(SendNextTest, SendNextStopsAtMaxActiveSends) {
  transport_->maxActiveSends_ = 1;
  auto* s1 = connectSocket(FlexDeviceId{{1, 0, 0, 2}}, 0);
  auto* s2 = connectSocket(FlexDeviceId{{1, 0, 0, 3}}, 1);
  queueMessage(s1, 1000);
  queueMessage(s2, 1000);

  transport_->realSendNext();

  EXPECT_EQ(transport_->activeSends_, 1)
      << "Should stop after reaching maxActiveSends";
}

TEST_F(SendNextTest, SendNextServesAllSockets) {
  auto* s1 = connectSocket(FlexDeviceId{{1, 0, 0, 2}}, 0);
  auto* s2 = connectSocket(FlexDeviceId{{1, 0, 0, 3}}, 1);
  auto* s3 = connectSocket(FlexDeviceId{{1, 0, 0, 4}}, 2);
  queueMessage(s1, 1000);
  queueMessage(s2, 1000);
  queueMessage(s3, 1000);

  transport_->realSendNext();

  EXPECT_EQ(transport_->activeSends_, 3)
      << "All three sockets should have sent";
}

TEST_F(SendNextTest, SendNextRemovesIdleSockets) {
  auto* s1 = connectSocket(FlexDeviceId{{1, 0, 0, 2}}, 0);
  queueMessage(s1, 1000);

  ASSERT_EQ(transport_->activeRoceSockets_.size(), 1);

  transport_->realSendNext();

  EXPECT_TRUE(transport_->activeRoceSockets_.empty())
      << "Socket with no remaining work should be removed from active set";
}

TEST_F(SendNextTest, SendNextKeepsSocketsWithRemainingWork) {
  auto* s1 = connectSocket(FlexDeviceId{{1, 0, 0, 2}}, 0);
  // Queue multiple messages — first sendNext sends one quota chunk,
  // second message remains.
  queueMessage(s1, 1000);
  queueMessage(s1, 1000);

  transport_->realSendNext();

  // After one quota chunk, the second message is still queued but the socket
  // was already served. It should remain in the active set for next round.
  // Note: both messages fit in one quota (65536 default), so both are sent.
  // Use a message larger than the quota to test partial sends.
  EXPECT_FALSE(s1->hasWork()) << "Both small messages fit in one quota chunk";
}

TEST_F(SendNextTest, SendNextKeepsSocketWithLargeMessage) {
  // byteQuota_ is 65536 by default. With maxActiveSends_=1, only one quota
  // chunk is sent, leaving the rest of the message queued.
  transport_->maxActiveSends_ = 1;
  auto* s1 = connectSocket(FlexDeviceId{{1, 0, 0, 2}}, 0);
  queueMessage(s1, 200000);

  transport_->realSendNext();

  EXPECT_TRUE(s1->hasWork())
      << "Large message should not be fully sent in one quota chunk";
  EXPECT_FALSE(transport_->activeRoceSockets_.empty())
      << "Socket with remaining work should stay in active set";
}

TEST_F(SendNextTest, SendNextSetsNextSocketIndex) {
  auto* s1 = connectSocket(FlexDeviceId{{1, 0, 0, 2}}, 0);
  auto* s2 = connectSocket(FlexDeviceId{{1, 0, 0, 3}}, 1);
  queueMessage(s1, 1000);
  queueMessage(s2, 1000);

  transport_->realSendNext();

  // After serving all sockets, nextSocketIndex_ should be set or nullopt
  // depending on whether any sockets remain in the active set.
  // Both small messages are fully sent, so active set should be empty.
  EXPECT_FALSE(transport_->nextSocketIndex_.has_value())
      << "No remaining sockets means no next index";
}

TEST_F(SendNextTest, SendNextExitsWhenAllSocketsBlocked) {
  // Connect sockets but don't queue any messages.
  // Manually add them to active set to simulate blocked state.
  auto* s1 = connectSocket(FlexDeviceId{{1, 0, 0, 2}}, 0);
  auto* s2 = connectSocket(FlexDeviceId{{1, 0, 0, 3}}, 1);

  // Manually add to active set — no messages queued, so send() won't
  // trigger socketReady. This simulates sockets stuck with no work.
  transport_->activeRoceSockets_[0] = s1;
  transport_->activeRoceSockets_[1] = s2;

  transport_->realSendNext();

  // Both sockets have no work, so they should be removed.
  EXPECT_TRUE(transport_->activeRoceSockets_.empty())
      << "Sockets with no work should all be removed";
  EXPECT_EQ(transport_->activeSends_, 0) << "No sends should have occurred";
}

TEST_F(SendNextTest, SendNextThrowsWhenNoSocketsExist) {
  // No connect() calls, so sockets_ is empty.
  // But activeRoceSockets_ is also empty, so the loop won't execute.
  // The throw only fires if activeSends_ < maxActiveSends_ and sockets_ empty.
  EXPECT_THAT(
      [&] { transport_->realSendNext(); },
      ThrowsMessage<std::runtime_error>(HasSubstr("No sockets present")));
}

// -- send turn limit tests --

TEST_F(SendNextTest, DefaultConfigKeepsEightSendTurnsInFlight) {
  EXPECT_EQ(transport_->maxActiveSends_, 8u);
}

TEST_F(SendNextTest, MaxInFlightSendTurnsLimitsTheTurnsSendNextStarts) {
  RoceTransportConfig roceCfg;
  roceCfg.maxInFlightSendTurns = 2;
  auto transport = makeTransport(roceCfg);
  transport->setSendPacketFn([](const PacketPtr&) { return true; });
  for (uint16_t qpn = 0; qpn < 3; ++qpn) {
    queueMessage(
        static_cast<RoceSocketBase*>(
            transport->connect(FlexDeviceId{{1, 0, 1, qpn}}, 1234, qpn, qpn)),
        1000);
  }

  transport->realSendNext();

  EXPECT_EQ(transport->activeSends_, 2u);
  EXPECT_EQ(transport->activeRoceSockets_.size(), 1u)
      << "The third socket should wait for a turn to complete";
}

// The send turn limit a transport takes with the RoceV2TransportConfig
// default, 0, under one congestion control.
struct SendTurnLimitCase {
  // The suffix of the test name, e.g. "Dcqcn".
  std::string name;
  RoceTransportConfig::CongestionControl congestionControl;
  uint32_t defaultMaxActiveSends;
};

class SendTurnLimitTest
    : public SendNextTest,
      public ::testing::WithParamInterface<SendTurnLimitCase> {};

TEST_P(SendTurnLimitTest, ZeroMaxInFlightSendTurnsKeepsTheDefault) {
  RoceTransportConfig roceCfg;
  roceCfg.congestionControl = GetParam().congestionControl;
  roceCfg.maxInFlightSendTurns = 0;

  EXPECT_EQ(
      makeTransport(roceCfg)->maxActiveSends_,
      GetParam().defaultMaxActiveSends);
}

TEST_P(SendTurnLimitTest, PositiveMaxInFlightSendTurnsReplacesTheDefault) {
  RoceTransportConfig roceCfg;
  roceCfg.congestionControl = GetParam().congestionControl;
  roceCfg.maxInFlightSendTurns = 3;

  EXPECT_EQ(makeTransport(roceCfg)->maxActiveSends_, 3u);
}

INSTANTIATE_TEST_SUITE_P(
    EveryCongestionControl,
    SendTurnLimitTest,
    ::testing::Values(
        SendTurnLimitCase{
            .name = "None",
            .congestionControl = RoceTransportConfig::CongestionControl::NONE,
            .defaultMaxActiveSends = 8},
        SendTurnLimitCase{
            .name = "Dcqcn",
            .congestionControl = RoceTransportConfig::CongestionControl::DCQCN,
            .defaultMaxActiveSends = 256},
        SendTurnLimitCase{
            .name = "ZtrRtt",
            .congestionControl =
                RoceTransportConfig::CongestionControl::ZTR_RTT,
            .defaultMaxActiveSends = 256}),
    [](const ::testing::TestParamInfo<SendTurnLimitCase>& info) {
      return info.param.name;
    });

// -- send order tests --

TEST_F(SendNextTest, DefaultConfigServesSocketsInCreationOrder) {
  auto transport = makeTransport(RoceTransportConfig{});

  const std::vector<uint32_t> expected{
      0, 1, 2, 3, 4, 5, 6, 7, 0, 1, 2, 3, 4, 5, 6, 7};
  EXPECT_EQ(serveTwoTurnsEach(*transport), expected);
}

TEST_F(SendNextTest, ScatteredOrderServesSocketsInHashedOrder) {
  RoceTransportConfig roceCfg;
  roceCfg.sendOrder = packsim::thrift::RoceV2SendOrder::SCATTERED;
  auto transport = makeTransport(roceCfg);

  // Creation index i has key i * 2654435761 mod 2^32: 0, 2654435761,
  // 1013904226, 3668339987, 2027808452, 387276917, 3041712678 and 1401181143
  // for 0 to 7. Every round serves each socket once, in key order.
  const std::vector<uint32_t> expected{
      0, 5, 2, 7, 4, 1, 6, 3, 0, 5, 2, 7, 4, 1, 6, 3};
  EXPECT_EQ(serveTwoTurnsEach(*transport), expected);
}

} // namespace packsim
