/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "packsim/if/gen-cpp2/config_types.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/duration.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/link-layer/eth-port.h"
#include "packsim/packet/roce-rtt-probe.h"
#include "packsim/packet/roce.h"
#include "packsim/transport/congestion-control.h"
#include "packsim/transport/roce-base.h"

namespace packsim {
namespace {

constexpr int32_t kBufferBytes = 1024 * 1024;
constexpr uint16_t kUdpPort = 1234;
constexpr uint32_t kSenderQpn = 1;
constexpr uint32_t kReceiverQpn = 2;
// Four packets of the largest RoCE payload.
constexpr uint32_t kMessageBytes = 4 * 4096;

using ::testing::ElementsAre;

// A transport that does not send on socketReady(), so that each test drives
// its sockets' send turns and delivers their packets itself.
class TestRoceTransport final : public RoceTransportBase {
 public:
  using RoceTransportBase::RoceTransportBase;
  void sendNext() override {}
};

// A socket whose RTT probes and echoes a test can build.
class TestRoceSocket final : public RoceSocketBase {
 public:
  using RoceSocketBase::makeRttProbePacket;
  using RoceSocketBase::RoceSocketBase;
};

// Grants each turn up to `quota` bytes, and records what the socket reports
// about its probes.
class ProbingCongestionControl final : public CongestionControl {
 public:
  explicit ProbingCongestionControl(const size_t quota) : quota_(quota) {}

  size_t adjustQuota(const size_t requestedQuota) const override {
    return std::min(requestedQuota, quota_);
  }
  void onBytesSent(uint32_t /* dataBytes */) override {}
  void onRttProbeSent(const uint32_t probeId, const Time sentAt) override {
    sent.emplace_back(probeId, sentAt);
  }

  // Every onRttProbeSent(), in order.
  std::vector<std::pair<uint32_t, Time>> sent;

 private:
  size_t quota_;
};

class RoceRttProbeTest : public ::testing::Test {
 public:
  void SetUp() override {
    nicCfg_.writeEff() = 100;
    nicCfg_.readGbps() = 400;
    nicCfg_.readLatencyNs() = 0;
    nicCfg_.perCosBufferSize() = {kBufferBytes, kBufferBytes};
    nicCfg_.perCosXoff() = {kBufferBytes, kBufferBytes};
    nicCfg_.perCosXon() = {kBufferBytes, kBufferBytes};
    nicCfg_.speed() = "400Gbps";
    nicCfg_.dataCos() = 0;
    nicCfg_.ackCos() = 1;
    sender_ = makeTransport(senderId_, senderOut_);
  }

 protected:
  std::unique_ptr<TestRoceTransport> makeTransport(
      const FlexDeviceId& id,
      std::vector<PacketPtr>& out) {
    auto transport =
        std::make_unique<TestRoceTransport>(&simCtx_, id, &nicCfg_);
    transport->setSendPacketFn([&out](const PacketPtr& pkt) {
      out.emplace_back(pkt);
      return true;
    });
    transport->setOnMessageAckedCallback([](Message*) {});
    transport->setOnMessageReceivedCallback([](Message*) {});
    return transport;
  }

  // Give the sender a socket whose congestion control is `cc`, or none.
  void makeSenderSocket(std::unique_ptr<CongestionControl> cc) {
    RoceSocketBase::CongestionControlFactory factory;
    if (cc != nullptr) {
      factory = [cc = std::make_shared<std::unique_ptr<CongestionControl>>(
                     std::move(cc))](CongestionControlSocket&, SimContext&) {
        return std::move(*cc);
      };
    }
    senderSocket_ = std::make_unique<TestRoceSocket>(
        sender_.get(),
        senderId_,
        receiverId_,
        kUdpPort,
        /*localQPN=*/kSenderQpn,
        /*remoteQPN=*/kReceiverQpn,
        /*smtu=*/4200,
        /*workload=*/nullptr,
        /*errorRecoveryFactory=*/nullptr,
        factory);
  }

  // Give the sender a ProbingCongestionControl granting `quota`.
  void makeProbingSenderSocket(const size_t quota = 65536) {
    auto cc = std::make_unique<ProbingCongestionControl>(quota);
    probingCc_ = cc.get();
    makeSenderSocket(std::move(cc));
  }

  // Post one message and run one send turn of it to the end.
  void sendOneTurn() {
    senderSocket_->send(&message_);
    senderSocket_->sendBytes(kMessageBytes);
    scheduler_.run();
  }

  // Hand the sender's NIC RTT probe `probeId`, built here rather than by a send
  // turn.
  PacketPtr sendProbe(const uint32_t probeId) {
    PacketPtr pkt = createPacket<PacketType::ROCE_RTT_PROBE>(/*payloadSize=*/4);
    pkt.as<RoceRttProbePacket>()->probeId = probeId;
    sender_->sendRttProbePacket(senderSocket_.get(), pkt);
    return pkt;
  }

  // Run `fn` when the simulation clock reaches `at`.
  template <typename TFunc>
  void runAt(const Time at, TFunc fn) {
    simCtx_.schedule(Duration::between(simCtx_.now(), at), std::move(fn));
    scheduler_.run();
  }

  Scheduler scheduler_;
  Tracer::ConditionalMap conditionalMap_;
  SimContext simCtx_{&scheduler_, "SimContext", 0, &conditionalMap_};
  FlexDeviceId senderId_{{1, 0, 0, 1}};
  FlexDeviceId receiverId_{{1, 0, 0, 2}};
  packsim::thrift::NicConfig nicCfg_;
  std::vector<PacketPtr> senderOut_;
  std::unique_ptr<TestRoceTransport> sender_;
  std::unique_ptr<TestRoceSocket> senderSocket_;
  ProbingCongestionControl* probingCc_{nullptr};
  Message message_{
      .sizeBytes = kMessageBytes,
      .srcIdx = senderId_,
      .dstIdx = receiverId_};
};

TEST_F(RoceRttProbeTest, AProbeIsStampedAndReportedAsItLeavesTheNic) {
  makeProbingSenderSocket();
  const PacketPtr probe = sendProbe(/*probeId=*/1);
  const Time sentAt = Time::fromUs(10);
  EthernetPort port(&simCtx_, "400Gbps");
  port.setPortNum(3);

  runAt(sentAt, [&] { sender_->onPacketSent(probe, &port); });

  EXPECT_EQ(sentAt, probe.as<RoceRttProbePacket>()->probeSentAt);
  EXPECT_EQ(
      std::optional<uint16_t>{3}, probe.as<RoceRttProbePacket>()->probeNicPort);
  EXPECT_THAT(probingCc_->sent, ElementsAre(std::pair{1u, sentAt}));
}

// The default, for a strategy that does not override it, ignores the report.
TEST_F(RoceRttProbeTest, TheDefaultProbeSentHookIgnoresTheReport) {
  makeProbingSenderSocket();
  probingCc_->CongestionControl::onRttProbeSent(/*probeId=*/1, Time());
  EXPECT_TRUE(probingCc_->sent.empty());
}

TEST_F(RoceRttProbeTest, AProbeTheNicDropsIsForgottenAndNotReported) {
  makeProbingSenderSocket();
  const PacketPtr probe = sendProbe(/*probeId=*/1);

  runAt(Time::fromUs(10), [&] { sender_->onPacketDropped(probe); });
  // Had the drop left the probe registered, this would stamp it.
  runAt(Time::fromUs(20), [&] { sender_->onPacketSent(probe, nullptr); });

  EXPECT_TRUE(probingCc_->sent.empty());
  EXPECT_EQ(Time(), probe.as<RoceRttProbePacket>()->probeSentAt);
}

// A refused packet neither leaves the NIC nor is dropped by it.
TEST_F(RoceRttProbeTest, AProbeTheSendFunctionRefusesIsForgotten) {
  makeProbingSenderSocket();
  sender_->setSendPacketFn([](const PacketPtr&) { return false; });
  const PacketPtr probe = sendProbe(/*probeId=*/1);

  // Had the refusal left the probe registered, this would stamp it.
  runAt(Time::fromUs(10), [&] { sender_->onPacketSent(probe, nullptr); });

  EXPECT_TRUE(probingCc_->sent.empty());
  EXPECT_EQ(Time(), probe.as<RoceRttProbePacket>()->probeSentAt);
}

TEST_F(RoceRttProbeTest, AStampedProbeIsForgotten) {
  makeProbingSenderSocket();
  const PacketPtr probe = sendProbe(/*probeId=*/1);
  runAt(Time::fromUs(10), [&] { sender_->onPacketSent(probe, nullptr); });

  // Had the stamp left the probe registered, this would stamp it again.
  runAt(Time::fromUs(20), [&] { sender_->onPacketSent(probe, nullptr); });

  EXPECT_EQ(Time::fromUs(10), probe.as<RoceRttProbePacket>()->probeSentAt);
  EXPECT_THAT(probingCc_->sent, ElementsAre(std::pair{1u, Time::fromUs(10)}));
}

TEST_F(RoceRttProbeTest, TheProbeIsAddressedAsTheSocketsDataPackets) {
  makeSenderSocket(nullptr);
  sendOneTurn();
  ASSERT_FALSE(senderOut_.empty());

  const PacketPtr probe = senderSocket_->makeRttProbePacket(/*isEcho=*/false);

  const auto* data = senderOut_.front().as<RocePacket>();
  const auto* built = probe.as<RocePacket>();
  EXPECT_EQ(data->conn, built->conn);
  EXPECT_EQ(data->srcPort, built->srcPort);
  EXPECT_EQ(data->dstPort, built->dstPort);
  EXPECT_EQ(data->getDscpVal(), built->getDscpVal());
}

TEST_F(RoceRttProbeTest, AnEchoIsBuiltForTheAckCos) {
  makeSenderSocket(nullptr);

  const PacketPtr echo = senderSocket_->makeRttProbePacket(/*isEcho=*/true);

  Ipv6Packet ack;
  ack.setDscpFromCos(*nicCfg_.ackCos());
  EXPECT_TRUE(echo.as<RoceRttProbePacket>()->isEcho);
  EXPECT_EQ(ack.getDscpVal(), echo.as<Ipv6Packet>()->getDscpVal());
}

} // namespace
} // namespace packsim
