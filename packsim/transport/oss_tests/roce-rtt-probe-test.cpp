/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <folly/ConstexprMath.h>
#include <folly/container/HeterogeneousAccess.h>
#include <folly/lang/Hint.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/config_types.h"
#include "packsim/if/gen-cpp2/nic_config_types.h"
#include "packsim/if/gen-cpp2/results_types.h"
#include "packsim/if/gen-cpp2/transport_stats_types.h"
#include "packsim/if/gen-cpp2/workload_types.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/duration.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/kernel/trace.h"
#include "packsim/link-layer/eth-port.h"
#include "packsim/packet/base.h"
#include "packsim/packet/ptr/PacketPtr.h"
#include "packsim/packet/roce-rtt-probe.h"
#include "packsim/packet/roce.h"
#include "packsim/transport/congestion-control.h"
#include "packsim/transport/error-recovery.h"
#include "packsim/transport/roce-base.h"
#include "packsim/transport/roce-send-info.h"
#include "packsim/transport/transport.h"

namespace packsim {
namespace {

constexpr int32_t kBufferBytes = 1024 * 1024;
constexpr uint16_t kUdpPort = 1234;
constexpr uint32_t kSenderQpn = 1;
constexpr uint32_t kReceiverQpn = 2;
// Four packets of the largest RoCE payload.
constexpr uint32_t kMessageBytes = 4 * 4096;
// How long a probe or echo takes from leaving one NIC to reaching the other.
constexpr Duration kWireDelay = Duration::fromNs(100);

using ::testing::ElementsAre;

// A transport that does not send on socketReady(), so that each test drives
// its sockets' send turns and delivers their packets itself, or runs the turns
// the transport would run with runSendTurns().
class TestRoceTransport final : public RoceTransportBase {
 public:
  using RoceTransportBase::RoceTransportBase;
  void sendNext() override {}

  // Run the send turns of the sockets connect() made, as socketReady() would,
  // each holding a send slot until its last packet leaves the NIC.
  void runSendTurns() {
    RoceTransportBase::sendNext();
  }

  // The send turns this transport holds a slot for.
  uint32_t activeSends() const noexcept {
    return activeSends_;
  }
};

// A socket whose RTT probes and echoes a test can build.
class TestRoceSocket final : public RoceSocketBase {
 public:
  using RoceSocketBase::makeRttProbePacket;
  using RoceSocketBase::RoceSocketBase;
};

// Grants each turn up to `quota` bytes, requests a probe whenever the socket
// asks, and records what the socket reports about its probes.
class ProbingCongestionControl final : public CongestionControl {
 public:
  explicit ProbingCongestionControl(const size_t quota) : quota_(quota) {}

  size_t adjustQuota(const size_t requestedQuota) const override {
    return std::min(requestedQuota, quota_);
  }
  void onBytesSent(uint32_t /* dataBytes */) override {}
  std::optional<uint32_t> takeRttProbeRequest() override {
    return ++lastProbeId_;
  }
  void onRttProbeSent(const uint32_t probeId, const Time sentAt) override {
    sent.emplace_back(probeId, sentAt);
  }
  void onRttSample(const uint32_t probeId, const RttSample& sample) override {
    samples.emplace_back(probeId, sample);
  }

  // Every onRttProbeSent(), in order.
  std::vector<std::pair<uint32_t, Time>> sent;
  // Every onRttSample(), in order.
  std::vector<std::pair<uint32_t, RttSample>> samples;

 private:
  size_t quota_;
  uint32_t lastProbeId_{0};
};

// Error recovery that retransmits nothing and reports the queue pair failed
// once the test sets `failed`.
class FailingErrorRecovery final : public ErrorRecovery {
 public:
  PsnAction checkPsn(
      uint32_t& /* expectedPsn */,
      uint32_t /* receivedPsn */,
      bool /* oooSupport */) override {
    return PsnAction::ACCEPT;
  }
  void onPacketScheduled(const RoceSendInfo& /* info */) override {}
  AckResult onAck(uint32_t /* psn */) override {
    return {};
  }
  void onNack(
      uint32_t /* expectedPsn */,
      std::optional<uint8_t> /* rnrBackoffIdx */) override {}
  RetransmitBatch getRetransmitBatch(uint64_t /* quota */) override {
    return {};
  }
  bool hasRetransmitPending() const noexcept override {
    return false;
  }
  bool isFailed() const noexcept override {
    return failed;
  }

  // Whether the queue pair has failed.
  bool failed{false};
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
    receiver_ = makeTransport(receiverId_, receiverOut_);
    receiverSocket_ = std::make_unique<RoceSocketBase>(
        receiver_.get(),
        receiverId_,
        senderId_,
        kUdpPort,
        /*localQPN=*/kReceiverQpn,
        /*remoteQPN=*/kSenderQpn);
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

  // Give the sender a socket whose congestion control is `cc`, or none, and
  // whose error recovery `errorRecoveryFactory` builds, or none.
  void makeSenderSocket(
      std::unique_ptr<CongestionControl> cc,
      const RoceSocketBase::ErrorRecoveryFactory& errorRecoveryFactory =
          nullptr) {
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
        errorRecoveryFactory,
        factory);
  }

  // Give the sender a ProbingCongestionControl granting `quota`, and the error
  // recovery `errorRecoveryFactory` builds, or none.
  void makeProbingSenderSocket(
      const size_t quota = 65536,
      const RoceSocketBase::ErrorRecoveryFactory& errorRecoveryFactory =
          nullptr) {
    auto cc = std::make_unique<ProbingCongestionControl>(quota);
    probingCc_ = cc.get();
    makeSenderSocket(std::move(cc), errorRecoveryFactory);
  }

  // A factory for a FailingErrorRecovery, which failingRecovery_ then points
  // to.
  RoceSocketBase::ErrorRecoveryFactory failingRecoveryFactory() {
    return
        [this](RoceSocketBase&, SimContext&) -> std::unique_ptr<ErrorRecovery> {
          auto recovery = std::make_unique<FailingErrorRecovery>();
          failingRecovery_ = recovery.get();
          return recovery;
        };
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

  // The RTT probe the sender sent, or nothing unless it sent exactly one.
  std::optional<PacketPtr> sentProbe() const {
    std::vector<PacketPtr> probes;
    for (const auto& pkt : senderOut_) {
      if (pkt.is<RoceRttProbePacket>()) {
        probes.emplace_back(pkt);
      }
    }
    if (probes.size() != 1) {
      return std::nullopt;
    }
    return probes.front();
  }

  /**
   * Carry the sender's probes to the receiver's socket, and its echoes back:
   * each leaves its NIC some time after it is handed over, then takes
   * kWireDelay to the other end. Every packet is also collected as before.
   *
   * @param probeLeavesAfter  How long a probe waits to leave the sender's NIC.
   * @param echoLeavesAfter   How long an echo waits to leave the receiver's.
   */
  void wireProbes(
      const Duration probeLeavesAfter,
      const Duration echoLeavesAfter) {
    sender_->setSendPacketFn([this, probeLeavesAfter](const PacketPtr& pkt) {
      return carry(
          pkt, *sender_, *receiverSocket_, probeLeavesAfter, senderOut_);
    });
    receiver_->setSendPacketFn([this, echoLeavesAfter](const PacketPtr& pkt) {
      return carry(
          pkt, *receiver_, *senderSocket_, echoLeavesAfter, receiverOut_);
    });
  }

  bool carry(
      const PacketPtr& pkt,
      RoceTransportBase& from,
      RoceSocketBase& to,
      const Duration leavesAfter,
      std::vector<PacketPtr>& out) {
    out.emplace_back(pkt);
    if (!pkt.is<RoceRttProbePacket>()) {
      return true;
    }
    simCtx_.schedule(
        leavesAfter, [&from, pkt] { from.onPacketSent(pkt, nullptr); });
    simCtx_.schedule(
        leavesAfter + kWireDelay, [&to, pkt] { to.onPacketRcvd(pkt); });
    return true;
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
  std::vector<PacketPtr> receiverOut_;
  std::unique_ptr<TestRoceTransport> sender_;
  std::unique_ptr<TestRoceTransport> receiver_;
  std::unique_ptr<TestRoceSocket> senderSocket_;
  std::unique_ptr<RoceSocketBase> receiverSocket_;
  ProbingCongestionControl* probingCc_{nullptr};
  FailingErrorRecovery* failingRecovery_{nullptr};
  Message message_{
      .sizeBytes = kMessageBytes,
      .srcIdx = senderId_,
      .dstIdx = receiverId_};
};

TEST_F(RoceRttProbeTest, TheProbeLeavesBehindTheTurnsPackets) {
  makeProbingSenderSocket();

  sendOneTurn();

  std::vector<PacketType> types;
  types.reserve(senderOut_.size());
  for (const auto& pkt : senderOut_) {
    types.emplace_back(pkt->pktType);
  }
  EXPECT_THAT(
      types,
      ElementsAre(
          PacketType::ROCE,
          PacketType::ROCE,
          PacketType::ROCE,
          PacketType::ROCE,
          PacketType::ROCE_RTT_PROBE));
}

TEST_F(RoceRttProbeTest, TheProbeCarriesTheIdTheStrategyGaveIt) {
  makeProbingSenderSocket();

  sendOneTurn();

  const auto sent = sentProbe();
  ASSERT_TRUE(sent.has_value());
  const auto* probe = sent->as<RoceRttProbePacket>();
  EXPECT_FALSE(probe->isEcho);
  EXPECT_EQ(1u, probe->probeId);
}

TEST_F(RoceRttProbeTest, TheProbeTakesNoPsnAndAsksForNoAck) {
  makeProbingSenderSocket();

  sendOneTurn();

  const auto sent = sentProbe();
  ASSERT_TRUE(sent.has_value());
  const auto* probe = sent->as<RoceRttProbePacket>();
  EXPECT_EQ(0u, probe->psn);
  EXPECT_FALSE(probe->ackReq);
}

TEST_F(RoceRttProbeTest, TheProbeIsNotCountedInTheSendersDataStats) {
  makeProbingSenderSocket();

  sendOneTurn();

  ASSERT_TRUE(sentProbe().has_value());
  EXPECT_EQ(4, *senderSocket_->getStats().sentDataPkts());
}

// Another queue pair's turn, which the transport runs, holds a send slot until
// its last packet leaves; the probe behind a turn takes no slot and frees none.
TEST_F(RoceRttProbeTest, AProbeHoldsNoSendSlot) {
  Message dataMessage{
      .sizeBytes = kMessageBytes, .srcIdx = senderId_, .dstIdx = receiverId_};
  sender_->connect(receiverId_, kUdpPort, /*localQPN=*/3, /*remoteQPN=*/4)
      ->send(&dataMessage);
  sender_->runSendTurns();
  makeProbingSenderSocket();
  sendOneTurn();
  const auto probe = sentProbe();
  ASSERT_TRUE(probe.has_value());
  ASSERT_EQ(1u, sender_->activeSends());

  runAt(Time::fromUs(10), [&] { sender_->onPacketSent(*probe, nullptr); });

  EXPECT_EQ(1u, sender_->activeSends());
}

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

// The default, for a strategy that does not override it, ignores the sample.
TEST_F(RoceRttProbeTest, TheDefaultSampleHookIgnoresTheSample) {
  makeProbingSenderSocket();
  probingCc_->CongestionControl::onRttSample(/*probeId=*/1, RttSample{});
  EXPECT_TRUE(probingCc_->samples.empty());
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

TEST_F(RoceRttProbeTest, TheReceiverAnswersWithAnEchoOfTheProbe) {
  makeProbingSenderSocket();
  sendOneTurn();
  const auto sent = sentProbe();
  ASSERT_TRUE(sent.has_value());
  const PacketPtr probe = *sent;
  runAt(Time::fromUs(10), [&] { sender_->onPacketSent(probe, nullptr); });

  runAt(Time::fromUs(11), [&] { receiverSocket_->onPacketRcvd(probe); });

  ASSERT_EQ(1u, receiverOut_.size());
  const auto* echo = receiverOut_.front().tryAs<RoceRttProbePacket>();
  ASSERT_NE(nullptr, echo);
  EXPECT_TRUE(echo->isEcho);
  EXPECT_EQ(1u, echo->probeId);
  EXPECT_EQ(Time::fromUs(10), echo->probeSentAt);
  EXPECT_EQ(Time::fromUs(11), echo->probeArrivedAt);
}

TEST_F(RoceRttProbeTest, TheProbeIsNotCountedInTheReceiversDataStats) {
  makeProbingSenderSocket();
  sendOneTurn();
  const auto sent = sentProbe();
  ASSERT_TRUE(sent.has_value());

  receiverSocket_->onPacketRcvd(*sent);

  EXPECT_EQ(0, *receiverSocket_->getStats().recvdDataPkts());
}

TEST_F(RoceRttProbeTest, AnEchoTheNicDropsIsForgottenAndNotStamped) {
  makeProbingSenderSocket();
  sendOneTurn();
  const auto sent = sentProbe();
  ASSERT_TRUE(sent.has_value());
  receiverSocket_->onPacketRcvd(*sent);
  ASSERT_EQ(1u, receiverOut_.size());
  const PacketPtr echo = receiverOut_.front();

  runAt(Time::fromUs(10), [&] { receiver_->onPacketDropped(echo); });
  // Had the drop left the echo registered, this would stamp it.
  runAt(Time::fromUs(20), [&] { receiver_->onPacketSent(echo, nullptr); });

  EXPECT_EQ(Time(), echo.as<RoceRttProbePacket>()->echoSentAt);
}

TEST_F(RoceRttProbeTest, TheEchoRidesWithTheAcksAndTheProbeWithTheData) {
  makeProbingSenderSocket();
  sendOneTurn();
  const auto sent = sentProbe();
  ASSERT_TRUE(sent.has_value());
  const PacketPtr probe = *sent;

  receiverSocket_->onPacketRcvd(probe);

  ASSERT_EQ(1u, receiverOut_.size());
  const auto* echo = receiverOut_.front().as<Ipv6Packet>();
  Ipv6Packet ack;
  ack.setDscpFromCos(*nicCfg_.ackCos());
  Ipv6Packet data;
  data.setDscpFromCos(*nicCfg_.dataCos());
  EXPECT_EQ(ack.getDscpVal(), echo->getDscpVal());
  EXPECT_EQ(data.getDscpVal(), probe.as<Ipv6Packet>()->getDscpVal());
}

// The NIC counts an echo that leaves CE-marked under the CoS it sends echoes
// on, the ACKs'.
TEST_F(RoceRttProbeTest, ACeMarkedEchoIsCountedUnderTheAckCos) {
  makeProbingSenderSocket();
  sendOneTurn();
  const auto sent = sentProbe();
  ASSERT_TRUE(sent.has_value());
  receiverSocket_->onPacketRcvd(*sent);
  ASSERT_EQ(1u, receiverOut_.size());
  const PacketPtr echo = receiverOut_.front();
  echo.as<Ipv6Packet>()->ecn = Ipv6Packet::EcnType::ECN_CE;

  receiver_->onPacketSent(echo, nullptr);

  const auto cosStats = [this](const uint8_t cos) {
    return receiver_->getNicStatsSummaryResults().nicStats()->perCosStats()->at(
        cos);
  };
  EXPECT_EQ(1, *cosStats(*nicCfg_.ackCos()).sentEcnPkts());
  EXPECT_EQ(0, *cosStats(*nicCfg_.dataCos()).sentEcnPkts());
}

TEST_F(RoceRttProbeTest, TheSampleLeavesOutTheTimeTheProbeSpentAtTheReceiver) {
  makeProbingSenderSocket();
  sendOneTurn();
  const auto sent = sentProbe();
  ASSERT_TRUE(sent.has_value());
  const PacketPtr probe = *sent;
  runAt(Time::fromUs(10), [&] { sender_->onPacketSent(probe, nullptr); });
  runAt(Time::fromUs(11), [&] { receiverSocket_->onPacketRcvd(probe); });
  ASSERT_EQ(1u, receiverOut_.size());
  const PacketPtr echo = receiverOut_.front();

  // The echo waits 4 us at the receiver, then takes 1 us back.
  runAt(Time::fromUs(15), [&] { receiver_->onPacketSent(echo, nullptr); });
  runAt(Time::fromUs(16), [&] { senderSocket_->onPacketRcvd(echo); });

  ASSERT_EQ(1u, probingCc_->samples.size());
  EXPECT_EQ(1u, probingCc_->samples.front().first);
  EXPECT_EQ(
      (RttSample{.rtt = Duration::fromUs(2)}),
      probingCc_->samples.front().second);
}

// The probe and its echo each leave their NIC a while after they are handed
// over, as behind other packets. Stamping either when it is handed over rather
// than when it leaves would add that wait to the sample.
TEST_F(
    RoceRttProbeTest,
    TheSampleIsTheWireTimeHoweverLongThePacketsWaitToLeave) {
  makeProbingSenderSocket();
  wireProbes(
      /*probeLeavesAfter=*/Duration::fromNs(700),
      /*echoLeavesAfter=*/Duration::fromNs(1900));

  sendOneTurn();

  ASSERT_EQ(1u, probingCc_->samples.size());
  EXPECT_EQ(
      (RttSample{.rtt = kWireDelay + kWireDelay}),
      probingCc_->samples.front().second);
}

TEST_F(RoceRttProbeTest, ThePlanesAreThePortsTheProbeAndItsEchoLeftOn) {
  // Registering two ports makes the sender stamp its packets with port 0 or 1,
  // neither of which is the port the probe is made to leave on.
  const auto collect = [this](const PacketPtr& pkt) {
    senderOut_.emplace_back(pkt);
    return true;
  };
  sender_->addPort(/*egressPort=*/0, /*ethPort=*/nullptr, collect);
  sender_->addPort(/*egressPort=*/1, /*ethPort=*/nullptr, collect);
  EthernetPort probePort(&simCtx_, "400Gbps");
  probePort.setPortNum(3);
  EthernetPort echoPort(&simCtx_, "400Gbps");
  echoPort.setPortNum(5);
  makeProbingSenderSocket();
  sendOneTurn();
  const auto sent = sentProbe();
  ASSERT_TRUE(sent.has_value());
  const PacketPtr probe = *sent;
  ASSERT_NE(std::optional<uint16_t>{3}, probe.as<RocePacket>()->egressNicPort);

  runAt(Time::fromUs(10), [&] { sender_->onPacketSent(probe, &probePort); });
  runAt(Time::fromUs(11), [&] { receiverSocket_->onPacketRcvd(probe); });
  ASSERT_EQ(1u, receiverOut_.size());
  const PacketPtr echo = receiverOut_.front();
  runAt(Time::fromUs(12), [&] { receiver_->onPacketSent(echo, &echoPort); });
  runAt(Time::fromUs(13), [&] { senderSocket_->onPacketRcvd(echo); });

  ASSERT_EQ(1u, probingCc_->samples.size());
  EXPECT_EQ(
      (RttSample{
          .rtt = Duration::fromUs(2), .probeNicPort = 3, .echoNicPort = 5}),
      probingCc_->samples.front().second);
}

TEST_F(RoceRttProbeTest, AFailedQueuePairDoesNotEchoAProbe) {
  makeProbingSenderSocket();
  sendOneTurn();
  const auto sent = sentProbe();
  ASSERT_TRUE(sent.has_value());
  RoceSocketBase failedReceiver(
      receiver_.get(),
      receiverId_,
      senderId_,
      kUdpPort,
      /*localQPN=*/kReceiverQpn,
      /*remoteQPN=*/kSenderQpn,
      /*smtu=*/4200,
      /*workload=*/nullptr,
      failingRecoveryFactory());
  ASSERT_NE(nullptr, failingRecovery_);
  failingRecovery_->failed = true;

  failedReceiver.onPacketRcvd(*sent);

  EXPECT_TRUE(receiverOut_.empty());
}

TEST_F(RoceRttProbeTest, AnEchoToASocketWithoutCongestionControlIsIgnored) {
  makeSenderSocket(nullptr);
  receiverSocket_->onPacketRcvd(sendProbe(/*probeId=*/1));
  ASSERT_EQ(1u, receiverOut_.size());

  senderSocket_->onPacketRcvd(receiverOut_.front());

  // Nothing answers the echo, and it is not counted as data.
  EXPECT_EQ(1u, senderOut_.size());
  EXPECT_EQ(0, *senderSocket_->getStats().recvdDataPkts());
}

TEST_F(RoceRttProbeTest, ATurnThatSendsNothingAsksForNoProbe) {
  makeProbingSenderSocket(/*quota=*/0);

  sendOneTurn();

  EXPECT_TRUE(senderOut_.empty());
}

// A turn the strategy grants quota can still send no data bytes: here the turn
// of a message of no bytes, which sends one empty packet.
TEST_F(RoceRttProbeTest, ATurnThatSendsNoDataBytesAsksForNoProbe) {
  makeProbingSenderSocket();
  message_.sizeBytes = 0;

  sendOneTurn();

  ASSERT_EQ(1u, senderOut_.size());
  EXPECT_FALSE(senderOut_.front().is<RoceRttProbePacket>());
}

TEST_F(RoceRttProbeTest, NoProbeGoesOutWithoutCongestionControl) {
  makeSenderSocket(nullptr);

  sendOneTurn();

  ASSERT_EQ(4u, senderOut_.size());
  for (const auto& pkt : senderOut_) {
    EXPECT_FALSE(pkt.is<RoceRttProbePacket>());
  }
}

// The queue pair fails while the NIC reads the turn's payloads, before the
// probe is built.
TEST_F(RoceRttProbeTest, AQueuePairThatFailsDuringTheTurnSendsNoProbe) {
  makeProbingSenderSocket(/*quota=*/65536, failingRecoveryFactory());
  senderSocket_->send(&message_);
  senderSocket_->sendBytes(kMessageBytes);
  ASSERT_NE(nullptr, failingRecovery_);

  failingRecovery_->failed = true;
  scheduler_.run();

  EXPECT_TRUE(
      std::none_of(
          senderOut_.begin(), senderOut_.end(), [](const PacketPtr& pkt) {
            return pkt.is<RoceRttProbePacket>();
          }));
}

} // namespace
} // namespace packsim
