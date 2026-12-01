/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <optional>
#include <stdexcept>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "packsim/kernel/time.h"
#include "packsim/link-layer/eth-port.h"
#include "packsim/packet/base.h"
#include "packsim/packet/pfc.h"
#include "packsim/packet/ptr/PacketPtr.h"
#include "packsim/transport/oss_tests/roce-transport-sim-fixture.h"
#include "packsim/transport/roce-base.h"
#include "packsim/transport/transport.h"

namespace packsim {

namespace {

using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

// A backlog edge the subscriber heard, and when, in ns.
struct Edge {
  bool isOpening{false};
  uint64_t atNs{0};
};

// A transport with no receive buffers, which keeps the base class's receive
// hooks.
class BareTransport : public Transport {
 public:
  using Transport::Transport;

  Socket* connect(
      const FlexDeviceId& /* dst */,
      uint16_t /* port */,
      uint32_t /* localQPN */,
      uint32_t /* remoteQPN */,
      uint8_t /* priority */ = 0,
      const packsim::workload::thrift::Workload* /* workload */ =
          nullptr) override {
    return nullptr;
  }
  bool onPacketSent(const PacketPtr& /* pkt */, EthernetPort* /* ethPort */)
      override {
    return true;
  }
  bool onPacketRcvd(const PacketPtr& /* pkt */, EthernetPort* /* ethPort */)
      override {
    return true;
  }
  void onPacketDropped(const PacketPtr& /* pkt */) override {}
};

} // namespace

// The receive hooks of a transport that has no receive buffers.
using TransportRxNocTest = RoceTransportSimTest;

TEST_F(TransportRxNocTest, ATransportWithoutReceiveBuffersRejectsTheRxHooks) {
  BareTransport transport(&simCtx_, srcId_, &nicCfg_);

  EXPECT_THAT(
      [&] { transport.setGetRxNocGainFn([] { return 0.5; }); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("does not model the on-chip fabric")));
  EXPECT_THAT(
      [&] { transport.setOnRxBacklogChangedCallback([](bool) {}); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("does not report its receive buffers' backlog")));
}

TEST_F(TransportRxNocTest, ATransportWithoutReceiveBuffersLetsTheRxHooksClear) {
  BareTransport transport(&simCtx_, srcId_, &nicCfg_);

  EXPECT_NO_THROW(transport.setGetRxNocGainFn(nullptr));
  EXPECT_NO_THROW(transport.setOnRxBacklogChangedCallback(nullptr));
}

// One SEND between two RoCEv2 transports over a loopback wire, whose receiver
// drains into memory behind an on-chip fabric.
class RoceRxNocTest : public RoceTransportSimTest {
 protected:
  /**
   * Send one SEND of @p sendBytes and run the simulation to the end.
   *
   * @param sendBytes    The SEND's size.
   * @param rxGain       The receiver's share of its drain rate; none for the
   *                     full rate.
   * @param rxPort       The port the receiver takes packets on; nullptr for
   *                     its portless buffer.
   * @param otherRxPort  A second port the receiver takes every other packet
   *                     on; nullptr for none.
   *
   * @return             How long after the send the receiver completed it, in
   *                     ns.
   */
  std::optional<uint64_t> receiveOne(
      const uint32_t sendBytes,
      const std::optional<double> rxGain,
      EthernetPort* rxPort = nullptr,
      EthernetPort* otherRxPort = nullptr) {
    RoceTransportConfig roceCfg;
    roceCfg.errorRecovery = RoceTransportConfig::ErrorRecovery::GO_BACK_N;
    RoceTransportBase src(&simCtx_, srcId_, &nicCfg_, roceCfg);
    RoceTransportBase dst(&simCtx_, dstId_, &nicCfg_, roceCfg);
    if (rxGain.has_value()) {
      dst.setGetRxNocGainFn([gain = *rxGain] { return gain; });
    }
    dst.setOnRxBacklogChangedCallback([this](const bool backlogged) {
      edges_.emplace_back(backlogged, simCtx_.nowNs());
    });
    if (resubscribeAfterNs_.has_value()) {
      simCtx_.schedule(Time::fromNs(*resubscribeAfterNs_), [this, &dst] {
        dst.setOnRxBacklogChangedCallback([this](const bool backlogged) {
          laterEdges_.emplace_back(backlogged, simCtx_.nowNs());
        });
      });
    }
    if (clearHooksAfterNs_.has_value()) {
      simCtx_.schedule(Time::fromNs(*clearHooksAfterNs_), [&dst] {
        dst.setGetRxNocGainFn(nullptr);
        dst.setOnRxBacklogChangedCallback(nullptr);
      });
    }
    src.setSendPacketFn(
        [this, &src, &dst, rxPort, otherRxPort, sent = uint64_t{0}](
            const PacketPtr& pkt) mutable {
          const bool toOther = otherRxPort != nullptr && sent++ % 2 == 1;
          return deliver(src, dst, pkt, toOther ? otherRxPort : rxPort);
        });
    dst.setSendPacketFn([this, &src, &dst](const PacketPtr& pkt) {
      return deliver(dst, src, pkt, nullptr);
    });
    src.setOnPfcStateChangedCallback([](uint8_t, PfcState) {});
    dst.setOnPfcStateChangedCallback([](uint8_t, PfcState) {});
    src.setOnMessageAckedCallback([](Message*) {});
    std::optional<uint64_t> receivedNs;
    dst.setOnMessageReceivedCallback(
        [this, &receivedNs](Message*) { receivedNs = simCtx_.nowNs(); });
    Socket* const srcSocket = src.connect(dstId_, 1234, 0, 0);
    Socket* const dstSocket = dst.connect(srcId_, 2345, 0, 0);
    if (srcSocket == nullptr || dstSocket == nullptr) {
      ADD_FAILURE() << "connect() returned no socket";
      return std::nullopt;
    }
    Message send{
        .sizeBytes = sendBytes,
        .srcIdx = srcId_,
        .dstIdx = dstId_,
        .connectionMessageId = 0};
    Message recv = send;
    const uint64_t startNs = simCtx_.nowNs();
    simCtx_.scheduleNow([srcSocket, dstSocket, &send, &recv] {
      dstSocket->recv(&recv);
      srcSocket->send(&send);
    });
    scheduler_.run();
    if (!receivedNs.has_value()) {
      return std::nullopt;
    }
    return *receivedNs - startNs;
  }

  // When, after the send, a second subscriber replaces the first; none to
  // keep the first.
  std::optional<uint64_t> resubscribeAfterNs_;
  // When, after the send, the receiver's share function and subscriber are
  // cleared; none to keep them.
  std::optional<uint64_t> clearHooksAfterNs_;
  // The edges the first subscriber heard.
  std::vector<Edge> edges_;
  // The edges the second subscriber heard.
  std::vector<Edge> laterEdges_;

 private:
  // Deliver @p pkt, which @p from sent, to @p to after kWireDelayNs, on
  // @p toPort.
  bool deliver(
      RoceTransportBase& from,
      Transport& to,
      const PacketPtr& pkt,
      EthernetPort* toPort) {
    from.onPacketSent(pkt, nullptr);
    simCtx_.schedule(Time::fromNs(kWireDelayNs), [&to, pkt, toPort] {
      // The port a packet arrives on stamps itself on it, as
      // Endpoint::onPacketRcvd does.
      if (toPort != nullptr) {
        pkt->tag.port = toPort->getPortNum();
      }
      to.onPacketRcvd(pkt, toPort);
    });
    return true;
  }
};

TEST_F(RoceRxNocTest, AReceiveSideShareDelaysTheReceive) {
  const auto fullNs = receiveOne(/*sendBytes=*/65536, std::nullopt);
  const auto throttledNs = receiveOne(/*sendBytes=*/65536, /*rxGain=*/0.25);

  ASSERT_TRUE(fullNs.has_value());
  ASSERT_TRUE(throttledNs.has_value());
  EXPECT_GT(*throttledNs, *fullNs);
}

TEST_F(RoceRxNocTest, AReceivedSendReportsOneBacklogEdgePair) {
  ASSERT_TRUE(receiveOne(/*sendBytes=*/4096, std::nullopt).has_value());

  ASSERT_EQ(edges_.size(), 2u);
  EXPECT_TRUE(edges_.at(0).isOpening);
  EXPECT_FALSE(edges_.at(1).isOpening);
  EXPECT_LT(edges_.at(0).atNs, edges_.at(1).atNs);
}

// Two ports' buffers draining at once are one backlog: the transport reports
// when the first starts and the last ends, not an edge pair per buffer.
TEST_F(RoceRxNocTest, TwoPortsDrainingAtOnceReportOneBacklogEdgePair) {
  EthernetPort rxPort(&simCtx_, "400Gbps");
  EthernetPort otherRxPort(&simCtx_, "400Gbps");
  rxPort.setPortNum(0);
  otherRxPort.setPortNum(1);

  // A quarter of the drain rate keeps each buffer backlogged between the
  // packets it takes, so the two backlogs overlap.
  ASSERT_TRUE(
      receiveOne(/*sendBytes=*/65536, /*rxGain=*/0.25, &rxPort, &otherRxPort)
          .has_value());

  ASSERT_EQ(edges_.size(), 2u);
  EXPECT_TRUE(edges_.at(0).isOpening);
  EXPECT_FALSE(edges_.at(1).isOpening);
}

// A subscriber that takes over mid-backlog hears that backlog afresh, from the
// buffer's next drain to its end; the one it replaced keeps only the opening
// edge it heard.
TEST_F(RoceRxNocTest, ASubscriberReplacedMidBacklogHearsAFreshEdgePair) {
  const uint64_t firstStartNs = simCtx_.nowNs();
  ASSERT_TRUE(receiveOne(/*sendBytes=*/65536, /*rxGain=*/0.25).has_value());
  ASSERT_EQ(edges_.size(), 2u);
  resubscribeAfterNs_ =
      (edges_.at(0).atNs + edges_.at(1).atNs) / 2 - firstStartNs;
  edges_.clear();

  ASSERT_TRUE(receiveOne(/*sendBytes=*/65536, /*rxGain=*/0.25).has_value());

  ASSERT_EQ(edges_.size(), 1u);
  EXPECT_TRUE(edges_.at(0).isOpening);
  ASSERT_EQ(laterEdges_.size(), 2u);
  EXPECT_TRUE(laterEdges_.at(0).isOpening);
  EXPECT_FALSE(laterEdges_.at(1).isOpening);
}

TEST_F(RoceRxNocTest, HooksInstalledFirstReachAPortsBufferBuiltLater) {
  EthernetPort rxPort(&simCtx_, "400Gbps");
  const auto fullNs = receiveOne(/*sendBytes=*/65536, std::nullopt, &rxPort);
  edges_.clear();
  EthernetPort throttledRxPort(&simCtx_, "400Gbps");
  const auto throttledNs =
      receiveOne(/*sendBytes=*/65536, /*rxGain=*/0.25, &throttledRxPort);

  ASSERT_TRUE(fullNs.has_value());
  ASSERT_TRUE(throttledNs.has_value());
  EXPECT_GT(*throttledNs, *fullNs);
  EXPECT_FALSE(edges_.empty());
}

// Hooks cleared mid-backlog stop reaching a port's buffer: the rest of its
// backlog drains at the full rate, and its end goes unreported.
TEST_F(RoceRxNocTest, HooksClearedMidBacklogStopReachingAPortsBuffer) {
  EthernetPort throttledRxPort(&simCtx_, "400Gbps");
  const uint64_t firstStartNs = simCtx_.nowNs();
  const auto throttledNs =
      receiveOne(/*sendBytes=*/65536, /*rxGain=*/0.25, &throttledRxPort);
  ASSERT_TRUE(throttledNs.has_value());
  ASSERT_EQ(edges_.size(), 2u);
  clearHooksAfterNs_ =
      (edges_.at(0).atNs + edges_.at(1).atNs) / 2 - firstStartNs;
  edges_.clear();
  EthernetPort rxPort(&simCtx_, "400Gbps");

  const auto clearedNs =
      receiveOne(/*sendBytes=*/65536, /*rxGain=*/0.25, &rxPort);

  ASSERT_TRUE(clearedNs.has_value());
  EXPECT_LT(*clearedNs, *throttledNs);
  ASSERT_EQ(edges_.size(), 1u);
  EXPECT_TRUE(edges_.at(0).isOpening);
}

} // namespace packsim
