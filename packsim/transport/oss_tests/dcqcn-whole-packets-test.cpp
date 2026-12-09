/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <deque>
#include <memory>
#include <stdexcept>
#include <string>
#include <tuple>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/nic_config_types.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/packet/base.h"
#include "packsim/packet/ptr/PacketPtr.h"
#include "packsim/transport/congestion-control.h"
#include "packsim/transport/oss_tests/roce-transport-sim-fixture.h"
#include "packsim/transport/roce-base.h"
#include "packsim/transport/roce-constants.h"
#include "packsim/transport/transport.h"

namespace packsim {

namespace {

// At this rate, refreshed every ns, the bucket earns one token, a byte, per ns.
constexpr auto kSlowNicSpeed = "8Gbps";
// The headers each packet costs, getPhyFrameSize() of an empty RoCE packet:
// Ethernet 22 + IPv6 40 + UDP 8 + BTH 24 = 94 bytes, plus an 8-byte preamble.
constexpr uint32_t kEncapBytes = 102;
constexpr uint32_t kPacketTokens = kMaxRdmaPayload + kEncapBytes;

// A RoCEv2 transport whose sockets send only when a test calls sendBytes(); it
// records when the bucket wakes them instead.
class ManualSendRoceTransport final : public RoceTransportBase {
 public:
  using RoceTransportBase::RoceTransportBase;
  void sendNext() override {
    wakeupTimes.emplace_back(simCtx_->now());
  }
  // When a socket asked to send: a posted message or a wakeup.
  std::vector<Time> wakeupTimes;
};

} // namespace

// DCQCN with rpWholePackets: whole packets of kPacketTokens tokens, or all of
// the rest of a message once the tokens pay for it and its headers.
class DcqcnWholePacketsTest : public RoceTransportSimTest {
 protected:
  void SetUp() override {
    RoceTransportSimTest::SetUp();
    *nicCfg_.dcqcnCfg()->dcqcnEnable() = false;
    *nicCfg_.dcqcnCfg()->rpWholePackets() = true;
    roceCfg_.congestionControl = RoceTransportConfig::CongestionControl::DCQCN;
  }

  // Build a socket that sends only when a test calls sendBytes(), paced at
  // kSlowNicSpeed from an empty bucket at time 0.
  void makeManualSocket() {
    nicCfg_.speed() = kSlowNicSpeed;
    *nicCfg_.dcqcnCfg()->rateLimiterRefreshPeriodNs() = 1;
    manual_ = std::make_unique<ManualSendRoceTransport>(
        &simCtx_, srcId_, &nicCfg_, roceCfg_);
    manual_->setSendPacketFn([this](const PacketPtr& pkt) {
      payloads_.emplace_back(pkt->payloadSize);
      return true;
    });
    socket_ =
        static_cast<RoceSocketBase*>(manual_->connect(dstId_, 1234, 0, 0));
  }

  // Run until the bucket, empty at 0 ns, holds `tokens`; check their quota.
  void runUntilTokens(const uint32_t tokens, const uint32_t pacerQuotaBytes) {
    scheduler_.runUntil(Time::fromNs(tokens + 1));
    ASSERT_EQ(
        pacerQuotaBytes,
        socket_->getCongestionControl()->adjustQuota(kSendTurnBytes));
  }

  // Queue a WRITE of `bytes` on the socket.
  void post(const uint32_t bytes) {
    Message& msg = messages_.emplace_back();
    msg.sizeBytes = bytes;
    msg.isWrite = true;
    socket_->send(&msg);
  }

  // Send one turn and run the simulation on; return the bytes it sent.
  uint32_t sendTurn() {
    const uint32_t sentBytes = std::get<1>(socket_->sendBytes(kSendTurnBytes));
    scheduler_.run();
    return sentBytes;
  }

  RoceTransportConfig roceCfg_;
  // Declared before the transports, which hold pointers into it.
  std::deque<Message> messages_;
  std::unique_ptr<ManualSendRoceTransport> manual_;
  RoceSocketBase* socket_{nullptr};
  // The payload of each packet the socket sent, in order.
  std::vector<uint32_t> payloads_;
};

TEST_F(DcqcnWholePacketsTest, SendsNothingWhileTheTokensPayForLessThanAPacket) {
  makeManualSocket();
  post(kSendTurnBytes);
  runUntilTokens(kPacketTokens - 1, kMaxRdmaPayload - 1);

  EXPECT_EQ(0, sendTurn());
}

TEST_F(DcqcnWholePacketsTest, SendsOnlyTheFullPacketsTheTokensPayFor) {
  makeManualSocket();
  post(kSendTurnBytes);
  // Two packets take 8396 tokens; the other 604 pay for 502 more bytes.
  runUntilTokens(9000, 2 * kMaxRdmaPayload + 502);

  EXPECT_EQ(2 * kMaxRdmaPayload, sendTurn());
  EXPECT_EQ(std::vector<uint32_t>(2, kMaxRdmaPayload), payloads_);
  EXPECT_LE(payloads_.size() * kPacketTokens, 9000) << "headers included";
  EXPECT_GT((payloads_.size() + 1) * kPacketTokens, 9000) << "one more paid";
}

TEST_F(DcqcnWholePacketsTest, SendsAShortLastPacketThenAFullPacketOfTheNext) {
  makeManualSocket();
  post(1000);
  post(kSendTurnBytes);
  // Exactly the tokens of the first message and of one full packet.
  runUntilTokens(1000 + kEncapBytes + kPacketTokens, 1000 + kMaxRdmaPayload);

  EXPECT_EQ(1000 + kMaxRdmaPayload, sendTurn());
  EXPECT_EQ(std::vector<uint32_t>({1000, kMaxRdmaPayload}), payloads_);
}

TEST_F(DcqcnWholePacketsTest, CutsAShortPacketWithoutWholePackets) {
  *nicCfg_.dcqcnCfg()->rpWholePackets() = false;
  makeManualSocket();
  post(kSendTurnBytes);
  runUntilTokens(9000, 2 * kMaxRdmaPayload + 502);

  EXPECT_EQ(2 * kMaxRdmaPayload + 502, sendTurn());
  EXPECT_EQ(std::vector<uint32_t>({4096, 4096, 502}), payloads_);
}

TEST_F(DcqcnWholePacketsTest, WakesASocketHeldAfterItsBucketStoppedWaking) {
  makeManualSocket();
  post(kMaxRdmaPayload);
  runUntilTokens(kPacketTokens, kMaxRdmaPayload);
  ASSERT_EQ(kMaxRdmaPayload, std::get<1>(socket_->sendBytes(kSendTurnBytes)));
  // As an ACK that leaves the queue pair idle does.
  socket_->getCongestionControl()->cancelTimers();
  post(kMaxRdmaPayload);
  manual_->wakeupTimes.clear();

  EXPECT_EQ(0, sendTurn());
  ASSERT_EQ(1, manual_->wakeupTimes.size());
  EXPECT_EQ(kMaxRdmaPayload, sendTurn());
}

TEST_F(DcqcnWholePacketsTest, SendsAHeldLastPacketAtAFullPacketBelowTheMtu) {
  nicCfg_.mtu() = kMaxRdmaPayload;
  makeManualSocket();
  post(1000);
  manual_->wakeupTimes.clear();

  EXPECT_EQ(0, sendTurn());
  EXPECT_EQ(
      std::vector<Time>({Time::fromNs(kPacketTokens + 1)}),
      manual_->wakeupTimes);
  EXPECT_EQ(1000, sendTurn()) << "at the wakeup, not at its own 1102 tokens";
}

TEST_F(DcqcnWholePacketsTest, RejectsABucketThatCannotHoldAFullPacket) {
  *nicCfg_.dcqcnCfg()->rateLimiterBucketSize() = kPacketTokens - 1;

  EXPECT_THAT(
      [this] { makeManualSocket(); },
      ::testing::ThrowsMessage<std::invalid_argument>(::testing::HasSubstr(
          "rateLimiterBucketSize 4197 bytes cannot hold the 4198 tokens")));
}

TEST_F(DcqcnWholePacketsTest, CutsMessagesIntoTheirPacketsBetweenTwoNics) {
  RoceTransportBase src(&simCtx_, srcId_, &nicCfg_, roceCfg_);
  RoceTransportBase dst(&simCtx_, dstId_, &nicCfg_, roceCfg_);
  src.setSendPacketFn([this, &src, &dst](const PacketPtr& pkt) {
    payloads_.emplace_back(pkt->payloadSize);
    return deliver(src, dst, pkt);
  });
  dst.setSendPacketFn(wire(dst, src));
  src.setOnMessageAckedCallback([](Message*) {});
  dst.setOnMessageReceivedCallback([](Message*) {});
  socket_ = static_cast<RoceSocketBase*>(src.connect(dstId_, 1234, 0, 0));
  ASSERT_NE(nullptr, dst.connect(srcId_, 2345, 0, 0));
  post(10'000);
  post(1000);
  post(70'000);

  scheduler_.run();

  // 10000 = 2 x 4096 + 1808, and 70000 = 17 x 4096 + 368.
  std::vector<uint32_t> expected{kMaxRdmaPayload, kMaxRdmaPayload, 1808, 1000};
  expected.insert(expected.end(), 17, kMaxRdmaPayload);
  expected.emplace_back(368);
  EXPECT_EQ(expected, payloads_);
}

} // namespace packsim
