/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include <gtest/gtest.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/nic_config_types.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/packet/base.h"
#include "packsim/packet/ptr/PacketPtr.h"
#include "packsim/packet/roce.h"
#include "packsim/transport/oss_tests/roce-socket-test-fixture.h"
#include "packsim/transport/roce-base.h"
#include "packsim/transport/transport.h"

namespace packsim {

// CNPs the NICs send for scripted CE-marked packets under CNP pacing; expected
// values follow from the pacing rule alone, not from the implementation.
class DcqcnCnpPacingTest : public RoceSocketTestBase {
 public:
  // A CE-marked packet: arrival time in us, NIC, NIC port, QPN on that NIC.
  struct CeArrival {
    uint64_t atUs;
    size_t nic;
    uint16_t nicPort;
    uint32_t qpn;
  };
  // A CNP: NIC, send time in us, QPN it was sent for.
  struct SentCnp {
    size_t nic;
    uint64_t atUs;
    uint32_t qpn;

    bool operator==(const SentCnp&) const = default;
  };
  using Cnps = std::vector<SentCnp>;

  DcqcnCnpPacingTest() {
    nicCfg_.dcqcnCfg()->npMinTimeBetweenCnpsUs() = 4;
  }

  // Add NIC number `nics_.size()` with congestion control `cc`.
  void addNic(const RoceTransportConfig::CongestionControl cc = kDcqcn) {
    const size_t nic = nics_.size();
    RoceTransportConfig roceCfg;
    roceCfg.congestionControl = cc;
    auto& transport = nics_.emplace_back(
        std::make_unique<TestRoceTransport>(
            &simCtx_,
            FlexDeviceId({1, 0, 1, static_cast<uint32_t>(nic)}),
            &nicCfg_,
            roceCfg));
    transport->setSendPacketFn([this, nic](const PacketPtr& pkt) {
      if (const auto* cnp = pkt.as<RocePacket>(); cnp->isCnp) {
        sentCnps_.emplace_back(
            nic, simCtx_.now().getNs() / 1000, cnp->srcQPN());
      }
      return true;
    });
    transport->setOnMessageAckedCallback([](Message*) {});
    transport->setOnMessageReceivedCallback([](Message*) {});
  }

  // The CNPs the NICs send for `arrivals`.
  Cnps deliverAndGetCnps(const std::vector<CeArrival>& arrivals) {
    for (const auto& arrival : arrivals) {
      deliver(arrival);
    }
    scheduler_.run(Time::fromUs(100));
    return sentCnps_;
  }

 protected:
  static constexpr uint32_t kMsgBytes = 64;
  static constexpr auto kDcqcn = RoceTransportConfig::CongestionControl::DCQCN;

  void deliver(const CeArrival& arrival) {
    Socket* const socket =
        nics_.at(arrival.nic)
            ->connect(
                dstId_, /*port=*/1234, arrival.qpn, /*remoteQPN=*/arrival.qpn);
    expectedMsgs_.emplace_back().sizeBytes = kMsgBytes;
    socket->recv(&expectedMsgs_.back());
    const uint32_t msgIdx = msgsPerSocket_[socket]++;
    auto pkt = createPacket<PacketType::ROCE>(kMsgBytes);
    auto* const rocePkt = pkt.as<RocePacket>();
    rocePkt->setOpcode(/*isFirstPkt=*/true, /*isLastPkt=*/true);
    rocePkt->sequenceNum = msgIdx;
    rocePkt->psn = msgIdx + 1;
    // Local QPN == remote QPN: the socket's connection reads as the sender's.
    rocePkt->conn = socket->getConnection();
    pkt.as<Ipv6Packet>()->ecn = Ipv6Packet::EcnType::ECN_CE;
    pkt->tag.port = arrival.nicPort;
    simCtx_.schedule(Time::fromUs(arrival.atUs), [socket, pkt] {
      socket->onPacketRcvd(pkt);
    });
  }

  std::vector<std::unique_ptr<TestRoceTransport>> nics_;
  // Stable addresses: a socket keeps a pointer to the message it receives.
  std::deque<Message> expectedMsgs_;
  std::map<Socket*, uint32_t> msgsPerSocket_;
  Cnps sentCnps_;
};

TEST_F(DcqcnCnpPacingTest, TwoQpsOfOnePortWithinTheGapGetOneCnp) {
  addNic();
  EXPECT_EQ(deliverAndGetCnps({{0, 0, 0, 1}, {2, 0, 0, 2}}), Cnps({{0, 0, 1}}));
}

// The gap runs from the port's last CNP; a CNP answers its packet's QP.
TEST_F(DcqcnCnpPacingTest, CeEvery3UsWithA4UsGapGetsCnpsAt0And6And12) {
  addNic();
  EXPECT_EQ(
      deliverAndGetCnps(
          {{0, 0, 0, 1},
           {3, 0, 0, 2},
           {6, 0, 0, 3},
           {9, 0, 0, 4},
           {12, 0, 0, 5}}),
      Cnps({{0, 0, 1}, {0, 6, 3}, {0, 12, 5}}));
}

TEST_F(DcqcnCnpPacingTest, TwoNicsPaceTheirCnpsIndependently) {
  addNic();
  addNic();
  EXPECT_EQ(
      deliverAndGetCnps({{0, 0, 0, 1}, {1, 1, 0, 1}}),
      Cnps({{0, 0, 1}, {1, 1, 1}}));
}

TEST_F(DcqcnCnpPacingTest, TwoPortsOfOneNicPaceTheirCnpsIndependently) {
  addNic();
  EXPECT_EQ(
      deliverAndGetCnps({{0, 0, 0, 1}, {1, 0, 1, 2}, {2, 0, 0, 3}}),
      Cnps({{0, 0, 1}, {0, 1, 2}}));
}

TEST_F(DcqcnCnpPacingTest, ZeroGapAnswersEveryCeMarkedPacket) {
  nicCfg_.dcqcnCfg()->npMinTimeBetweenCnpsUs() = 0;
  addNic();
  EXPECT_EQ(
      deliverAndGetCnps({{0, 0, 0, 1}, {0, 0, 0, 2}, {1, 0, 0, 3}}),
      Cnps({{0, 0, 1}, {0, 0, 2}, {0, 1, 3}}));
}

// Each QP of one port gets CNPs, its gap timed from its own last CNP.
TEST_F(DcqcnCnpPacingTest, PerQpPacingTimesEachQpFromItsOwnLastCnp) {
  nicCfg_.dcqcnCfg()->npCnpPacingPerQp() = true;
  addNic();
  EXPECT_EQ(
      deliverAndGetCnps(
          {{0, 0, 0, 1}, {2, 0, 0, 2}, {3, 0, 0, 1}, {4, 0, 0, 1}}),
      Cnps({{0, 0, 1}, {0, 2, 2}, {0, 4, 1}}));
}

// With congestion control off a NIC sends no CNP, whatever the gap.
TEST_F(DcqcnCnpPacingTest, NoCongestionControlSendsNoCnp) {
  addNic(RoceTransportConfig::CongestionControl::NONE);
  EXPECT_TRUE(deliverAndGetCnps({{0, 0, 0, 1}, {5, 0, 0, 2}}).empty());
}

// npMinTimeBetweenCnpsUs is a DCQCN field: ZTR-RTT answers every CE mark.
TEST_F(DcqcnCnpPacingTest, ZtrRttAnswersEveryCeMarkedPacket) {
  addNic(RoceTransportConfig::CongestionControl::ZTR_RTT);
  EXPECT_EQ(
      deliverAndGetCnps({{0, 0, 0, 1}, {2, 0, 0, 2}}),
      Cnps({{0, 0, 1}, {0, 2, 2}}));
}

} // namespace packsim
