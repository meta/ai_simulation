/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "packsim/kernel/device-id.h"
#include "packsim/kernel/time.h"
#include "packsim/packet/base.h"
#include "packsim/packet/roce-rtt-probe.h"
#include "packsim/packet/roce.h"

namespace packsim {

TEST(BthOpcodeToString, MapsEachKnownOpcode) {
  EXPECT_STREQ(bthOpcodeToString(BthOpcode::SEND_FIRST), "SEND_FIRST");
  EXPECT_STREQ(bthOpcodeToString(BthOpcode::SEND_MIDDLE), "SEND_MIDDLE");
  EXPECT_STREQ(bthOpcodeToString(BthOpcode::SEND_LAST), "SEND_LAST");
  EXPECT_STREQ(
      bthOpcodeToString(BthOpcode::SEND_FIRST_AND_LAST), "SEND_FIRST_AND_LAST");
  EXPECT_STREQ(bthOpcodeToString(BthOpcode::CNP), "CNP");
}

TEST(BthOpcodeToString, UnknownOpcodeFallsBackToUnknown) {
  EXPECT_STREQ(bthOpcodeToString(BthOpcode{200}), "UNKNOWN");
}

TEST(RocePacketSetOpcode, FirstAndLastPacket) {
  RocePacket pkt;
  pkt.setOpcode(/*isFirstPkt=*/true, /*isLastPkt=*/true);
  EXPECT_EQ(pkt.opcode, BthOpcode::SEND_FIRST_AND_LAST);
  EXPECT_TRUE(pkt.isLastPkt());
}

TEST(RocePacketSetOpcode, FirstPacketOnly) {
  RocePacket pkt;
  pkt.setOpcode(/*isFirstPkt=*/true, /*isLastPkt=*/false);
  EXPECT_EQ(pkt.opcode, BthOpcode::SEND_FIRST);
  EXPECT_FALSE(pkt.isLastPkt());
}

TEST(RocePacketSetOpcode, LastPacketOnly) {
  RocePacket pkt;
  pkt.setOpcode(/*isFirstPkt=*/false, /*isLastPkt=*/true);
  EXPECT_EQ(pkt.opcode, BthOpcode::SEND_LAST);
  EXPECT_TRUE(pkt.isLastPkt());
}

TEST(RocePacketSetOpcode, MiddlePacket) {
  RocePacket pkt;
  pkt.setOpcode(/*isFirstPkt=*/false, /*isLastPkt=*/false);
  EXPECT_EQ(pkt.opcode, BthOpcode::SEND_MIDDLE);
  EXPECT_FALSE(pkt.isLastPkt());
}

TEST(RocePacketIsLastPkt, CnpCountsAsLast) {
  RocePacket pkt;
  pkt.opcode = BthOpcode::CNP;
  EXPECT_TRUE(pkt.isLastPkt());
}

TEST(RocePacketQpn, ReadsQpnsFromConnection) {
  const FlexDeviceId src(std::vector<uint32_t>{1, 0, 0, 0, 0, 0, 0, 1});
  const FlexDeviceId dst(std::vector<uint32_t>{2, 0, 0, 0, 0, 0, 0, 2});
  const QPConnection conn(src, dst, /*srcQPN=*/111, /*dstQPN=*/222);
  RocePacket pkt;
  pkt.conn = &conn;
  EXPECT_EQ(pkt.srcQPN(), 111u);
  EXPECT_EQ(pkt.dstQPN(), 222u);
}

TEST(RocePacketReset, RestoresRoceFieldDefaults) {
  const IPConnection ackedConn;
  RocePacket pkt;
  // Set every RoCE-owned field to a non-default value so reset() is exercised
  // for all of them.
  pkt.psn = 5;
  pkt.immData = 11;
  pkt.sequenceNum = 12;
  pkt.opcode = BthOpcode::SEND_LAST;
  pkt.nackTimer = 3;
  pkt.isAck = true;
  pkt.isNack = true;
  pkt.isCnp = true;
  pkt.ackReq = true;
  pkt.isWrite = true;
  pkt.isWriteImm = true;
  pkt.sendOrWriteData = 13;
  pkt.recvCredit = 17;
  pkt.egressNicPort = 3;
  pkt.dstNicPort = 5;
  pkt.isCoalescedAck = true;
  pkt.ackedConn = &ackedConn;
  pkt.coalescesAcks = true;

  pkt.reset();

  EXPECT_EQ(pkt.psn, 0u);
  EXPECT_EQ(pkt.immData, 0u);
  EXPECT_EQ(pkt.sequenceNum, 0u);
  EXPECT_EQ(pkt.opcode, BthOpcode::SEND_FIRST);
  EXPECT_EQ(pkt.nackTimer, UINT8_MAX);
  EXPECT_FALSE(pkt.isAck);
  EXPECT_FALSE(pkt.isNack);
  EXPECT_FALSE(pkt.isCnp);
  EXPECT_FALSE(pkt.ackReq);
  EXPECT_FALSE(pkt.isWrite);
  EXPECT_FALSE(pkt.isWriteImm);
  EXPECT_EQ(pkt.sendOrWriteData, 0u);
  EXPECT_EQ(pkt.recvCredit, 0u);
  EXPECT_FALSE(pkt.egressNicPort.has_value());
  EXPECT_FALSE(pkt.dstNicPort.has_value());
  EXPECT_FALSE(pkt.isCoalescedAck);
  EXPECT_EQ(pkt.ackedConn, nullptr);
  EXPECT_FALSE(pkt.coalescesAcks);
}

TEST(RoceWritePacketReset, RestoresTheDestinationAndTheRoceFields) {
  RoceWritePacket pkt;
  pkt.psn = 5;
  pkt.isWrite = true;
  pkt.sendOrWriteData = 13;
  pkt.dest = RoceWriteDest{.addr = 14, .workloadId = 15, .dstRank = 16};

  pkt.reset();

  EXPECT_EQ(pkt.psn, 0u);
  EXPECT_FALSE(pkt.isWrite);
  EXPECT_EQ(pkt.sendOrWriteData, 0u);
  EXPECT_EQ(pkt.dest.addr, 0u);
  EXPECT_EQ(pkt.dest.workloadId, 0u);
  EXPECT_EQ(pkt.dest.dstRank, 0u);
  EXPECT_EQ(pkt.pktType, PacketType::ROCE_WRITE);
}

// The destination is simulator state, not header bytes, so a WRITE's first
// packet takes as long on the wire as any other RoCE packet of its payload.
TEST(RoceWritePacket, IsAsLargeOnTheWireAsARocePacket) {
  RocePacket rocePkt;
  RoceWritePacket writePkt;
  rocePkt.payloadSize = 100;
  writePkt.payloadSize = 100;

  EXPECT_EQ(writePkt.getSize(), rocePkt.getSize());
}

TEST(RoceWritePacketReset, KeepsTheSizeOfAResetRocePacket) {
  RocePacket rocePkt;
  RoceWritePacket writePkt;
  rocePkt.payloadSize = 100;
  writePkt.payloadSize = 100;

  rocePkt.reset();
  writePkt.reset();

  EXPECT_EQ(writePkt.getSize(), rocePkt.getSize());
}

TEST(RoceRttProbePacketReset, RestoresTheProbeAndTheRoceFields) {
  RoceRttProbePacket pkt;
  pkt.psn = 5;
  pkt.isEcho = true;
  pkt.probeId = 7;
  pkt.probeSentAt = Time::fromNs(1);
  pkt.probeArrivedAt = Time::fromNs(2);
  pkt.echoSentAt = Time::fromNs(3);
  pkt.probeNicPort = 1;
  pkt.echoNicPort = 2;

  pkt.reset();

  EXPECT_EQ(pkt.psn, 0u);
  EXPECT_FALSE(pkt.isEcho);
  EXPECT_EQ(pkt.probeId, 0u);
  EXPECT_EQ(pkt.probeSentAt, Time());
  EXPECT_EQ(pkt.probeArrivedAt, Time());
  EXPECT_EQ(pkt.echoSentAt, Time());
  EXPECT_FALSE(pkt.probeNicPort.has_value());
  EXPECT_FALSE(pkt.echoNicPort.has_value());
  EXPECT_EQ(pkt.pktType, PacketType::ROCE_RTT_PROBE);
}

// The stamps are simulator state, not header bytes, so a probe takes as long on
// the wire as any other RoCE packet of its payload.
TEST(RoceRttProbePacket, IsAsLargeOnTheWireAsARocePacket) {
  RocePacket rocePkt;
  RoceRttProbePacket probePkt;
  rocePkt.payloadSize = 4;
  probePkt.payloadSize = 4;

  EXPECT_EQ(probePkt.getSize(), rocePkt.getSize());
}

} // namespace packsim
