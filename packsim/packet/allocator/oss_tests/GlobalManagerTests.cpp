/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <array>
#include <string>

#include <gtest/gtest.h>

#include "packsim/packet/allocator/GlobalManager.h"
#include "packsim/packet/base.h"

namespace packsim {

TEST(GlobalManagerTests, TestTakeAndReturn) {
  auto* ethernetPfcPacketPkt =
      packsim::GlobalManager::takePacket<packsim::EthernetPfcPacket>();
  auto* udpPacketPkt =
      packsim::GlobalManager::takePacket<packsim::PacketType::UDP>();

  ASSERT_EQ(ethernetPfcPacketPkt->pktType, packsim::PacketType::ETHERNET_PFC);
  ASSERT_EQ(udpPacketPkt->pktType, packsim::PacketType::UDP);

  packsim::GlobalManager::returnPacket(ethernetPfcPacketPkt);
  packsim::GlobalManager::returnPacket(udpPacketPkt);
}

// Counts its destructions, so a test can tell a packet the pool deleted from
// one it kept. It keeps the type that `Packet` sets, so the pool files it, and
// `pop<Packet>()` returns it, as a plain `Packet`.
struct CountedPacket : Packet {
  ~CountedPacket() override {
    ++destroyedCount;
  }
  static inline int destroyedCount = 0;
};

// A thread that frees more packets than it takes -- a switch thread dropping
// the last reference an LLR replay buffer held -- must not keep them all.
TEST(PacketAllocatorTests, DeletesPacketsReturnedPastTheCap) {
  // Arrange
  CountedPacket::destroyedCount = 0;
  detail::PacketAllocator allocator{/*maxSparePerType=*/2};
  const std::array<CountedPacket*, 3> packets{
      new CountedPacket(), new CountedPacket(), new CountedPacket()};

  // Act
  for (auto* packet : packets) {
    allocator.push(packet);
  }

  // Assert: the third was deleted, and the two kept come back newest first.
  EXPECT_EQ(CountedPacket::destroyedCount, 1);
  auto* const newest = allocator.pop<Packet>();
  auto* const oldest = allocator.pop<Packet>();
  EXPECT_EQ(newest, packets[1]);
  EXPECT_EQ(oldest, packets[0]);
  // Delete what came back: if the cap failed, the pool still holds a packet,
  // which its destructor deletes.
  delete newest;
  delete oldest;
}

} // namespace packsim
