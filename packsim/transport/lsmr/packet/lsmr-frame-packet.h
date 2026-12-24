/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <memory>
#include <optional>

#include <folly/io/IOBuf.h>
#include <libsoftmetaroce/codec/Packet.h>

#include "packsim/packet/base.h"
#include "packsim/packet/type_mapper.h"

namespace packsim::lsmr {

/**
 * A PackSim packet that carries one frame of the lsmr (libsoftmetaroce)
 * transport. The sending transport sets headerSize to PackSim's Ethernet, IPv6
 * and UDP headers plus lsmr's headers, padding and 4-byte mCRC (MetaRoCE
 * CRC), and payloadSize to lsmr's payload bytes, so that the packet occupies
 * the wire as the encoded frame would.
 *
 * The packet owns the frame, either as the decoded object or as its encoded
 * bytes, as the transport's packet mode selects, so it can be moved but not
 * copied. reset(), which runs whenever the pool hands the packet out, releases
 * any frame a dropped packet still held.
 *
 * When the NIC's endpoint registers its ports, the sending transport also
 * names the NIC port the frame leaves from and the peer's port it lands on:
 * the two ends of the lsmr port pair that the frame's flow uses. The endpoint
 * then sends the packet from that port instead of choosing one.
 *
 * Example usage:
 *
 *      PacketPtr pkt = createPacket<PacketType::LSMR_FRAME>(payloadBytes);
 *      pkt.as<LsmrFramePacket>()->frame = std::move(frame);
 *      // The receiving transport moves the frame out again.
 */
struct LsmrFramePacket : public UdpPacket {
  // Identifies a transmitted data frame so lsmr can retry a dropped frame in
  // both OBJECT and BYTES modes without decoding.
  struct DataFrameIdentity {
    // The 24-bit lsmr local QP number.
    uint32_t lsmrQpNum{0};
    // The MetaRoCE flow id.
    uint16_t flowId{0};
    // The flow sequence number.
    uint16_t fsn{0};
  };

  LsmrFramePacket() : UdpPacket(PacketType::LSMR_FRAME, 0) {}

  void reset() override {
    UdpPacket::reset();
    frame.reset();
    encoded.reset();
    egressNicPort.reset();
    dstNicPort.reset();
    outputQueue = 0;
    dataIdentity.reset();
  }

  [[nodiscard]] std::optional<uint16_t> chosenEgressNicPort()
      const noexcept override {
    return egressNicPort;
  }

  [[nodiscard]] std::optional<uint16_t> chosenDstNicPort()
      const noexcept override {
    return dstNicPort;
  }

  // The decoded frame, or null when the packet carries the encoded frame or
  // the receiving transport has taken it.
  std::unique_ptr<libsoftmetaroce::Packet> frame;
  // The encoded frame, with its mCRC, or null when the packet carries the
  // decoded frame or the receiving transport has taken it.
  std::unique_ptr<folly::IOBuf> encoded;
  // The NIC port the frame leaves from and the peer's port it is addressed to,
  // as lsmr chose them, or nullopt when the sending NIC's endpoint registered
  // no ports. The two are equal, because the transport pairs each port only
  // with the peer's port of the same number.
  std::optional<uint16_t> egressNicPort;
  std::optional<uint16_t> dstNicPort;
  // Output queue class charged for this frame (0 for data, 1 for ACK),
  // preserved across encoding.
  uint8_t outputQueue{0};
  // Set for outgoing data frames so lsmr can retry a frame dropped on a down
  // egress port on a live port.
  std::optional<DataFrameIdentity> dataIdentity;
};

} // namespace packsim::lsmr

namespace packsim {

template <>
struct PacketTypeMapper<PacketType::LSMR_FRAME> {
  using type = lsmr::LsmrFramePacket;
};
template <>
struct PacketEnumMapper<lsmr::LsmrFramePacket> {
  static constexpr PacketType value = PacketType::LSMR_FRAME;
};

} // namespace packsim
