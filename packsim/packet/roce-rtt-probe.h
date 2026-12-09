/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <optional>

#include "packsim/kernel/time.h"
#include "packsim/packet/base.h"
#include "packsim/packet/roce.h"

namespace packsim {

/**
 * An RTT (round-trip time) probe of a queue pair, or the receiver's echo of
 * one, for a congestion control that measures the delay of its path (see
 * CongestionControl::takeRttProbeRequest). A control packet: it takes no PSN,
 * asks for no ACK and is not written to memory. Each end stamps the probe when
 * it leaves or arrives, and the echo carries the stamps back, so that the
 * sender can take out the time the probe spent at the receiver:
 *
 *   rtt = (echo arrival - probeSentAt) - (echoSentAt - probeArrivedAt)
 *
 * The stamps are simulator state, not header bytes, as a NIC keeps its
 * timestamps in hardware.
 */
struct RoceRttProbePacket : public RocePacket {
  explicit RoceRttProbePacket() : RocePacket(PacketType::ROCE_RTT_PROBE, 0) {}
  ~RoceRttProbePacket() override = default;

  /** Reset packet to initial state. */
  void reset() override {
    RocePacket::reset();
    isEcho = false;
    probeId = 0;
    probeSentAt = Time();
    probeArrivedAt = Time();
    echoSentAt = Time();
    probeNicPort.reset();
    echoNicPort.reset();
  }

  // Whether this is the receiver's echo rather than the sender's probe.
  bool isEcho{false};
  // The id the sender's congestion control gave the probe; the echo carries it
  // back.
  uint32_t probeId{0};
  // When the probe's last bit left the sender's NIC.
  Time probeSentAt;
  // When the probe reached the receiver's transport.
  Time probeArrivedAt;
  // When the echo's last bit left the receiver's NIC.
  Time echoSentAt;
  // The NIC port the probe left the sender on, e.g. 0; empty for a transport
  // driven without ports.
  std::optional<uint16_t> probeNicPort;
  // The NIC port the echo left the receiver on, e.g. 0; empty for a transport
  // driven without ports.
  std::optional<uint16_t> echoNicPort;
};

} // namespace packsim
