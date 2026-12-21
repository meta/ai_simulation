/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <array>
#include <cstdint>
#include <optional>
#include <string>

#include "packsim/if/gen-cpp2/config_types.h"
#include "packsim/if/gen-cpp2/switch_config_types.h"
#include "packsim/packet/base.h"
#include "packsim/packet/ptr/PacketPtr.h"

namespace packsim {

/**
 * Selects a packet's queue and color from its Differentiated Services Code
 * Point (DSCP) value, with the mappings of a `QueueFilterConfig`.
 */
class DscpQueueFilter final {
 public:
  /**
   * @param filterCfg DSCP-to-queue and DSCP-to-color mappings.
   * @throw std::invalid_argument if either mapping has a DSCP key of 64 or
   *        more.
   */
  explicit DscpQueueFilter(const packsim::thrift::QueueFilterConfig& filterCfg);

  /**
   * @param pkt The packet to be queued
   * @return    The queue the DSCP-to-queue mapping gives the packet's DSCP
   *            value, or queue 0 for an unmapped value or a packet that is not
   *            IPv6
   */
  [[nodiscard]] uint8_t selectQueueToPush(const PacketPtr& pkt) const noexcept;

  /**
   * Sets the packet's color to the one the DSCP-to-color mapping gives its DSCP
   * value, or to GREEN for an unmapped value or a packet that is not IPv6.
   *
   * @param pkt The packet to colorize
   */
  void colorize(const PacketPtr& pkt) const noexcept;

 private:
  // DSCP is a 6-bit field (RFC 2474), so no DSCP value reaches this.
  static constexpr uint32_t kNumDscpValues = 64;
  // A packet that is not IPv6, or whose DSCP value the config does not map,
  // goes to this queue.
  static constexpr uint8_t kDefaultQueueIndex = 0;
  // A packet that is not IPv6, or whose DSCP value the config does not map,
  // gets this color.
  static constexpr packsim::thrift::PacketColor kDefaultColor =
      packsim::thrift::PacketColor::GREEN;

  // Throws std::invalid_argument naming `mapName` if `dscp` is not a DSCP
  // value.
  static void requireDscpKey(const std::string& mapName, uint32_t dscp);

  // Returns the packet's DSCP value, which indexes both tables, or nullopt if
  // the packet is not IPv6 or its DSCP field holds a value of 64 or more,
  // which only a cast can store.
  [[nodiscard]] static std::optional<uint8_t> getTableIndex(
      const PacketPtr& pkt) noexcept;

  // Entry i holds the mapping of DSCP value i, or the default for a value the
  // config does not map.
  std::array<uint8_t, kNumDscpValues> queueByDscp_{};
  std::array<packsim::thrift::PacketColor, kNumDscpValues> colorByDscp_{};
};

/*** Inline Definitions ***/

inline std::optional<uint8_t> DscpQueueFilter::getTableIndex(
    const PacketPtr& pkt) noexcept {
  const auto* ipv6 = pkt.tryAs<Ipv6Packet>();
  if (ipv6 == nullptr) {
    return std::nullopt;
  }
  const uint8_t dscp = ipv6->getDscpVal();
  if (dscp >= kNumDscpValues) {
    return std::nullopt;
  }
  return dscp;
}

inline uint8_t DscpQueueFilter::selectQueueToPush(
    const PacketPtr& pkt) const noexcept {
  const auto index = getTableIndex(pkt);
  return index ? queueByDscp_[*index] : kDefaultQueueIndex;
}

inline void DscpQueueFilter::colorize(const PacketPtr& pkt) const noexcept {
  const auto index = getTableIndex(pkt);
  pkt->tag.color = index ? colorByDscp_[*index] : kDefaultColor;
}

} // namespace packsim
