/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <optional>

#include <folly/Function.h>

#include "packsim/kernel/time.h"

namespace packsim {

struct SimContext;

/**
 * The NIC hardware between a transport and the NIC's ports: the pipeline a
 * packet passes from the moment the transport hands it over to be sent until it
 * enters its egress port, and the pipeline a received packet passes before the
 * transport processes it, including the NIC's reads and writes of payloads in
 * its memory. The transport decides which packets to send and what a received
 * packet means; the datapath decides how long the NIC takes to move each one.
 *
 * A transport reserves each packet in one of two forms. The synchronous form,
 * reserveTx() or reserveRx(), returns the packet's delay, and the transport
 * schedules what follows. The callback form, reserveTxWithCallback() or
 * reserveRxWithCallback(), raises a callback when the packet may go on, which
 * lets a datapath finish a packet on events after its reservation, such as the
 * deliveries of an on-chip network model. Its default schedules the callback at
 * the synchronous form's delay, so a datapath that does not override it gives
 * the same events in the same order. A datapath that can only finish its
 * packets on later events overrides the callback forms, and its synchronous
 * forms throw std::logic_error.
 *
 * In either form, a datapath that serializes payload accesses on DMA engines
 * completes the accesses of each engine in the order they were reserved, so a
 * packet whose payload access is fast does not leave before one reserved ahead
 * of it on the same engine. Packets on different engines, and packets without
 * a payload access, such as an ACK, may complete in any order.
 *
 * Example usage, by a transport that sends a data packet:
 *
 *      const Time delay = datapath.reserveTx({
 *          .payloadRead = INicDatapath::PayloadAccess{
 *              .bytes = 4096, .addr = 0x2000000}});
 *      simCtx->schedule(delay, &MyTransport::sendToPort, this, pkt);
 *
 * or, in the callback form:
 *
 *      datapath.reserveTxWithCallback(
 *          *simCtx,
 *          {.payloadRead = INicDatapath::PayloadAccess{
 *               .bytes = 4096, .addr = 0x2000000}},
 *          [this, pkt] { sendToPort(pkt); });
 */
class INicDatapath {
 public:
  // Payload bytes the NIC moves between a packet and its memory.
  struct PayloadAccess {
    // Bytes moved. An access of zero bytes moves no data, but still takes its
    // turn behind the accesses reserved before it.
    uint64_t bytes{0};
    // Where the payload is in the NIC's memory, when the transport knows it,
    // for example 0x2000000.
    std::optional<uint64_t> addr;
    // The memory region a received payload lands in, when the transport knows
    // one: the key of the receive buffer that a SEND lands in, or the remote
    // key a WRITE names. A datapath may charge a write by the attributes of its
    // region.
    std::optional<uint32_t> regionKey;
  };

  // A packet the transport hands to the NIC to send.
  struct TxPacket {
    // The payload the NIC reads from its memory for the packet, or none for a
    // packet whose bytes do not come from memory, such as an ACK.
    std::optional<PayloadAccess> payloadRead;
    // The packet's egress port, as its position from 0 among the ports
    // registered with the transport, when the transport chooses the port.
    std::optional<uint16_t> portSlot;
  };

  // A packet the NIC received for the transport.
  struct RxPacket {
    // The payload the NIC writes to its memory before the transport processes
    // the packet, or none for a packet whose payload is not written, such as an
    // ACK.
    std::optional<PayloadAccess> payloadWrite;
    // The port the packet arrived on, as its position from 0 among the ports
    // registered with the transport, when the transport knows it.
    std::optional<uint16_t> portSlot;
  };

  // Raised once, when a packet the transport handed over may enter its egress
  // port.
  using OnTxReadyCallback = folly::Function<void()>;
  // Raised once, when the transport may process a packet the NIC received.
  using OnRxReadyCallback = folly::Function<void()>;

  virtual ~INicDatapath() = default;

  /**
   * Reserve the NIC's transmit pipeline for one packet the transport sends. A
   * transport reserves its packets in the order it hands them over.
   *
   * @param packet  The packet.
   *
   * @return        Delay from now until the packet may enter its egress port.
   *
   * @throw std::logic_error  The datapath finishes packets only on later
   *                          events; reserve the packet with
   *                          reserveTxWithCallback().
   */
  [[nodiscard]] virtual Time reserveTx(const TxPacket& packet) = 0;

  /**
   * Reserve the NIC's receive pipeline for one packet the NIC received. A
   * transport reserves its packets in the order they arrive.
   *
   * @param packet  The packet.
   *
   * @return        Delay from now until the transport may process the packet,
   *                or std::nullopt when the NIC hands it over as it arrives.
   *
   * @throw std::logic_error  The datapath finishes packets only on later
   *                          events; reserve the packet with
   *                          reserveRxWithCallback().
   */
  [[nodiscard]] virtual std::optional<Time> reserveRx(
      const RxPacket& packet) = 0;

  /**
   * Reserve the NIC's transmit pipeline for one packet the transport sends, as
   * reserveTx() does, and raise `onReady` when the packet may enter its egress
   * port. `onReady` runs from an event of `simCtx`, never inside this call.
   *
   * The default schedules `onReady` on `simCtx` at the delay reserveTx()
   * returns.
   *
   * @param simCtx   The transport's simulation context, on which `onReady`
   *                 runs.
   * @param packet   The packet.
   * @param onReady  Raised once. Must not be empty; aborts otherwise.
   */
  virtual void reserveTxWithCallback(
      SimContext& simCtx,
      const TxPacket& packet,
      OnTxReadyCallback onReady);

  /**
   * Reserve the NIC's receive pipeline for one packet the NIC received, as
   * reserveRx() does, and raise `onReady` when the transport may process the
   * packet. `onReady` runs inside this call when the NIC hands the packet over
   * as it arrives, and from an event of `simCtx` otherwise.
   *
   * The default raises `onReady` at once when reserveRx() returns
   * std::nullopt, and otherwise schedules it on `simCtx` at the delay
   * reserveRx() returns.
   *
   * @param simCtx   The transport's simulation context, on which `onReady`
   *                 runs.
   * @param packet   The packet.
   * @param onReady  Raised once. Must not be empty; aborts otherwise.
   */
  virtual void reserveRxWithCallback(
      SimContext& simCtx,
      const RxPacket& packet,
      OnRxReadyCallback onReady);

  /**
   * Whether reserveRx() can read the address of a packet's payload write. A
   * transport may leave the address and the region key out of the packets it
   * gives a datapath that answers false, and so skip the work of finding
   * them.
   *
   * @return  True, unless the datapath never reads the address.
   */
  [[nodiscard]] virtual bool readsPayloadWriteAddresses() const noexcept {
    return true;
  }
};

} // namespace packsim
