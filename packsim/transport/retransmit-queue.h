/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <optional>
#include <vector>

#include "packsim/transport/roce-send-info.h"

namespace packsim {

// A batch of packets to retransmit, returned by RetransmitQueue::takeBatch().
struct RetransmitBatch {
  // The packets to send again, oldest first.
  std::vector<RoceSendInfo> packets;
  // Their payload bytes, e.g. 200 for two 100-byte packets.
  uint64_t totalBytes{0};
};

/**
 * The data packets a RoCE loss-recovery strategy may have to send again: every
 * packet scheduled and not yet acknowledged, oldest first, and a cursor at the
 * next one to retransmit, with a cap on how many packets the cursor may still
 * hand out.
 *
 * Example usage:
 *
 *     RetransmitQueue queue;
 *     queue.push(info);                           // after scheduling a send
 *     queue.rewind(0, 1);                         // resend the oldest one
 *     const auto batch = queue.takeBatch(quota);  // in the socket's turn
 *     queue.popFront();                           // once it is acknowledged
 */
class RetransmitQueue {
 public:
  /**
   * Record a newly scheduled packet. The cursor moves past it, so a pending
   * retransmission is dropped, as a new send means none was waiting.
   *
   * @param info  The packet's send info.
   */
  void push(const RoceSendInfo& info);

  /**
   * Remove the oldest packet, keeping the cursor on the same packet.
   *
   * @return  The removed packet's send info.
   *
   * @throw std::runtime_error if the queue is empty.
   */
  RoceSendInfo popFront();

  /**
   * Remove the oldest packet, which an ACK acknowledges as `psn`.
   *
   * @param psn  The PSN the oldest packet must have.
   *
   * @return     The removed packet's send info.
   *
   * @throw std::runtime_error if the queue is empty or the oldest packet has
   *                           another PSN.
   */
  RoceSendInfo popAcked(uint32_t psn);

  /**
   * The sequence number after the message that `lastPacket` ends.
   *
   * @param lastPacket  The last packet of a message.
   *
   * @return            `lastPacket.sequenceNum` + 1.
   *
   * @throw std::runtime_error if that would wrap around.
   */
  static uint32_t seqNumAfter(const RoceSendInfo& lastPacket);

  // The oldest packet; the queue must not be empty.
  const RoceSendInfo& front() const noexcept;

  // Whether no packet is queued.
  bool empty() const noexcept {
    return packets_.empty();
  }

  // How many packets are queued.
  size_t size() const noexcept {
    return packets_.size();
  }

  /**
   * Point the cursor at the `index`-th oldest packet and let it hand out at
   * most `packetLimit` packets.
   *
   * @param index        Position of the next packet to retransmit, at most the
   *                     queue's size.
   * @param packetLimit  The most packets takeBatch() may still return.
   */
  void rewind(size_t index, uint32_t packetLimit) noexcept;

  /**
   * Take the packets at the cursor, up to `quota` bytes and the packet limit.
   * The first packet is taken even when it alone exceeds `quota`. Each returned
   * packet is marked as a retransmission, and only the last one asks for a
   * send callback.
   *
   * @param quota  Most bytes to return, e.g. one send turn's 64 KiB.
   *
   * @return       The packets and their total size; empty when none is due.
   *
   * @throw std::runtime_error if the cursor is past the end of the queue.
   */
  RetransmitBatch takeBatch(uint64_t quota);

  // Whether takeBatch() would return a packet.
  bool hasPending() const noexcept {
    return !packets_.empty() && cursor_ != packets_.size() && packetLimit_ > 0;
  }

  // Whether any queued packet asks for an ACK (RoceSendInfo::asksForAck()).
  bool anyAsksForAck() const noexcept;

  // Position of the newest queued packet that asks for an ACK, if any.
  std::optional<size_t> findNewestAskingForAck() const noexcept;

 private:
  // Every scheduled packet not yet acknowledged, lowest PSN first.
  std::deque<RoceSendInfo> packets_;
  // Position of the next packet to retransmit; packets_.size() when none is.
  size_t cursor_{0};
  // How many more packets the cursor may hand out before the next rewind.
  uint32_t packetLimit_{UINT32_MAX};
};

} // namespace packsim
