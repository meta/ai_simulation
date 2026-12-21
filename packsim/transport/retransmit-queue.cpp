/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/retransmit-queue.h"

#include <algorithm>
#include <limits>
#include <stdexcept>

#include <fmt/format.h>

namespace packsim {

void RetransmitQueue::push(const RoceSendInfo& info) {
  packets_.emplace_back(info);
  cursor_ = packets_.size();
}

RoceSendInfo RetransmitQueue::popFront() {
  if (packets_.empty()) {
    throw std::runtime_error("Retransmit queue is empty: nothing to pop");
  }
  RoceSendInfo info = packets_.front();
  packets_.pop_front();
  if (cursor_ > 0) {
    --cursor_;
  }
  return info;
}

RoceSendInfo RetransmitQueue::popAcked(const uint32_t psn) {
  if (packets_.empty()) {
    throw std::runtime_error("Retransmit queue empty during ACK processing");
  }
  if (packets_.front().psn != psn) {
    throw std::runtime_error(
        fmt::format(
            "Retransmit queue PSN mismatch: expected {}, got {}",
            psn,
            packets_.front().psn));
  }
  return popFront();
}

uint32_t RetransmitQueue::seqNumAfter(const RoceSendInfo& lastPacket) {
  if (lastPacket.sequenceNum == std::numeric_limits<uint32_t>::max()) {
    throw std::runtime_error(
        "Sequence number wrapped around during ACK processing");
  }
  return lastPacket.sequenceNum + 1;
}

const RoceSendInfo& RetransmitQueue::front() const noexcept {
  return packets_.front();
}

void RetransmitQueue::rewind(
    const size_t index,
    const uint32_t packetLimit) noexcept {
  cursor_ = index;
  packetLimit_ = packetLimit;
}

RetransmitBatch RetransmitQueue::takeBatch(const uint64_t quota) {
  RetransmitBatch batch;
  while (batch.totalBytes < quota && packetLimit_ > 0) {
    if (packets_.size() < cursor_) {
      throw std::runtime_error("Retransmit pointer exceeds queue size");
    }
    if (packets_.empty() || cursor_ == packets_.size()) {
      break;
    }
    auto info = packets_[cursor_];
    if (!batch.packets.empty() && batch.totalBytes + info.packetSize > quota) {
      break;
    }
    info.isRetransmit = true;
    ++cursor_;
    --packetLimit_;
    batch.totalBytes += info.packetSize;
    info.callbackOnSend = false;
    batch.packets.emplace_back(info);
  }
  if (!batch.packets.empty()) {
    batch.packets.back().callbackOnSend = true;
  }
  return batch;
}

bool RetransmitQueue::anyAsksForAck() const noexcept {
  return std::any_of(
      packets_.begin(), packets_.end(), [](const RoceSendInfo& info) {
        return info.asksForAck();
      });
}

std::optional<size_t> RetransmitQueue::findNewestAskingForAck() const noexcept {
  for (size_t index = packets_.size(); index > 0; --index) {
    if (packets_[index - 1].asksForAck()) {
      return index - 1;
    }
  }
  return std::nullopt;
}

} // namespace packsim
