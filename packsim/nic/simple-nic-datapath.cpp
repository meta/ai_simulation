/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/nic/simple-nic-datapath.h"

#include <algorithm>
#include <cmath>
#include <stdexcept>
#include <utility>

#include <fmt/format.h>
#include <folly/logging/xlog.h>
#include <folly/memory/not_null.h>

#include "packsim/kernel/sim-context.h"

namespace packsim {

SimpleNicDatapath::SimpleNicDatapath(
    const SimContext& simCtx,
    const packsim::thrift::NicConfig& nicConfig,
    PayloadLatencyFns latencyFns)
    : SimpleNicDatapath(
          simCtx,
          /*readWindowCtx=*/nullptr,
          nicConfig,
          std::move(latencyFns),
          /*txNocHooks=*/{}) {}

SimpleNicDatapath::SimpleNicDatapath(
    SimContext& simCtx,
    const packsim::thrift::NicConfig& nicConfig,
    PayloadLatencyFns latencyFns,
    TxNocHooks txNocHooks)
    : SimpleNicDatapath(
          simCtx,
          &simCtx,
          nicConfig,
          std::move(latencyFns),
          std::move(txNocHooks)) {}

SimpleNicDatapath::SimpleNicDatapath(
    const SimContext& simCtx,
    SimContext* const readWindowCtx,
    const packsim::thrift::NicConfig& nicConfig,
    PayloadLatencyFns latencyFns,
    TxNocHooks txNocHooks)
    : simCtx_(simCtx),
      readWindowCtx_(readWindowCtx),
      chargesPayloadWrites_(
          static_cast<bool>(latencyFns.getPayloadWriteLatencyNsFn) ||
          nicConfig.writeLatencyNs().has_value()),
      latencyFns_(std::move(latencyFns)),
      txNocHooks_(std::move(txNocHooks)),
      memory_(makeMemory(nicConfig)) {}

SimpleNicDatapath::~SimpleNicDatapath() {
  closeReadWindowEvent_.cancel();
}

Time SimpleNicDatapath::reserveTx(const TxPacket& packet) {
  if (!packet.payloadRead.has_value()) {
    return Time{};
  }
  const PayloadAccess& read = *packet.payloadRead;
  // Opened before the share is read, so the first read of a run is timed with
  // this NIC's own transfer already counted against the fabric. Having no
  // subscriber is the default configuration: then no window is kept.
  const bool opensReadWindow =
      read.bytes > 0 && txNocHooks_.onTxBusyChanged && !isReadWindowOpen_;
  if (opensReadWindow) {
    isReadWindowOpen_ = true;
    onTxBusyChanged(/*busy=*/true);
  }
  SimpleMemory::ReadTiming timing;
  try {
    timing = timeRead(read);
  } catch (...) {
    // A read that cannot be timed leaves no window open behind it.
    if (opensReadWindow) {
      isReadWindowOpen_ = false;
      onTxBusyChanged(/*busy=*/false);
    }
    throw;
  }
  noteReadWindow(timing.transferNs, opensReadWindow);
  return Time::fromNs(timing.delayNs);
}

SimpleMemory::ReadTiming SimpleNicDatapath::timeRead(
    const PayloadAccess& read) {
  // Having no function is the default configuration, not a wiring bug: a read
  // takes the flat latency unless the owner gives one.
  const double latencyNs = read.bytes == 0 || !read.addr.has_value() ||
          !latencyFns_.getPayloadReadLatencyNsFn
      ? memory_.getReadLatencyNs()
      : static_cast<double>(getPayloadReadLatencyNsFn(*read.addr, read.bytes));
  return memory_.getReadTiming({
      .sizeBytes = read.bytes,
      .timeNs = simCtx_.nowNs(),
      .latencyNs = latencyNs,
      .gain = getTxNocGain(),
  });
}

std::optional<Time> SimpleNicDatapath::reserveRx(const RxPacket& packet) {
  // Received payload writes are charged only on request; without a function or
  // a configured write latency every payload counts as written on arrival.
  if (!packet.payloadWrite.has_value() || !chargesPayloadWrites_) {
    return std::nullopt;
  }
  const PayloadAccess& write = *packet.payloadWrite;
  const uint64_t nowNs = simCtx_.nowNs();
  if (write.bytes == 0) {
    return Time::fromNs(memory_.getWriteDelayNs(0, nowNs, /*latencyNs=*/0.0));
  }
  if (!write.addr.has_value() || !latencyFns_.getPayloadWriteLatencyNsFn) {
    return Time::fromNs(memory_.getWriteDelayNs(write.bytes, nowNs));
  }
  return Time::fromNs(memory_.getWriteDelayNs(
      write.bytes, nowNs, getPayloadWriteLatencyNs(write)));
}

bool SimpleNicDatapath::readsPayloadWriteAddresses() const noexcept {
  return static_cast<bool>(latencyFns_.getPayloadWriteLatencyNsFn);
}

SimpleMemory SimpleNicDatapath::makeMemory(
    const packsim::thrift::NicConfig& nicConfig) {
  const double memoryBytesPerNs = *nicConfig.readGbps() / 8.0;
  const double readLatencyNs = *nicConfig.readLatencyNs();
  const std::optional<double> writeLatencyNs =
      nicConfig.writeLatencyNs().to_optional();
  if (writeLatencyNs.has_value() &&
      (!std::isfinite(*writeLatencyNs) || *writeLatencyNs < 0)) {
    throw std::invalid_argument(
        fmt::format(
            "NicConfig.writeLatencyNs must be finite and not negative, got {}",
            *writeLatencyNs));
  }
  return SimpleMemory(
      memoryBytesPerNs,
      memoryBytesPerNs,
      readLatencyNs,
      writeLatencyNs.value_or(readLatencyNs));
}

uint64_t SimpleNicDatapath::getPayloadReadLatencyNsFn(
    const uint64_t addr,
    const size_t sizeBytes) const {
  XCHECK(latencyFns_.getPayloadReadLatencyNsFn)
      << "no payload-read latency function given";
  return latencyFns_.getPayloadReadLatencyNsFn(addr, sizeBytes);
}

uint64_t SimpleNicDatapath::getPayloadWriteLatencyNs(
    const PayloadAccess& write) const {
  XCHECK(latencyFns_.getPayloadWriteLatencyNsFn)
      << "no payload-write latency function given";
  XCHECK(write.addr.has_value()) << "a payload write at no known address";
  if (write.regionKey.has_value() && latencyFns_.getRegionWriteLatencyNsFn) {
    return latencyFns_.getRegionWriteLatencyNsFn(
        *write.addr, write.bytes, *write.regionKey);
  }
  return latencyFns_.getPayloadWriteLatencyNsFn(*write.addr, write.bytes);
}

double SimpleNicDatapath::getTxNocGain() const {
  // Having no function is the default configuration: every read runs at the
  // full rate.
  if (!txNocHooks_.getTxNocGainFn) {
    return 1.0;
  }
  const double gain = getTxNocGainFn();
  if (std::isnan(gain)) {
    throw std::invalid_argument("TxNocHooks.getTxNocGainFn returned NaN");
  }
  return std::clamp(gain, kMinNocGain, 1.0);
}

void SimpleNicDatapath::noteReadWindow(
    const uint64_t transferNs,
    const bool opensReadWindow) {
  // Without a subscriber, the default, there is no window to keep.
  if (!txNocHooks_.onTxBusyChanged) {
    return;
  }
  const uint64_t nowNs = simCtx_.nowNs();
  // Added rather than assigned: a read queued behind another keeps the
  // memory busy too.
  closeReadWindowAtNs_ = std::max(closeReadWindowAtNs_, nowNs) + transferNs;
  if (opensReadWindow) {
    scheduleReadWindowClose(closeReadWindowAtNs_ - nowNs);
  }
}

void SimpleNicDatapath::closeReadWindow() {
  const uint64_t nowNs = simCtx_.nowNs();
  // Rescheduled rather than cancelled when reads extend the window: one event
  // per NIC however long the run of reads lasts.
  if (nowNs < closeReadWindowAtNs_) {
    scheduleReadWindowClose(closeReadWindowAtNs_ - nowNs);
    return;
  }
  isReadWindowOpen_ = false;
  onTxBusyChanged(/*busy=*/false);
}

void SimpleNicDatapath::scheduleReadWindowClose(const uint64_t delayNs) {
  closeReadWindowEvent_ =
      folly::not_null<SimContext*>{readWindowCtx_}->schedule(
          Time::fromNs(delayNs), &SimpleNicDatapath::closeReadWindow, this);
}

double SimpleNicDatapath::getTxNocGainFn() const {
  XCHECK(txNocHooks_.getTxNocGainFn) << "no TX NoC gain function given";
  return txNocHooks_.getTxNocGainFn();
}

void SimpleNicDatapath::onTxBusyChanged(const bool busy) {
  XCHECK(txNocHooks_.onTxBusyChanged) << "no TX busy subscriber given";
  txNocHooks_.onTxBusyChanged(busy);
}

} // namespace packsim
