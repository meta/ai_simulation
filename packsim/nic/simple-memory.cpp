/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/nic/simple-memory.h"

#include <algorithm>
#include <cmath>

#include <folly/logging/xlog.h>

namespace packsim {

namespace {
// Guards the division only: a share of zero or less would make the transfer
// infinite or negative. The share a starved reader really runs at is the
// caller's to floor.
constexpr double kGainDivisorFloor = 1e-9;
} // namespace

SimpleMemory::ReadTiming SimpleMemory::getReadTiming(const ReadRequest& read) {
  const double time = read.timeNs;

  // Delay solely due to memory bandwidth, at the share the read gets
  const double bwDelay = read.sizeBytes /
      (readBytesPerNs_ * std::max(read.gain, kGainDivisorFloor));
  const auto prevLastReadCompleteNs = lastReadCompleteNs_;
  // If last read completes after read latency, can ignore the latency
  if ((time + read.latencyNs) < lastReadCompleteNs_) {
    lastReadCompleteNs_ += bwDelay;
  } else {
    lastReadCompleteNs_ = time + bwDelay + read.latencyNs;
  }
  // if the read size is too small, we need to add a minimum delay
  // to avoid a race condition between 2 packets on the wire as they
  // will be both available to be sent at the same time.
  if (std::floor(lastReadCompleteNs_) == std::floor(prevLastReadCompleteNs)) {
    lastReadCompleteNs_ += 1.0;
  } else if (
      std::floor(lastReadCompleteNs_) < std::floor(prevLastReadCompleteNs)) {
    XLOGF(FATAL, "lastReadCompleteNs_ is less than prevLastReadCompleteNs_");
  }
  return ReadTiming{
      .delayNs = static_cast<uint64_t>(lastReadCompleteNs_ - time),
      .transferNs = read.sizeBytes == 0
          ? 0
          : std::max<uint64_t>(1, static_cast<uint64_t>(bwDelay)),
  };
}

uint64_t SimpleMemory::getWriteDelayNs(
    const size_t writeSize,
    const uint64_t timeNs) {
  return getWriteDelayNs(writeSize, timeNs, writeLatencyNs_);
}

uint64_t SimpleMemory::getWriteDelayNs(
    const size_t writeSize,
    const uint64_t timeNs,
    const double latencyNs) {
  const double time = timeNs;
  // Delay solely due to memory bandwidth
  const double bwDelay = writeSize / writeBytesPerNs_;
  const auto prevLastWriteCompleteNs = lastWriteCompleteNs_;
  // If last write completes after write latency, can ignore the latency
  if ((time + latencyNs) < lastWriteCompleteNs_) {
    lastWriteCompleteNs_ += bwDelay;
  } else {
    lastWriteCompleteNs_ = time + bwDelay + latencyNs;
  }
  if (std::floor(lastWriteCompleteNs_) == std::floor(prevLastWriteCompleteNs)) {
    lastWriteCompleteNs_ += 1.0;
  } else if (
      std::floor(lastWriteCompleteNs_) < std::floor(prevLastWriteCompleteNs)) {
    XLOGF(FATAL, "lastWriteCompleteNs_ is less than prevLastWriteCompleteNs_");
  }
  return lastWriteCompleteNs_ - time;
}
} // namespace packsim
