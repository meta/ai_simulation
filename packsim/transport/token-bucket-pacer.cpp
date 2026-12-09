/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/token-bucket-pacer.h"

#include <algorithm>
#include <ostream>
#include <utility>

#include <folly/logging/LogStreamProcessor.h>
#include <folly/logging/xlog.h>

#include "packsim/kernel/data-rate.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/transport/rate-limiter.h"
#include "packsim/transport/roce-constants.h"

namespace packsim {

TokenBucketPacer::TokenBucketPacer(
    SimContext& simCtx,
    const FlexDeviceId& dst,
    const Options& options,
    OnBytesAvailableCallback onBytesAvailable)
    : tokenBucket_(
          std::make_unique<TokenBucketRateLimiter>(
              &simCtx,
              options.bucketSizeBytes,
              options.rate,
              options.refreshPeriodNs,
              /*en=*/true,
              dst)),
      onBytesAvailable_(std::move(onBytesAvailable)),
      wakeupBytes_(options.wakeupBytes),
      encapBytes_(options.encapBytes) {
  tokenBucket_->setNumBytesAvailable(options.wakeupBytes);
  tokenBucket_->setOnBytesAvailableCallback(
      [this](const FlexDeviceId&) { this->onBytesAvailable(); });
}

TokenBucketPacer::~TokenBucketPacer() {
  tokenBucket_->cancelRefreshEvent();
}

size_t TokenBucketPacer::adjustQuota(const size_t requestedQuota) const {
  return std::min(
      requestedQuota,
      byteQuotaFromTokens(
          static_cast<uint64_t>(tokenBucket_->getMaxBytesAllowed())));
}

void TokenBucketPacer::onBytesSent(const uint32_t dataBytes) {
  tokenBucket_->consumeTokens(sendSizeToTokens(dataBytes));
}

void TokenBucketPacer::setRate(const DataRate& rate) {
  tokenBucket_->setRateParam(rate);
}

void TokenBucketPacer::changeRate(const DataRate& rate) {
  // A read brings the bucket up to now at the rate it has earned at.
  (void)tokenBucket_->getMaxBytesAllowed();
  tokenBucket_->setRateParam(rate);
}

DataRate TokenBucketPacer::rate() const {
  return tokenBucket_->getRateParam();
}

bool TokenBucketPacer::hasWakeupBytes() const {
  return tokenBucket_->getMaxBytesAllowed() >= wakeupBytes_;
}

void TokenBucketPacer::cancelRefresh() {
  tokenBucket_->cancelRefreshEvent();
}

void TokenBucketPacer::armWakeup() {
  tokenBucket_->ensureRefreshEvent();
}

void TokenBucketPacer::onBytesAvailable() {
  XCHECK(onBytesAvailable_) << "no bytes-available subscriber";
  onBytesAvailable_();
}

uint32_t TokenBucketPacer::sendSizeToTokens(
    const uint32_t bytes) const noexcept {
  const auto numPkts = static_cast<double>(bytes) / kMaxRdmaPayload;
  const auto hdrBytes = numPkts * encapBytes_;
  return bytes + hdrBytes;
}

uint64_t TokenBucketPacer::byteQuotaFromTokens(
    const uint64_t tokens) const noexcept {
  const uint64_t fullSizePktTokens = kMaxRdmaPayload + encapBytes_;
  const uint64_t maxFullPkts = tokens / fullSizePktTokens;
  uint64_t byteQuota = maxFullPkts * kMaxRdmaPayload;
  const uint64_t remTokens = tokens - maxFullPkts * fullSizePktTokens;
  if (remTokens > encapBytes_) {
    byteQuota += (remTokens - encapBytes_);
  }
  return byteQuota;
}

} // namespace packsim
