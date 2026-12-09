/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/token-bucket-pacer.h"

#include <algorithm>
#include <utility>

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
              options.enable,
              dst)),
      onBytesAvailable_(std::move(onBytesAvailable)),
      encapBytes_(options.encapBytes) {
  tokenBucket_->setNumBytesAvailable(options.wakeupBytes);
  tokenBucket_->setOnBytesAvailableCallback(
      [this](const FlexDeviceId&) { this->onBytesAvailable(); });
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

DataRate TokenBucketPacer::rate() const {
  return tokenBucket_->getRateParam();
}

void TokenBucketPacer::cancelRefresh() {
  tokenBucket_->cancelRefreshEvent();
}

void TokenBucketPacer::onBytesAvailable() {
  onBytesAvailable_();
}

uint32_t TokenBucketPacer::sendSizeToTokens(const uint32_t bytes) const {
  const auto numPkts = static_cast<double>(bytes) / kMaxRdmaPayload;
  const auto hdrBytes = numPkts * encapBytes_;
  return bytes + hdrBytes;
}

uint64_t TokenBucketPacer::byteQuotaFromTokens(const uint64_t tokens) const {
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
