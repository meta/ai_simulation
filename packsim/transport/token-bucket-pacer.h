/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>

#include "packsim/kernel/data-rate.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/transport/rate-limiter.h"

namespace packsim {

/**
 * Paces a RoCE (RDMA over Converged Ethernet) socket's sends at a rate with a
 * token bucket, for a rate-based congestion control. The socket may send the
 * payload bytes that the tokens on hand pay for when every packet of at most
 * kMaxRdmaPayload bytes, a shorter last one included, costs its payload plus
 * the encapsulation. A send of N payload bytes takes N tokens plus the
 * encapsulation of N / kMaxRdmaPayload packets, fractions included, truncated
 * to whole tokens: with 102 encapsulation bytes, a 100-byte send takes 102
 * tokens.
 *
 * Example usage:
 *
 *      TokenBucketPacer pacer(
 *          simCtx,
 *          dst,
 *          {.bucketSizeBytes = 65536,
 *           .refreshPeriodNs = 1000,
 *           .rate = DataRate("400Gbps"),
 *           .wakeupBytes = 4200,
 *           .encapBytes = 102},
 *          [&socket] { socket.wakeupForSend(); });
 *      const size_t quota = pacer.adjustQuota(requestedBytes);
 *      pacer.onBytesSent(sentBytes);
 *      pacer.setRate(DataRate("100Gbps"));
 */
class TokenBucketPacer {
 public:
  struct Options {
    // The most tokens the bucket holds, in bytes. It starts empty.
    uint32_t bucketSizeBytes{0};
    // How often the bucket gains the tokens `rate` earns, in ns.
    double refreshPeriodNs{0};
    // The initial rate.
    DataRate rate;
    // The tokens, in bytes, at which the bucket wakes the socket.
    uint32_t wakeupBytes{0};
    // Encapsulation bytes each packet costs beyond its payload.
    uint32_t encapBytes{0};
  };

  // Called when the bucket refills to its wakeup level, so that the socket
  // tries again.
  using OnBytesAvailableCallback = std::function<void()>;

  /**
   * @param simCtx            The socket's simulation context.
   * @param dst               The socket's destination.
   * @param options           The bucket.
   * @param onBytesAvailable  Called when the bucket reaches
   *                          `options.wakeupBytes`.
   */
  TokenBucketPacer(
      SimContext& simCtx,
      const FlexDeviceId& dst,
      const Options& options,
      OnBytesAvailableCallback onBytesAvailable);

  // Withdraws the pending wakeup.
  ~TokenBucketPacer();

  // The bucket's callback refers to this pacer.
  TokenBucketPacer(const TokenBucketPacer&) = delete;
  TokenBucketPacer& operator=(const TokenBucketPacer&) = delete;
  TokenBucketPacer(TokenBucketPacer&&) = delete;
  TokenBucketPacer& operator=(TokenBucketPacer&&) = delete;

  /**
   * The payload bytes the socket may send now.
   *
   * @param requestedQuota  The payload bytes it wants to send.
   *
   * @return                At most `requestedQuota`.
   */
  size_t adjustQuota(size_t requestedQuota) const;

  /**
   * Take the tokens of a send.
   *
   * @param dataBytes  The payload bytes sent.
   *
   * @throw std::runtime_error if the send costs more tokens than the bucket
   *        held when last read; call adjustQuota() first in the same event.
   */
  void onBytesSent(uint32_t dataBytes);

  // Pace at `rate` from now on. The tokens earned since the bucket was last
  // read are credited at `rate` too, as DCQCN has always run.
  void setRate(const DataRate& rate);

  /**
   * Pace at `rate` from now on, after crediting at the current rate the tokens
   * earned since the bucket was last read.
   *
   * @param rate  The new rate.
   */
  void changeRate(const DataRate& rate);

  // The rate the bucket refills at.
  DataRate rate() const;

  // Whether the bucket holds its wakeup level of tokens.
  bool hasWakeupBytes() const;

  /**
   * Withdraw the pending wakeup, so that the simulation can finish. The bucket
   * is computed when it is read, so a later read still counts the tokens
   * earned until then.
   */
  void cancelRefresh();

  /**
   * Make sure the bucket wakes the socket once it holds its wakeup level of
   * tokens: re-arm a wakeup cancelRefresh() withdrew, or one that came a
   * rounding error early. Nothing changes while a wakeup is pending.
   */
  void armWakeup();

 private:
  // Tell the subscriber that the bucket reached its wakeup level.
  void onBytesAvailable();

  // The tokens a send of `bytes` payload bytes takes, with its headers' share.
  uint32_t sendSizeToTokens(uint32_t bytes) const noexcept;
  // The payload bytes `tokens` pay for, each packet with its headers.
  uint64_t byteQuotaFromTokens(uint64_t tokens) const noexcept;

  // Holds the tokens and refills them at the pacing rate.
  const std::unique_ptr<TokenBucketRateLimiter> tokenBucket_;
  // Called when the bucket refills to its wakeup level.
  const OnBytesAvailableCallback onBytesAvailable_;
  // The tokens, in bytes, at which the bucket wakes the socket.
  const uint32_t wakeupBytes_;
  // Encapsulation bytes each packet costs beyond its payload.
  const uint32_t encapBytes_;
};

} // namespace packsim
