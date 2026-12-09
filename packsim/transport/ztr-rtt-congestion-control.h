/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstddef>
#include <cstdint>

#include <folly/memory/not_null.h>

#include "packsim/if/gen-cpp2/roce_v2_config_types.h"
#include "packsim/kernel/data-rate.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/transport/congestion-control.h"
#include "packsim/transport/token-bucket-pacer.h"
#include "packsim/transport/ztr-rtt-rate.h"

namespace packsim {

/**
 * ZTR-RTT (zero-touch RoCE, round-trip-time based) congestion control for one
 * direction of one queue pair: the rate update of ZtrRttRate, driven by the
 * socket's send turns and RTT probes, paced by a token bucket at r * BW_G.
 *
 * The socket sends only when the bucket holds a full send turn, so that every
 * turn but the last of a message sends whole packets: the transport polls its
 * sockets whenever a send completes, and would otherwise send whatever tokens
 * have accrued since.
 *
 * Example usage, as the RoCE transport builds it for each socket:
 *
 *      auto cc = std::make_unique<ZtrRttCongestionControl>(
 *          socket,
 *          simCtx,
 *          ZtrRttCongestionControl::Options{
 *              .cfg = ztrRttCfg,
 *              .src = src,
 *              .dst = dst,
 *              .localQpn = 7,
 *              .nicSpeed = DataRate("800Gbps"),
 *              .encapBytes = 102});
 */
class ZtrRttCongestionControl final : public CongestionControl {
 public:
  struct Options {
    // The parameters.
    packsim::thrift::ZtrRttCcConfig cfg;
    // The two ends of the queue pair and its local QPN, which name its traces.
    FlexDeviceId src;
    FlexDeviceId dst;
    uint32_t localQpn{0};
    // The NIC's line rate: BW_G when cfg.bandwidthGbps is 0.
    DataRate nicSpeed;
    // Encapsulation bytes each packet costs the pacer beyond its payload.
    uint32_t encapBytes{0};
  };

  /**
   * Build the controller at full rate, its bucket empty.
   *
   * @param socket   The socket the controller paces and wakes.
   * @param simCtx   The socket's simulation context.
   * @param options  The parameters and the queue pair.
   */
  ZtrRttCongestionControl(
      CongestionControlSocket& socket,
      SimContext& simCtx,
      const Options& options);
  ~ZtrRttCongestionControl() override;

  ZtrRttCongestionControl(const ZtrRttCongestionControl&) = delete;
  ZtrRttCongestionControl& operator=(const ZtrRttCongestionControl&) = delete;
  ZtrRttCongestionControl(ZtrRttCongestionControl&&) = delete;
  ZtrRttCongestionControl& operator=(ZtrRttCongestionControl&&) = delete;

  /**
   * BW_G: the bandwidth the rate is a fraction of.
   *
   * @param cfg       The parameters.
   * @param nicSpeed  The NIC's line rate.
   *
   * @return          cfg.bandwidthGbps, or `nicSpeed` when that is 0.
   */
  static DataRate resolveBandwidth(
      const packsim::thrift::ZtrRttCcConfig& cfg,
      const DataRate& nicSpeed);

  /**
   * The tokens a full send turn costs: kSendTurnBytes of payload, in packets of
   * kMaxRdmaPayload bytes, each with its headers.
   *
   * @param encapBytes  Encapsulation bytes each packet costs beyond its
   *                    payload.
   *
   * @return            67168 with 102 bytes of headers.
   */
  static uint32_t fullTurnTokens(uint32_t encapBytes) noexcept;

  /**
   * Decode the parameters from their integer encodings: fxp16 and fxp20
   * fractions, bytes per 100 Gbps of BW_G, nanoseconds.
   *
   * @param cfg        The parameters.
   * @param bandwidth  BW_G.
   *
   * @return           The rate update's parameters.
   */
  static ZtrRttRate::Params decodeParams(
      const packsim::thrift::ZtrRttCcConfig& cfg,
      const DataRate& bandwidth);

  size_t adjustQuota(size_t requestedQuota) const override;

  void onBytesSent(uint32_t dataBytes) override;

  // Hold the socket back while the bucket holds less than a full send turn.
  bool isSendBlocked() const noexcept override;

  // Make sure the bucket wakes the socket it holds back once a full turn has
  // refilled, also after cancelTimers() withdrew the wakeup.
  void onSendBlocked() override;

  void cancelTimers() override;

  // The rate the bucket refills at.
  DataRate pacingRate() const {
    return pacer_.rate();
  }

 private:
  folly::not_null<CongestionControlSocket*> socket_;
  folly::not_null<SimContext*> simCtx_;
  // BW_G.
  DataRate bandwidth_;
  TokenBucketPacer pacer_;
};

} // namespace packsim
