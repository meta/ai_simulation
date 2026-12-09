/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>

#include <folly/memory/not_null.h>

#include "packsim/if/gen-cpp2/roce_v2_config_types.h"
#include "packsim/kernel/data-rate.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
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
 * have accrued since. Every send turn that sent data is a TX event, after
 * which the controller asks for a probe unless one is requested or out. Each
 * echo is an RTT sample.
 * A probe that has not left probeTimeoutNs after it was requested, or whose
 * echo has not arrived probeTimeoutNs after it left, times out, whether or not
 * the socket still has work. A CNP changes
 * nothing: under the public defaults the rate follows RTT alone. As a
 * receiver, the controller answers a packet marked ECN-CE with a CNP, as DCQCN
 * does.
 *
 * With the `transport-ztr-rtt` conditional-trace category enabled, the
 * controller traces r, D and its counters after every event, and logs every
 * event at DBG1 in the grammar of the golden traces of
 * transport/tests/ztr_rtt_reference, so that a run can be replayed through the
 * reference model. Disabled, it does neither.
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
  // The conditional-trace category of the per-queue-pair traces and the event
  // log.
  static constexpr auto kTraceCategory = "transport-ztr-rtt";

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
   *
   * @throw std::invalid_argument if validateConfig() rejects the parameters;
   *        std::runtime_error if `simCtx` has no conditional-trace map.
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
   * Check the parameters a controller is built with. The RoCE transport calls
   * it when it is built, so that a bad config fails when the simulation is
   * built.
   *
   * @param cfg         The parameters.
   * @param nicSpeed    The NIC's line rate.
   * @param encapBytes  Encapsulation bytes each packet costs beyond its
   * payload.
   *
   * @throw std::invalid_argument naming the field, if a field is outside the
   *        range of its public definition, the bucket cannot hold a full send
   *        turn with its headers, bandwidthGbps exceeds the line rate, or
   *        BW_G is outside [100, 800] Gbps.
   */
  static void validateConfig(
      const packsim::thrift::ZtrRttCcConfig& cfg,
      const DataRate& nicSpeed,
      uint32_t encapBytes);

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

  // Take the tokens of the turn's bytes; a turn that sent data is a TX event.
  void onBytesSent(uint32_t dataBytes) override;

  // As a receiver, answer a packet marked ECN-CE with a CNP.
  void onPacketReceived(bool ecnCe, uint16_t nicPort) override;

  std::optional<uint32_t> takeRttProbeRequest() override;
  void onRttProbeSent(uint32_t probeId, Time sentAt) override;
  void onRttSample(uint32_t probeId, const RttSample& sample) override;

  // Hold the socket back while the bucket holds less than a full send turn.
  bool isSendBlocked() const noexcept override;

  // Make sure the bucket wakes the socket it holds back once a full turn has
  // refilled, also after cancelTimers() withdrew the wakeup.
  void onSendBlocked() override;

  // Withdraw the bucket's pending wakeup; the bucket still refills, and a
  // later read counts those tokens. A probe requested or out still times out.
  void cancelTimers() override;

  // r, as a fraction of BW_G.
  double rate() const noexcept {
    return rate_.rate();
  }

  // The lowest r so far.
  double minRate() const noexcept {
    return minRate_;
  }

  // How often each rule has run.
  const ZtrRttRate::Counters& counters() const noexcept {
    return rate_.counters();
  }

  // The RTT samples that updated the rate.
  uint64_t rttSamples() const noexcept {
    return rttSamples_;
  }

  // The send turns and samples that lowered the rate.
  uint64_t rateDecreases() const noexcept {
    return rateDecreases_;
  }

  // The rate the bucket refills at.
  DataRate pacingRate() const {
    return pacer_.rate();
  }

 private:
  // Program the bucket for r * BW_G.
  void applyRate();
  // Count the event just applied if it lowered the rate from `before`.
  void countRateDecrease(double before) noexcept;
  // Time out probe `probeId` at `at`, replacing any earlier timeout.
  void armProbeTimeout(uint32_t probeId, Time at);
  void onProbeTimeout(uint32_t probeId);
  // Trace the state and log `event` after it, when tracing is enabled.
  void traceEvent(const std::string& event);

  // The names of the queue pair's trace series.
  struct TraceNames {
    // e.g. "1:0:0:1::->1:0:0:2:::qp7_ZTR_RATE".
    std::string rate;
    std::string delayNs;
    std::string rateDecreases;
    std::string txDec;
    std::string hai;
    std::string samples;
  };

  folly::not_null<CongestionControlSocket*> socket_;
  folly::not_null<SimContext*> simCtx_;
  // Whether kTraceCategory is enabled, and the queue pair's name in traces,
  // e.g. "1:0:0:1::->1:0:0:2:::qp7".
  bool isTracing_;
  std::string traceName_;
  TraceNames traceNames_;
  // BW_G.
  DataRate bandwidth_;
  ZtrRttRate rate_;
  TokenBucketPacer pacer_;
  // The timeout of the probe requested or out.
  Scheduler::EventHandle probeTimeout_;
  // The lowest rate the controller has paced at.
  double minRate_{1.0};
  // The RTT samples that updated the rate.
  uint64_t rttSamples_{0};
  // The send turns and samples that lowered the rate.
  uint64_t rateDecreases_{0};
};

} // namespace packsim
