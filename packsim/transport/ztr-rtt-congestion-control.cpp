/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/ztr-rtt-congestion-control.h"

#include <algorithm>
#include <cstdint>
#include <optional>

#include <folly/memory/not_null.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/roce_v2_config_types.h"
#include "packsim/kernel/data-rate.h"
#include "packsim/kernel/duration.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/transport/congestion-control.h"
#include "packsim/transport/roce-constants.h"
#include "packsim/transport/token-bucket-pacer.h"
#include "packsim/transport/ztr-rtt-rate.h"

namespace packsim {

namespace {

// fxp16 and fxp20 hold a fraction in 16 and 20 bits: these encode 1.
constexpr uint64_t kFxp16OneRaw = 1 << 16;
constexpr uint64_t kFxp20OneRaw = 1 << 20;
constexpr double kFxp16One = kFxp16OneRaw;
constexpr double kFxp20One = kFxp20OneRaw;
constexpr uint64_t kBpsPerGbps = 1'000'000'000;
constexpr double kBitsPerByte = 8;
constexpr double kFsPerSecond = 1e15;

} // namespace

ZtrRttCongestionControl::ZtrRttCongestionControl(
    CongestionControlSocket& socket,
    SimContext& simCtx,
    const Options& options)
    : socket_(&socket),
      simCtx_(&simCtx),
      bandwidth_(resolveBandwidth(options.cfg, options.nicSpeed)),
      rate_(decodeParams(options.cfg, bandwidth_)),
      pacer_(
          simCtx,
          options.dst,
          TokenBucketPacer::Options{
              .bucketSizeBytes = *options.cfg.rateLimiterBucketSizeBytes(),
              .refreshPeriodNs = static_cast<double>(
                  *options.cfg.rateLimiterRefreshPeriodNs()),
              .rate = bandwidth_,
              // The socket wakes, and may send, once the bucket pays for a
              // whole send turn.
              .wakeupBytes = fullTurnTokens(options.encapBytes),
              .encapBytes = options.encapBytes},
          [this] { socket_->wakeupForSend(); }) {}

ZtrRttCongestionControl::~ZtrRttCongestionControl() {
  probeTimeout_.cancel();
  pacer_.cancelRefresh();
}

uint32_t ZtrRttCongestionControl::fullTurnTokens(
    const uint32_t encapBytes) noexcept {
  return kSendTurnBytes / kMaxRdmaPayload * (kMaxRdmaPayload + encapBytes);
}

DataRate ZtrRttCongestionControl::resolveBandwidth(
    const packsim::thrift::ZtrRttCcConfig& cfg,
    const DataRate& nicSpeed) {
  return *cfg.bandwidthGbps() == 0
      ? nicSpeed
      : DataRate(uint64_t{*cfg.bandwidthGbps()} * kBpsPerGbps);
}

ZtrRttRate::Params ZtrRttCongestionControl::decodeParams(
    const packsim::thrift::ZtrRttCcConfig& cfg,
    const DataRate& bandwidth) {
  const double bandwidthGbps =
      static_cast<double>(bandwidth.getBps()) / kBpsPerGbps;
  return {
      .alpha = *cfg.alphaFxp16() / kFxp16One,
      .maxDec = *cfg.maxDecFxp16() / kFxp16One,
      .maxInc = *cfg.maxIncFxp16() / kFxp16One,
      .aiBytes = *cfg.aiBytesPer100Gbps() * bandwidthGbps / 100,
      .haiBytes = *cfg.haiBytesPer100Gbps() * bandwidthGbps / 100,
      .haiPeriod = Duration::fromNs(*cfg.haiPeriodNs()),
      .congestionDelayThreshold =
          Duration::fromNs(*cfg.congestionDelayThresholdNs()),
      .maxDelay = Duration::fromNs(*cfg.maxDelayNs()),
      .rateOnFirstCongestion = *cfg.rateOnFirstCongestionFxp20() / kFxp20One,
      .isTxDecEnabled = *cfg.txDecEnabled(),
      .probeTimeout = Duration::fromNs(*cfg.probeTimeoutNs()),
      .bandwidthBytesPerFs =
          bandwidthGbps * kBpsPerGbps / kBitsPerByte / kFsPerSecond,
  };
}

size_t ZtrRttCongestionControl::adjustQuota(const size_t requestedQuota) const {
  return pacer_.adjustQuota(requestedQuota);
}

void ZtrRttCongestionControl::onBytesSent(const uint32_t dataBytes) {
  pacer_.onBytesSent(dataBytes);
  if (dataBytes == 0) {
    return;
  }
  const Time now = simCtx_->now();
  const bool isDecreased = rate_.onTxEvent(now);
  if (isDecreased) {
    applyRate();
  }
}

bool ZtrRttCongestionControl::isSendBlocked() const noexcept {
  return !pacer_.hasWakeupBytes();
}

void ZtrRttCongestionControl::onPacketReceived(const bool ecnCe) {
  if (ecnCe) {
    socket_->emitCongestionNotification();
  }
}

std::optional<uint32_t> ZtrRttCongestionControl::takeRttProbeRequest() {
  const Time now = simCtx_->now();
  const auto request = rate_.takeProbeRequest(now);
  if (!request) {
    return std::nullopt;
  }
  armProbeTimeout(request->probeId, request->timeoutAt);
  return request->probeId;
}

void ZtrRttCongestionControl::onRttProbeSent(
    const uint32_t probeId,
    const Time sentAt) {
  const std::optional<Time> timeoutAt = rate_.onProbeSent(probeId, sentAt);
  if (timeoutAt) {
    armProbeTimeout(probeId, *timeoutAt);
  }
}

void ZtrRttCongestionControl::onRttSample(
    const uint32_t probeId,
    const RttSample& sample) {
  const Time now = simCtx_->now();
  const bool isUsed = rate_.onRttSample(probeId, sample.rtt, now);
  if (!isUsed) {
    return;
  }
  ++rttSamples_;
  probeTimeout_.cancel();
  applyRate();
}

void ZtrRttCongestionControl::onSendBlocked() {
  pacer_.armWakeup();
}

void ZtrRttCongestionControl::cancelTimers() {
  // The probe timeout stays armed. It fires once at most, so the simulation
  // still ends, and the probe's echo, normally on its way, cancels it. A socket
  // that has work again before the bucket refills re-arms the wakeup when it is
  // held back (onSendBlocked()).
  pacer_.cancelRefresh();
}

void ZtrRttCongestionControl::applyRate() {
  const double rate = rate_.rate();
  minRate_ = std::min(minRate_, rate);
  pacer_.changeRate(DataRate(
      static_cast<uint64_t>(rate * static_cast<double>(bandwidth_.getBps()))));
}

void ZtrRttCongestionControl::armProbeTimeout(
    const uint32_t probeId,
    const Time at) {
  probeTimeout_.cancel();
  probeTimeout_ = simCtx_->schedule(
      Duration::between(simCtx_->now(), at),
      [this, probeId] { onProbeTimeout(probeId); });
}

void ZtrRttCongestionControl::onProbeTimeout(const uint32_t probeId) {
  rate_.onProbeTimeout(probeId);
}

} // namespace packsim
