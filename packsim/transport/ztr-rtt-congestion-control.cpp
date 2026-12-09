/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/ztr-rtt-congestion-control.h"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>

#include <fmt/format.h>
#include <folly/logging/LogStreamProcessor.h>
#include <folly/logging/xlog.h>
#include <folly/memory/not_null.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/roce_v2_config_types.h"
#include "packsim/kernel/data-rate.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/duration.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/kernel/trace.h"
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
// The most bytes AI and HAI may add per 100 Gbps of BW_G (public range).
constexpr uint64_t kMaxBytesPer100Gbps = 5000;
// MAX_DELAY's public range ends at 2^20 ns.
constexpr uint64_t kMaxDelayRangeEndNs = 1 << 20;
constexpr uint64_t kBpsPerGbps = 1'000'000'000;
constexpr double kBitsPerByte = 8;
constexpr double kFsPerSecond = 1e15;
constexpr double kFsPerNs = 1e6;
// BW_G, in Gbps, when the config sets it rather than taking the line rate.
constexpr uint64_t kMinBandwidthGbps = 100;
constexpr uint64_t kMaxBandwidthGbps = 800;
constexpr uint64_t kUint32Max = std::numeric_limits<uint32_t>::max();

void checkRange(
    const std::string& field,
    const uint64_t value,
    const uint64_t lo,
    const uint64_t hi) {
  if (value < lo || value > hi) {
    throw std::invalid_argument(
        fmt::format(
            "ZtrRttCcConfig.{} is {}, outside [{}, {}]", field, value, lo, hi));
  }
}

// The state after an event, as the golden traces write it: the rate, D in fs
// ("-" before the first update), then DEC, HYPER, TX_DEC, AI, HAI, R10 and
// TIMEOUT.
std::string describeState(const ZtrRttRate& rate) {
  const auto& counters = rate.counters();
  return fmt::format(
      "{:.17g} {} {} {} {} {} {} {} {}",
      rate.rate(),
      rate.lastDelay() ? std::to_string(rate.lastDelay()->getFs()) : "-",
      counters.dec,
      counters.hyperDec,
      counters.txDec,
      counters.ai,
      counters.hai,
      counters.firstCongestion,
      counters.probeTimeout);
}

// Validate `options` before the controller builds anything from them.
const ZtrRttCongestionControl::Options& validateOptions(
    const ZtrRttCongestionControl::Options& options) {
  ZtrRttCongestionControl::validateConfig(
      options.cfg, options.nicSpeed, options.encapBytes);
  return options;
}

// The socket sends only once the bucket holds a full send turn, so a bucket
// that cannot hold one would never let it send.
void checkBucket(
    const packsim::thrift::ZtrRttCcConfig& cfg,
    const uint32_t encapBytes) {
  const uint32_t fullTurnTokens =
      ZtrRttCongestionControl::fullTurnTokens(encapBytes);
  if (*cfg.rateLimiterBucketSizeBytes() < fullTurnTokens) {
    throw std::invalid_argument(
        fmt::format(
            "ZtrRttCcConfig.rateLimiterBucketSizeBytes is {}, below the {} bytes "
            "of a full send turn with its headers: a socket sends only once the "
            "bucket holds a full turn",
            *cfg.rateLimiterBucketSizeBytes(),
            fullTurnTokens));
  }
}

// BW_G within the public range, whether set or taken from the line rate.
void checkBandwidth(
    const packsim::thrift::ZtrRttCcConfig& cfg,
    const DataRate& nicSpeed) {
  const uint64_t nicBps = nicSpeed.getBps();
  if (*cfg.bandwidthGbps() != 0) {
    checkRange(
        "bandwidthGbps",
        *cfg.bandwidthGbps(),
        kMinBandwidthGbps,
        std::min(kMaxBandwidthGbps, nicBps / kBpsPerGbps));
    return;
  }
  if (nicBps < kMinBandwidthGbps * kBpsPerGbps ||
      nicBps > kMaxBandwidthGbps * kBpsPerGbps) {
    throw std::invalid_argument(
        fmt::format(
            "ZtrRttCcConfig.bandwidthGbps is 0, so BW_G is the NIC speed, {:g} "
            "Gbps, outside [{}, {}]: set bandwidthGbps",
            static_cast<double>(nicBps) / kBpsPerGbps,
            kMinBandwidthGbps,
            kMaxBandwidthGbps));
  }
}

std::string traceSeriesName(const std::string& traceName, const char* series) {
  return fmt::format("{}_ZTR_{}", traceName, series);
}

} // namespace

ZtrRttCongestionControl::ZtrRttCongestionControl(
    CongestionControlSocket& socket,
    SimContext& simCtx,
    const Options& options)
    : socket_(&socket),
      simCtx_(&simCtx),
      isTracing_(simCtx.tracer.isConditionalTraceEnabled(kTraceCategory)),
      traceName_(
          fmt::format(
              "{}->{}:qp{}",
              options.src.toString(),
              options.dst.toString(),
              options.localQpn)),
      traceNames_{
          .rate = traceSeriesName(traceName_, "RATE"),
          .delayNs = traceSeriesName(traceName_, "DELAY_NS"),
          .rateDecreases = traceSeriesName(traceName_, "RATE_DECREASES"),
          .txDec = traceSeriesName(traceName_, "TX_DEC"),
          .hai = traceSeriesName(traceName_, "HAI"),
          .samples = traceSeriesName(traceName_, "SAMPLES")},
      bandwidth_(
          resolveBandwidth(validateOptions(options).cfg, options.nicSpeed)),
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

void ZtrRttCongestionControl::validateConfig(
    const packsim::thrift::ZtrRttCcConfig& cfg,
    const DataRate& nicSpeed,
    const uint32_t encapBytes) {
  // The ranges of the public parameter definitions.
  checkRange("alphaFxp16", *cfg.alphaFxp16(), 0, kFxp16OneRaw);
  checkRange("maxDecFxp16", *cfg.maxDecFxp16(), 1, kFxp16OneRaw);
  checkRange("maxIncFxp16", *cfg.maxIncFxp16(), kFxp16OneRaw, kFxp20OneRaw);
  checkRange(
      "aiBytesPer100Gbps", *cfg.aiBytesPer100Gbps(), 1, kMaxBytesPer100Gbps);
  checkRange(
      "haiBytesPer100Gbps", *cfg.haiBytesPer100Gbps(), 1, kMaxBytesPer100Gbps);
  checkRange("haiPeriodNs", *cfg.haiPeriodNs(), 1, kUint32Max);
  checkRange(
      "congestionDelayThresholdNs",
      *cfg.congestionDelayThresholdNs(),
      1,
      kUint32Max);
  checkRange("maxDelayNs", *cfg.maxDelayNs(), 1, kMaxDelayRangeEndNs);
  checkRange(
      "rateOnFirstCongestionFxp20",
      *cfg.rateOnFirstCongestionFxp20(),
      1,
      kFxp20OneRaw);
  checkRange("probeTimeoutNs", *cfg.probeTimeoutNs(), 1, kUint32Max);
  checkBucket(cfg, encapBytes);
  checkRange(
      "rateLimiterRefreshPeriodNs",
      *cfg.rateLimiterRefreshPeriodNs(),
      1,
      kUint32Max);
  checkBandwidth(cfg, nicSpeed);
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
      .isHyperDecFloorEnabled = *cfg.hyperDecFloorEnabled(),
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
  const double before = rate_.rate();
  const bool isDecreased = rate_.onTxEvent(now);
  countRateDecrease(before);
  if (isTracing_) {
    traceEvent(fmt::format("tx {} => {}", now.getFs(), isDecreased ? 1 : 0));
  }
  if (isDecreased) {
    applyRate();
  }
}

bool ZtrRttCongestionControl::isSendBlocked() const noexcept {
  return !pacer_.hasWakeupBytes();
}

void ZtrRttCongestionControl::onPacketReceived(
    const bool ecnCe,
    const uint16_t /* nicPort */) {
  if (ecnCe) {
    socket_->emitCongestionNotification();
  }
}

std::optional<uint32_t> ZtrRttCongestionControl::takeRttProbeRequest() {
  const Time now = simCtx_->now();
  const auto request = rate_.takeProbeRequest(now);
  if (isTracing_) {
    traceEvent(
        request ? fmt::format(
                      "take {} => {} {}",
                      now.getFs(),
                      request->probeId,
                      request->timeoutAt.getFs())
                : fmt::format("take {} => -", now.getFs()));
  }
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
  if (isTracing_) {
    traceEvent(
        fmt::format(
            "sent {} {} => {}",
            probeId,
            sentAt.getFs(),
            timeoutAt ? std::to_string(timeoutAt->getFs()) : "-"));
  }
  if (timeoutAt) {
    armProbeTimeout(probeId, *timeoutAt);
  }
}

void ZtrRttCongestionControl::onRttSample(
    const uint32_t probeId,
    const RttSample& sample) {
  const Time now = simCtx_->now();
  const double before = rate_.rate();
  const bool isUsed = rate_.onRttSample(probeId, sample.rtt, now);
  countRateDecrease(before);
  if (isUsed) {
    ++rttSamples_;
  }
  if (isTracing_) {
    traceEvent(
        fmt::format(
            "sample {} {} {} => {}",
            probeId,
            sample.rtt.getFs(),
            now.getFs(),
            isUsed ? 1 : 0));
  }
  if (!isUsed) {
    return;
  }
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

void ZtrRttCongestionControl::countRateDecrease(const double before) noexcept {
  if (rate_.rate() < before) {
    ++rateDecreases_;
  }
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
  if (isTracing_) {
    traceEvent(fmt::format("timeout {}", probeId));
  }
}

void ZtrRttCongestionControl::traceEvent(const std::string& event) {
  XLOGF(DBG1, "ztr-rtt {} {} | {}", traceName_, event, describeState(rate_));
  auto& tracer = simCtx_->tracer;
  const auto& counters = rate_.counters();
  tracer.trace(traceNames_.rate, rate_.rate());
  if (const auto delay = rate_.lastDelay()) {
    tracer.trace(
        traceNames_.delayNs, static_cast<double>(delay->getFs()) / kFsPerNs);
  }
  tracer.trace(traceNames_.rateDecreases, static_cast<double>(rateDecreases_));
  tracer.trace(traceNames_.txDec, static_cast<double>(counters.txDec));
  tracer.trace(traceNames_.hai, static_cast<double>(counters.hai));
  tracer.trace(traceNames_.samples, static_cast<double>(rttSamples_));
}

} // namespace packsim
