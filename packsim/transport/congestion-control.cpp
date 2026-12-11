/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/congestion-control.h"

#include <algorithm>
#include <cmath>
#include <functional>
#include <stdexcept>
#include <string>

#include <fmt/core.h>
#include <fmt/format.h>
#include <folly/logging/LogStreamProcessor.h>
#include <folly/logging/xlog.h>
#include <folly/memory/not_null.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/nic_config_types.h"
#include "packsim/kernel/data-rate.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/duration.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/ticker.h"
#include "packsim/kernel/time.h"
#include "packsim/kernel/trace.h"
#include "packsim/transport/roce-constants.h"
#include "packsim/transport/token-bucket-pacer.h"

namespace packsim {

namespace {
constexpr double kBitsPerGbps = 1'000'000'000.0;
constexpr uint64_t kMbpsToBps = 1'000'000;
// DcqcnConfig.rpDceTcpG is g in units of 1/1024.
constexpr double kDceTcpGScale = 1024.0;
// DcqcnConfig.rpInitialAlpha is alpha in units of 1/1024.
constexpr double kInitialAlphaScale = 1024.0;
// DcqcnConfig.rpGd is log2 of Gd in units of 1/1024: Gd = 2^(rpGd - 10).
constexpr int32_t kGdLog2Scale = 10;
constexpr int32_t kMinRpGd = 10;
constexpr int32_t kMaxRpGd = 11;
// DcqcnConfig.rpMinDecFac is in percent.
constexpr double kPercent = 100.0;
// DcqcnConfig.rpByteReset is in units of 64 bytes, as NVIDIA's RPG_BYTE_RESET.
constexpr uint64_t kByteResetUnitBytes = 64;
// Exclusive upper bound on rpByteReset (2^32 units), so that the byte count
// fits a uint64_t.
constexpr double kByteResetUnitsUpperBound = 4294967296.0;

// Wakeup tokens: `smtu`, and with rpWholePackets at least a full packet's.
uint32_t getWakeupBytes(
    const packsim::thrift::DcqcnConfig& cfg,
    const uint32_t smtu,
    const uint32_t encapBytes) {
  if (!*cfg.rpWholePackets()) {
    return smtu;
  }
  const uint32_t packetTokens = kMaxRdmaPayload + encapBytes;
  if (*cfg.rateLimiterBucketSize() < packetTokens) {
    throw std::invalid_argument(
        fmt::format(
            "DcqcnConfig.rateLimiterBucketSize {} bytes cannot hold the {} tokens of a full packet, which rpWholePackets waits for",
            *cfg.rateLimiterBucketSize(),
            packetTokens));
  }
  return std::max(smtu, packetTokens);
}

// The byte-counter parameters, read only with byteCntEnable.
void validateByteCounter(
    const packsim::thrift::DcqcnConfig& cfg,
    const DataRate& nicSpeed) {
  const double byteResetUnits = cfg.rpByteReset().value();
  if (!(byteResetUnits >= 1.0 && byteResetUnits < kByteResetUnitsUpperBound)) {
    throw std::invalid_argument(
        fmt::format(
            "DcqcnConfig.rpByteReset {} must be at least 1 and below 2^32 with byteCntEnable: it is the bytes between two byte-counter rate increases, in units of 64 bytes",
            byteResetUnits));
  }
  const double haiRateBps = cfg.rpHaiRate().value() * kMbpsToBps;
  if (!(haiRateBps >= 0.0 && haiRateBps <= nicSpeed.getBps())) {
    throw std::invalid_argument(
        fmt::format(
            "DcqcnConfig.rpHaiRate {} Mbps must be at least 0 and at most the NIC speed of {} Mbps with byteCntEnable",
            cfg.rpHaiRate().value(),
            nicSpeed.getBps() / static_cast<double>(kMbpsToBps)));
  }
}
} // namespace

void DcqcnCongestionControl::validateConfig(
    const packsim::thrift::DcqcnConfig& cfg,
    const DataRate& nicSpeed) {
  const double g = cfg.rpDceTcpG().value() / kDceTcpGScale;
  if (!((g >= 0.0) && (g <= 1.0))) {
    throw std::runtime_error("Invalid rpDceTcpG value: g must be in [0, 1]");
  }
  const int32_t rpGd = *cfg.rpGd();
  if (rpGd < kMinRpGd || rpGd > kMaxRpGd) {
    throw std::invalid_argument(
        fmt::format(
            "DcqcnConfig.rpGd {} must be 10 or 11: Gd = 2^(rpGd - 10) is 1 or 2",
            rpGd));
  }
  const double initialAlpha = cfg.rpInitialAlpha().value();
  if (!(initialAlpha >= 0.0 && initialAlpha <= kInitialAlphaScale)) {
    throw std::invalid_argument(
        fmt::format(
            "DcqcnConfig.rpInitialAlpha {} must be 0 to 1024: alpha in units of 1/1024, at most 1",
            initialAlpha));
  }
  const int32_t minDecFac = *cfg.rpMinDecFac();
  if (minDecFac < 0 || minDecFac > kPercent) {
    throw std::invalid_argument(
        fmt::format(
            "DcqcnConfig.rpMinDecFac {} must be 0 to 100: the most percent of the rate a cut takes off",
            minDecFac));
  }
  const double minRateBps = cfg.rpMinRate().value() * kMbpsToBps;
  // A cut never takes the rate below rpMinRate, so a minimum below 1 bps would
  // let the rate reach 0 (an infinite time per bit), and the rate must stay
  // within the line rate.
  if (!(minRateBps >= 1 && minRateBps <= nicSpeed.getBps())) {
    throw std::invalid_argument(
        fmt::format(
            "DcqcnConfig.rpMinRate {} Mbps must be at least 0.000001 Mbps (1 bps) and at most the NIC speed of {} Mbps",
            cfg.rpMinRate().value(),
            nicSpeed.getBps() / static_cast<double>(kMbpsToBps)));
  }
  // The timer periods are truncated to whole microseconds, so a period under
  // 1 us would be 0, which Ticker rejects, and `Duration::fromUs` takes only
  // lengths below `Duration::getUsUpperBound()`. The alpha timer runs only with
  // dcqcnEnable; the rate-increase timer also starts on the first CNP.
  const auto periodUpperBoundUs =
      static_cast<double>(Duration::getUsUpperBound());
  const double alphaPeriodUs = cfg.rpDceTcpRtt().value();
  if (*cfg.dcqcnEnable() &&
      !(alphaPeriodUs >= 1.0 && alphaPeriodUs < periodUpperBoundUs)) {
    throw std::invalid_argument(
        fmt::format(
            "DcqcnConfig.rpDceTcpRtt {} us must be at least 1 us and below {} us: it is the alpha-update period, in whole microseconds",
            alphaPeriodUs,
            Duration::getUsUpperBound()));
  }
  const double rateIncreasePeriodUs = cfg.rpTimerReset().value();
  if (!(rateIncreasePeriodUs >= 1.0 &&
        rateIncreasePeriodUs < periodUpperBoundUs)) {
    throw std::invalid_argument(
        fmt::format(
            "DcqcnConfig.rpTimerReset {} us must be at least 1 us and below {} us: it is the rate-increase period, in whole microseconds",
            rateIncreasePeriodUs,
            Duration::getUsUpperBound()));
  }
  if (*cfg.byteCntEnable()) {
    validateByteCounter(cfg, nicSpeed);
  }
  // Only active increase raises the target, so without it an idle QP below
  // the line rate would keep its timers running for good.
  if (*cfg.rpTimersRunWhileLimited() &&
      !(cfg.rpAiRate().value() * kMbpsToBps >= 1)) {
    throw std::invalid_argument(
        fmt::format(
            "DcqcnConfig.rpAiRate {} Mbps must be at least 0.000001 Mbps (1 bps) with rpTimersRunWhileLimited: the timers of an idle QP stop only once active increase has brought it back to the line rate",
            cfg.rpAiRate().value()));
  }
}

DcqcnCongestionControl::DcqcnCongestionControl(
    CongestionControlSocket& socket,
    SimContext& simCtx,
    const packsim::thrift::DcqcnConfig& cfg,
    const FlexDeviceId& src,
    const FlexDeviceId& dst,
    const DataRate& nicSpeed,
    const uint32_t smtu,
    const uint32_t encapBytes)
    : socket_(&socket),
      simCtx_(&simCtx),
      srcHost_(src),
      dstHost_(dst),
      targetRate_(nicSpeed),
      currRate_(nicSpeed),
      maxRate_(nicSpeed) {
  validateConfig(cfg, nicSpeed);
  g_ = cfg.rpDceTcpG().value() / kDceTcpGScale;
  gd_ = std::exp2(*cfg.rpGd() - kGdLog2Scale);
  minDecFactor_ = 1 - (*cfg.rpMinDecFac() / kPercent);
  cutAtPeriodEnd_ = *cfg.rpCutAtPeriodEnd();
  rateIncreaseTimerPeriod_ =
      Duration::fromUs(cfg.rpTimerReset().value(), Rounding::TruncateToUnit{});
  clampTgtRate_ = cfg.rpClampTgtRate().value();
  timersRunWhileLimited_ = *cfg.rpTimersRunWhileLimited();
  minRate_ =
      DataRate(static_cast<uint64_t>(cfg.rpMinRate().value() * kMbpsToBps));
  rpThreshold_ = *cfg.rpThreshold();
  rateAddIncrease_ = DataRate(cfg.rpAiRate().value() * kMbpsToBps);
  byteCounterEnabled_ = *cfg.byteCntEnable();
  if (byteCounterEnabled_) {
    rateHyperIncrease_ = DataRate(cfg.rpHaiRate().value() * kMbpsToBps);
    byteCounterResetBytes_ =
        static_cast<uint64_t>(cfg.rpByteReset().value()) * kByteResetUnitBytes;
  }
  rateReduceMonitorPeriod_ = Time::fromUs(*cfg.rpRateReduceMonitorPeriod());
  npMinTimeBetweenCnps_ = Duration::fromUs(*cfg.npMinTimeBetweenCnpsUs());
  isNpCnpPacingPerQp_ = *cfg.npCnpPacingPerQp();
  isPacedInWholePackets_ = *cfg.rpWholePackets();

  alpha_ = cfg.rpInitialAlpha().value() / kInitialAlphaScale;

  pacer_.emplace(
      simCtx,
      dst,
      TokenBucketPacer::Options{
          .bucketSizeBytes = *cfg.rateLimiterBucketSize(),
          .refreshPeriodNs = *cfg.rateLimiterRefreshPeriodNs(),
          .rate = currRate_,
          .wakeupBytes = getWakeupBytes(cfg, smtu, encapBytes),
          .encapBytes = encapBytes},
      // Replenished rate-limiter tokens wake the socket to try sending again.
      [this] { socket_->wakeupForSend(); });

  if (*cfg.dcqcnEnable()) {
    alphaPeriod_ =
        Duration::fromUs(cfg.rpDceTcpRtt().value(), Rounding::TruncateToUnit{});
    if (*cfg.rpAlphaFromFirstCnp()) {
      isAlphaTickerAwaitingFirstCnp_ = true;
    } else {
      startAlphaTicker();
      restartRateIncreaseTicker();
    }
  }
  registerTracerSnapshots();
}

void DcqcnCongestionControl::startAlphaTicker() {
  alphaTicker_.emplace(
      *simCtx_, Ticker::Options{.period = alphaPeriod_, .onTick = [this] {
                                  timerAlphaUpdate();
                                }});
}

DcqcnCongestionControl::~DcqcnCongestionControl() {
  // Timers should already be cancelled when the socket runs out of work;
  // this is just defensive.
  cancelRateTimers();
}

void DcqcnCongestionControl::onPacketReceived(
    const bool ecnCe,
    const uint16_t nicPort) {
  if (!ecnCe) {
    return;
  }
  if (!isNpCnpPacingPerQp_) {
    socket_->emitPortPacedCongestionNotification(
        nicPort, npMinTimeBetweenCnps_);
    return;
  }
  const Time now = simCtx_->now();
  if (lastCnpTime_.has_value() &&
      Duration::between(*lastCnpTime_, now) < npMinTimeBetweenCnps_) {
    return;
  }
  lastCnpTime_ = now;
  socket_->emitCongestionNotification();
}

void DcqcnCongestionControl::registerTracerSnapshots() {
  simCtx_->tracer.registerSnapshot(
      fmt::format(
          "{}->{}_TARGET_RATE", srcHost_.toString(), dstHost_.toString()),
      [this]() { return targetRate_.getBps(); });
  simCtx_->tracer.registerSnapshot(
      fmt::format(
          "{}->{}_CURRENT_RATE", srcHost_.toString(), dstHost_.toString()),
      [this]() { return currRate_.getBps(); });
}

size_t DcqcnCongestionControl::adjustQuota(const size_t requestedQuota) const {
  return pacer_->adjustQuota(requestedQuota);
}

void DcqcnCongestionControl::onBytesSent(const uint32_t dataBytes) {
  isIdle_ = false;
  pacer_->onBytesSent(dataBytes);
  if (!byteCounterEnabled_) {
    return;
  }
  bytesSinceByteCounterEvent_ += dataBytes;
  while (bytesSinceByteCounterEvent_ >= byteCounterResetBytes_) {
    bytesSinceByteCounterEvent_ -= byteCounterResetBytes_;
    increaseRate(/*isTimerEvent=*/false);
  }
}

void DcqcnCongestionControl::onCongestionSignal() {
  if (isAlphaTickerAwaitingFirstCnp_) {
    isAlphaTickerAwaitingFirstCnp_ = false;
    startAlphaTicker();
  }
  // Timers stopped at the line rate start again. Alpha goes on from where it
  // stopped rather than from rpInitialAlpha: this is not the "first CNP for a
  // flow" (NVIDIA DOCA DCQCN parameters page) [M]. The rate-increase timer
  // starts too, as it stops them again even when this CNP does not cut.
  if (timersRunWhileLimited_ && alphaTicker_ && !alphaTicker_->isRunning()) {
    alphaTicker_->restart();
    restartRateIncreaseTicker();
  }
  cnpAlphaUpdate();
  if (cutAtPeriodEnd_) {
    noteCnpForCutWindow();
    return;
  }
  if (!rateReduceMonitorTimerRunning_) {
    startRateReduceMonitorTimer();
    cnpRateUpdate();
  }
}

void DcqcnCongestionControl::onSendBlocked() {
  pacer_->armWakeup();
}

void DcqcnCongestionControl::cancelTimers() {
  isIdle_ = timersRunWhileLimited_;
  if (isIdle_ && !isAtLineRate()) {
    // "The timer ensures that the flow can recover quickly even when its rate
    // has dropped to a low value." (DCQCN paper, SIGCOMM 2015); the
    // rate-increase timer stops both once the rate is back at the line rate.
    pacer_->cancelRefresh();
    return;
  }
  cancelRateTimers();
}

bool DcqcnCongestionControl::isAtLineRate() const noexcept {
  return targetRate_ == maxRate_ &&
      currRate_.getBps() / 2 + maxRate_.getBps() / 2 <= currRate_.getBps();
}

void DcqcnCongestionControl::cancelRateTimers() {
  // Not reset(): this can run from a tick's own onTick, through the socket.
  if (alphaTicker_) {
    alphaTicker_->stop();
  }
  if (rateIncreaseTicker_) {
    rateIncreaseTicker_->stop();
  }
  pacer_->cancelRefresh();
  // A pending cut-window event holds `this`, and its cut would restart the
  // rate-increase timer of an idle QP.
  cutWindowEvent_.cancel();
  cnpInCutWindow_ = false;
  cnpAtCutWindowEnd_ = false;
}

void DcqcnCongestionControl::restartRateIncreaseTicker() {
  if (rateIncreaseTicker_) {
    rateIncreaseTicker_->restart();
    return;
  }
  rateIncreaseTicker_.emplace(
      *simCtx_,
      Ticker::Options{.period = rateIncreaseTimerPeriod_, .onTick = [this] {
                        rateIncreaseTimer();
                      }});
}

void DcqcnCongestionControl::startRateReduceMonitorTimer() {
  rateReduceMonitorTimerRunning_ = true;
  simCtx_->schedule(
      rateReduceMonitorPeriod_,
      &DcqcnCongestionControl::stopRateReduceMonitorTimer,
      this);
}

void DcqcnCongestionControl::stopRateReduceMonitorTimer() {
  rateReduceMonitorTimerRunning_ = false;
}

// [M] (modelling choice) The public text does not say when a monitor period
// starts. Here a window [start, start + rpRateReduceMonitorPeriod) starts at
// a CNP that finds none open, or right after a cut.
void DcqcnCongestionControl::noteCnpForCutWindow() {
  if (!cutWindowEvent_.isActive()) {
    openCutWindow();
    cnpInCutWindow_ = true;
  } else if (simCtx_->nowFs() < cutWindowEvent_.getEventTimeFs()) {
    cnpInCutWindow_ = true;
  } else {
    cnpAtCutWindowEnd_ = true;
  }
}

void DcqcnCongestionControl::openCutWindow() {
  cutWindowEvent_ = simCtx_->schedule(
      rateReduceMonitorPeriod_, &DcqcnCongestionControl::endCutWindow, this);
}

// [M] An alpha update due at the window's end runs before the cut: its tick
// was scheduled before this event ran, so it runs before a cut scheduled now.
// Not so for a first tick armed before the run, as events scheduled then sort
// after same-instant ones; it cannot tie with a window end unless the window
// is shorter than rpDceTcpRtt.
void DcqcnCongestionControl::endCutWindow() {
  cutWindowEvent_ =
      simCtx_->scheduleNow(&DcqcnCongestionControl::finishCutWindow, this);
}

void DcqcnCongestionControl::finishCutWindow() {
  const bool sawCnp = cnpInCutWindow_;
  const bool openNext = sawCnp || cnpAtCutWindowEnd_;
  cnpInCutWindow_ = cnpAtCutWindowEnd_;
  cnpAtCutWindowEnd_ = false;
  if (sawCnp) {
    cnpRateUpdate();
  }
  if (openNext) {
    openCutWindow();
  }
}

/*This function is scheduled every alpha timer. If cnp was received during that
time, alpha increased or else reduced
*/
void DcqcnCongestionControl::timerAlphaUpdate() {
  XLOGF(
      DBG,
      "At time={}, Src Host={}, to Dst Host={}, Alpha Update Period Elapsed",
      simCtx_->nowNs(),
      srcHost_.toString(),
      dstHost_.toString());
  if (gotCnpDuringAlphaInterval_) {
    alpha_ = (1 - g_) + (alpha_ * g_);
  } else {
    alpha_ = alpha_ * g_;
  }
  gotCnpDuringAlphaInterval_ = false;
}

void DcqcnCongestionControl::cnpAlphaUpdate() {
  gotCnpDuringAlphaInterval_ = true;
}

/*
Here all rate increase counters get reset and
CNP received is noted - for alpha reduction purposes
Sending Rate is cut
*/
void DcqcnCongestionControl::cnpRateUpdate() {
  // If set, when receiving a CNP, the target rate is always updated
  // to be the current rate (contrary to original algorithm)
  if (clampTgtRate_) {
    targetRate_ = currRate_;
  } else {
    if (numTimeBasedRateIncrEvents_ != 0 || numByteBasedRateIncrEvents_ != 0) {
      targetRate_ = currRate_;
    }
  }
  numTimeBasedRateIncrEvents_ = 0;
  numByteBasedRateIncrEvents_ = 0;
  bytesSinceByteCounterEvent_ = 0;

  XLOGF(
      DBG,
      "At time={}, Received CNP, before, alpha={}, g={}, curr rate={}",
      simCtx_->nowNs(),
      alpha_,
      g_,
      currRate_.getBps());
  const double reducedRate = std::max(
      currRate_.getBps() * (1 - (alpha_ / gd_)),
      currRate_.getBps() * minDecFactor_);
  const double updRate =
      std::max(static_cast<double>(minRate_.getBps()), reducedRate);
  XLOGF(
      DBG,
      "At time={}, Received CNP, reducedRate={}, updRate={}, minRate={}, alpha={}",
      simCtx_->nowNs(),
      reducedRate,
      updRate,
      minRate_.getBps(),
      alpha_);
  currRate_ = DataRate(updRate);
  XLOGF(
      DBG,
      "curr={}, min={}, max={}",
      currRate_.getBps(),
      minRate_.getBps(),
      maxRate_.getBps());
  if (!((currRate_ >= minRate_) && (currRate_ <= maxRate_))) {
    throw std::runtime_error("Current Rate out of valid range");
  }
  restartRateIncreaseTicker();
  // enter fast recovery phase
  rpStage_ = RpStageType::FAST_RECOVERY;
  pacer_->setRate(currRate_);
  XLOGF(
      DBG,
      "{},{},{},Reason=CNP Received,{},{},{}",
      simCtx_->nowNs(),
      srcHost_.toString(),
      dstHost_.toString(),
      (currRate_.getBps() / kBitsPerGbps),
      (targetRate_.getBps() / kBitsPerGbps),
      alpha_);
}

void DcqcnCongestionControl::rateIncreaseTimer() {
  XLOGF(
      DBG,
      "At time={}, Src Host={}, to Dst Host={}, Rate Increase Timer Event, increase Time Stage ={}",
      simCtx_->nowNs(),
      srcHost_.toString(),
      dstHost_.toString(),
      numTimeBasedRateIncrEvents_);
  if (byteCounterEnabled_) {
    increaseRate(/*isTimerEvent=*/true);
  } else {
    numTimeBasedRateIncrEvents_++;
    if (rpStage_ == RpStageType::FAST_RECOVERY) {
      fastRecoveryTime();
    } else {
      activeIncreaseTime();
    }
  }
  if (isIdle_ && isAtLineRate()) {
    cancelRateTimers();
  }
}

void DcqcnCongestionControl::fastRecoveryTime() {
  XLOGF(
      DBG,
      "At time={}, Src Host={}, to Dst Host={}, Before In Fast Recovery Time Stage={}, curr rate={} target rate={}",
      simCtx_->nowNs(),
      srcHost_.toString(),
      dstHost_.toString(),
      numTimeBasedRateIncrEvents_,
      currRate_.getBps(),
      targetRate_.getBps());
  pacer_->setRate(currRate_);
  currRate_ = DataRate(currRate_.getBps() / 2 + targetRate_.getBps() / 2);
  if (numTimeBasedRateIncrEvents_ >= rpThreshold_) {
    rpStage_ = RpStageType::AI;
  }
  XLOGF(
      DBG,
      "At time={}, Src Host={}, to Dst Host={}, After In Fast Recovery Time Stage={}, curr rate={} target rate={}",
      simCtx_->nowNs(),
      srcHost_.toString(),
      dstHost_.toString(),
      numTimeBasedRateIncrEvents_,
      currRate_.getBps(),
      targetRate_.getBps());
  pacer_->setRate(currRate_);
  XLOGF(
      DBG,
      "{},{},{},Reason=FR Rate Increase,{},{},{}",
      simCtx_->nowNs(),
      srcHost_.toString(),
      dstHost_.toString(),
      (currRate_.getBps() / kBitsPerGbps),
      (targetRate_.getBps() / kBitsPerGbps),
      alpha_);
}

void DcqcnCongestionControl::activeIncreaseTime() {
  XLOGF(
      DBG,
      "At time={}, Src Host={}, to Dst Host={}, Before In Active Increase Time Stage={}, curr rate={} target rate={}",
      simCtx_->nowNs(),
      srcHost_.toString(),
      dstHost_.toString(),
      numTimeBasedRateIncrEvents_,
      currRate_.getBps(),
      targetRate_.getBps());

  // The target never exceeds the line rate, so neither does the current rate,
  // which averages it with a rate at or below the line rate.
  targetRate_ = std::min(
      DataRate(targetRate_.getBps() + rateAddIncrease_.getBps()), maxRate_);

  currRate_ = DataRate(currRate_.getBps() / 2 + targetRate_.getBps() / 2);
  XLOGF(
      DBG,
      "After At time={}, Src Host={}, to Dst Host={}, After In Active Increase Time Stage={}, curr rate={} target rate={}",
      simCtx_->nowNs(),
      srcHost_.toString(),
      dstHost_.toString(),
      numTimeBasedRateIncrEvents_,
      currRate_.getBps(),
      targetRate_.getBps());
  pacer_->setRate(currRate_);
  XLOGF(
      DBG,
      "{},{},{},Reason=AI Rate Increase,{},{},{}",
      simCtx_->nowNs(),
      srcHost_.toString(),
      dstHost_.toString(),
      (currRate_.getBps() / kBitsPerGbps),
      (targetRate_.getBps() / kBitsPerGbps),
      alpha_);
}

RpStageType DcqcnCongestionControl::stageFromCounters() const noexcept {
  const bool timerReachedThreshold =
      numTimeBasedRateIncrEvents_ >= rpThreshold_;
  const bool bytesReachedThreshold =
      numByteBasedRateIncrEvents_ >= rpThreshold_;
  if (timerReachedThreshold && bytesReachedThreshold) {
    return RpStageType::HYPER_INCREASE;
  }
  if (timerReachedThreshold || bytesReachedThreshold) {
    return RpStageType::AI;
  }
  return RpStageType::FAST_RECOVERY;
}

void DcqcnCongestionControl::increaseRate(const bool isTimerEvent) {
  const RpStageType stage = stageFromCounters();
  ++(isTimerEvent ? numTimeBasedRateIncrEvents_ : numByteBasedRateIncrEvents_);
  if (stage == RpStageType::HYPER_INCREASE) {
    targetRate_ = std::min(
        DataRate(targetRate_.getBps() + rateHyperIncrease_.getBps()), maxRate_);
  } else if (stage == RpStageType::AI) {
    targetRate_ = std::min(
        DataRate(targetRate_.getBps() + rateAddIncrease_.getBps()), maxRate_);
  }
  currRate_ = DataRate(currRate_.getBps() / 2 + targetRate_.getBps() / 2);
  rpStage_ = stageFromCounters();
  pacer_->setRate(currRate_);
}

} // namespace packsim
