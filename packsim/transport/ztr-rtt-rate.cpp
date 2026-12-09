/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/ztr-rtt-rate.h"

#include <algorithm>
#include <cmath>
#include <compare>

#include "packsim/kernel/duration.h"
#include "packsim/kernel/time.h"

namespace packsim {

namespace {

constexpr double kMaxRate = 1.0;

// `value` within [lo, hi], taking `lo` when the two bounds cross.
double clampToRange(const double value, const double lo, const double hi) {
  return std::max(lo, std::min(hi, value));
}

double toFs(const Duration duration) {
  return static_cast<double>(duration.getFs());
}

} // namespace

ZtrRttRate::ZtrRttRate(const Params& params) noexcept : params_(params) {}

std::optional<ZtrRttRate::ProbeRequest> ZtrRttRate::takeProbeRequest(
    const Time now) noexcept {
  if (probeState_ != ProbeState::IDLE) {
    return std::nullopt;
  }
  ++probeId_;
  probeState_ = ProbeState::REQUESTED;
  return ProbeRequest{
      .probeId = probeId_, .timeoutAt = now + params_.probeTimeout};
}

std::optional<Time> ZtrRttRate::onProbeSent(
    const uint32_t probeId,
    const Time sentAt) noexcept {
  if (probeState_ != ProbeState::REQUESTED || probeId != probeId_) {
    return std::nullopt;
  }
  probeState_ = ProbeState::OUTSTANDING;
  probeSentAt_ = sentAt;
  isTxDecDoneForProbe_ = false;
  return sentAt + params_.probeTimeout;
}

void ZtrRttRate::onProbeTimeout(const uint32_t probeId) noexcept {
  if (probeState_ == ProbeState::IDLE || probeId != probeId_) {
    return;
  }
  ++counters_.probeTimeout;
  probeState_ = ProbeState::IDLE;
}

bool ZtrRttRate::onRttSample(
    const uint32_t probeId,
    const Duration rtt,
    const Time now) {
  if (!isOutstanding(probeId)) {
    return false;
  }
  probeState_ = ProbeState::IDLE;
  initializeOnFirstUpdate(rtt, now);
  updateFromRttSample(rtt, now);
  rate_ = clampToRange(rate_, ZtrRttRate::kMinRate, kMaxRate);
  lastDelay_ = rtt;
  return true;
}

bool ZtrRttRate::onTxEvent(const Time now) {
  if (!params_.isTxDecEnabled || probeState_ != ProbeState::OUTSTANDING ||
      isTxDecDoneForProbe_) {
    return false;
  }
  const Duration age = Duration::between(probeSentAt_, now);
  if (toFs(age) <= targetRttFs(rate_) ||
      age <= params_.congestionDelayThreshold) {
    return false;
  }
  initializeOnFirstUpdate(age, now);
  const Duration txDelay = std::max(age, *lastDelay_);
  decreaseOnTxEvent(age, txDelay);
  ++counters_.txDec;
  isTxDecDoneForProbe_ = true;
  lastDecreaseAt_ = now;
  rate_ = clampToRange(rate_, ZtrRttRate::kMinRate, kMaxRate);
  lastDelay_ = txDelay;
  return true;
}

double ZtrRttRate::targetRttFs(const double rate) const noexcept {
  return toFs(params_.congestionDelayThreshold) *
      (1.0 + params_.alpha * (1.0 / std::sqrt(rate) - 1.0));
}

bool ZtrRttRate::isOutstanding(const uint32_t probeId) const noexcept {
  return probeState_ == ProbeState::OUTSTANDING && probeId == probeId_;
}

void ZtrRttRate::initializeOnFirstUpdate(
    const Duration delay,
    const Time now) noexcept {
  if (lastDelay_.has_value()) {
    return;
  }
  lastDelay_ = delay;
  lastDecreaseAt_ = now;
}

void ZtrRttRate::updateFromRttSample(const Duration rtt, const Time now) {
  const double rate = rate_;
  const double window = windowBytes();
  const bool isCongested = rtt > params_.congestionDelayThreshold;
  if (isCongested && rtt > params_.maxDelay && !isFirstCongestionDone_) {
    // "ZTR-RTT CC Parameter and Counter Configuration" reads "At the first
    // time RTT passed MAX_DELAY, ZTR_RTTCC will set the rate to this value",
    // so a sample sets r to rateOnFirstCongestion outright, even from below
    // it, while a send turn only lowers r to it (decreaseOnTxEvent()). Which
    // one the NIC does is not documented.
    applyFirstCongestion(params_.rateOnFirstCongestion);
    lastDecreaseAt_ = now;
    return;
  }
  if (isCongested && rtt > params_.maxDelay) {
    rate_ = clampToRange(
        decreasedRate(window, rtt), hyperDecFloor(rate), params_.maxInc * rate);
    ++counters_.hyperDec;
    lastDecreaseAt_ = now;
    return;
  }
  if (isCongested && toFs(rtt) > targetRttFs(rate)) {
    rate_ = clampToRange(
        decreasedRate(window, rtt),
        params_.maxDec * rate,
        params_.maxInc * rate);
    ++counters_.dec;
    lastDecreaseAt_ = now;
    return;
  }
  const bool isHai =
      Duration::between(*lastDecreaseAt_, now) >= params_.haiPeriod;
  ++(isHai ? counters_.hai : counters_.ai);
  const double increaseBytes = isHai ? params_.haiBytes : params_.aiBytes;
  rate_ = clampToRange(
      (window + increaseBytes) / (toFs(rtt) * params_.bandwidthBytesPerFs),
      params_.maxDec * rate,
      params_.maxInc * rate);
}

void ZtrRttRate::decreaseOnTxEvent(
    const Duration age,
    const Duration txDelay) noexcept {
  const double rate = rate_;
  const double window = windowBytes();
  if (age > params_.maxDelay && !isFirstCongestionDone_) {
    applyFirstCongestion(std::min(rate, params_.rateOnFirstCongestion));
    return;
  }
  if (age > params_.maxDelay) {
    rate_ = std::min(
        rate, std::max(hyperDecFloor(rate), decreasedRate(window, txDelay)));
    ++counters_.hyperDec;
    return;
  }
  rate_ = params_.maxDec * rate;
}

void ZtrRttRate::applyFirstCongestion(const double rate) noexcept {
  isFirstCongestionDone_ = true;
  rate_ = rate;
  ++counters_.firstCongestion;
}

double ZtrRttRate::hyperDecFloor(const double rate) const noexcept {
  return params_.isHyperDecFloorEnabled ? params_.maxDec * rate : 0.0;
}

double ZtrRttRate::windowBytes() const noexcept {
  return rate_ * toFs(*lastDelay_) * params_.bandwidthBytesPerFs;
}

double ZtrRttRate::decreasedRate(const double windowBytes, const Duration delay)
    const noexcept {
  return params_.maxDec * windowBytes /
      (toFs(delay) * params_.bandwidthBytesPerFs);
}

} // namespace packsim
