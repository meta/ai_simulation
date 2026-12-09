/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/ztr-rtt-rate.h"

#include <cmath>

#include "packsim/kernel/duration.h"
#include "packsim/kernel/time.h"

namespace packsim {

namespace {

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
  return sentAt + params_.probeTimeout;
}

void ZtrRttRate::onProbeTimeout(const uint32_t probeId) noexcept {
  if (probeState_ == ProbeState::IDLE || probeId != probeId_) {
    return;
  }
  ++counters_.probeTimeout;
  probeState_ = ProbeState::IDLE;
}

double ZtrRttRate::targetRttFs(const double rate) const noexcept {
  return toFs(params_.congestionDelayThreshold) *
      (1.0 + params_.alpha * (1.0 / std::sqrt(rate) - 1.0));
}

bool ZtrRttRate::isOutstanding(const uint32_t probeId) const noexcept {
  return probeState_ == ProbeState::OUTSTANDING && probeId == probeId_;
}

} // namespace packsim
