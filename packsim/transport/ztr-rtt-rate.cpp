/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/ztr-rtt-rate.h"

#include <cmath>

#include "packsim/kernel/duration.h"

namespace packsim {

namespace {

double toFs(const Duration duration) {
  return static_cast<double>(duration.getFs());
}

} // namespace

ZtrRttRate::ZtrRttRate(const Params& params) noexcept : params_(params) {}

double ZtrRttRate::targetRttFs(const double rate) const noexcept {
  return toFs(params_.congestionDelayThreshold) *
      (1.0 + params_.alpha * (1.0 / std::sqrt(rate) - 1.0));
}

} // namespace packsim
