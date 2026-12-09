/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include "packsim/kernel/duration.h"
#include "packsim/transport/ztr-rtt-rate.h"

namespace packsim {

/**
 * The ZTR-RTT defaults NVIDIA publishes ("ZTR-RTT CC Parameter and Counter
 * Configuration", DOCA 3.6.0) at a BW_G of 800 Gbps, decoded from their
 * fixed-point encodings, and the simulator's own 1 ms probe timeout, shared by
 * the ZtrRttRate suites.
 */
class ZtrRttRateTestParams {
 public:
  // ALPHA, 6553 / 2^16.
  static constexpr double kAlpha = 6553.0 / 65536;

  // The defaults, with TX_DEC on.
  static ZtrRttRate::Params defaults() noexcept {
    return {
        .alpha = kAlpha,
        .congestionDelayThreshold = Duration::fromUs(15),
        .probeTimeout = Duration::fromMs(1),
    };
  }
};

} // namespace packsim
