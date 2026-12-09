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
  // MAX_DEC, 63570 / 2^16.
  static constexpr double kMaxDec = 63570.0 / 65536;
  // MAX_INC, 69468 / 2^16.
  static constexpr double kMaxInc = 69468.0 / 65536;
  // RATE_ON_FIRST_CONGESTION, 65536 / 2^20.
  static constexpr double kRateOnFirstCongestion = 65536.0 / (1 << 20);
  static constexpr double kBandwidthGbps = 800;
  // AI and HAI add 9 and 300 bytes per 100 Gbps of BW_G.
  static constexpr double kAiBytes = 9 * kBandwidthGbps / 100;
  static constexpr double kHaiBytes = 300 * kBandwidthGbps / 100;
  static constexpr double kBandwidthBytesPerFs =
      kBandwidthGbps * 1e9 / 8 / 1e15;

  // The defaults, with TX_DEC on.
  static ZtrRttRate::Params defaults() noexcept {
    return {
        .alpha = kAlpha,
        .maxDec = kMaxDec,
        .maxInc = kMaxInc,
        .aiBytes = kAiBytes,
        .haiBytes = kHaiBytes,
        .haiPeriod = Duration::fromMs(7),
        .congestionDelayThreshold = Duration::fromUs(15),
        .maxDelay = Duration::fromUs(250),
        .rateOnFirstCongestion = kRateOnFirstCongestion,
        .isTxDecEnabled = true,
        .probeTimeout = Duration::fromMs(1),
        .bandwidthBytesPerFs = kBandwidthBytesPerFs,
    };
  }
};

} // namespace packsim
