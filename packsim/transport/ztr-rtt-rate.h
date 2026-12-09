/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include "packsim/kernel/duration.h"

namespace packsim {

/**
 * The rate update of ZTR-RTT (zero-touch RoCE, round-trip-time based)
 * congestion control for one direction of one queue pair, with no timers and
 * no packets: the caller reports each event with its time and reads the rate
 * back.
 */
class ZtrRttRate {
 public:
  /**
   * The parameters, decoded from the configuration's integer encodings. The
   * examples are the defaults NVIDIA publishes in "ZTR-RTT CC Parameter and
   * Counter Configuration" (DOCA 3.6.0,
   * https://networking-docs.nvidia.com/doca/archive/3-6-0/ztr-rtt-cc-parameter-and-counter-configuration),
   * except probeTimeout's, which is the simulator's own choice.
   */
  struct Params {
    // How far the target delay rises above congestionDelayThreshold as the
    // rate falls, e.g. 6553 / 65536.
    double alpha{};
    // The delay above which a sample takes rules 1 to 3, and the target delay
    // at full rate, e.g. 15 us. A sample at or below it takes rule 4, which
    // still lowers the rate when the delay has grown since the last update.
    Duration congestionDelayThreshold;
  };

  /**
   * @param params  The parameters; the rate starts at 1.
   */
  explicit ZtrRttRate(const Params& params) noexcept;

  // The rate as a fraction of BW_G, within [2^-20, 1].
  double rate() const noexcept {
    return rate_;
  }

  /**
   * The delay above which rule 3 decreases rate `rate`.
   *
   * @param rate  A rate, as a fraction of BW_G.
   *
   * @return      congestionDelayThreshold * (1 + alpha * (1 / sqrt(rate) - 1)),
   *              in femtoseconds.
   */
  [[nodiscard]] double targetRttFs(double rate) const noexcept;

 private:
  Params params_;
  // r, as a fraction of BW_G.
  double rate_{1.0};
};

} // namespace packsim
