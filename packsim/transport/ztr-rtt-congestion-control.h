/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include "packsim/if/gen-cpp2/roce_v2_config_types.h"
#include "packsim/kernel/data-rate.h"
#include "packsim/transport/ztr-rtt-rate.h"

namespace packsim {

/**
 * ZTR-RTT (zero-touch RoCE, round-trip-time based) congestion control for one
 * direction of one queue pair: the rate update of ZtrRttRate, driven by the
 * socket's send turns and RTT probes, paced by a token bucket at r * BW_G.
 */
class ZtrRttCongestionControl {
 public:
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
};

} // namespace packsim
