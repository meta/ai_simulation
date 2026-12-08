/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/nic/nic-datapath.h"

#include <optional>
#include <utility>

#include <folly/logging/xlog.h>

#include "packsim/kernel/sim-context.h"

namespace packsim {

void INicDatapath::reserveTxWithCallback(
    SimContext& simCtx,
    const TxPacket& packet,
    OnTxReadyCallback onReady) {
  XCHECK(onReady) << "a packet reserved for transmit has no ready callback";
  simCtx.schedule(reserveTx(packet), std::move(onReady));
}

void INicDatapath::reserveRxWithCallback(
    SimContext& simCtx,
    const RxPacket& packet,
    OnRxReadyCallback onReady) {
  XCHECK(onReady) << "a packet reserved for receive has no ready callback";
  const std::optional<Time> delay = reserveRx(packet);
  if (!delay.has_value()) {
    onReady();
    return;
  }
  simCtx.schedule(*delay, std::move(onReady));
}

} // namespace packsim
