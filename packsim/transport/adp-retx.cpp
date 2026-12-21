/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/adp-retx.h"

namespace packsim {

AdpRetx::AdpRetx(
    const AdpRetxTimeoutProfile& profile,
    const uint8_t initExponent)
    : schedule_(profile, initExponent) {}

PsnAction AdpRetx::checkPsn(
    uint32_t& expectedPsn,
    const uint32_t receivedPsn,
    const bool /* oooSupport */) {
  if (receivedPsn < expectedPsn) {
    return PsnAction::ACK_DUPLICATE;
  }
  if (receivedPsn > expectedPsn) {
    return PsnAction::DROP;
  }
  ++expectedPsn;
  return PsnAction::ACCEPT;
}

void AdpRetx::onPacketScheduled(const RoceSendInfo& info) {
  if (!info.isRetransmit) {
    reTxQ_.push(info);
  }
}

AckResult AdpRetx::onAck(const uint32_t psn) {
  if (psn > lastAckedPsn_) {
    schedule_.onForwardProgress();
  }
  while (lastAckedPsn_ < psn) {
    if (const auto info = reTxQ_.popAcked(++lastAckedPsn_); info.isLastPkt &&
        RetransmitQueue::seqNumAfter(info) > completionWatermark_) {
      completionWatermark_ = RetransmitQueue::seqNumAfter(info);
    }
  }
  if (!completionWatermark_.has_value()) {
    return AckResult{.isStale = true};
  }
  return AckResult{.nextIncompleteSeqNum = completionWatermark_};
}

} // namespace packsim
