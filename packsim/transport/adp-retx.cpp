/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/adp-retx.h"

#include <algorithm>
#include <compare>
#include <limits>

#include "packsim/kernel/duration.h"

namespace packsim {

namespace {

// `now + span`, held at the latest representable time instead of wrapping.
Time addSaturating(const Time now, const Duration span) noexcept {
  constexpr uint64_t kMaxFs = std::numeric_limits<uint64_t>::max();
  const uint64_t spanFs = span.getFs();
  return Time(spanFs > kMaxFs - now.getFs() ? kMaxFs : now.getFs() + spanFs);
}

} // namespace

AdpRetx::AdpRetx(
    const AdpRetxTimeoutProfile& profile,
    ErrorRecoverySocket& socket,
    SimContext& simCtx,
    const uint8_t initExponent)
    : socket_(&socket),
      simCtx_(&simCtx),
      schedule_(profile, initExponent),
      totalBudget_(AdpRetxTimeoutSchedule::totalBudget(profile)) {}

AdpRetx::~AdpRetx() {
  timerEvent_.cancel();
}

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
  if (info.isRetransmit) {
    return;
  }
  const bool wasIdle = reTxQ_.empty();
  reTxQ_.push(info);
  if (wasIdle) {
    restartDeadline();
  }
}

AckResult AdpRetx::onAck(const uint32_t psn) {
  const bool isProgress = psn > lastAckedPsn_;
  if (isProgress) {
    schedule_.onForwardProgress();
  }
  while (lastAckedPsn_ < psn) {
    if (const auto info = reTxQ_.popAcked(++lastAckedPsn_); info.isLastPkt &&
        RetransmitQueue::seqNumAfter(info) > completionWatermark_) {
      completionWatermark_ = RetransmitQueue::seqNumAfter(info);
    }
  }
  if (isProgress && !reTxQ_.empty()) {
    restartDeadline();
  }
  return AckResult{
      .nextIncompleteSeqNum = completionWatermark_,
      .isStale = !completionWatermark_.has_value(),
      .ackedBelowPsn = lastAckedPsn_ + 1};
}

RetransmitBatch AdpRetx::getRetransmitBatch(const uint64_t quota) {
  RetransmitBatch batch = reTxQ_.takeBatch(quota);
  retransmitStats_.retxPkts += batch.packets.size();
  retransmitStats_.retxBytes += batch.totalBytes;
  retransmitStats_.retxByTimer += batch.packets.size();
  return batch;
}

void AdpRetx::restartDeadline() {
  deadline_ = addSaturating(simCtx_->now(), schedule_.currentTimeout());
  totalDeadline_ = addSaturating(simCtx_->now(), totalBudget_);
  if (!timerEvent_.isActive() || nextDeadline() < timerFireTime_) {
    timerEvent_.cancel();
    scheduleTimer();
  }
}

Time AdpRetx::nextDeadline() const noexcept {
  return std::min(deadline_, totalDeadline_);
}

void AdpRetx::scheduleTimer() {
  timerFireTime_ = nextDeadline();
  timerEvent_ = simCtx_->schedule(
      Duration(timerFireTime_.getFs() - simCtx_->now().getFs()),
      &AdpRetx::onTimer,
      this);
}

void AdpRetx::onTimer() {
  if (failed_ || reTxQ_.empty()) {
    return;
  }
  if (simCtx_->now() >= totalDeadline_) {
    failed_ = true;
    return;
  }
  if (simCtx_->now() >= deadline_) {
    ++timeouts_;
    schedule_.onTimeout();
    reTxQ_.rewind(
        /*index=*/0, /*packetLimit=*/std::numeric_limits<uint32_t>::max());
    socket_->wakeupForSend();
    deadline_ = addSaturating(simCtx_->now(), schedule_.currentTimeout());
  }
  scheduleTimer();
}

} // namespace packsim
