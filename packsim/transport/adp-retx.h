/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <optional>

#include <folly/memory/not_null.h>

#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/transport/adp-retx-timeout-schedule.h"
#include "packsim/transport/error-recovery.h"
#include "packsim/transport/retransmit-queue.h"
#include "packsim/transport/roce-send-info.h"

namespace packsim {

/**
 * Adaptive retransmission for one RoCE queue pair: when no cumulative ACK has
 * made forward progress for the current timeout, the sender resends every
 * unacknowledged packet from the oldest (Go-Back-N) and escalates the timeout
 * as AdpRetxTimeoutSchedule says; the receiver accepts packets in PSN order.
 * Progress only moves the timer's deadline: the pending event re-arms itself
 * when the deadline moved later, and is replaced when it moved earlier. Usage:
 *
 *     AdpRetx recovery(profile, socket, simCtx, initExponent);
 *     recovery.onPacketScheduled(info);
 *     const AckResult result = recovery.onAck(psn);
 */
class AdpRetx final : public ErrorRecovery {
 public:
  /**
   * @param profile       Timeout profile; must outlive this object.
   * @param socket        Owning socket; must outlive this object.
   * @param simCtx        Context of the timer; must outlive this object.
   * @param initExponent  The first timeout's exponent, drawn from the
   *                      profile's initial window.
   *
   * @throw std::invalid_argument if the profile or exponent is invalid.
   */
  AdpRetx(
      const AdpRetxTimeoutProfile& profile,
      ErrorRecoverySocket& socket,
      SimContext& simCtx,
      uint8_t initExponent);
  AdpRetx(
      AdpRetxTimeoutProfile&& profile,
      ErrorRecoverySocket& socket,
      SimContext& simCtx,
      uint8_t initExponent) = delete;
  ~AdpRetx() override;
  AdpRetx(const AdpRetx&) = delete;
  AdpRetx& operator=(const AdpRetx&) = delete;
  AdpRetx(AdpRetx&&) = delete;
  AdpRetx& operator=(AdpRetx&&) = delete;
  PsnAction checkPsn(uint32_t& expectedPsn, uint32_t receivedPsn, bool)
      override;

  // Every ACK covers every PSN below the next expected one.
  uint32_t adjustAckPsn(uint32_t, uint32_t expectedPsn)
      const noexcept override {
    return expectedPsn - 1;
  }

  void onPacketScheduled(const RoceSendInfo& info) override;
  AckResult onAck(uint32_t psn) override;
  // The peer never sends a NACK.
  void onNack(uint32_t, std::optional<uint8_t>) override {}

  RetransmitBatch getRetransmitBatch(uint64_t quota) override;

  RetransmitStats getRetransmitStats() const noexcept override {
    return retransmitStats_;
  }

  bool hasRetransmitPending() const noexcept override {
    return reTxQ_.hasPending();
  }

  // Retransmit timer expiries that resent packets.
  uint64_t timeouts() const noexcept {
    return timeouts_;
  }

 private:
  // Restart the deadline from now, rescheduling the timer if it moved earlier.
  void restartDeadline();
  // Schedule the timer at the deadline.
  void scheduleTimer();
  // Resend from the oldest packet once the deadline has passed, else re-arm.
  void onTimer();

  const folly::not_null<ErrorRecoverySocket*> socket_;
  const folly::not_null<SimContext*> simCtx_;
  AdpRetxTimeoutSchedule schedule_;
  RetransmitQueue reTxQ_;
  // The highest cumulatively acknowledged PSN; PSNs start at 1.
  uint32_t lastAckedPsn_{0};
  // One past the highest sequence number of a fully acknowledged message.
  std::optional<uint32_t> completionWatermark_;
  // When the current timeout runs out.
  Time deadline_;
  // When the pending timer event fires.
  Time timerFireTime_;
  Scheduler::EventHandle timerEvent_;
  RetransmitStats retransmitStats_;
  uint64_t timeouts_{0};
};

} // namespace packsim
