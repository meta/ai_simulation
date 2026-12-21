/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <iterator>
#include <optional>
#include <utility>
#include <vector>

#include <folly/container/F14Set.h>
#include <folly/memory/not_null.h>

#include "packsim/kernel/duration.h"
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
 * as AdpRetxTimeoutSchedule says, failing after the profile's total budget
 * without progress. The receiver acknowledges cumulatively and never sends a
 * NACK; with the NIC's out-of-order support it keeps packets past a gap and
 * holds their ACK until the gap fills. Progress only moves the timer's
 * deadline: the pending event re-arms itself when the deadline moved later, and
 * is replaced when it moved earlier. Usage:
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
  PsnAction checkPsn(
      uint32_t& expectedPsn,
      uint32_t receivedPsn,
      bool oooSupport) override;

  // Every ACK covers every PSN below the next expected one.
  uint32_t adjustAckPsn(uint32_t, uint32_t expectedPsn)
      const noexcept override {
    return expectedPsn - 1;
  }

  void deferAck(uint32_t seqNum, uint32_t psn) override;

  // The newest held ACK that `expectedPsn` covers, alone: every ACK is
  // cumulative, so one says all the others would.
  std::vector<std::pair<uint32_t, uint32_t>> takeReadyDeferredAcks(
      uint32_t expectedPsn) override;

  void onPacketScheduled(const RoceSendInfo& info) override;
  AckResult onAck(uint32_t psn) override;

  // The same as onAck() of every PSN below `nextPsn`.
  AckResult onCoalescedAck(const uint32_t nextPsn) override {
    return onAck(nextPsn - 1);
  }

  bool supportsAckCoalescing() const noexcept override {
    return true;
  }

  // The peer never sends a NACK.
  void onNack(uint32_t, std::optional<uint8_t>) override {}

  RetransmitBatch getRetransmitBatch(uint64_t quota) override;

  RetransmitStats getRetransmitStats() const noexcept override {
    return retransmitStats_;
  }

  bool hasRetransmitPending() const noexcept override {
    return !failed_ && reTxQ_.hasPending();
  }

  // No RNR NACK is sent: the packet is dropped and the sender's timeout
  // recovers it, as for any lost packet.
  void onSendRnrRequested(uint32_t) override {
    ++rnrDrops_;
  }

  bool isFailed() const noexcept override {
    return failed_;
  }

  // Packets dropped where an RNR NACK would have been sent.
  uint64_t rnrDrops() const noexcept {
    return rnrDrops_;
  }

  // The most packets held unacknowledged at once.
  uint64_t maxUnackedPkts() const noexcept {
    return maxUnackedPkts_;
  }

  // Retransmit timer expiries that resent packets.
  uint64_t timeouts() const noexcept {
    return timeouts_;
  }

 private:
  // Restart both deadlines from now, rescheduling the timer if they moved
  // earlier.
  void restartDeadline();
  // The earlier of the retransmit and total deadlines.
  Time nextDeadline() const noexcept;
  // Schedule the timer at nextDeadline().
  void scheduleTimer();
  // Fail past the total deadline, resend from the oldest packet past the
  // retransmit deadline, else re-arm.
  void onTimer();

  const folly::not_null<ErrorRecoverySocket*> socket_;
  const folly::not_null<SimContext*> simCtx_;
  AdpRetxTimeoutSchedule schedule_;
  // How long the queue pair may go without progress before it fails.
  const Duration totalBudget_;
  RetransmitQueue reTxQ_;
  // PSNs the receiver keeps past a gap.
  folly::F14FastSet<uint32_t> bufferedPsns_;
  // Held ACKs: the sequence number and PSN of each packet that asked for one.
  std::vector<std::pair<uint32_t, uint32_t>> deferredAcks_;
  // The highest cumulatively acknowledged PSN; PSNs start at 1.
  uint32_t lastAckedPsn_{0};
  // One past the highest sequence number of a fully acknowledged message.
  std::optional<uint32_t> completionWatermark_;
  // When the current timeout runs out.
  Time deadline_;
  // When the total budget runs out.
  Time totalDeadline_;
  // When the pending timer event fires.
  Time timerFireTime_;
  Scheduler::EventHandle timerEvent_;
  RetransmitStats retransmitStats_;
  uint64_t timeouts_{0};
  uint64_t rnrDrops_{0};
  uint64_t maxUnackedPkts_{0};
  bool failed_{false};
};

} // namespace packsim
