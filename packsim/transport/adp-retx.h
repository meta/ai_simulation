/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <optional>

#include "packsim/transport/adp-retx-timeout-schedule.h"
#include "packsim/transport/error-recovery.h"
#include "packsim/transport/retransmit-queue.h"
#include "packsim/transport/roce-send-info.h"

namespace packsim {

/**
 * Adaptive retransmission for one RoCE queue pair (cumulative ACKs). Usage:
 *
 *     AdpRetx recovery(profile, initExponent);
 *     recovery.onPacketScheduled(info);
 *     const AckResult result = recovery.onAck(psn);
 */
class AdpRetx final : public ErrorRecovery {
 public:
  /**
   * @param profile       Timeout profile; must outlive this object.
   * @param initExponent  The first timeout's exponent, drawn from the
   *                      profile's initial window.
   *
   * @throw std::invalid_argument if the profile or exponent is invalid.
   */
  AdpRetx(const AdpRetxTimeoutProfile& profile, uint8_t initExponent);
  AdpRetx(AdpRetxTimeoutProfile&& profile, uint8_t initExponent) = delete;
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

  RetransmitBatch getRetransmitBatch(const uint64_t quota) override {
    return reTxQ_.takeBatch(quota);
  }

  bool hasRetransmitPending() const noexcept override {
    return reTxQ_.hasPending();
  }

 private:
  AdpRetxTimeoutSchedule schedule_;
  RetransmitQueue reTxQ_;
  // The highest cumulatively acknowledged PSN; PSNs start at 1.
  uint32_t lastAckedPsn_{0};
  // One past the highest sequence number of a fully acknowledged message.
  std::optional<uint32_t> completionWatermark_;
};

} // namespace packsim
