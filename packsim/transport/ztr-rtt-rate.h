/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <optional>

#include "packsim/kernel/duration.h"
#include "packsim/kernel/time.h"

namespace packsim {

/**
 * The rate update of ZTR-RTT (zero-touch RoCE, round-trip-time based)
 * congestion control for one direction of one queue pair, with no timers and
 * no packets: the caller reports each event with its time and reads the rate
 * back.
 *
 * A probe times out probeTimeout after it was requested if it has not left by
 * then, and probeTimeout after it left if its echo has not arrived: either way
 * the next send turn asks for a new one.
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
    // How long a probe may wait to leave once requested, and then for its echo,
    // before it times out, e.g. 1 ms.
    Duration probeTimeout;
  };

  /** How often each rule has run, counted by the branch that ran. */
  struct Counters {
    // Probes dropped by their timeout.
    uint64_t probeTimeout{0};

    bool operator==(const Counters&) const = default;
  };

  /** A probe to send, and when it times out unless it leaves first. */
  struct ProbeRequest {
    // The probe's id; ids count from 1.
    uint32_t probeId{0};
    // probeTimeout after the request.
    Time timeoutAt;

    bool operator==(const ProbeRequest&) const = default;
  };

  /**
   * @param params  The parameters; the rate starts at 1.
   */
  explicit ZtrRttRate(const Params& params) noexcept;

  /**
   * Ask, at the end of a send turn, whether to send a probe after the turn's
   * packets. At most one probe is requested or waiting for its echo at a time.
   *
   * @param now  When the turn ended.
   *
   * @return     The new probe, or nothing while another probe is requested or
   *             waiting for its echo.
   */
  [[nodiscard]] std::optional<ProbeRequest> takeProbeRequest(Time now) noexcept;

  /**
   * Record that a probe is on the wire. Only the probe takeProbeRequest() last
   * returned, while it has not timed out, starts waiting for its echo.
   *
   * @param probeId  The probe's id.
   * @param sentAt   When its last bit left the NIC.
   *
   * @return         When its timeout now fires, or nothing for a probe that is
   *                 not the requested one.
   */
  [[nodiscard]] std::optional<Time> onProbeSent(
      uint32_t probeId,
      Time sentAt) noexcept;

  /**
   * Drop probe `probeId` if it is still requested or waiting for its echo, so
   * that the next send turn asks for a new probe. The rate does not change.
   *
   * @param probeId  The probe whose timeout fired.
   */
  void onProbeTimeout(uint32_t probeId) noexcept;

  // The rate as a fraction of BW_G, within [2^-20, 1].
  double rate() const noexcept {
    return rate_;
  }

  // How often each rule has run.
  const Counters& counters() const noexcept {
    return counters_;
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
  enum class ProbeState : uint8_t {
    // No probe is requested or waiting for its echo.
    IDLE,
    // takeProbeRequest() returned a probe that is not on the wire yet.
    REQUESTED,
    // The probe is on the wire, waiting for its echo.
    OUTSTANDING,
  };

  // Whether probe `probeId` is the one waiting for its echo.
  bool isOutstanding(uint32_t probeId) const noexcept;

  Params params_;
  // r, as a fraction of BW_G.
  double rate_{1.0};
  ProbeState probeState_{ProbeState::IDLE};
  // The id of the probe last requested; ids count from 1.
  uint32_t probeId_{0};
  Counters counters_;
};

} // namespace packsim
