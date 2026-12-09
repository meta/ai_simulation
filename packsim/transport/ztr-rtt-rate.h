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
 * The state is the rate r, as a fraction of the bandwidth BW_G, and the delay D
 * that the last update used, so that the window is W = r * D * BW_G. An RTT
 * sample d sets, by the first rule that applies:
 *
 *   1. d > maxDelay, the first time on this queue pair:
 *      r = rateOnFirstCongestion.
 *   2. d > maxDelay: r = maxDec * W / (d * BW_G), at most maxInc * r, and
 *      at least maxDec * r when isHyperDecFloorEnabled.
 *   3. d > targetRtt(r): r = maxDec * W / (d * BW_G).
 *   4. Otherwise r = (W + ai) / (d * BW_G), where ai becomes hai once
 *      haiPeriod has passed without a decrease (defined below).
 *
 * Rules 1 to 3 apply only while d is above congestionDelayThreshold, and rules
 * 3 and 4 keep r within [maxDec * r, maxInc * r]. Then r is kept within
 * [2^-20, 1] and D becomes d. The target grows as r falls:
 * targetRtt(r) = congestionDelayThreshold * (1 + alpha * (1 / sqrt(r) - 1)).
 *
 * With TX_DEC (decrease on transmit), the end of a send turn decreases r once
 * per probe when the probe has waited longer than targetRtt(r) for its echo: by
 * maxDec while that wait is at most maxDelay; above it, to
 * min(r, rateOnFirstCongestion) the first time on this queue pair, and
 * otherwise by rule 2 with d = max(wait, D), which never raises r. D then
 * becomes max(wait, D), or the wait when no update came before. Rule 4 is AI
 * (additive increase), or HAI (hyper additive increase) once haiPeriod has
 * passed without a decrease. A decrease is any run of rules 1 to 3 or of
 * TX_DEC, even one that raises r; rule 4 is never one, even when it lowers r.
 * Each decrease restarts the HAI period, and the first event that applies a
 * rule also starts it.
 *
 * A probe times out probeTimeout after it was requested if it has not left by
 * then, and probeTimeout after it left if its echo has not arrived: either way
 * the next send turn asks for a new one.
 *
 * Example usage:
 *
 *      ZtrRttRate rate(params);
 *      // At the end of every send turn:
 *      rate.onTxEvent(simCtx.now());
 *      if (const auto request = rate.takeProbeRequest(simCtx.now())) {
 *        // Arm a timer for request->timeoutAt and send the probe; once it is
 *        // on the wire, re-arm the timer:
 *        const auto timeoutAt =
 *            rate.onProbeSent(request->probeId, simCtx.now());
 *      }
 *      // When its echo arrives:
 *      rate.onRttSample(probeId, rtt, simCtx.now());
 *      // Or, when its timer fires first:
 *      rate.onProbeTimeout(probeId);
 *      const double fractionOfBandwidth = rate.rate();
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
    // The smallest factor rules 3 and 4 multiply the rate by, e.g.
    // 63570 / 65536; rule 1, and rule 2 unless isHyperDecFloorEnabled, can
    // lower the rate further.
    double maxDec{};
    // The largest factor rules 2 to 4 multiply the rate by, e.g.
    // 69468 / 65536; rule 1 on an RTT sample can raise the rate further.
    double maxInc{};
    // Bytes rule 4 adds to the window, e.g. 72 at 800 Gbps.
    double aiBytes{};
    // Bytes rule 4 adds once haiPeriod has passed without a decrease, e.g.
    // 2400 at 800 Gbps.
    double haiBytes{};
    // How long the rate must go without a decrease before rule 4 adds haiBytes
    // instead of aiBytes, e.g. 7 ms.
    Duration haiPeriod;
    // The delay above which a sample takes rules 1 to 3, and the target delay
    // at full rate, e.g. 15 us. A sample at or below it takes rule 4, which
    // still lowers the rate when the delay has grown since the last update.
    Duration congestionDelayThreshold;
    // The delay above which rules 1 and 2 apply, e.g. 250 us.
    Duration maxDelay;
    // The rate rule 1 sets, as a fraction of BW_G, e.g. 65536 / 2^20.
    double rateOnFirstCongestion{};
    // Whether the end of a send turn may decrease the rate before the probe's
    // echo arrives (TX_DEC).
    bool isTxDecEnabled{};
    // Whether rule 2 keeps the rate at or above maxDec times what it was, on
    // an RTT sample and on a send turn alike.
    bool isHyperDecFloorEnabled{};
    // How long a probe may wait to leave once requested, and then for its echo,
    // before it times out, e.g. 1 ms.
    Duration probeTimeout;
    // BW_G in bytes per femtosecond, e.g. 1e-4 at 800 Gbps.
    double bandwidthBytesPerFs{};
  };

  /** How often each rule has run, counted by the branch that ran. */
  struct Counters {
    // Rule 3, from an RTT sample, also when it raised the rate, which it does
    // when D is above d / maxDec.
    uint64_t dec{0};
    // Rule 2, from an RTT sample or a send turn.
    uint64_t hyperDec{0};
    // Send turns that ran TX_DEC, whichever rule computed it, even ones that
    // left the rate unchanged.
    uint64_t txDec{0};
    // Rule 4 adding aiBytes.
    uint64_t ai{0};
    // Rule 4 adding haiBytes.
    uint64_t hai{0};
    // Rule 1, from an RTT sample or a send turn.
    uint64_t firstCongestion{0};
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

  // The lowest rate, as a fraction of BW_G: one step of a 20-bit fraction, the
  // resolution of rateOnFirstCongestion's encoding.
  static constexpr double kMinRate = 1.0 / (1 << 20);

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

  /**
   * Update the rate from the RTT sample of probe `probeId`. A sample of any
   * other probe than the one waiting for its echo changes nothing.
   *
   * @param probeId  The probe the echo answers.
   * @param rtt      The round trip less the time the probe spent at the
   *                 receiver.
   * @param now      When the echo arrived.
   *
   * @return         True when the sample was the outstanding probe's, and so
   *                 updated the rate.
   *
   * @throw std::runtime_error if `now` is before the last decrease.
   */
  bool onRttSample(uint32_t probeId, Duration rtt, Time now);

  /**
   * Apply TX_DEC at the end of a send turn.
   *
   * @param now  When the turn ended.
   *
   * @return     True when TX_DEC ran, as counters().txDec counts, even if the
   *             rate stayed the same, e.g. when first congestion found it at
   *             or below rateOnFirstCongestion.
   *
   * @throw std::runtime_error if `now` is before the outstanding probe left.
   */
  bool onTxEvent(Time now);

  // The rate as a fraction of BW_G, within [2^-20, 1].
  double rate() const noexcept {
    return rate_;
  }

  // The delay the last update used, or nothing before the first update.
  std::optional<Duration> lastDelay() const noexcept {
    return lastDelay_;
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

  // Start the update state at the first event that applies a rule.
  void initializeOnFirstUpdate(Duration delay, Time now) noexcept;

  // Rules 1 to 4 for RTT sample `rtt`.
  void updateFromRttSample(Duration rtt, Time now);

  // TX_DEC for a probe that has waited `age`, with delay `txDelay` for rule 2.
  void decreaseOnTxEvent(Duration age, Duration txDelay) noexcept;

  // Rule 1: set `rate` once per queue pair.
  void applyFirstCongestion(double rate) noexcept;

  // The lowest rate rule 2 may set from `rate`: maxDec * `rate` when
  // isHyperDecFloorEnabled, else 0.
  double hyperDecFloor(double rate) const noexcept;

  // W = r * D * BW_G, before the update that reads it changes r or D.
  double windowBytes() const noexcept;

  // Rules 2 and 3: maxDec * W / (delay * BW_G).
  double decreasedRate(double windowBytes, Duration delay) const noexcept;

  Params params_;
  // r, as a fraction of BW_G.
  double rate_{1.0};
  // D; nothing until the first event that applies a rule.
  std::optional<Duration> lastDelay_;
  // When rules 1 to 3 or TX_DEC last ran, which restarts the HAI period; the
  // first event that applies a rule also sets it.
  std::optional<Time> lastDecreaseAt_;
  // Whether rule 1 has run on this queue pair.
  bool isFirstCongestionDone_{false};
  ProbeState probeState_{ProbeState::IDLE};
  // The id of the probe last requested; ids count from 1.
  uint32_t probeId_{0};
  // When that probe left the NIC, once it is outstanding.
  Time probeSentAt_;
  // Whether a send turn has decreased r for the outstanding probe.
  bool isTxDecDoneForProbe_{false};
  Counters counters_;
};

} // namespace packsim
