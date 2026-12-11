/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>

#include <folly/memory/not_null.h>

#include "packsim/if/gen-cpp2/config_types.h"
#include "packsim/if/gen-cpp2/nic_config_types.h"
#include "packsim/kernel/data-rate.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/duration.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/ticker.h"
#include "packsim/kernel/time.h"
#include "packsim/transport/token-bucket-pacer.h"

namespace packsim {

/**
 * Narrow socket-side interface for congestion-control strategies (mirrors
 * ErrorRecoverySocket). The socket owns packet construction and transport
 * wakeups; the strategy owns its algorithm state.
 */
class CongestionControlSocket {
 public:
  virtual ~CongestionControlSocket() = default;
  CongestionControlSocket(const CongestionControlSocket&) = delete;
  CongestionControlSocket& operator=(const CongestionControlSocket&) = delete;
  CongestionControlSocket(CongestionControlSocket&&) = delete;
  CongestionControlSocket& operator=(CongestionControlSocket&&) = delete;

  /** Emit one congestion-notification packet (CNP) toward the sender. */
  virtual void emitCongestionNotification() = 0;

  /**
   * Emit one CNP toward the sender unless NIC port `nicPort`, over all queue
   * pairs of the NIC, sent one less than `minGap` (zero: never) ago.
   *
   * @param nicPort  The NIC port, e.g. 0.
   * @param minGap   The least time between two CNPs of the port.
   */
  virtual void emitPortPacedCongestionNotification(
      uint16_t nicPort,
      Duration minGap) = 0;

  /**
   * Notify the transport the socket may be able to send again (rate-limiter
   * tokens replenished, congestion window opened, ...).
   */
  virtual void wakeupForSend() = 0;

 protected:
  CongestionControlSocket() = default;
};

/** What the echo of an RTT (round-trip time) probe tells the probe's sender. */
struct RttSample {
  // The round trip less the time the probe spent at the receiver, between the
  // probe's arrival and its echo's departure.
  Duration rtt;
  // The NIC port the probe left on, e.g. 0; empty for a transport driven
  // without ports.
  std::optional<uint16_t> probeNicPort;
  // The receiver's NIC port the echo left on, e.g. 0; empty for a transport
  // driven without ports.
  std::optional<uint16_t> echoNicPort;

  bool operator==(const RttSample&) const = default;
};

/**
 * Abstract base for RoCE congestion-control strategies.
 *
 * Subclasses (e.g. DcqcnCongestionControl) implement a specific algorithm.
 * The owning socket gates every send on adjustQuota() and reports sent bytes
 * via onBytesSent() (algorithm-agnostic: rate-based token buckets or
 * window-based cwnd both fit). Congestion feedback arrives through the
 * defaulted hooks — each algorithm overrides only the signals it uses.
 */
class CongestionControl {
 public:
  virtual ~CongestionControl() = default;
  CongestionControl(const CongestionControl&) = delete;
  CongestionControl& operator=(const CongestionControl&) = delete;
  CongestionControl(CongestionControl&&) = delete;
  CongestionControl& operator=(CongestionControl&&) = delete;

  // ---- Send gating (every strategy implements) ----
  /**
   * Bytes the socket may send now.
   *
   * @param requestedQuota  Bytes the socket wants to send.
   *
   * @return                Bytes the socket may send (<= requestedQuota; may
   *                        be 0).
   */
  virtual size_t adjustQuota(size_t requestedQuota) const = 0;

  /**
   * Account for bytes just sent (consume tokens / add in-flight).
   *
   * @param dataBytes  Number of data bytes just sent.
   */
  virtual void onBytesSent(uint32_t dataBytes) = 0;

  // ---- Congestion feedback (override only what the algorithm uses) ----
  /**
   * A congestion signal arrived at the sender (in RoCE, a CNP). DCQCN cuts
   * rate here. Default: ignore.
   */
  virtual void onCongestionSignal() {}

  /**
   * A packet arrived at the receiver. The strategy may emit feedback via its
   * socket (DCQCN emits a CNP). Default: ignore.
   *
   * @param ecnCe    True if the packet carried an ECN-CE (Explicit Congestion
   *                 Notification, Congestion Experienced) mark.
   * @param nicPort  The NIC port the packet arrived on, e.g. 0.
   */
  virtual void onPacketReceived(bool /* ecnCe */, uint16_t /* nicPort */) {}

  // ---- RTT probes (override only in a delay-based strategy) ----
  /**
   * Called after onBytesSent() at the end of every send turn that sent data:
   * whether the socket should send an RTT probe behind the turn's packets.
   *
   * @return  The id of the probe to send, or nothing. Default: nothing, so the
   *          socket never sends a probe.
   */
  virtual std::optional<uint32_t> takeRttProbeRequest() {
    return std::nullopt;
  }

  /**
   * The probe takeRttProbeRequest() asked for has left the NIC. A probe the NIC
   * drops before it leaves is never reported, so a strategy that waits for it
   * times its request out. Default: ignore.
   *
   * @param probeId  The probe's id.
   * @param sentAt   When its last bit left the NIC.
   */
  virtual void onRttProbeSent(uint32_t /* probeId */, Time /* sentAt */) {}

  /**
   * The echo of a probe this strategy asked for arrived. It may answer a probe
   * the strategy has given up on. Default: ignore.
   *
   * @param probeId  The id of the probe the echo answers.
   * @param sample   What the echo measured.
   */
  virtual void onRttSample(
      uint32_t /* probeId */,
      const RttSample& /* sample */) {}

  // ---- Scheduler / lifecycle ----
  /**
   * Whether the socket should skip sending entirely right now — a stronger
   * signal than adjustQuota() returning 0. DCQCN relies on adjustQuota() == 0;
   * a window/back-off strategy may override.
   *
   * @return  True if the socket should defer sending. Default: false.
   */
  virtual bool isSendBlocked() const noexcept {
    return false;
  }

  // Whether only a message's last packet may be shorter than a full one, so
  // that a quota paying for no packet sends nothing. Default: false.
  virtual bool isPacedInWholePackets() const noexcept {
    return false;
  }

  /**
   * Called each time isSendBlocked() or isPacedInWholePackets() holds back a
   * socket that has work, so that the strategy wakes it later. Default: none.
   */
  virtual void onSendBlocked() {}

  /** Cancel recurring timers so the sim can quiesce. Default: none. */
  virtual void cancelTimers() {}

 protected:
  CongestionControl() = default;
};

// Rate-increase stage of the DCQCN reaction point. Fast recovery converges the
// current rate back toward the target; active increase then probes for more,
// and hyper increase, reached only with the byte counter on, probes faster.
enum class RpStageType : uint8_t {
  FAST_RECOVERY = 0,
  AI = 1,
  HYPER_INCREASE = 2,
};

/**
 * DCQCN congestion control for RoCE sockets.
 *
 * Owns the whole reaction-point algorithm: the alpha and rate-increase timers,
 * the optional byte counter, the fast-recovery / active-increase /
 * hyper-increase stage machine, and the token bucket that
 * paces sends at the current rate. The owning socket gates every send on
 * adjustQuota() and feeds back congestion through onCongestionSignal() (a CNP
 * arrived at the sender) and onPacketReceived() (an ECN-CE mark to reflect).
 *
 * Constructed via inversion of control: the owning socket and SimContext are
 * passed by reference so the controller can wire its own token-bucket wakeup
 * (routed through the socket) and register its tracer snapshots at build time.
 */
class DcqcnCongestionControl final : public CongestionControl {
 public:
  /**
   * Builds the controller at the line rate and, when DCQCN is enabled, starts
   * its alpha and rate-increase timers, or with `rpAlphaFromFirstCnp` leaves
   * them to the first CNP (the rate-increase timer to the first rate cut with
   * `rpCutAtPeriodEnd`).
   *
   * @param socket      The socket the controller paces and wakes.
   * @param simCtx      The socket's simulation context.
   * @param cfg         The DCQCN parameters.
   * @param src         The sending host, for traces.
   * @param dst         The receiving host, for traces.
   * @param nicSpeed    The line rate: the initial, and highest, rate.
   * @param smtu        The tokens, in bytes, at which the token bucket wakes
   *                    the socket, at least a packet's with `rpWholePackets`.
   * @param encapBytes  Per-packet encapsulation bytes the pacing charges.
   *
   * @throw std::runtime_error or std::invalid_argument if `validateConfig`
   *        rejects `cfg`; std::invalid_argument if `rpWholePackets` is set
   *        and `rateLimiterBucketSize` cannot hold a full packet's tokens.
   */
  DcqcnCongestionControl(
      CongestionControlSocket& socket,
      SimContext& simCtx,
      const packsim::thrift::DcqcnConfig& cfg,
      const FlexDeviceId& src,
      const FlexDeviceId& dst,
      const DataRate& nicSpeed,
      uint32_t smtu,
      uint32_t encapBytes);
  ~DcqcnCongestionControl() override;

  DcqcnCongestionControl(const DcqcnCongestionControl&) = delete;
  DcqcnCongestionControl& operator=(const DcqcnCongestionControl&) = delete;
  DcqcnCongestionControl(DcqcnCongestionControl&&) = delete;
  DcqcnCongestionControl& operator=(DcqcnCongestionControl&&) = delete;

  /**
   * Check the DCQCN parameters a controller is built with against the line
   * rate. The RoCE transport calls it when it is built, so that a bad config
   * fails when the simulation is built, before a queue pair carries a message.
   *
   * @param cfg       The DCQCN parameters.
   * @param nicSpeed  The line rate.
   *
   * @throw std::runtime_error if `rpDceTcpG` is outside [0, 1024];
   *        std::invalid_argument if `rpMinRate` is below 1 bps (0, negative or
   *        NaN) or above `nicSpeed`, if `rpTimerReset` is outside
   *        [1, `Duration::getUsUpperBound()`) us, if `dcqcnEnable` is set
   *        and `rpDceTcpRtt` is outside that range, if `rpGd` is not 10 or
   *        11, if `rpInitialAlpha` is outside [0, 1024], if `rpMinDecFac`
   *        is outside [0, 100], if `byteCntEnable` is set and
   *        `rpByteReset` is outside [1, 2^32) or `rpHaiRate` is outside
   *        [0, `nicSpeed`], or if `rpTimersRunWhileLimited` is set and
   *        `rpAiRate` is below 1 bps.
   */
  static void validateConfig(
      const packsim::thrift::DcqcnConfig& cfg,
      const DataRate& nicSpeed);

  /**
   * Adjust the requested send quota based on available DCQCN tokens.
   *
   * @param requestedQuota  The maximum bytes the socket wants to send.
   *
   * @return The actual bytes the socket is allowed to send (may be 0).
   */
  size_t adjustQuota(size_t requestedQuota) const override;

  /**
   * Consume tokens after sending bytes and, with the byte counter on, raise
   * the rate once per rpByteReset x 64 payload bytes.
   *
   * @param dataBytes  The number of payload bytes that were sent.
   */
  void onBytesSent(uint32_t dataBytes) override;

  /**
   * Handle a congestion signal from the network (in RoCE, a received CNP).
   * Triggers DCQCN alpha update and rate reduction.
   */
  void onCongestionSignal() override;

  // Answer a packet that arrived marked ECN-CE on NIC port `nicPort` with a
  // CNP, paced per port or per queue pair (DcqcnConfig.npCnpPacingPerQp).
  void onPacketReceived(bool ecnCe, uint16_t nicPort) override;

  // DcqcnConfig.rpWholePackets.
  bool isPacedInWholePackets() const noexcept override {
    return isPacedInWholePackets_;
  }

  // Re-arm the bucket's wakeup, at least a full packet's tokens.
  void onSendBlocked() override;

  /**
   * The socket has nothing outstanding: stop the DCQCN timers. With
   * `rpTimersRunWhileLimited`, a QP below the line rate keeps them running
   * until it is back at it, unless it sends first (see the field's comment).
   */
  void cancelTimers() override;

  // ---- Diagnostics (read-only accessors) ----
  const DataRate& currentRate() const noexcept {
    return currRate_;
  }
  const DataRate& targetRate() const noexcept {
    return targetRate_;
  }
  double alpha() const noexcept {
    return alpha_;
  }
  RpStageType rpStage() const noexcept {
    return rpStage_;
  }
  // Rate-increase timer ticks since the last CNP reset the counter.
  uint32_t numRateIncreaseEvents() const noexcept {
    return numTimeBasedRateIncrEvents_;
  }
  // Byte-counter events since the last CNP reset the counter.
  uint32_t numByteRateIncreaseEvents() const noexcept {
    return numByteBasedRateIncrEvents_;
  }
  // Rate currently programmed into the pacing token bucket. Tracks
  // currentRate() except while a stage transition is mid-flight.
  DataRate rateLimit() const {
    return pacer_->rate();
  }

 private:
  // ---- Reaction-point algorithm ----
  // Cut the sending rate and re-enter fast recovery (a CNP arrived).
  void cnpRateUpdate();
  // Note the CNP for the next alpha update.
  void cnpAlphaUpdate();
  // Alpha timer: raise alpha if a CNP arrived this interval, else decay it.
  void timerAlphaUpdate();
  // Rate-increase timer: advance the stage machine.
  void rateIncreaseTimer();
  void fastRecoveryTime();
  void activeIncreaseTime();
  // With the byte counter on, a timer tick or a byte-counter event: count it
  // and raise the rate in the stage the counts held before it (a modelling
  // choice for DOCA's "begins after"; the DCQCN paper counts first).
  void increaseRate(bool isTimerEvent);
  // The stage the next rate increase runs in, from the two counters.
  RpStageType stageFromCounters() const noexcept;
  // Non-virtual so the destructor can reuse it.
  void cancelRateTimers();
  // Start the alpha timer: its first tick is one alpha period from now.
  void startAlphaTicker();
  // Whether the target is the line rate and another average toward it would
  // not raise the current rate: averaging in whole bits per second settles 1
  // bps short of an even line rate, and 1 or 2 bps short of an odd one.
  bool isAtLineRate() const noexcept;
  // Make the next rate-increase tick one period from now, starting the timer
  // if it has never run.
  void restartRateIncreaseTicker();

  void startRateReduceMonitorTimer();
  void stopRateReduceMonitorTimer();
  // rpCutAtPeriodEnd: count a CNP in the open cut window, or open one.
  void noteCnpForCutWindow();
  void openCutWindow();
  // The open window's end: schedule finishCutWindow() for this instant.
  void endCutWindow();
  // Cut the rate if the window saw a CNP; open the next window if a CNP came.
  void finishCutWindow();
  // Register TARGET_RATE / CURRENT_RATE tracer snapshots on simCtx_.
  void registerTracerSnapshots();

  folly::not_null<CongestionControlSocket*> socket_;
  folly::not_null<SimContext*> simCtx_;
  // Paces sends at currRate_; built in the constructor, before the timers.
  std::optional<TokenBucketPacer> pacer_;
  FlexDeviceId srcHost_;
  FlexDeviceId dstHost_;

  DataRate targetRate_;
  DataRate currRate_;
  // NIC speed
  DataRate maxRate_;
  double alpha_{1.0};
  // Runs timerAlphaUpdate every alphaPeriod_; built only with dcqcnEnable,
  // when the controller is built or, with rpAlphaFromFirstCnp, at the first
  // CNP; stopped by cancelRateTimers().
  // With rpTimersRunWhileLimited, a CNP restarts both timers once they stop.
  std::optional<Ticker> alphaTicker_;
  // rpDceTcpRtt, truncated to whole microseconds; set only with dcqcnEnable.
  Duration alphaPeriod_;
  // True from construction until the first CNP when dcqcnEnable and
  // rpAlphaFromFirstCnp are both set: that CNP starts the alpha timer.
  bool isAlphaTickerAwaitingFirstCnp_{false};
  // Runs rateIncreaseTimer every rpTimerReset; built when the controller is
  // built (dcqcnEnable without rpAlphaFromFirstCnp) or at the first rate cut,
  // restarted by every rate cut, stopped by cancelRateTimers().
  std::optional<Ticker> rateIncreaseTicker_;
  uint32_t numTimeBasedRateIncrEvents_{0};
  uint32_t numByteBasedRateIncrEvents_{0};
  // Payload bytes sent since the last byte-counter event or rate cut.
  uint64_t bytesSinceByteCounterEvent_{0};
  RpStageType rpStage_{RpStageType::FAST_RECOVERY};
  bool gotCnpDuringAlphaInterval_{false};

  // Config values cached at construction (avoid repeated thrift field access).
  // rpDceTcpG / 1024.0
  double g_;
  // Gd = 2^(rpGd - 10): a cut multiplies the rate by 1 - alpha / Gd.
  double gd_;
  // 1 - rpMinDecFac / 100: the least share of the rate a cut keeps.
  double minDecFactor_;
  // rpCutAtPeriodEnd
  bool cutAtPeriodEnd_;
  // rpTimerReset, truncated to whole microseconds
  Duration rateIncreaseTimerPeriod_;
  // rpMinRate in bps
  DataRate minRate_;
  // rpAiRate in bps
  DataRate rateAddIncrease_;
  // rpHaiRate in bps; set only with byteCntEnable
  DataRate rateHyperIncrease_;
  // byteCntEnable
  bool byteCounterEnabled_;
  // rpByteReset x 64; 0 without byteCntEnable
  uint64_t byteCounterResetBytes_{0};
  // rpThreshold
  uint32_t rpThreshold_;
  // rpClampTgtRate
  bool clampTgtRate_;
  // rpWholePackets
  bool isPacedInWholePackets_;
  // rpTimersRunWhileLimited
  bool timersRunWhileLimited_;
  // With rpTimersRunWhileLimited: the socket has reported no outstanding work
  // and has not sent since, so the rate-increase timer stops the timers once
  // the rate is back at the line rate.
  bool isIdle_{false};

  Time rateReduceMonitorPeriod_;
  // DcqcnConfig.npMinTimeBetweenCnpsUs and npCnpPacingPerQp.
  Duration npMinTimeBetweenCnps_;
  bool isNpCnpPacingPerQp_;
  // When this queue pair last sent a CNP, with per-queue-pair pacing.
  std::optional<Time> lastCnpTime_;
  bool rateReduceMonitorTimerRunning_{false};
  // rpCutAtPeriodEnd: the open cut window's end, or the cut it scheduled for
  // that instant; inactive while no window is open.
  Scheduler::EventHandle cutWindowEvent_;
  // Whether a CNP arrived in the open window before its end.
  bool cnpInCutWindow_{false};
  // Whether a CNP arrived at its end, which falls in the next window.
  bool cnpAtCutWindowEnd_{false};
};

} // namespace packsim
