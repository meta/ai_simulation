/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

include "thrift/annotation/cpp.thrift"
include "thrift/annotation/thrift.thrift"

// @oss-disable
@thrift.AllowLegacyMissingUris // @oss-enable
package; // @oss-enable

namespace cpp2 packsim.thrift
namespace py3 packsim

// Unsigned integer types. Each keeps the signed wire type of its width and
// generates the unsigned C++ type of that width.
@cpp.Type{name = "::std::uint32_t"}
typedef i32 uint32
@cpp.Type{name = "::std::uint64_t"}
typedef i64 uint64

// How an LSMR_FRAME packet carries its libsoftmetaroce frame across the
// fabric.
enum LsmrPacketMode {
  // Names no mode; the transport refuses it.
  UNKNOWN = 0,
  // The decoded frame object. A data frame's payload stays in the memory of
  // the NIC that sent it, and libsoftmetaroce's codec does not run.
  OBJECT = 1,
  // The frame as libsoftmetaroce's codec writes it, with its mCRC, parsed
  // again by the receiving NIC, which checks the mCRC.
  BYTES = 2,
}

// Settings that only PackSim's lsmr transport reads: how the NIC around
// libsoftmetaroce holds, carries and times libsoftmetaroce's frames. None of
// them is a libsoftmetaroce flag.
struct LsmrAdaptorConfig {
  // How many data frames the NIC's data output queue may hold at once. All of
  // the NIC's ports share the queue. A data frame is in the queue from the
  // time libsoftmetaroce writes it until it leaves its port or is dropped
  // there, so the queue also holds frames that wait for
  // payloadReadIssueDelayNs or a payload read. 0 selects the MetaRoCE
  // transport's limit: 64 frames per 800 Gbps of the rate of all the NIC's
  // ports (NicConfig.speed times the port count), and at least 1. For example,
  // a NIC with eight 400 Gbps ports gets 256.
  1: uint32 outputQueuePacketLimit = 0;
  // The size of the send region and of the receive region that each NIC
  // registers with libsoftmetaroce, and so the largest message the transport
  // accepts; at least 1. A region costs physical memory only for the bytes
  // written to it, and every receive starts at the start of the receive
  // region. NICs that exchange messages need the same value: a message larger
  // than the peer's fails at the peer and stops the run.
  2: uint64 maxMessageBytes = 1048576;
  // OBJECT is faster; BYTES runs the codec, so a run in each mode shows
  // whether the decoded objects carry anything the wire would not.
  3: LsmrPacketMode packetMode = LsmrPacketMode.OBJECT;

  // NIC timing. Each setting is in nanoseconds, rounded to the nearest
  // picosecond, and 0 turns it off. A value that is negative, not finite, or
  // 2^64 fs (about 1.8e13 ns) or more is refused.

  // The shortest time between two data frames the NIC takes from
  // libsoftmetaroce's data arbiter, for the whole NIC. For example, 2.0 lets
  // the NIC take at most one data frame every 2 ns. Acknowledgements and
  // RNR-Cancels use their own arbiter and output queue and do not wait out
  // this interval.
  4: double minPacketIntervalNs = 0.0;
  // How long a data frame waits between the arbiter's pick and its payload
  // read. A data frame without payload, such as a READ request, waits it too;
  // acknowledgements and RNR-Cancels do not.
  5: double payloadReadIssueDelayNs = 0.0;
  // How long an acknowledgement or RNR-Cancel waits before it leaves.
  6: double ackGenerationDelayNs = 0.0;
  // How long a received frame other than an acknowledgement or RNR-Cancel
  // waits before libsoftmetaroce processes it. A data frame then also waits
  // for its payload write, which the NIC's datapath reserves when the frame
  // arrives. A data frame without payload, such as a READ request, waits for
  // the writes reserved before it.
  7: double dataRxProcessingDelayNs = 0.0;
  // How long a received acknowledgement or RNR-Cancel waits before
  // libsoftmetaroce processes it.
  8: double ackRxProcessingDelayNs = 0.0;
  // How many acknowledgements and RNR-Cancels the NIC's ACK output queue may
  // hold across all ports; at least 1. A slot stays occupied during
  // ackGenerationDelayNs, NicConfig.txLatencyNs and any wait in the port's
  // TX queue. The port frees the slot when it sends or drops the frame.
  // Replies written directly on the receive path (ping responses, HRNRs and
  // error NAKs) bypass the waiter and can exceed this limit without consuming
  // data slots.
  9: uint32 ackOutputQueuePacketLimit = 200;
}

// Settings that reach libsoftmetaroce: the path MTU, which the transport gives
// each queue pair through the verbs API, and libsoftmetaroce's flags, which
// libsoftmetaroce reads from gflags.
//
// Each flag field sets the libsoftmetaroce flag that its comment names. The
// flag fields are optional because libsoftmetaroce treats a flag that is set,
// even to its default value, differently from a flag left unset (see
// slowReceiver). An unset field therefore leaves its flag unset, and
// libsoftmetaroce applies its own default.
//
// Once the topology is built, the transport writes the flags that the fields
// set, the NIC's rate summed over its ports (libsoftmetaroce_nic_rate_gbps),
// mCRC checking (libsoftmetaroce_validate_crc) and inline ACK application
// (libsoftmetaroce_single_owner_tx=false). It refuses a run in which any other
// libsoftmetaroce flag is set, on the command line or by other code, except
// the flags that change only what libsoftmetaroce logs, audits or profiles.
// The config thus records every setting libsoftmetaroce reads.
//
// Limitation: gflags are global to the process, so every lsmr NIC of a run
// must set the same flag fields and have the same total rate in whole Gbps
// (NicConfig.speed times the port count). The transport refuses a run whose
// NICs differ in either.
struct LsmrProtocolConfig {
  // The path MTU of every queue pair, in bytes: 256, 512, 1024, 2048 or 4096.
  // libsoftmetaroce's own default is 1024. NICs that exchange messages need
  // the same value, which the transport does not check: libsoftmetaroce's
  // receiver computes each packet's payload size from its own MTU, and
  // answers a packet of another size with an invalid-request NAK.
  1: uint32 pathMtuBytes = 4096;

  // Congestion control. A window counts packets.

  // libsoftmetaroce_cc_algorithm: the congestion controller, as
  // <name>[:arg,...], for example "baseline_rcn" or "static:512".
  2: optional string ccAlgorithm;
  // libsoftmetaroce_rcn_pacing_multiplier: the pacer also caps a queue pair's
  // rate at this multiple of the latest RCN rate hint. 0 removes the cap.
  3: optional uint32 rcnPacingMultiplier;
  // libsoftmetaroce_fast_start_burst: the packets of each burst while fast
  // start lasts, 1 to 65535.
  4: optional uint32 fastStartBurst;
  // libsoftmetaroce_initial_qwnd_max: the queue pair window at which fast
  // start ends; at least 1.
  5: optional i32 initialQwndMax;
  // libsoftmetaroce_min_qwnd: the smallest queue pair window, 1 to 65535.
  6: optional i32 minQwnd;
  // libsoftmetaroce_max_qwnd: the largest queue pair window. 0 leaves the
  // window unbounded.
  7: optional i32 maxQwnd;
  // libsoftmetaroce_rcn_qwnd_max_floor: the smallest cap on the queue pair
  // window that RCN derives from the receiver's rate, 1 to 65535. A nonzero
  // maxQwnd still bounds the cap.
  8: optional uint32 rcnQwndMaxFloor;
  // libsoftmetaroce_max_fwnd: the largest flow window, 1 to 65535.
  9: optional uint32 maxFwnd;
  // libsoftmetaroce_fwnd_floor: the flow window below which RCN stops
  // reducing a protected flow. Other congestion responses can still take the
  // flow below it.
  10: optional i32 fwndFloor;
  // libsoftmetaroce_exponential_flow_activation_threshold: whether another
  // flow starts once the queue pair window exceeds 3 << (active flows - 1).
  // false starts it at the target average flow window (averageWindowLog2).
  11: optional bool exponentialFlowActivationThreshold;
  // libsoftmetaroce_average_window_log2: log2 of the target average flow
  // window, 1 to 5.
  12: optional uint32 averageWindowLog2;

  // Flows. libsoftmetaroce reads both counts when it first moves a queue pair
  // of the process to RTR, and keeps them, so every later run in the process
  // must ask for the same counts; the transport refuses a run that does not.

  // libsoftmetaroce_txflows: the transmit flows of each queue pair, 1 to
  // 4096.
  13: optional i32 txFlows;
  // libsoftmetaroce_rxflows: the receive flows that each queue pair accepts,
  // 1 to 4096.
  14: optional i32 rxFlows;

  // Round-trip time (RTT) and retransmission timeout (RTO) estimation. A
  // flow's RTO is its smoothed RTT plus 4 times its RTT deviation plus rho,
  // bounded by minRtoUs and maxRtoUs.

  // libsoftmetaroce_initial_est_rtt_us: the smoothed RTT a flow assumes before
  // its first RTT sample, in microseconds.
  15: optional uint32 initialEstRttUs;
  // libsoftmetaroce_initial_mdev_rtt_us: the RTT deviation a flow assumes
  // before its first RTT sample, in microseconds. While slowReceiver is on and
  // this field is unset, libsoftmetaroce assumes its slow-receiver deviation
  // instead.
  16: optional uint32 initialMdevRttUs;
  // libsoftmetaroce_rfc6298_first_rtt_sample: whether a flow's first RTT
  // sample R sets its smoothed RTT to R and its deviation to R/2 (RFC 6298,
  // section 2.2). false averages R into the assumed values.
  17: optional bool rfc6298FirstRttSample;
  // libsoftmetaroce_min_rto_us: the shortest RTO, in microseconds.
  18: optional uint32 minRtoUs;
  // libsoftmetaroce_max_rto_us: the longest RTO, in microseconds. While
  // slowReceiver is on and this field is unset, libsoftmetaroce uses its
  // slow-receiver ceiling instead.
  19: optional uint32 maxRtoUs;
  // libsoftmetaroce_rto_rho_us: rho, in microseconds.
  20: optional uint32 rtoRhoUs;
  // libsoftmetaroce_slow_receiver: settings that suit a slow receiver.
  // libsoftmetaroce then ignores how stale an acknowledgement is, and uses its
  // slow-receiver values for initialMdevRttUs and maxRtoUs while they are
  // unset.
  21: optional bool slowReceiver;

  // Retransmission.

  // libsoftmetaroce_rto_retransmission_count: the most of a flow's oldest
  // unacknowledged packets that one RTO resends. 0 resends them all.
  22: optional uint32 rtoRetransmissionCount;
  // libsoftmetaroce_rtos_before_repath: the RTOs on a flow's socket after
  // which libsoftmetaroce changes the flow's entropy, so that the fabric can
  // route the flow over another path.
  23: optional uint32 rtosBeforeRepath;
  // libsoftmetaroce_sack_retransmission_mode: when a selective
  // acknowledgement makes libsoftmetaroce resend: "immediate", "never",
  // "count_based_pwnd" or "distance_based_pwnd".
  24: optional string sackRetransmissionMode;
  // libsoftmetaroce_sack_retransmission_fraction: the fraction of the flow
  // window that the two pwnd modes use as their threshold; at least 0.
  25: optional double sackRetransmissionFraction;

  // Receiver-not-ready (RNR) handling.

  // libsoftmetaroce_dont_send_brnr: whether a receiver discards a frame that
  // finds no receive posted, instead of answering it with a BRNR.
  26: optional bool dontSendBrnr;
  // libsoftmetaroce_min_rnr_backoff_us: the shortest wait, in microseconds,
  // of a sender that received a BRNR before it sends again.
  27: optional i32 minRnrBackoffUs;

  // libsoftmetaroce_qp_watchdog_interval_ms: the time, in milliseconds, in
  // which a queue pair must receive an acknowledgement before its watchdog
  // expires.
  28: optional uint32 qpWatchdogIntervalMs;
}

// Settings of the transport that runs libsoftmetaroce, the software MetaRoCE
// implementation, as a NIC's protocol engine.
@thrift.ReserveIds{ids = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]}
struct LsmrTransportConfig {
  11: LsmrAdaptorConfig adaptor;
  12: LsmrProtocolConfig protocol;
}
