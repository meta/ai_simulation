/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

include "packsim/transport/lsmr/if/lsmr_stats.thrift"
// @oss-disable
include "thrift/annotation/cpp.thrift"
include "thrift/annotation/thrift.thrift"

// @oss-disable
@thrift.AllowLegacyMissingUris // @oss-enable
package; // @oss-enable

namespace cpp2 packsim.thrift
namespace py3 packsim

// Unsigned integer types. Each keeps the signed wire type of its width and
// generates the unsigned C++ type of that width, so a field changed to one
// still reads data written before the change.
@cpp.Type{name = "::std::uint8_t"}
typedef byte uint8
@cpp.Type{name = "::std::uint16_t"}
typedef i16 uint16
@cpp.Type{name = "::std::uint32_t"}
typedef i32 uint32
@cpp.Type{name = "::std::uint64_t"}
typedef i64 uint64

// Totals of the ZTR-RTT queue pairs of one NIC (see
// roce_v2_config.ZtrRttCcConfig).
struct ZtrRttStats {
  // RTT probes handed to the NIC.
  1: uint64 probesSent = 0;
  // Their bytes, headers included, preamble not.
  2: uint64 probeBytes = 0;
  // Echoes sent in answer to probes from the other end.
  3: uint64 echoesSent = 0;
  // RTT samples that updated a rate: echoes of a probe that had not timed out.
  4: uint64 rttSamples = 0;
  // Probes given up on, before they left or before their echo arrived.
  5: uint64 probeTimeouts = 0;
  // How often each rule ran: a decrease toward the target delay, a decrease
  // above the max delay after the first one, a decrease at the end of a send
  // turn, an additive and a hyper additive increase, and the first decrease
  // above the max delay. They overlap: a send turn's decrease above the max
  // delay counts in txDecreases and in hyperDecreases or firstCongestions.
  6: uint64 decreases = 0;
  7: uint64 hyperDecreases = 0;
  8: uint64 txDecreases = 0;
  9: uint64 additiveIncreases = 0;
  10: uint64 hyperAdditiveIncreases = 0;
  11: uint64 firstCongestions = 0;
  // Queue pairs whose rate reached its floor, 2^-20 of BW_G.
  12: uint32 qpsReachedMinRate = 0;
  // The lowest rate any queue pair reached, as a fraction of BW_G.
  13: double minRate = 1.0;
  // Send turns that sent data, counted by the sockets rather than by the
  // congestion control, each a TX event of ZTR-RTT.
  14: uint64 sendTurns = 0;
}

// Adaptive retransmission counters of a NIC, over its queue pairs.
struct AdpRetxStats {
  // Retransmit timer expiries that resent packets.
  1: uint64 timeouts = 0;
  // Queue pairs that went without progress for their total budget and failed.
  2: uint64 qpsFailed = 0;
  // Packets dropped where an RNR NACK would have been sent.
  3: uint64 rnrDrops = 0;
  // The most packets one queue pair held unacknowledged at once.
  4: uint64 maxUnackedPkts = 0;
}

struct RoceV2TransportStats {
  // Total number of retransmitted packets.
  1: uint64 retxPkts = 0;
  // Total number of retransmitted payload bytes.
  2: uint64 retxBytes = 0;
  // Retransmitted packets triggered by the retransmit timeout.
  3: uint64 retxByTimer = 0;
  // Retransmitted packets triggered by a NACK.
  4: uint64 retxByNack = 0;
  // Set only for a NIC that runs ZTR-RTT, so that the results of every other
  // configuration stay as they were.
  5: optional ZtrRttStats ztrRtt;
  // ACKs and coalesced ACKs dropped because they name another queue pair's
  // connection, typically an earlier queue pair with the same number. Set only
  // when not 0, so other runs' results are unchanged.
  6: optional uint64 staleAckPkts;
  // Set only for a NIC that runs adaptive retransmission, likewise.
  7: optional AdpRetxStats adpRetx;
}

// Ids 1 and 2 held fields that were removed.
// Ids reserved below are never reused for a different type. // @oss-enable
// @oss-disable
@thrift.ReserveIds{ids = [1, 2, 3, 4]} // @oss-enable
union TransportStats {
  // @oss-disable
  // @oss-disable
  5: RoceV2TransportStats roceV2;
  6: lsmr_stats.LsmrTransportStats lsmr;
}

@thrift.ReserveIds{ids = [14]}
struct IntfPktStats {
  1: i32 sentDataPkts = 0;
  2: i64 sentDataBytes = 0;
  9: i32 recvdDataPkts = 0;
  10: i64 recvdDataBytes = 0;

  3: i32 sentAckPkts = 0;
  11: i32 recvdAckPkts = 0;

  13: i32 sentNackPkts = 0;
  15: i32 recvdNackPkts = 0;

  4: i32 sentCnpPkts = 0;
  12: i32 recvdCnpPkts = 0;

  // Packets that left this NIC already carrying the ECN-CE (congestion
  // experienced) mark, set by the NIC's own egress queue; marks a switch sets
  // further along are not visible to the sender. Per CoS, every such packet
  // counts under the CoS of its type (data, ACK/NACK or CNP). Per destination,
  // it counts only while its socket is still registered: a packet that leaves
  // after an iterative workload has retired its socket counts per CoS only.
  // Counted by the RoCEv2 transport; other transports may leave it 0.
  16: i32 sentEcnPkts = 0;
  // Every arriving packet carrying the ECN-CE mark, whether the receiver then
  // accepts it or not (a duplicate or out-of-order drop still counts), so it
  // can exceed recvdDataPkts. Per CoS, a packet counts under the receiver's
  // own CoS for its type (data, ACK/NACK or CNP). Counted by the RoCEv2
  // transport; other transports may leave it 0.
  17: i32 recvdEcnPkts = 0;

  5: i32 droppedAckPkts = 0;
  6: i32 droppedDataPkts = 0;
  7: i64 droppedDataBytes = 0;
  8: i32 droppedCnpPkts = 0;
}

// Entry pairing a destination FlexDeviceId with its per-interface packet stats.
struct IntfPktStatsEntry {
  1: list<uint32> destId;
  2: IntfPktStats intfPktStats;
}
