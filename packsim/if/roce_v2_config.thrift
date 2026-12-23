/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

// @oss-disable
include "thrift/annotation/thrift.thrift" // @oss-enable
@thrift.AllowLegacyMissingUris // @oss-enable
package; // @oss-enable

namespace cpp2 packsim.thrift
namespace py3 packsim

include "thrift/annotation/cpp.thrift"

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

const list<uint64> kGoBackNRnrFieldToTimeUs = [
  655360,
  10,
  20,
  30,
  40,
  60,
  80,
  120,
  160,
  240,
  320,
  480,
  640,
  960,
  1280,
  1920,
  2560,
  3840,
  5120,
  7680,
  10240,
  15360,
  20480,
  30720,
  40960,
  61440,
  81920,
  122880,
  163840,
  245760,
  327680,
  491520,
];

struct GoBackNLrConfig {
  // index into the above kGoBackNRnrFieldToTimeUs list
  1: uint8 rnrTimeIdx = 1;
  // How Go-Back-N repairs a PSN gap.
  // false: with NicConfig.outofOrderPktSupport off, the receiver NACKs a gap at
  // once and the sender resends every packet from the missing PSN on. With
  // outofOrderPktSupport on, the receiver accepts every PSN and never NACKs a
  // gap, and the sender treats each ACK as covering every lower PSN: a dropped
  // packet is not retransmitted once the last packet of its message, or of a
  // later one, is acknowledged, so the receiver never completes its message.
  // true: the receiver waits 100 us before NACKing a gap, so brief reordering
  // can resolve first, and the sender resends one packet per NACK. Packets past
  // the gap are kept with outofOrderPktSupport on; with it off they are
  // discarded and repaired one NACK at a time.
  // With outofOrderPktSupport off, or with this true, a retransmit timer also
  // resends the newest unacknowledged packet that asks for an ACK (a message's
  // last packet or, with RoceV2TransportConfig.creditFlowControl, the first
  // packet of a piece) when ACKs stop arriving, which recovers a lost packet of
  // either kind or its ACK.
  // Set this to true when outofOrderPktSupport is on and the fabric can drop
  // packets: a switch buffer that cannot admit one (on a lossy priority group,
  // or on a lossless one whose headroom is used up), a switch or NIC egress
  // queue whose WRED or WRED_ECN profile drops one (RoCEv2 sends packets that
  // are not ECN-capable, and WRED_ECN drops rather than marks those unless an
  // earlier ECN or VOQ_ECN queue has marked them), a switch with no route for
  // one, or a link that is down or has a negative log10Ber without LLR. While
  // SwitchConfig.enableFatalOnDrop is true, its default, a switch buffer drop
  // throws and ends the run instead.
  2: bool selectiveGapRepair = false;
}

// How an adaptive-retransmission timeout range lowers the timeout once an
// acknowledgement makes forward progress. The values follow the NIC's own
// encoding of the field, so a profile read off a NIC copies over unchanged.
enum AdpRetxDecMode {
  // The timeout drops to a quarter: its exponent falls by 2.
  TO_DIV_4 = 0,
  // The timeout halves: its exponent falls by 1.
  TO_DIV_2 = 1,
  // The timeout drops to the range's lowest.
  TO_LOW_BOUND = 2,
}

// One range of adaptive-retransmission timeouts, AdpRetxLrConfig.timeBaseUs << g
// for each exponent g from lowBoundExp to lowBoundExp + sizeExp, both included:
// lowBoundExp 8 and sizeExp 2 with a 4 us base span 1.024, 2.048 and 4.096 ms.
struct AdpRetxTimeoutRange {
  // The range's lowest exponent: its shortest timeout is
  // AdpRetxLrConfig.timeBaseUs << lowBoundExp. Above the previous range's top.
  1: uint8 lowBoundExp = 0;
  // The range spans exponents lowBoundExp to lowBoundExp + sizeExp, which is
  // at most 255; 0 makes a range of one exponent.
  2: uint8 sizeExp = 0;
  // Consecutive timeouts at each exponent before the next exponent; at least
  // 1.
  3: uint16 retryNum = 1;
  // How forward progress lowers a timeout in this range.
  4: AdpRetxDecMode decMode = AdpRetxDecMode.TO_DIV_4;
  // The range to continue in once forward progress has brought the timeout
  // down to this range's lowest; at most this range's own index.
  5: uint8 prevRangeIndex = 0;
}

// Adaptive retransmission. A queue pair resends every unacknowledged packet,
// from the oldest, once no acknowledgement has made progress for its current
// timeout. The first timeout's exponent is random and is used once; after
// that each exponent is used retryNum times before the timeout doubles, moves
// on to the next range past a range's top, and steps down once
// acknowledgements make progress again. A queue pair with no progress for the
// total budget fails. The receiver acknowledges cumulatively and never sends a
// NACK. With NicConfig.outofOrderPktSupport off, the receiver drops every
// packet past a gap, so on a fabric that reorders a queue pair's packets each
// reordering costs a timeout. That combination is not supported: keep
// outofOrderPktSupport on wherever the fabric reorders a queue pair's packets.
// There is no default profile: timeoutRanges must be set. The queue pair
// timeout and retry count default to NCCL's defaults.
struct AdpRetxLrConfig {
  // Base of every timeout, in microseconds: a power of 2, at least 4.
  1: uint32 timeBaseUs = 4;
  // The first timeout's exponent is drawn uniformly from initLowBoundExp to
  // initLowBoundExp + initRangeSize - 1, so that queue pairs do not time out in
  // step.
  2: uint8 initLowBoundExp = 0;
  // How many exponents the first one is drawn from: at least 1, and
  // initLowBoundExp + initRangeSize - 1 is at most 255.
  3: uint8 initRangeSize = 1;
  // The range a first timeout continues in when the first exponent lies in no
  // range; below the number of ranges.
  4: uint8 startRangeIndex = 0;
  // One to four ranges, each starting above the previous one's top; empty,
  // the default, is rejected.
  5: list<AdpRetxTimeoutRange> timeoutRanges = [];
  // The queue pair's ACK timeout exponent: no timeout exceeds
  // 4.096 us << qpAckTimeoutExp; 20 is about 4.3 s. In [1, 31].
  6: uint8 qpAckTimeoutExp = 20;
  // The queue pair's retry count, 1 to 7 (a 3-bit field).
  7: uint8 qpRetryCnt = 7;
  // How long a queue pair may go without progress before it fails. true:
  // 4.096 us << qpAckTimeoutExp, times qpRetryCnt. false:
  // timeBaseUs << retxTotalTimeoutExp.
  8: bool qpTotalTimeout = true;
  // With qpTotalTimeout false, the exponent of that budget. 0, the default,
  // gives a budget of one timeBaseUs, so the queue pair fails at its first
  // timeout.
  9: uint8 retxTotalTimeoutExp = 0;
}

struct DcqcnCcConfig {}

// ZTR-RTT (zero-touch RoCE, round-trip-time based) congestion control. Each
// queue pair probes the round trip of its path and paces its sends at a rate
// r, a fraction of the bandwidth BW_G. Each RTT sample sets r to the window
// r * D * BW_G, D being the delay of the last update, over the new RTT: scaled
// down by maxDecFxp16 first when the sample is above the target delay, added to
// otherwise (transport/ztr-rtt-rate.h has the exact rules). So a sample that
// took longer than the last can lower r either way.
// Fields 1 to 11 default to the algorithm's public defaults, in their integer
// encodings: fxp16 and fxp20 are fractions in 16 and 20 bits (65536 in fxp16
// is 1.0), AI and HAI are bytes per 100 Gbps of BW_G. probeTimeoutNs and the
// two rate-limiter fields are the simulator's own choices. Every field is
// checked against its range when the simulation is built.
struct ZtrRttCcConfig {
  // How far the target delay rises above congestionDelayThresholdNs as r
  // falls: target = threshold * (1 + alpha * (1 / sqrt(r) - 1)). fxp16 in
  // [0, 65536]; 6553 is 0.1.
  1: uint32 alphaFxp16 = 6553;
  // The smallest factor an update multiplies r by while the delay is at most
  // maxDelayNs. fxp16 in [1, 65536]; 63570 is 0.97.
  2: uint32 maxDecFxp16 = 63570;
  // The largest factor an update multiplies r by, except a queue pair's first
  // delay above maxDelayNs when an RTT sample finds it, which sets r to
  // rateOnFirstCongestionFxp20 (a send turn only lowers r to it). fxp16 in
  // [65536, 2^20]; 69468 is 1.06.
  3: uint32 maxIncFxp16 = 69468;
  // Additive increase of the window per RTT sample, in bytes per 100 Gbps of
  // BW_G, in [1, 5000]: 9 adds 72 bytes at 800 Gbps.
  4: uint32 aiBytesPer100Gbps = 9;
  // Hyper additive increase, which replaces it once haiPeriodNs has passed
  // without a decrease, in bytes per 100 Gbps of BW_G, in [1, 5000].
  5: uint32 haiBytesPer100Gbps = 300;
  // At least 1.
  6: uint32 haiPeriodNs = 7000000;
  // The target delay at r = 1, and the delay at or below which an RTT sample
  // only adds to the window. At least 1.
  7: uint32 congestionDelayThresholdNs = 15000;
  // The delay above which a sample reacts more aggressively: the first time on
  // a queue pair it sets r to rateOnFirstCongestionFxp20, after that to
  // maxDecFxp16 times the window over the delay, with no maxDecFxp16 floor
  // unless hyperDecFloorEnabled. In [1, 2^20].
  8: uint32 maxDelayNs = 250000;
  // The rate a queue pair's first delay above maxDelayNs sets: an RTT sample
  // sets r to it, a send turn lowers r to it. fxp20 in [1, 2^20]; 65536 is
  // 0.0625.
  9: uint32 rateOnFirstCongestionFxp20 = 65536;
  // Whether the end of a send turn may decrease r while a probe has waited
  // longer than the target delay for its echo, once per probe.
  10: bool txDecEnabled = true;
  // BW_G, in Gbps: 0 takes NicConfig.speed; otherwise in [100, 800] and at most
  // NicConfig.speed.
  11: uint32 bandwidthGbps = 0;
  // How long a probe may wait to leave after the queue pair asks for it, and
  // then for its echo, before the queue pair gives up on it and asks for
  // another. At least 1.
  12: uint32 probeTimeoutNs = 1000000;
  // The size of the token bucket that paces sends at r * BW_G. It must hold at
  // least a 64 KiB send turn of 16 packets with their headers, 67168 bytes with
  // 102-byte headers: a socket sends, and is woken, only once the bucket holds a
  // full turn. RTT probes and their echoes take no tokens.
  13: uint32 rateLimiterBucketSizeBytes = 67168;
  // How often the bucket gains the tokens r * BW_G earns, in ns. A full turn
  // fills the default bucket, so the refresh that fills it loses what overflows:
  // at 100 ns and 800 Gbps, 2832 of the 10000 bytes the seventh refresh adds,
  // which paces at 96% of BW_G. At 1 ns the loss is under 0.2%.
  14: uint32 rateLimiterRefreshPeriodNs = 1;
  // Whether a decrease above maxDelayNs after the first one keeps the floor
  // maxDecFxp16 sets, as the updates at or below maxDelayNs do; the first one
  // still sets r to rateOnFirstCongestionFxp20, or on a send turn only lowers
  // it to that. Off, r falls to the window over the delay in one update, which
  // can be far below maxDecFxp16 * r: a delay 30 times the last one divides r
  // by about 30, and r then climbs back by at most maxIncFxp16 per RTT sample.
  // On, each such decrease lowers r by at most maxDecFxp16. The public
  // description says only that the algorithm reacts more aggressively above
  // MAX_DELAY, so both readings are kept.
  15: bool hyperDecFloorEnabled = false;
}

struct DummyRoceV2StrategyConfig {}

// Select `dummy` to disable congestion control; an unset union is invalid.
// The `dcqcn` arm selects DCQCN; its parameters come from NicConfig.dcqcnCfg.
// The `ztrRtt` arm selects ZTR-RTT, with its parameters in the arm.
union RoceV2CongestionControlConfig {
  1: DummyRoceV2StrategyConfig dummy;
  2: DcqcnCcConfig dcqcn;
  3: ZtrRttCcConfig ztrRtt;
}

// Select `dummy` to disable loss recovery; an unset union is invalid.
union RoceV2LossRecoveryConfig {
  1: DummyRoceV2StrategyConfig dummy;
  2: GoBackNLrConfig goBackN;
  3: AdpRetxLrConfig adpRetx;
}

// The order in which the transport hands out send turns to its queue pairs. It
// visits the queue pairs that have something to send in a round robin, one send
// turn per visit (see RoceV2TransportConfig.maxInFlightSendTurns), in the order
// of a key each queue pair takes from its creation index on the NIC: 0 for the
// first queue pair created, 1 for the next.
enum RoceV2SendOrder {
  // The key is the creation index: queue pairs are visited in the order they
  // were created, so queue pairs created one after another, such as several to
  // one peer, take consecutive turns.
  CREATION_ORDER = 0,
  // The key is the creation index times 2654435761, modulo 2^32 (Knuth's
  // multiplicative hash). The multiplier is odd, so no two queue pairs share a
  // key: the round robin visits the same queue pairs, one turn each per round,
  // in another fixed order, in which queue pairs created one after another lie
  // far apart. With eight queue pairs, indexes 0 to 7, the round robin visits
  // them as 0, 5, 2, 7, 4, 1, 6, 3. SCATTERED only reorders queue pairs that
  // wait while all send turns are in flight; it does not change who goes first
  // at the start of an all-to-all.
  SCATTERED = 1,
}

// How many bytes a queue pair may send in one send turn (see
// RoceV2TransportConfig.maxInFlightSendTurns).
enum RoceV2SendQuota {
  // Up to 64 KiB. A turn that empties the queue sooner loses the rest, so while
  // every send turn is in flight a queue pair whose messages are not multiples
  // of 64 KiB sends less per turn than one whose messages are: with
  // 150,000-byte messages it averages 50,000 bytes a turn.
  PER_TURN = 0,
  // Deficit round robin. What a turn leaves of its quota carries into the
  // queue pair's next turn, also across a wait with nothing to send, which may
  // then send 64 KiB plus the carry in whole 4 KiB packets. The carry is kept,
  // up to 69,631 B (64 KiB plus less than one packet, so that a message tail
  // short of a packet is not lost turn after turn), when the turn emptied the
  // queue or sent its whole quota, and dropped when tokens, credit flow
  // control or maxUnackedPktsPerQp ended the turn sooner. A turn never sends
  // more than the congestion control's token bucket pays for, and the default
  // buckets of DCQCN and ZTR-RTT pay for one 64 KiB turn at most, so with them
  // the results are those of PER_TURN.
  DEFICIT_ROUND_ROBIN = 1,
}

// Selects congestion control and loss recovery independently; for example,
// `dcqcn` can be combined with `goBackN`.
struct RoceV2TransportConfig {
  1: RoceV2CongestionControlConfig congestionControl;
  2: RoceV2LossRecoveryConfig lossRecovery;
  // Credit-based flow control of the messages that take a posted receive: SENDs
  // and WRITEs with immediate, both called SENDs below. Every ACK reports how
  // many receives the acknowledging side has posted on the queue pair beyond
  // any the acknowledged packet's message takes: the credit is that count when
  // it acknowledged, so SENDs already in flight are counted again. The first
  // packet of every piece of up to 64 KiB that the transport sends of a message
  // in one go (4 pieces for a 256 KiB SEND) asks for an ACK, as the last packet
  // of every message does. A sender spends one credit on each SEND. A SEND it
  // holds no credit for goes as its first packet alone, and the rest of it and
  // any later SEND wait for the next ACK; plain WRITEs need no credit. An ACK
  // for a message may complete it once its last piece has been handed to the
  // NIC, which can be before its last packet has left. Off by default, since
  // whether real networks and hardware behave this way is not yet clear and may
  // need validating.
  3: bool creditFlowControl = false;
  // The order of the round robin that hands out this transport's send turns;
  // see RoceV2SendOrder. It decides only which waiting queue pair gets the next
  // turn to free up: while fewer turns are in flight than the limit
  // (maxInFlightSendTurns), a queue pair that becomes ready to send gets a turn
  // at once, whatever its key.
  4: RoceV2SendOrder sendOrder = RoceV2SendOrder.CREATION_ORDER;
  // The most send turns this transport keeps in flight at once, over all its
  // queue pairs. A send turn is one visit of the round robin to a queue pair:
  // it hands the NIC up to 64 KiB of the queue pair's messages, or of its
  // retransmissions, and stays in flight until the last packet of the turn has
  // left the NIC or been dropped there. So a turn whose last packet waits
  // behind a PFC pause holds its place until that packet leaves.
  // 0 keeps the transport's default: 8, or 256 with DCQCN or ZTR-RTT. A
  // positive value replaces the default under every congestion control; for
  // example, 256 gives a transport without congestion control the limit
  // DCQCN and ZTR-RTT have. A negative value fails the build of the simulation.
  5: i32 maxInFlightSendTurns = 0;
  // Most data packets a queue pair keeps unacknowledged. Once this many have
  // left since the last PSN an ACK covers, the queue pair sends no new data
  // until a coalesced ACK (NicConfig.ackCoalescingFactor) or the ACK of its
  // last message sent whole arrives, or, under adaptive retransmission, any
  // ACK that covers new PSNs. 0, the default, sets no limit. A limit
  // needs NicConfig.ackCoalescingFactor set and no larger, e.g. 64 with 4, so
  // that every window holds a packet that asks for an ACK. With
  // NicConfig.outofOrderPktSupport, an ACK can arrive before earlier packets
  // do, and the ACK that leaves no sent message unacknowledged frees those
  // packets too, so reordering can exceed the limit.
  6: i32 maxUnackedPktsPerQp = 0;
  // How many bytes a queue pair may send in one send turn; see RoceV2SendQuota.
  7: RoceV2SendQuota sendQuota = RoceV2SendQuota.PER_TURN;
}
