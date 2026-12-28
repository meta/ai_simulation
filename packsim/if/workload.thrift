/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

// @oss-disable
// @oss-disable
// @oss-disable
// @oss-disable
include "packsim/if/qp_pair_config.thrift"
include "thrift/annotation/cpp.thrift"
include "thrift/annotation/thrift.thrift"

cpp_include "folly/container/F14Map.h"

// @oss-disable
@thrift.AllowLegacyMissingUris // @oss-enable
package; // @oss-enable

namespace cpp2 packsim.workload.thrift
namespace py3 packsim.workload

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

// Workload mode for AllToAll operations
enum WorkloadMode {
  UNKNOWN = 0,
  SENDRCV = 1, // Default two-sided SEND/RECV
  // WRITE (requester pushes data). The RoCEv2 transport throws when a NIC with
  // outofOrderPktSupport on receives a WRITE packet; see
  // NicConfig.outofOrderPktSupport.
  PUSH = 2,
  // READ (requester pulls data). The RoCEv2 transport does not model RDMA READ
  // and throws at the first READ a PULL workload posts. A PULL workload with
  // channelSettings, or inside a batch that sets them, is rejected when its
  // ranks are built.
  PULL = 3,
}

// @oss-disable
@thrift.ReserveIds{ids = [7, 9]} // @oss-enable
struct AllToAll {
  1: uint64 sizeBytes;
  2: uint32 numChunks = 1;
  3: uint32 maxChunksInFlight = 1;
  // Vectorized AllToAll: entry [i][j] is the bytes rank i sends rank j. Empty
  // means a uniform AllToAll of sizeBytes; otherwise a numRanks x numRanks
  // matrix whose diagonal is 0 (a rank sends nothing to itself). It runs in
  // every workloadMode; in PUSH and PULL, with neither msgDelaysNs nor usePxn.
  4: list<list<uint32>> vectorizedSizesBytes;
  // msgDelaysNs, is optional, and if provided, must be an array of equal
  // size and shape as the vectorizedSizesBytes array (i.e., this feature
  // only works for A2AV workloads for the moment). The msg delays introduce
  // waiting times (given in nanonseconds) that the sender will wait before
  // sending the corresponding messages defined in vectorizedSizesBytes.
  // The delay is happening early, at the WQE posting time.
  //
  // If numChunks > 1, then only the first chunk is delayed and the others
  // follow.
  //
  // If msgDelaysNs is not provided, no message delays are assumed (i.e.,
  // the msg delays are all set to zero).
  5: list<list<uint64>> msgDelaysNs;

  // Whether to use PXN for rail-based topologies.
  // https://developer.nvidia.com/blog/doubling-all2all-performance-with-nvidia-collective-communication-library-2-12/
  6: bool usePxn = false;
  // Number of GPUs per NV domain (GPUs joined by NVLink). Must be > 0, and
  // changes traffic only when usePxn is true. Ranks r and s are then on the
  // same rail when r % numGpusPerNvDomain == s % numGpusPerNvDomain, a rank
  // exchanges messages only with the other ranks on its rail, and each
  // message carries numGpusPerNvDomain times the data it would without PXN.
  // E.g. with usePxn, 16 ranks and numGpusPerNvDomain = 8, rank 0 exchanges
  // messages only with rank 8. With or without PXN, a rank also exchanges
  // nothing with the peers that Workload.rankToNvDomain puts in its NV domain.
  8: uint32 numGpusPerNvDomain = 1;
  // @oss-disable
  // @oss-disable

  // Workload mode: SENDRCV (default), PUSH (WRITE; see WorkloadMode.PUSH),
  // PULL (READ; see WorkloadMode.PULL). When set to PUSH or PULL, routes to
  // AllToAllPushPullRank.
  10: WorkloadMode workloadMode = WorkloadMode.SENDRCV;
}

enum AllReduceAlgorithm {
  UNKNOWN = 0,
  RING = 1,
  DOUBLE_BINARY_TREE = 2,
  // Optimize number of RDMA messages posted
  RECURSIVE_MSG_OPT = 3,
  // Optimize for sending less data farther away at the cost of more messages posted
  RECURSIVE_DIST_OPT = 4,
}

// NIC selection for ring collective chunks.
enum RingNicSelectionMode {
  // Send every chunk through the first compatible NIC pair.
  SINGLE_NIC = 0,
  // Distribute chunks round-robin across one compatible path per NIC, using
  // every NIC that can be paired with a distinct NIC of the peer; in an
  // AllReduce or AllGather, a rank pair with a Workload.nicWeightsPct entry
  // weights the round robin by it (a ReduceScatter does not read it).
  ALL_AVAILABLE_NICS = 1,
}

// Values for `ShardingOptions.shardingAlgorithm`, which the simulator does not
// read.
enum ShardingAlgorithm {
  UNKNOWN = 0,
  SEQUENTIAL = 1,
  ROUND_ROBIN = 2,
}

// Not read by the simulator: a collective is split across rails by its own
// `numRails` field.
// @oss-disable
// @oss-disable
struct ShardingOptions {
  // Number of sub-workloads.
  1: uint64 numRails = 8;

  // Sharding algorithm for data or model
  2: ShardingAlgorithm shardingAlgorithm = ShardingAlgorithm.UNKNOWN;
}

// When a RING collective's NV-domain exit rank may send its chunks: the NVLink
// segment and NCCL's per-step work, which the network does not see, as a
// release schedule (RingRank). An exit rank is one whose left neighbor shares
// its NV domain (Workload.rankToNvDomain) and whose right neighbor does not;
// without rankToNvDomain there is none, and the schedule has no effect. The
// default releases every chunk at the start.
struct RingExitPacing {
  // Delay from the rank's start to its first chunk release, in ns.
  1: uint64 startDelayNs = 0;
  // Interval between consecutive chunk releases, in ns: chunk k is released
  // startDelayNs + round(k * chunkIntervalNs) after the rank starts, e.g. at
  // 100, 103, 105 and 108 ns for 100 and 2.5. 0 releases every chunk at once,
  // at startDelayNs. It must be finite and cannot be negative.
  2: double chunkIntervalNs = 0.0;
}

struct AllReduce {
  1: uint64 sizeBytes;
  2: AllReduceAlgorithm algorithm;
  3: uint32 numChunks = 1;
  4: uint32 maxChunksInFlight = 1;
  // Rails the collective is split across. Each rail runs as its own workload,
  // `<name>-rail<r>`, moving 1/numRails of `sizeBytes` among ranks r,
  // r + numRails, r + 2 * numRails, ... Must be at least 1, divide both
  // `sizeBytes` and `Workload.numEndpoints`, and leave each rail at least 2
  // ranks, so the default of 8 needs at least 16 endpoints. With the `RING`
  // algorithm a rail may keep 1 rank when that rank has an entry in
  // `Workload.rankToNvDomain`: it then sends nothing and completes at once. A
  // rail keeps the qpTemplates, nicQpnPairMap, qpnPairMap and nicWeightsPct
  // entries between its own ranks, renumbered, and the qpnPortConfigs of their
  // local QPNs; a nicWeightsPct entry between ranks of two rails is rejected.
  // @oss-disable
  5: uint32 numRails = 8;
  // Not read by the simulator, which splits the collective by `numRails`.
  // @oss-disable
  6: ShardingOptions shardingOptions;
  // Select how a ring algorithm distributes chunks across compatible NICs.
  7: RingNicSelectionMode nicSelectionMode = RingNicSelectionMode.SINGLE_NIC;
  // Release schedule of an NV-domain exit rank's chunks; see RingExitPacing.
  8: RingExitPacing exitPacing;
}

struct ReduceScatter {
  1: uint64 sizeBytes;
  2: AllReduceAlgorithm algorithm;
  3: uint32 numChunks = 32;
  4: uint32 maxChunksInFlight = 1;
  // Rails the collective is split across; see `AllReduce.numRails`.
  5: uint32 numRails = 8;
  // Not read by the simulator, which splits the collective by `numRails`.
  // @oss-disable
  6: ShardingOptions shardingOptions;
  // Select how ring chunks are distributed across compatible NICs.
  7: RingNicSelectionMode nicSelectionMode = RingNicSelectionMode.SINGLE_NIC;
  // Release schedule of an NV-domain exit rank's chunks; see RingExitPacing.
  8: RingExitPacing exitPacing;
}

struct AllGather {
  1: uint64 sizeBytes;
  2: AllReduceAlgorithm algorithm;
  3: uint32 numChunks = 32;
  4: uint32 maxChunksInFlight = 1;
  // Rails the collective is split across; see `AllReduce.numRails`.
  5: uint32 numRails = 8;
  // Not read by the simulator, which splits the collective by `numRails`.
  // @oss-disable
  6: ShardingOptions shardingOptions;
  // Select how ring chunks are distributed across compatible NICs.
  7: RingNicSelectionMode nicSelectionMode = RingNicSelectionMode.SINGLE_NIC;
  // Release schedule of an NV-domain exit rank's chunks; see RingExitPacing.
  8: RingExitPacing exitPacing;
}

// @oss-disable
// @oss-disable
// @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
// @oss-disable

@thrift.ReserveIds{ids = [4, 6]} // @oss-enable
struct Incast {
  1: uint64 sizeBytes;
  // Ranks 1..numSources each send sizeBytes to rank 0; ranks above numSources
  // take no part. 0 (the default) means every rank other than rank 0.
  // Otherwise numSources must be below numEndpoints, and an incast needs at
  // least 2 endpoints.
  2: uint32 numSources = 0;
  3: uint32 numChunks = 1;
  // @oss-disable
  // Workload mode: SENDRCV (default two-sided), PUSH (one-sided WRITE; see
  // WorkloadMode.PUSH). When set to PUSH, senders use RDMA WRITEs and no
  // receives are posted.
  5: WorkloadMode workloadMode = WorkloadMode.SENDRCV;
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
}

// @oss-disable
// @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
// @oss-disable

@thrift.ReserveIds{ids = [4]} // @oss-enable
struct Permutation {
  1: uint64 sizeBytes;
  // Data flows from rank i to rank dstRanks[i]. Must be a permutation of
  // 0..numEndpoints-1 in which no rank maps to itself; left empty, a random
  // single cycle is generated.
  2: list<uint32> dstRanks;
  3: uint32 numChunks = 1;
  // @oss-disable
  // @oss-disable
  // Workload mode: SENDRCV (default), PUSH (WRITE; see WorkloadMode.PUSH),
  // PULL (READ; see WorkloadMode.PULL). When set to PUSH or PULL, routes to
  // PermutationPushPullRank.
  5: WorkloadMode workloadMode = WorkloadMode.SENDRCV;
}

struct Batch {
  1: list<Workload> children;
}

// @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
// @oss-disable

// @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable

  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable

  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable

  // @oss-disable
  // @oss-disable

  // @oss-disable
// @oss-disable

struct Compute {
  1: uint64 computeTimeNs;
  2: optional uint64 computeTimeJitterNs;

  // Present so every workload arm carries a `sizeBytes` field. A compute
  // workload moves no data, so 0 is the only meaningful value.
  3: uint64 sizeBytes = 0;
}

enum DataflowOpKind {
  // The kind is not set. PackSim rejects an operation of this kind.
  UNKNOWN = 0,
  // Does nothing and completes as soon as it is issued: it joins dependencies.
  JOIN = 1,
  // Posts a receive of sizeBytes from peer on channel. Completes when the
  // message has arrived.
  RECV = 2,
  // Sends sizeBytes to peer on channel. Completes when the peer's NIC
  // acknowledges the message.
  SEND = 3,
  // Waits durationNs without using the network, e.g. for a reduction or a
  // local copy.
  COMPUTE = 4,
}

// Which earlier operations of its queue a DataflowOp waits for, besides its
// deps.
enum DataflowQueueWait {
  NONE = 0,
  // Every earlier operation of the queue has completed.
  ALL = 1,
  // Every earlier RECV of the queue has completed.
  RECVS = 2,
}

// How a DataflowOp names its peer.
enum DataflowPeerMode {
  // peer is the peer's rank.
  ABSOLUTE = 0,
  // peer is an offset below numEndpoints: the peer is
  // (rank + peer) mod numEndpoints.
  RELATIVE = 1,
  // peer is an offset below DataflowProgram.groupSize, inside the rank's group
  // of groupSize consecutive ranks: the peer is
  // base + (rank - base + peer) mod groupSize, where base is the rank rounded
  // down to a multiple of groupSize.
  GROUP_RELATIVE = 2,
}

// One operation of a DataflowProgram.
struct DataflowOp {
  1: DataflowOpKind kind;
  // The queue that issues the operation, e.g. 0, below the number of
  // operations in the program. A queue issues its operations in program order:
  // an operation that cannot be issued yet holds back every later operation of
  // its queue. Queues run concurrently. Queues that can issue at the same moment
  // issue in ascending order at the start; after an operation completes, its
  // own queue goes first, then the queues of the operations that depended on
  // it, in program order.
  2: uint32 queue = 0;
  // Peer of a RECV or SEND, written as peerMode says. Not read for JOIN and
  // COMPUTE.
  3: uint32 peer = 0;
  4: DataflowPeerMode peerMode = DataflowPeerMode.ABSOLUTE;
  // Data queue pair of a RECV or SEND, below 2047: channel c is the c-th data
  // queue pair of the rank pair, e.g. 0 for the first. On one rank, every SEND
  // to one (peer, channel) belongs to one queue, and so does every RECV from
  // one.
  5: uint32 channel = 0;
  // Bytes a RECV receives or a SEND sends, at least 1.
  6: uint32 sizeBytes = 0;
  // Time a COMPUTE takes, in nanoseconds.
  7: uint64 durationNs = 0;
  // Indices into DataflowProgram.ops of the operations that must complete
  // before this one is issued. Each is below this operation's own index.
  8: list<uint32> deps;
  9: DataflowQueueWait queueWait = DataflowQueueWait.NONE;
  // When true, the later operations of the queue are issued only after this
  // one completes.
  10: bool fence = false;
  // Index into Dataflow.phases of the phase of the program that the operation
  // belongs to, e.g. 1 for "moe wave 1 dispatch"; unset for none. Only the
  // profiler trace reads it: it names the kernel of each COMPUTE and SEND of a
  // phase after the phase and shows each phase as a span.
  11: optional uint32 phase;
}

// The operations one rank runs. A staggered start
// (Workload.maxStaggeredStartTimeNs and explicitStaggeredStartTimeNs) delays
// every operation but RECV. The rank completes when every operation has
// completed, and not before its staggered start.
struct DataflowProgram {
  1: list<DataflowOp> ops;
  // Ranks in each group of GROUP_RELATIVE peers, e.g. 8 for racks of 8 ranks.
  // It must divide Workload.numEndpoints. 0 when no operation uses
  // GROUP_RELATIVE.
  2: uint32 groupSize = 0;
}

// A phase of the programs of a Dataflow workload, e.g. one wave of an MoE
// kernel. Only the profiler trace reads it.
struct DataflowPhase {
  // The phase's name, e.g. "moe wave 1 dispatch".
  1: string name;
  // The row of the trace that shows the phase's span on each rank, e.g.
  // "moe wave 1"; the phases that name the same row share it. Empty for the
  // workload's phases row.
  2: string row = "";
}

// Ranks that each run a program of operations with explicit dependencies, e.g.
// a collective whose sends wait only for the receives that they forward. A rank
// learns about another rank only through messages: the k-th SEND a rank sends
// to a (peer, channel) matches the k-th RECV the peer posts from it, moves as
// many bytes, and must arrive after that RECV is posted. A workload whose SENDs
// and RECVs on a channel differ in number or size is rejected. Each rank pair
// gets one data queue pair per channel, up to the highest channel either rank
// uses, plus the notify queue pair; qpTemplates may supply the queue pairs
// instead, if both ranks of a pair list each channel's queue pair at the same
// position. A Dataflow workload cannot set channelSettings or be a Batch child.
struct Dataflow {
  // The distinct programs. Ranks in symmetric positions share one through
  // RELATIVE and GROUP_RELATIVE peers.
  1: list<DataflowProgram> programs;
  // Index into programs of each rank's program, one entry per rank.
  2: list<uint32> rankPrograms;
  // The phases that DataflowOp.phase indexes, e.g. "attention" on the
  // workload's phases row, then "moe wave 1 dispatch" and "moe wave 1 experts"
  // on the row "moe wave 1".
  3: list<DataflowPhase> phases;
}

// Ids reserved below are never reused for a different type. // @oss-enable
@thrift.ReserveIds{ids = [7, 20, 21, 30, 41, 42]} // @oss-enable
union WorkloadSpecificConfig {
  1: AllToAll allToAll;
  2: AllReduce allReduce;
  3: Incast incast;
  4: Permutation permutation;
  5: ReduceScatter reduceScatter;
  6: AllGather allGather;
  // @oss-disable
  10: Batch batch;
  // @oss-disable
  // @oss-disable
  // @oss-disable
  40: Compute compute;
  50: Dataflow dataflow;
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
}

struct QPNPair {
  1: uint32 local;
  2: uint32 remote;
}

@thrift.ReserveIds{ids = [57, 58, 59, 60]} // @oss-enable
struct Workload {
  // globally unique workload identifier
  1: string name;
  3: uint32 numEndpoints = 8;
  // Not read by the simulator.
  4: bool sortRanks = true;
  20: uint64 startTimeNs = 0;
  21: uint64 maxStaggeredStartTimeNs = 0;
  // per-rank staggered time
  23: list<uint64> explicitStaggeredStartTimeNs;
  30: WorkloadSpecificConfig config;
  40: map<uint32, list<uint32>> rankToId;
  42: map<uint32, list<list<uint32>>> rankToIdList;
  // Explicit queue pair templates. AllReduce, AllGather and ReduceScatter
  // workloads are first split into rails (see AllReduce.numRails), and each
  // rail keeps the templates between its own ranks. Then, for a top-level
  // workload whose nicQpnPairMap is empty, these are expanded into
  // nicQpnPairMap and qpnPortConfigs and the list is cleared.
  // @oss-disable
  // @oss-disable
  // A batch child's templates are never expanded and have no effect. RoCEv2
  // does not restrict its port choice to a template's `ports`; see
  // QpnPortConfig.
  43: list<qp_pair_config.QueuePairTemplate> qpTemplates;

  // --- runtime data below ---

  // The metadata is an optional arbitrary key/value map that can be
  // used to provide hints that are associated with the workload, and
  // must not be used in a way that affect the simulation results. If
  // you find yourself trying to use the metadata to pass parameters
  // to the simulator, then you are using the metadata wrong. The metadata
  // can be useful at the stage where we process and visualize the results,
  // to provide additional context about a specific workload in an experiment.
  // Examples of information we may want carry with the metadata:
  // * Is the workload coming from real traces or it's a synthetic workload?
  // * An identifier of the experiment the workload is associated with
  // * The blob-store path where the data we used to build the workload live
  41: map<string, string> metadata;
  52: QPNPairMapMap qpnPairMap;
  // NIC-aware QPN mapping for multi-NIC configurations
  // {srcRank, dstRank} -> map{ {srcNicIdx, dstNicIdx} -> list<QPNPair>}
  55: NicQPNPairMapMap nicQpnPairMap;
  // Port configurations for each QPN, populated from qpTemplates
  // Maps localQPN -> QpnPortConfig (srcPorts and dstPorts)
  // RoCEv2's port choice does not depend on them; see QpnPortConfig.
  56: QpnPortConfigMap qpnPortConfigs;

  // channelSettings can be used to divide and send message over multiple QPs,
  // by default this struct is not set, to enable this feature this needs to be
  // set. A PULL workload cannot set it, nor can a batch with a PULL child:
  // building the ranks throws (see WorkloadMode.PULL). Channel QPs come from
  // qpnPairMap, numbered apart from qpTemplates, so a workload with
  // channelSettings cannot set qpTemplates, nor supply a nicQpnPairMap without
  // its qpnPairMap: building the simulation throws, and --validate reports it.
  // @oss-disable
  // @oss-disable
  53: optional ChannelSettings channelSettings;
  // How a rank pair's channels, or its ring edge, split their data over the
  // pair's NICs, in whole percent per NIC: one entry per ordered rank pair,
  // e.g. [{ranks: {srcRank: 0, dstRank: 1}, weightsPct: [40, 60]}] for 40% of
  // the data rank 0 sends rank 1 on NIC 0 and 60% on NIC 1. Channels read it,
  // and so does a RING AllReduce or AllGather with nicSelectionMode
  // ALL_AVAILABLE_NICS, for the ring edge from srcRank to dstRank, which must
  // be the next rank of srcRank's ring: a smooth weighted round robin gives
  // each NIC of srcRank its weight's share of the edge's chunks, exact over
  // every 100 of them, on the NIC pair that NIC is matched to (RingRank), and
  // the edge needs a NIC path on every NIC.
  // A channel's QP q uses NIC q % M at both ranks, M being the number of NIC
  // addresses each rank of the pair has in rankToIdList, and every M of a
  // channel's messages form a step of M * channelMessageSizeBytes, its last
  // step taking what is left. NIC k's part of a step of S bytes is
  // ceil(ceil(S * w[k] / 100) / 128) * 128 bytes, or what is left of the step
  // if that is less, and the last NIC takes the rest, as NCCL's net_ib splits
  // a request over the devices of a merged NIC; a part of 0 bytes is not sent.
  // Empty, every rank pair splits evenly, and a rank pair that is not listed
  // does too: 100 / M per NIC, the last NIC also taking what that leaves of
  // 100. Every full step then has messages of channelMessageSizeBytes when M
  // is 1, or when 100 is a multiple of M and channelMessageSizeBytes is a
  // multiple of 128. An entry's ranks must be ranks of the workload (in
  // rankToId) with queue pairs from srcRank to dstRank in qpnPairMap and M of
  // at least 2, a rank pair can have only one entry, and its weightsPct must
  // have M weights, each in [1, 100], summing to 100. No other workload can set
  // it, nor can a batch child: a child sends through the top-level workload's
  // channels or ring edges, by the top-level workload's weights. In a
  // rail-split collective (see AllReduce.numRails) both ranks of an entry must
  // be on one rail. Building the simulation throws otherwise.
  61: list<RankPairNicWeights> nicWeightsPct;
  // nicWeightsPct by rank pair, srcRank -> dstRank -> weightsPct, e.g.
  // {0: {1: [40, 60]}}, which channels and all-NIC RINGs read. It is derived:
  // building the simulation rebuilds it from nicWeightsPct, replacing whatever
  // a config gives, so only nicWeightsPct is input.
  62: NicWeightsPctMapMap nicWeightsPctMap;

  // Rank -> NV domain index, e.g. {0: 0, 1: 0, 2: 1, 3: 1} puts ranks 0 and 1
  // in domain 0 and ranks 2 and 3 in domain 1. AllToAll, and collectives
  // whose algorithm is RING, send nothing over the network between ranks of
  // one domain. This map is the only source of NV-domain membership: when it
  // is unset or empty, no two ranks share a domain, whatever
  // AllToAll.numGpusPerNvDomain is. When set, it must give every rank a
  // domain: an AllToAll or RING rank throws for a rank it leaves out.
  @cpp.Type{template = "folly::F14FastMap"}
  54: optional map<uint32, uint32> rankToNvDomain;
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable
  // @oss-disable

  // This is an internally assigned workload ID from PackSim. Please
  // do not set this as part of the input and do not rely on its value
  // when preparing the input config.
  2: uint32 workloadId = 0;
}

// One rank pair's share of each NIC in the data its channels or its ring edge
// send; see Workload.nicWeightsPct.
struct RankPairNicWeights {
  // The ordered rank pair, e.g. {srcRank: 0, dstRank: 1} for the data rank 0
  // sends rank 1.
  1: qp_pair_config.RankPair ranks;
  // Percent of that data on each NIC, by NIC index, e.g. [40, 60]: one weight
  // per NIC, each in [1, 100], summing to 100.
  2: list<i16> weightsPct;
}

struct ChannelSettings {
  1: uint32 numChannels = 1;
  // QPs of each channel. QP q uses NIC q % M at both ranks of the pair, M
  // being the number of NIC addresses each rank has in rankToIdList; both
  // ranks need the same M, and with M above 1 this must be a multiple of M.
  2: uint32 numQPsPerChannel = 1;
  // 1 MB
  3: uint32 channelMessageSizeBytes = 1048576;
}

struct WorkloadDag {
  // Dependencies between workloads in the DAG. Each workload can only
  // belong to one DAG globally. DAG must not contain any loops.
  //
  // A workload waits for a dependency only on the nodes the two share: its
  // rank on a node waits for the dependency's rank on that node, if there is
  // one, and then all its ranks start together. So a workload starts once
  // each dependency has finished on every node they share. It does not wait
  // for a dependency it shares no node with, and it must share a node with at
  // least one of the workloads it depends on.
  1: map<
    string /* workload name */,
    set<string/* preceding workload name */ >
  > workloadDependencies;
}

// The following were automatically generated and may benefit from renaming.
@cpp.Type{
  template = "folly::F14FastMap",
}
typedef map<uint32, list<QPNPair>> QPNPairMap

// Map of srcRank -> map of dstRank -> list of {srcQPN, dstQPN} pairs
@cpp.Type{
  template = "folly::F14FastMap",
}
typedef map<uint32, QPNPairMap> QPNPairMapMap

// Map of {srcNicIdx, dstNicIdx} -> list of QPNPairs
// Used for mapping NIC pair to a list of queue pairs
@thrift.AllowUnsafeNonSealedKeyType
typedef map<qp_pair_config.NicPair, list<QPNPair>> NicPairToQPNList

// Map of {srcRank, dstRank} -> {srcNicIdx, dstNicIdx} -> list of QPNPairs
// Maps a pair of communicating ranks to a map of NIC pairs to their queue pairs
@thrift.AllowUnsafeNonSealedKeyType
typedef map<qp_pair_config.RankPair, NicPairToQPNList> NicQPNPairMapMap

// Map of dstRank -> percentage of the channel or ring data sent to it on each
// NIC, by NIC index; see Workload.nicWeightsPctMap
typedef map<uint32, list<i16>> NicWeightsPctMap

// Map of srcRank -> NicWeightsPctMap; see Workload.nicWeightsPctMap
typedef map<uint32, NicWeightsPctMap> NicWeightsPctMapMap

// The NIC weights of a rank pair in Workload.nicWeightsPct sum to this many
// percent, as NCCL's net_ib weighs the devices of a merged NIC
// (ncclIbComputeLbWeights, transport/net_ib/common.h).
const i16 kTotalNicWeightPct = 100;

// Map of localQPN -> QpnPortConfig
// Stores port configurations for each QPN (srcPorts and dstPorts)
@cpp.Type{template = "folly::F14FastMap"}
typedef map<uint32, qp_pair_config.QpnPortConfig> QpnPortConfigMap
