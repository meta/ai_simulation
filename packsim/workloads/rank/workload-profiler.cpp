/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/workloads/rank/workload-profiler.h"

#include <algorithm>
#include <cctype>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <fmt/format.h>
#include <fmt/ranges.h>
#include <folly/hash/Hash.h>
#include <folly/json/dynamic.h>
#include <folly/logging/xlog.h>
#include <thrift/lib/cpp/util/EnumUtils.h>

#include "packsim/kernel/sim-context.h"
#include "packsim/transport/transport.h"

namespace packsim {

using packsim::workload::thrift::DataflowPhase;
using packsim::workload::thrift::Workload;
using packsim::workload::thrift::WorkloadSpecificConfig;

namespace {
// HTA (Holistic Trace Analysis) counts a kernel whose name starts with "nccl"
// as communication, and one that matches none of the names it counts as
// communication, memory or excluded, such as this one, as computation. The
// kernel of a COMPUTE of a phase appends the phase's name to this one, so a
// phase name that contains a pattern HTA matches anywhere in a name, such as
// "Memcpy", "Memset", "dma" or "Sync", makes HTA count that kernel otherwise.
constexpr const char* kComputeKernelName = "packsim_compute";
// The rows of a process sort by workload, then by kind (rowOrderOf), then by
// their order among the rows of their kind: the rows of queue pairs by the
// peer's trace rank and the channel (WorkloadProfiler::queuePairOrderOf), and
// the phases rows by slot. Then they sort by lane. Perfetto reads a sort index
// as a 32-bit signed integer, so the fields of a sort index take 31 bits: 8 of
// workload id, 3 of kind, 14 of order within the kind (11 of peer and 3 of
// channel for a queue pair) and 6 of lane. Workload ids from 2^8 - 1 sort
// together, and so do lanes from 2^6 - 1, peers from 2^11 - 2, channels from
// 2^3 - 1 and slots from 2^14 - 1; a peer on no numbered accelerator takes the
// peer field's last value.
constexpr int kWorkloadBits = 8;
constexpr int kKindBits = 3;
constexpr int kPeerBits = 11;
constexpr int kChannelBits = 3;
constexpr int kLaneBits = 6;
constexpr uint64_t kLastSortedWorkload = (uint64_t{1} << kWorkloadBits) - 1;
constexpr uint64_t kLastSortedPeer = (uint64_t{1} << kPeerBits) - 1;
constexpr uint64_t kLastSortedChannel = (uint64_t{1} << kChannelBits) - 1;
constexpr uint64_t kLastSortedOrder =
    (uint64_t{1} << (kPeerBits + kChannelBits)) - 1;
constexpr uint64_t kLastSortedLane = (uint64_t{1} << kLaneBits) - 1;
static_assert(
    kWorkloadBits + kKindBits + kPeerBits + kChannelBits + kLaneBits <=
    std::numeric_limits<int32_t>::digits);
// A lane group holds the workload id above bit 32, the slot of a queue pair's
// row or of a phases row from bit 8, and the row kind below bit 8.
constexpr int kGroupSlotShift = 8;
constexpr int kGroupWorkloadShift = 32;
constexpr uint64_t kLastSlot =
    (uint64_t{1} << (kGroupWorkloadShift - kGroupSlotShift)) - 1;

// The kernel name of a workload of `type`, in the style of NCCL's kernels,
// e.g. "ncclDevKernel_AllToAll" for allToAll, or kComputeKernelName for a
// compute workload.
std::string kernelNameOf(const WorkloadSpecificConfig::Type type) {
  if (type == WorkloadSpecificConfig::Type::compute) {
    return kComputeKernelName;
  }
  std::string name = apache::thrift::util::enumNameSafe(type);
  if (!name.empty()) {
    name.front() = static_cast<char>(
        std::toupper(static_cast<unsigned char>(name.front())));
  }
  return fmt::format("ncclDevKernel_{}", name);
}

// What follows the workload's name in the name of row `row`, e.g. " COMPUTE";
// the row of a queue pair is named after its peer instead (addRow).
constexpr const char* rowSuffixOf(const WorkloadProfileRow row) noexcept {
  switch (row) {
    case WorkloadProfileRow::RANK:
    case WorkloadProfileRow::QUEUE_PAIR:
      return "";
    case WorkloadProfileRow::COMPUTE:
      return " COMPUTE";
    case WorkloadProfileRow::JOIN:
      return " JOIN";
    case WorkloadProfileRow::PHASES:
      return " phases";
  }
  return "";
}

// Where the rows of kind `row` sort among a workload's rows.
constexpr uint64_t rowOrderOf(const WorkloadProfileRow row) noexcept {
  switch (row) {
    case WorkloadProfileRow::RANK:
      return 0;
    case WorkloadProfileRow::PHASES:
      return 1;
    case WorkloadProfileRow::COMPUTE:
      return 2;
    case WorkloadProfileRow::JOIN:
      return 3;
    case WorkloadProfileRow::QUEUE_PAIR:
      return 4;
  }
  return 0;
}
// The kind field of the sort index holds the largest order, QUEUE_PAIR's.
static_assert(
    rowOrderOf(WorkloadProfileRow::QUEUE_PAIR) < (uint64_t{1} << kKindBits));

// The lane group of the row of kind `row` and slot `slot`
// (WorkloadProfiler::Span) of workload `workloadId`.
constexpr uint64_t groupOf(
    const uint32_t workloadId,
    const uint32_t slot,
    const WorkloadProfileRow row) noexcept {
  return (uint64_t{workloadId} << kGroupWorkloadShift) |
      (uint64_t{slot} << kGroupSlotShift) | static_cast<uint64_t>(row);
}

// The sort index of lane `laneIndex` of the row of kind `row` of workload
// `workloadId`; `orderInKind` is the row's order among the rows of its kind:
// the queue pair's order on the row of a queue pair
// (WorkloadProfiler::queuePairOrderOf), the slot on a phases row, and 0 on any
// other row.
constexpr int64_t sortIndexOf(
    const uint32_t workloadId,
    const WorkloadProfileRow row,
    const uint64_t orderInKind,
    const uint32_t laneIndex) noexcept {
  const uint64_t workload = std::min<uint64_t>(workloadId, kLastSortedWorkload);
  const uint64_t order = std::min<uint64_t>(orderInKind, kLastSortedOrder);
  const uint64_t lane = std::min<uint64_t>(laneIndex, kLastSortedLane);
  const uint64_t kind = (workload << kKindBits) | rowOrderOf(row);
  return static_cast<int64_t>(
      (((kind << (kPeerBits + kChannelBits)) | order) << kLaneBits) | lane);
}

// The args of every kernel and instant of rank `rank` of `workCfg` in DAG
// iteration `iteration` after "device", "stream" and "correlation".
std::vector<ProfileArg> fixedRankArgsOf(
    ProfileRecorder& recorder,
    const Workload& workCfg,
    const uint32_t rank,
    const uint32_t iteration) {
  const auto stringArg = [&](const char* key, const std::string& value) {
    return ProfileArg::ofString(recorder.intern(key), recorder.intern(value));
  };
  const auto uintArg = [&](const char* key, const uint64_t value) {
    return ProfileArg::ofUint(recorder.intern(key), value);
  };
  return {
      stringArg(
          "Collective name",
          apache::thrift::util::enumNameSafe(workCfg.config()->getType())),
      uintArg("Group size", *workCfg.numEndpoints()),
      stringArg("Process Group Name", *workCfg.name()),
      uintArg("PackSim workload rank index", rank),
      uintArg("PackSim iteration", iteration)};
}

// The phases of `workCfg`, a Dataflow workload (Dataflow.phases).
const std::vector<DataflowPhase>& phasesOf(const Workload& workCfg) {
  return *workCfg.config()->dataflow()->phases();
}

// A device id as its fields joined by dots, without trailing zeros, e.g.
// "1.0.2" for [1, 0, 2, 0]; "0" for an id of zeros only.
std::string deviceIdText(std::vector<uint32_t> id) {
  while (id.size() > 1 && id.back() == 0) {
    id.pop_back();
  }
  return id.empty() ? "0" : fmt::format("{}", fmt::join(id, "."));
}
} // namespace

std::unique_ptr<WorkloadProfiler> WorkloadProfiler::make(
    SimContext& simCtx,
    const Workload& workCfg,
    const uint32_t workloadId,
    const uint32_t rank,
    const uint32_t iteration) {
  ProfileRecorder* const recorder = simCtx.profiler.get();
  if (recorder == nullptr) {
    return nullptr;
  }
  const ProfileDeviceRanks* const deviceRanks = recorder->deviceRanks();
  if (deviceRanks == nullptr) {
    return nullptr;
  }
  const auto deviceId = workCfg.rankToId()->find(rank);
  if (deviceId == workCfg.rankToId()->end()) {
    return nullptr;
  }
  const auto traceRank = deviceRanks->rankOf(deviceId->second);
  if (!traceRank.has_value() || !recorder->recordsRank(*traceRank)) {
    return nullptr;
  }
  return std::make_unique<WorkloadProfiler>(Params{
      .recorder = *recorder,
      .deviceRanks = *deviceRanks,
      .workCfg = workCfg,
      .workloadId = workloadId,
      .rank = rank,
      .traceRank = *traceRank,
      .iteration = iteration});
}

WorkloadProfiler::WorkloadProfiler(const Params& params)
    : recorder_{params.recorder},
      deviceRanks_{params.deviceRanks},
      workCfg_{params.workCfg},
      workloadId_{params.workloadId},
      rank_{params.rank},
      traceRank_{params.traceRank},
      iteration_{params.iteration},
      pid_{kFirstPid + params.traceRank},
      kernelName_{recorder_.intern(kernelNameOf(workCfg_.config()->getType()))},
      kernelCategory_{recorder_.intern("kernel")},
      messageCategory_{recorder_.intern("packsim_message")},
      sendName_{recorder_.intern("send")},
      arriveName_{recorder_.intern("arrive")},
      bytesKey_{recorder_.intern("bytes")},
      toGpuKey_{recorder_.intern("to GPU")},
      fromGpuKey_{recorder_.intern("from GPU")},
      deviceKey_{recorder_.intern("device")},
      streamKey_{recorder_.intern("stream")},
      correlationKey_{recorder_.intern("correlation")},
      opIndexKey_{recorder_.intern("PackSim operation index")},
      queueKey_{recorder_.intern("PackSim queue")},
      peerKey_{recorder_.intern("PackSim peer workload rank index")},
      channelKey_{recorder_.intern("channel")},
      joinName_{recorder_.intern("join")},
      joinCategory_{recorder_.intern("packsim_join")},
      phaseKey_{recorder_.intern("PackSim phase")},
      annotationCategory_{recorder_.intern("gpu_user_annotation")},
      fixedRankArgs_{fixedRankArgsOf(recorder_, workCfg_, rank_, iteration_)} {}

void WorkloadProfiler::beginRank(const Time at) {
  XDCHECK(!rankSpan_.has_value());
  rankSpan_ = openSpan(WorkloadProfileRow::RANK, 0, at);
}

void WorkloadProfiler::endRank(
    const uint64_t startTimeNs,
    const std::optional<uint64_t> endTimeNs,
    const Time now) {
  if (!rankSpan_.has_value()) {
    return;
  }
  const Time reportedStart = Time::fromNs(startTimeNs);
  const Time begin = rankSpan_->begin <= reportedStart && reportedStart <= now
      ? reportedStart
      : rankSpan_->begin;
  const Time end = [&] {
    if (!endTimeNs.has_value()) {
      return now;
    }
    const Time reportedEnd = Time::fromNs(*endTimeNs);
    return begin <= reportedEnd && reportedEnd <= now ? reportedEnd : now;
  }();
  // The kernel's position in its context's buffer: no two kernels of one
  // accelerator share it, as one context records all of them.
  const auto args = rankArgs(*rankSpan_, recorder_.events().size() + 1);
  recorder_.recordSpan(
      ProfileLevel::KINETO,
      begin,
      end,
      kernelName_,
      kernelCategory_,
      pid_,
      rankSpan_->lane.tid,
      args);
  // closeLane judges zero length from the lane's begin, so it misses a kernel
  // recorded from a later reported start in its end's nanosecond.
  const bool holdsEnd = begin.getNs() == end.getNs() ||
      (lastMessageAt_.has_value() && lastMessageAt_->getNs() == end.getNs());
  closeSpan(
      *rankSpan_,
      end,
      holdsEnd ? ProfileLaneEnd::HOLD : ProfileLaneEnd::RELEASE);
  rankSpan_.reset();
}

void WorkloadProfiler::recordSend(const Message& msg, const Time at) {
  const auto flow = takeFlow(MessageEnd::SEND, msg);
  if (!rankSpan_.has_value()) {
    return;
  }
  lastMessageAt_ = at;
  if (flow.has_value()) {
    recordMarker(rankSpan_->lane.tid, msg, *flow, at);
  }
}

void WorkloadProfiler::recordArrival(const Message& msg, const Time at) {
  const auto flow = takeFlow(MessageEnd::ARRIVAL, msg);
  if (!rankSpan_.has_value() || msg.completedInError()) {
    return;
  }
  lastMessageAt_ = at;
  if (flow.has_value()) {
    recordMarker(rankSpan_->lane.tid, msg, *flow, at);
  }
}

WorkloadProfiler::Span WorkloadProfiler::beginCompute(const Time at) {
  return openSpan(WorkloadProfileRow::COMPUTE, 0, at);
}

WorkloadProfiler::Span WorkloadProfiler::beginSend(
    const QueuePair& queuePair,
    const Time at) {
  return openSpan(
      WorkloadProfileRow::QUEUE_PAIR, queuePairSlotOf(queuePair), at);
}

void WorkloadProfiler::endOp(const Span& span, const Op& op, const Time end) {
  const ProfileStringId name = opKernelNameOf(span, op);
  // The kernel's position in its context's buffer, as for a rank's kernel.
  auto args = rankArgs(span, recorder_.events().size() + 1);
  appendOpArgs(op, args);
  recorder_.recordSpan(
      ProfileLevel::KINETO,
      span.begin,
      end,
      name,
      kernelCategory_,
      pid_,
      span.lane.tid,
      args);
  closeSpan(span, end, ProfileLaneEnd::RELEASE);
}

void WorkloadProfiler::recordJoin(const Op& op, const Time at) {
  // A JOIN takes no time, so its lane stays busy at `at` and another JOIN at
  // the same time takes another lane.
  const Span span = openSpan(WorkloadProfileRow::JOIN, 0, at);
  if (recorder_.isOn(ProfileLevel::ENGINE)) {
    auto args = rankArgs(span, std::nullopt);
    appendOpArgs(op, args);
    recorder_.recordInstant(
        ProfileLevel::ENGINE,
        at,
        joinName_,
        joinCategory_,
        pid_,
        span.lane.tid,
        args);
  }
  closeSpan(span, at, ProfileLaneEnd::HOLD);
}

void WorkloadProfiler::recordOpSend(
    const Span& span,
    const Message& msg,
    const Time at) {
  if (const auto flow = takeFlow(MessageEnd::SEND, msg)) {
    recordMarker(span.lane.tid, msg, *flow, at);
  }
}

void WorkloadProfiler::recordOpArrival(
    const QueuePair& queuePair,
    const Message& msg,
    const Time at) {
  const uint32_t tid = queuePairRowTidOf(queuePair, at);
  const auto flow = takeFlow(MessageEnd::ARRIVAL, msg);
  if (flow.has_value() && !msg.completedInError()) {
    recordMarker(tid, msg, *flow, at);
  }
}

WorkloadProfiler::Span WorkloadProfiler::beginPhase(
    const uint32_t phase,
    const Time at) {
  return openSpan(WorkloadProfileRow::PHASES, phaseRowSlotOf(phase), at);
}

void WorkloadProfiler::endPhase(
    const Span& span,
    const uint32_t phase,
    const Time end) {
  recorder_.recordSpan(
      ProfileLevel::KINETO,
      span.begin,
      end,
      phaseNamesOf(phase).phase,
      annotationCategory_,
      pid_,
      span.lane.tid,
      phaseArgs());
  closeSpan(span, end, ProfileLaneEnd::RELEASE);
}

std::optional<WorkloadProfiler::Flow> WorkloadProfiler::takeFlow(
    const MessageEnd end,
    const Message& msg) {
  if (!recorder_.isOn(ProfileLevel::ENGINE)) {
    return std::nullopt;
  }
  const auto peer =
      recordedTraceRankOf(end == MessageEnd::SEND ? msg.dstRank : msg.srcRank);
  if (!peer.has_value()) {
    return std::nullopt;
  }
  return Flow{.end = end, .key = nextFlowKey(end, msg), .peer = *peer};
}

uint64_t WorkloadProfiler::nextFlowKey(
    const MessageEnd end,
    const Message& msg) {
  const bool isSend = end == MessageEnd::SEND;
  const uint64_t messageKey = folly::hash::hash_combine(
      msg.workloadId,
      msg.iteration,
      msg.srcRank,
      msg.dstRank,
      msg.connectionMessageId,
      isSend ? msg.localQPN : msg.remoteQPN,
      isSend ? msg.remoteQPN : msg.localQPN);
  auto& counts = isSend ? sendsByKey_ : arrivalsByKey_;
  return folly::hash::hash_combine(messageKey, counts[messageKey]++);
}

std::optional<uint32_t> WorkloadProfiler::traceRankOf(
    const uint32_t rank) const {
  const auto deviceId = workCfg_.rankToId()->find(rank);
  if (deviceId == workCfg_.rankToId()->end()) {
    return std::nullopt;
  }
  return deviceRanks_.rankOf(deviceId->second);
}

std::optional<uint32_t> WorkloadProfiler::recordedTraceRankOf(
    const uint32_t rank) const {
  const auto traceRank = traceRankOf(rank);
  if (!traceRank.has_value() || !recorder_.recordsRank(*traceRank)) {
    return std::nullopt;
  }
  return traceRank;
}

std::string WorkloadProfiler::peerLabelOf(const uint32_t rank) const {
  const auto traceRank = traceRankOf(rank);
  return traceRank.has_value() ? fmt::format("GPU {}", *traceRank)
                               : fmt::format("rank {}", rank);
}

WorkloadProfiler::Span WorkloadProfiler::openSpan(
    const WorkloadProfileRow row,
    const uint32_t slot,
    const Time at) {
  const Span span{
      .row = row,
      .slot = slot,
      .lane = recorder_.openLane(pid_, groupOf(workloadId_, slot, row), at),
      .begin = at};
  if (span.lane.isNew) {
    // A process's first lane takes tid 1.
    if (span.lane.tid == 1) {
      addProcess();
    }
    if (row == WorkloadProfileRow::QUEUE_PAIR && span.lane.index == 0) {
      queuePairRows_[slot - 1].firstLaneTid = span.lane.tid;
    }
    addRow(span);
  }
  return span;
}

uint32_t WorkloadProfiler::queuePairSlotOf(const QueuePair& queuePair) {
  const uint64_t key = (uint64_t{queuePair.peer} << 32) | queuePair.channel;
  const auto [it, inserted] = queuePairSlots_.try_emplace(
      key, static_cast<uint32_t>(queuePairRows_.size() + 1));
  if (inserted) {
    XDCHECK_LE(it->second, kLastSlot);
    queuePairRows_.emplace_back(queuePair);
  }
  return it->second;
}

uint32_t WorkloadProfiler::queuePairRowTidOf(
    const QueuePair& queuePair,
    const Time at) {
  const uint32_t slot = queuePairSlotOf(queuePair);
  if (const auto tid = queuePairRows_[slot - 1].firstLaneTid) {
    return *tid;
  }
  const Span span = openSpan(WorkloadProfileRow::QUEUE_PAIR, slot, at);
  closeSpan(span, at, ProfileLaneEnd::HOLD);
  return span.lane.tid;
}

uint64_t WorkloadProfiler::queuePairOrderOf(const QueuePair& queuePair) const {
  const auto traceRank = traceRankOf(queuePair.peer);
  const uint64_t peer = traceRank.has_value()
      ? std::min<uint64_t>(*traceRank, kLastSortedPeer - 1)
      : kLastSortedPeer;
  const uint64_t channel =
      std::min<uint64_t>(queuePair.channel, kLastSortedChannel);
  return (peer << kChannelBits) | channel;
}

void WorkloadProfiler::closeSpan(
    const Span& span,
    const Time end,
    const ProfileLaneEnd laneEnd) {
  recorder_.closeLane(
      pid_,
      groupOf(workloadId_, span.slot, span.row),
      span.lane.index,
      end,
      laneEnd);
}

std::vector<ProfileArg> WorkloadProfiler::rankArgs(
    const Span& span,
    const std::optional<uint64_t> correlation) const {
  std::vector<ProfileArg> args{
      ProfileArg::ofUint(deviceKey_, traceRank_),
      ProfileArg::ofUint(streamKey_, span.lane.tid)};
  if (correlation.has_value()) {
    args.emplace_back(ProfileArg::ofUint(correlationKey_, *correlation));
  }
  args.insert(args.end(), fixedRankArgs_.begin(), fixedRankArgs_.end());
  return args;
}

std::vector<ProfileArg> WorkloadProfiler::phaseArgs() const {
  std::vector<ProfileArg> args{ProfileArg::ofUint(deviceKey_, traceRank_)};
  args.insert(args.end(), fixedRankArgs_.begin(), fixedRankArgs_.end());
  return args;
}

void WorkloadProfiler::appendOpArgs(
    const Op& op,
    std::vector<ProfileArg>& args) {
  args.emplace_back(ProfileArg::ofUint(opIndexKey_, op.index));
  args.emplace_back(ProfileArg::ofUint(queueKey_, op.queue));
  if (op.message.has_value()) {
    args.emplace_back(ProfileArg::ofUint(peerKey_, op.message->peer));
    args.emplace_back(ProfileArg::ofUint(channelKey_, op.message->channel));
    args.emplace_back(ProfileArg::ofUint(bytesKey_, op.message->sizeBytes));
  }
  if (op.phase.has_value()) {
    args.emplace_back(
        ProfileArg::ofString(phaseKey_, phaseNamesOf(*op.phase).phase));
  }
}

ProfileStringId WorkloadProfiler::opKernelNameOf(
    const Span& span,
    const Op& op) {
  if (span.row == WorkloadProfileRow::QUEUE_PAIR) {
    return op.phase.has_value()
        ? phaseNamesOf(*op.phase).send
        : recorder_.intern(
              fmt::format("ncclSend to {}", peerLabelOf(op.message->peer)));
  }
  return op.phase.has_value() ? phaseNamesOf(*op.phase).compute
                              : recorder_.intern(kComputeKernelName);
}

const WorkloadProfiler::PhaseNames& WorkloadProfiler::phaseNamesOf(
    const uint32_t phase) {
  if (phase >= phaseNames_.size()) {
    phaseNames_.resize(phase + 1);
  }
  auto& names = phaseNames_[phase];
  if (!names.has_value()) {
    const std::string& name = phaseNameOf(phase);
    names = PhaseNames{
        .phase = recorder_.intern(name),
        .compute =
            recorder_.intern(fmt::format("{} {}", kComputeKernelName, name)),
        .send = recorder_.intern(fmt::format("ncclSend {}", name))};
  }
  return *names;
}

const std::string& WorkloadProfiler::phaseNameOf(const uint32_t phase) const {
  const auto& phases = phasesOf(workCfg_);
  XDCHECK_LT(phase, phases.size());
  return *phases[phase].name();
}

uint32_t WorkloadProfiler::phaseRowSlotOf(const uint32_t phase) {
  if (phaseRowSlots_.empty()) {
    numberPhaseRows();
  }
  XDCHECK_LT(phase, phaseRowSlots_.size());
  return phaseRowSlots_[phase];
}

void WorkloadProfiler::numberPhaseRows() {
  const auto& phases = phasesOf(workCfg_);
  folly::F14FastMap<std::string, uint32_t> slotsByRow;
  phaseRowSlots_.reserve(phases.size());
  for (uint32_t phase = 0; phase < phases.size(); ++phase) {
    const std::string& row = *phases[phase].row();
    if (row.empty()) {
      phaseRowSlots_.emplace_back(0);
      continue;
    }
    const auto [it, isNewRow] = slotsByRow.try_emplace(
        row, static_cast<uint32_t>(phaseRowFirstPhases_.size() + 1));
    if (isNewRow) {
      XDCHECK_LE(it->second, kLastSlot);
      phaseRowFirstPhases_.emplace_back(phase);
    }
    phaseRowSlots_.emplace_back(it->second);
  }
}

void WorkloadProfiler::recordMarker(
    const uint32_t tid,
    const Message& msg,
    const Flow& flow,
    const Time at) {
  const auto bytes = ProfileArg::ofUint(bytesKey_, msg.sizeBytes);
  if (flow.end == MessageEnd::SEND) {
    recorder_.recordFlowStartMarker(
        ProfileLevel::ENGINE,
        at,
        flow.key,
        sendName_,
        messageCategory_,
        pid_,
        tid,
        {bytes, ProfileArg::ofUint(toGpuKey_, flow.peer)});
    return;
  }
  recorder_.recordFlowEndMarker(
      ProfileLevel::ENGINE,
      at,
      flow.key,
      arriveName_,
      messageCategory_,
      pid_,
      tid,
      {bytes, ProfileArg::ofUint(fromGpuKey_, flow.peer)});
}

void WorkloadProfiler::addProcess() {
  const std::string name = fmt::format(
      "PackSim accelerator {}", deviceIdText(workCfg_.rankToId()->at(rank_)));
  recorder_.addProcess(
      {.pid = pid_,
       .name = recorder_.intern(name),
       .labels = recorder_.intern(fmt::format("GPU {}", traceRank_)),
       .sortIndex = traceRank_,
       .rank = traceRank_});
  recorder_.addDevice(
      {.rank = traceRank_,
       .properties = folly::dynamic::object("id", traceRank_)(
           "name", "PackSim accelerator"),
       .distributedBackend = "nccl",
       .worldSize = deviceRanks_.size()});
}

void WorkloadProfiler::addRow(const Span& span) {
  std::string name = fmt::format(
      "stream {} {}{}", span.lane.tid, *workCfg_.name(), rowSuffixOf(span.row));
  uint64_t orderInKind = 0;
  if (span.row == WorkloadProfileRow::QUEUE_PAIR) {
    const QueuePair& queuePair = queuePairRows_[span.slot - 1].queuePair;
    name += fmt::format(" peer {}", peerLabelOf(queuePair.peer));
    if (queuePair.channel > 0) {
      name += fmt::format(" channel {}", queuePair.channel);
    }
    orderInKind = queuePairOrderOf(queuePair);
  } else if (span.row == WorkloadProfileRow::PHASES && span.slot > 0) {
    const uint32_t firstPhase = phaseRowFirstPhases_[span.slot - 1];
    name += fmt::format(" {}", *phasesOf(workCfg_)[firstPhase].row());
    orderInKind = span.slot;
  }
  if (span.lane.index > 0) {
    name += fmt::format(" lane {}", span.lane.index + 1);
  }
  recorder_.addRow(
      {.pid = pid_,
       .tid = span.lane.tid,
       .name = recorder_.intern(name),
       .sortIndex =
           sortIndexOf(workloadId_, span.row, orderInKind, span.lane.index),
       .laneTidStride = 0,
       .numberLanes = false});
}

} // namespace packsim
