/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/workloads/rank/workload-profiler.h"

#include <cctype>
#include <cstdint>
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

using packsim::workload::thrift::Workload;
using packsim::workload::thrift::WorkloadSpecificConfig;

namespace {
// HTA (Holistic Trace Analysis) counts a kernel whose name starts with "nccl"
// as communication, and one that matches none of the names it counts as
// communication, memory or excluded, such as this one, as computation.
constexpr const char* kComputeKernelName = "packsim_compute";
// The rows of one workload on an accelerator: one per WorkloadProfileRow.
constexpr uint64_t kRowsPerWorkload = 5;
static_assert(
    kRowsPerWorkload == static_cast<uint64_t>(WorkloadProfileRow::JOIN) + 1);
// The rows of a process sort by workload, then by WorkloadProfileRow, and the
// lanes of a row in lane order. No row needs this many lanes: they hold the
// kernels of one row that run on one accelerator at the same time.
constexpr int64_t kLaneSortStride = int64_t{1} << 20;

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

// What follows the workload's name in the name of row `row`, e.g. " SEND".
constexpr const char* rowSuffixOf(const WorkloadProfileRow row) noexcept {
  switch (row) {
    case WorkloadProfileRow::RANK:
      return "";
    case WorkloadProfileRow::COMPUTE:
      return " COMPUTE";
    case WorkloadProfileRow::SEND:
      return " SEND";
    case WorkloadProfileRow::RECV:
      return " RECV";
    case WorkloadProfileRow::JOIN:
      return " JOIN";
  }
  return "";
}

// The lane group of row `row` of workload `workloadId`.
constexpr uint64_t groupOf(
    const uint32_t workloadId,
    const WorkloadProfileRow row) noexcept {
  return uint64_t{workloadId} * kRowsPerWorkload + static_cast<uint64_t>(row);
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
      fixedRankArgs_{fixedRankArgsOf(recorder_, workCfg_, rank_, iteration_)} {}

void WorkloadProfiler::beginRank(const Time at) {
  XDCHECK(!rankSpan_.has_value());
  rankSpan_ = openSpan(WorkloadProfileRow::RANK, at);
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
    recordMarker(*rankSpan_, msg, *flow, at);
  }
}

void WorkloadProfiler::recordArrival(const Message& msg, const Time at) {
  const auto flow = takeFlow(MessageEnd::ARRIVAL, msg);
  if (!rankSpan_.has_value() || msg.completedInError()) {
    return;
  }
  lastMessageAt_ = at;
  if (flow.has_value()) {
    recordMarker(*rankSpan_, msg, *flow, at);
  }
}

WorkloadProfiler::Span WorkloadProfiler::beginOp(
    const WorkloadProfileRow row,
    const Time at) {
  return openSpan(row, at);
}

void WorkloadProfiler::endOp(const Span& span, const Op& op, const Time end) {
  std::string name = kComputeKernelName;
  if (op.message.has_value()) {
    const char* const verb =
        span.row == WorkloadProfileRow::SEND ? "ncclSend to" : "ncclRecv from";
    const auto peer = traceRankOf(op.message->peer);
    name = peer.has_value() ? fmt::format("{} GPU {}", verb, *peer)
                            : fmt::format("{} rank {}", verb, op.message->peer);
  }
  // The kernel's position in its context's buffer, as for a rank's kernel.
  auto args = rankArgs(span, recorder_.events().size() + 1);
  appendOpArgs(op, args);
  recorder_.recordSpan(
      ProfileLevel::KINETO,
      span.begin,
      end,
      recorder_.intern(name),
      kernelCategory_,
      pid_,
      span.lane.tid,
      args);
  closeSpan(
      span,
      end,
      span.row == WorkloadProfileRow::RECV ? ProfileLaneEnd::HOLD
                                           : ProfileLaneEnd::RELEASE);
}

void WorkloadProfiler::recordJoin(const Op& op, const Time at) {
  // A JOIN takes no time, so its lane stays busy at `at` and another JOIN at
  // the same time takes another lane.
  const Span span = openSpan(WorkloadProfileRow::JOIN, at);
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
    recordMarker(span, msg, *flow, at);
  }
}

void WorkloadProfiler::recordOpArrival(
    const Span& span,
    const Message& msg,
    const Time at) {
  const auto flow = takeFlow(MessageEnd::ARRIVAL, msg);
  if (flow.has_value() && !msg.completedInError()) {
    recordMarker(span, msg, *flow, at);
  }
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

WorkloadProfiler::Span WorkloadProfiler::openSpan(
    const WorkloadProfileRow row,
    const Time at) {
  const ProfileLane lane =
      recorder_.openLane(pid_, groupOf(workloadId_, row), at);
  if (lane.isNew) {
    // A process's first lane takes tid 1.
    if (lane.tid == 1) {
      addProcess();
    }
    addRow(row, lane);
  }
  return {.row = row, .lane = lane, .begin = at};
}

void WorkloadProfiler::closeSpan(
    const Span& span,
    const Time end,
    const ProfileLaneEnd laneEnd) {
  recorder_.closeLane(
      pid_, groupOf(workloadId_, span.row), span.lane.index, end, laneEnd);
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

void WorkloadProfiler::appendOpArgs(const Op& op, std::vector<ProfileArg>& args)
    const {
  args.emplace_back(ProfileArg::ofUint(opIndexKey_, op.index));
  args.emplace_back(ProfileArg::ofUint(queueKey_, op.queue));
  if (op.message.has_value()) {
    args.emplace_back(ProfileArg::ofUint(peerKey_, op.message->peer));
    args.emplace_back(ProfileArg::ofUint(channelKey_, op.message->channel));
    args.emplace_back(ProfileArg::ofUint(bytesKey_, op.message->sizeBytes));
  }
}

void WorkloadProfiler::recordMarker(
    const Span& span,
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
        span.lane.tid,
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
      span.lane.tid,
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

void WorkloadProfiler::addRow(
    const WorkloadProfileRow row,
    const ProfileLane& lane) {
  std::string name = fmt::format(
      "stream {} {}{}", lane.tid, *workCfg_.name(), rowSuffixOf(row));
  if (lane.index > 0) {
    name += fmt::format(" lane {}", lane.index + 1);
  }
  recorder_.addRow(
      {.pid = pid_,
       .tid = lane.tid,
       .name = recorder_.intern(name),
       .sortIndex =
           static_cast<int64_t>(groupOf(workloadId_, row)) * kLaneSortStride +
           lane.index,
       .laneTidStride = 0,
       .numberLanes = false});
}

} // namespace packsim
