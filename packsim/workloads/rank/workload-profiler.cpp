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
// The rows of a process sort by workload, and the lanes of a row in lane
// order. No row needs this many lanes: they hold the kernels of one workload
// that run on one accelerator at the same time.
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
      fromGpuKey_{recorder_.intern("from GPU")} {}

void WorkloadProfiler::beginRank(const Time at) {
  XDCHECK(!lane_.has_value());
  lane_ = recorder_.openLane(pid_, workloadId_, at);
  laneBegin_ = at;
  if (!lane_->isNew) {
    return;
  }
  // A process's first lane takes tid 1.
  if (lane_->tid == 1) {
    addProcess();
  }
  addRow(*lane_);
}

void WorkloadProfiler::endRank(
    const uint64_t startTimeNs,
    const std::optional<uint64_t> endTimeNs,
    const Time now) {
  if (!lane_.has_value()) {
    return;
  }
  const Time reportedStart = Time::fromNs(startTimeNs);
  const Time begin = laneBegin_ <= reportedStart && reportedStart <= now
      ? reportedStart
      : laneBegin_;
  const Time end = [&] {
    if (!endTimeNs.has_value()) {
      return now;
    }
    const Time reportedEnd = Time::fromNs(*endTimeNs);
    return begin <= reportedEnd && reportedEnd <= now ? reportedEnd : now;
  }();
  const auto stringArg = [&](const char* key, const std::string& value) {
    return ProfileArg::ofString(recorder_.intern(key), recorder_.intern(value));
  };
  const auto uintArg = [&](const char* key, const uint64_t value) {
    return ProfileArg::ofUint(recorder_.intern(key), value);
  };
  // The kernel's position in its context's buffer: no two kernels of one
  // accelerator share it, as one context records all of them.
  const uint64_t correlation = recorder_.events().size() + 1;
  recorder_.recordSpan(
      ProfileLevel::KINETO,
      begin,
      end,
      kernelName_,
      kernelCategory_,
      pid_,
      lane_->tid,
      {uintArg("device", traceRank_),
       uintArg("stream", lane_->tid),
       uintArg("correlation", correlation),
       stringArg(
           "Collective name",
           apache::thrift::util::enumNameSafe(workCfg_.config()->getType())),
       uintArg("Group size", *workCfg_.numEndpoints()),
       stringArg("Process Group Name", *workCfg_.name()),
       uintArg("PackSim workload rank index", rank_),
       uintArg("PackSim iteration", iteration_)});
  // closeLane judges zero length from the lane's begin, so it misses a kernel
  // recorded from a later reported start in its end's nanosecond.
  const bool holdsEnd = begin.getNs() == end.getNs() ||
      (lastMessageAt_.has_value() && lastMessageAt_->getNs() == end.getNs());
  recorder_.closeLane(
      pid_,
      workloadId_,
      lane_->index,
      end,
      holdsEnd ? ProfileLaneEnd::HOLD : ProfileLaneEnd::RELEASE);
  lane_.reset();
}

void WorkloadProfiler::recordSend(const Message& msg, const Time at) {
  const auto flow = takeFlow(MessageEnd::SEND, msg);
  if (!lane_.has_value()) {
    return;
  }
  lastMessageAt_ = at;
  if (!flow.has_value()) {
    return;
  }
  recorder_.recordFlowStartMarker(
      ProfileLevel::ENGINE,
      at,
      flow->key,
      sendName_,
      messageCategory_,
      pid_,
      lane_->tid,
      {ProfileArg::ofUint(bytesKey_, msg.sizeBytes),
       ProfileArg::ofUint(toGpuKey_, flow->peer)});
}

void WorkloadProfiler::recordArrival(const Message& msg, const Time at) {
  const auto flow = takeFlow(MessageEnd::ARRIVAL, msg);
  if (!lane_.has_value() || msg.completedInError()) {
    return;
  }
  lastMessageAt_ = at;
  if (!flow.has_value()) {
    return;
  }
  recorder_.recordFlowEndMarker(
      ProfileLevel::ENGINE,
      at,
      flow->key,
      arriveName_,
      messageCategory_,
      pid_,
      lane_->tid,
      {ProfileArg::ofUint(bytesKey_, msg.sizeBytes),
       ProfileArg::ofUint(fromGpuKey_, flow->peer)});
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
  return Flow{.key = nextFlowKey(end, msg), .peer = *peer};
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

std::optional<uint32_t> WorkloadProfiler::recordedTraceRankOf(
    const uint32_t rank) const {
  const auto deviceId = workCfg_.rankToId()->find(rank);
  if (deviceId == workCfg_.rankToId()->end()) {
    return std::nullopt;
  }
  const auto traceRank = deviceRanks_.rankOf(deviceId->second);
  if (!traceRank.has_value() || !recorder_.recordsRank(*traceRank)) {
    return std::nullopt;
  }
  return traceRank;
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

void WorkloadProfiler::addRow(const ProfileLane& lane) {
  std::string name = fmt::format("stream {} {}", lane.tid, *workCfg_.name());
  if (lane.index > 0) {
    name += fmt::format(" lane {}", lane.index + 1);
  }
  recorder_.addRow(
      {.pid = pid_,
       .tid = lane.tid,
       .name = recorder_.intern(name),
       .sortIndex =
           static_cast<int64_t>(workloadId_) * kLaneSortStride + lane.index,
       .laneTidStride = 0,
       .numberLanes = false});
}

} // namespace packsim
