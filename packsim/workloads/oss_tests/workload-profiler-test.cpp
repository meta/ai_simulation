/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/workloads/rank/workload-profiler.h"

#include <algorithm>
#include <cstdint>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <folly/json/dynamic.h>
#include <gtest/gtest.h>

#include "packsim/if/gen-cpp2/workload_types.h"
#include "packsim/kernel/profile-device-ranks.h"
#include "packsim/kernel/profile-recorder.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/transport/transport.h"

namespace packsim {
namespace {

constexpr uint32_t kWorkloadId = 7;
constexpr uint32_t kNumRanks = 4;
constexpr uint32_t kIteration = 2;

// A four-rank all-to-all whose rank r runs on the accelerator [1, 3 - r, 0],
// so that its trace rank is 3 - r.
packsim::workload::thrift::Workload makeWorkload() {
  packsim::workload::thrift::Workload workCfg;
  workCfg.name() = "a2a";
  workCfg.numEndpoints() = kNumRanks;
  workCfg.config()->allToAll() = packsim::workload::thrift::AllToAll();
  for (uint32_t rank = 0; rank < kNumRanks; ++rank) {
    (*workCfg.rankToId())[rank] = {1, kNumRanks - 1 - rank, 0};
  }
  return workCfg;
}

// A phase named `name` on the trace row `row`, or on the workload's phases row
// when `row` is empty.
packsim::workload::thrift::DataflowPhase makePhase(
    std::string name,
    std::string row = "") {
  packsim::workload::thrift::DataflowPhase phase;
  phase.name() = std::move(name);
  phase.row() = std::move(row);
  return phase;
}

// The workload of makeWorkload as a Dataflow workload whose phases 0 to 3,
// "dispatch", "combine", "wave 1 dispatch" and "wave 2 experts", are on the
// workload's phases row, and whose phases 4 to 6, "wave 2 combine",
// "wave 1 combine" and "wave 1 experts", are on the rows "wave 2", "wave 1"
// and "wave 1".
packsim::workload::thrift::Workload makePhasedWorkload() {
  auto workCfg = makeWorkload();
  packsim::workload::thrift::Dataflow dataflow;
  dataflow.phases() = {
      makePhase("dispatch"),
      makePhase("combine"),
      makePhase("wave 1 dispatch"),
      makePhase("wave 2 experts"),
      makePhase("wave 2 combine", "wave 2"),
      makePhase("wave 1 combine", "wave 1"),
      makePhase("wave 1 experts", "wave 1")};
  workCfg.config()->dataflow() = std::move(dataflow);
  return workCfg;
}

// The workload of makeWorkload, except that rank 1 runs on no numbered
// accelerator.
packsim::workload::thrift::Workload makeWorkloadWithoutRank1Accelerator() {
  auto workCfg = makeWorkload();
  workCfg.rankToId()->erase(1);
  return workCfg;
}

// The workload of makeWorkload as a Dataflow workload of `numPhases` phases,
// whose phase p, "phase p", is on the row "row p".
packsim::workload::thrift::Workload makeWorkloadWithARowPerPhase(
    const uint32_t numPhases) {
  auto workCfg = makeWorkload();
  packsim::workload::thrift::Dataflow dataflow;
  dataflow.phases()->reserve(numPhases);
  for (uint32_t phase = 0; phase < numPhases; ++phase) {
    dataflow.phases()->emplace_back(makePhase(
        fmt::format("phase {}", phase), fmt::format("row {}", phase)));
  }
  workCfg.config()->dataflow() = std::move(dataflow);
  return workCfg;
}

// The accelerators of a workload, numbered as the simulation numbers them.
std::shared_ptr<const ProfileDeviceRanks> numberAccelerators(
    const packsim::workload::thrift::Workload& workCfg) {
  std::vector<std::vector<uint32_t>> deviceIds;
  for (const auto& [_, deviceId] : *workCfg.rankToId()) {
    deviceIds.emplace_back(deviceId);
  }
  return std::make_shared<const ProfileDeviceRanks>(std::move(deviceIds));
}

// The arguments of `event`, each key with its value written as text.
std::map<std::string, std::string> argsOf(
    const ProfileRecorder& recorder,
    const ProfileEvent& event) {
  std::map<std::string, std::string> args;
  for (const auto& arg :
       recorder.args().subspan(event.firstArg, event.numArgs)) {
    auto& value = args[recorder.strings()[arg.key]];
    if (arg.kind == ProfileArgKind::STRING) {
      value = recorder.strings()[arg.value];
    } else {
      value = std::to_string(arg.value);
    }
  }
  return args;
}

// The events of `recorder` whose phase is `phase`.
std::vector<ProfileEvent> eventsOf(
    const ProfileRecorder& recorder,
    const char phase) {
  std::vector<ProfileEvent> events;
  for (const auto& event : recorder.events()) {
    if (event.phase == phase) {
      events.emplace_back(event);
    }
  }
  return events;
}

// The name of row `tid` of process `pid`.
std::string rowNameOf(
    const ProfileRecorder& recorder,
    const uint32_t pid,
    const uint32_t tid) {
  const auto row = std::ranges::find_if(recorder.rows(), [&](const auto& r) {
    return r.pid == pid && r.tid == tid;
  });
  return row == recorder.rows().end() ? "" : recorder.strings()[row->name];
}

// The names of the rows of `recorder`, in the order the Perfetto UI shows
// them: by sort index read as a 32-bit signed integer, then by tid.
std::vector<std::string> rowNamesInSortOrder(const ProfileRecorder& recorder) {
  std::vector<ProfileRow> rows(recorder.rows().begin(), recorder.rows().end());
  std::ranges::sort(rows, {}, [](const ProfileRow& row) {
    return std::pair{static_cast<int32_t>(row.sortIndex), row.tid};
  });
  std::vector<std::string> names;
  names.reserve(rows.size());
  std::ranges::transform(
      rows, std::back_inserter(names), [&](const ProfileRow& row) {
        return std::string(recorder.strings()[row.name]);
      });
  return names;
}

// A send of `size` bytes from rank `src` to rank `dst`, on the queue pairs
// `srcQpn` and `dstQpn`.
Message makeSend(
    const uint32_t src,
    const uint32_t dst,
    const uint32_t srcQpn,
    const uint32_t dstQpn,
    const uint32_t size) {
  Message msg;
  msg.workloadId = kWorkloadId;
  msg.iteration = kIteration;
  msg.srcRank = src;
  msg.dstRank = dst;
  msg.connectionMessageId = 5;
  msg.sizeBytes = size;
  msg.localQPN = srcQpn;
  msg.remoteQPN = dstQpn;
  return msg;
}

// The receive that the send `send` completes, as its receiver posted it.
Message receiveOf(const Message& send) {
  Message msg = send;
  msg.localQPN = send.remoteQPN;
  msg.remoteQPN = send.localQPN;
  msg.send = false;
  return msg;
}

} // namespace

class WorkloadProfilerTest : public ::testing::Test {
 protected:
  // A recorder at `verbosity` that numbers the workload's accelerators and
  // records the trace ranks `ranks`, or every one when empty.
  ProfileRecorderOptions options(
      const uint32_t verbosity,
      std::vector<uint32_t> ranks = {}) const {
    return {
        .verbosity = verbosity,
        .ranks = std::move(ranks),
        .deviceRanks = deviceRanks_};
  }

  WorkloadProfiler::Params params(
      ProfileRecorder& recorder,
      const uint32_t rank,
      const uint32_t iteration = kIteration) const {
    return paramsOf(recorder, workCfg_, rank, iteration);
  }

  // As params, for rank 0 of phasedCfg_.
  WorkloadProfiler::Params phasedParams(ProfileRecorder& recorder) const {
    return paramsOf(recorder, phasedCfg_, 0, kIteration);
  }

  // As params, for rank 0 of rank1WithoutAcceleratorCfg_.
  WorkloadProfiler::Params rank1WithoutAcceleratorParams(
      ProfileRecorder& recorder) const {
    return paramsOf(recorder, rank1WithoutAcceleratorCfg_, 0, kIteration);
  }

  // The params of a profiler for rank `rank` of `workCfg`, which outlives the
  // profiler, in DAG iteration `iteration`.
  WorkloadProfiler::Params paramsOf(
      ProfileRecorder& recorder,
      const packsim::workload::thrift::Workload& workCfg,
      const uint32_t rank,
      const uint32_t iteration) const {
    return {
        .recorder = recorder,
        .deviceRanks = *deviceRanks_,
        .workCfg = workCfg,
        .workloadId = kWorkloadId,
        .rank = rank,
        .traceRank = kNumRanks - 1 - rank,
        .iteration = iteration};
  }

  const packsim::workload::thrift::Workload workCfg_ = makeWorkload();
  const packsim::workload::thrift::Workload phasedCfg_ = makePhasedWorkload();
  const packsim::workload::thrift::Workload rank1WithoutAcceleratorCfg_ =
      makeWorkloadWithoutRank1Accelerator();
  const std::shared_ptr<const ProfileDeviceRanks> deviceRanks_ =
      numberAccelerators(workCfg_);
};

TEST_F(WorkloadProfilerTest, MakeGivesNoProfilerWithoutNumberedAccelerators) {
  Scheduler scheduler;
  SimContext simCtx{&scheduler, 0};
  simCtx.profiler =
      std::make_unique<ProfileRecorder>(ProfileRecorderOptions{.verbosity = 1});

  EXPECT_EQ(
      WorkloadProfiler::make(simCtx, workCfg_, kWorkloadId, 0, kIteration),
      nullptr);
}

TEST_F(WorkloadProfilerTest, MakeGivesAProfilerOnlyToARecordedTraceRank) {
  Scheduler scheduler;
  SimContext simCtx{&scheduler, 0};
  // Rank 0 runs on trace rank 3, and rank 1 on trace rank 2.
  simCtx.profiler = std::make_unique<ProfileRecorder>(options(1, {3}));

  EXPECT_NE(
      WorkloadProfiler::make(simCtx, workCfg_, kWorkloadId, 0, kIteration),
      nullptr);
  EXPECT_EQ(
      WorkloadProfiler::make(simCtx, workCfg_, kWorkloadId, 1, kIteration),
      nullptr);
}

TEST_F(WorkloadProfilerTest, BeginRankNamesTheAcceleratorAndTheWorkloadRow) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler profiler(params(recorder, 0));

  profiler.beginRank(Time::fromNs(100));

  constexpr uint32_t kPid = WorkloadProfiler::kFirstPid + 3;
  ASSERT_EQ(recorder.processes().size(), 1);
  const ProfileProcess& process = recorder.processes().front();
  EXPECT_EQ(process.pid, kPid);
  EXPECT_EQ(recorder.strings()[process.name], "PackSim accelerator 1.3");
  EXPECT_EQ(recorder.strings()[process.labels], "GPU 3");
  EXPECT_EQ(process.sortIndex, 3);
  EXPECT_EQ(process.rank, 3);
  ASSERT_EQ(recorder.devices().size(), 1);
  const ProfileDevice& device = recorder.devices().front();
  EXPECT_EQ(device.rank, 3);
  const folly::dynamic expectedProperties =
      folly::dynamic::object("id", 3)("name", "PackSim accelerator");
  EXPECT_EQ(device.properties, expectedProperties);
  EXPECT_EQ(device.distributedBackend, "nccl");
  EXPECT_EQ(device.worldSize, kNumRanks);
  ASSERT_EQ(recorder.rows().size(), 1);
  const ProfileRow& row = recorder.rows().front();
  EXPECT_EQ(row.pid, kPid);
  EXPECT_EQ(row.tid, 1);
  EXPECT_EQ(recorder.strings()[row.name], "stream 1 a2a");
  EXPECT_EQ(row.laneTidStride, 0);
}

TEST_F(WorkloadProfilerTest, EndRankRecordsAKernelOverTheReportedTimes) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler profiler(params(recorder, 0));
  profiler.beginRank(Time::fromNs(100));

  profiler.endRank(150, 900, Time::fromNs(1000));

  const auto kernels = eventsOf(recorder, 'X');
  ASSERT_EQ(kernels.size(), 1);
  const ProfileEvent& kernel = kernels.front();
  EXPECT_EQ(kernel.beginFs, Time::fromNs(150).getFs());
  EXPECT_EQ(kernel.endFs, Time::fromNs(900).getFs());
  EXPECT_EQ(recorder.strings()[kernel.name], "ncclDevKernel_AllToAll");
  EXPECT_EQ(recorder.strings()[kernel.category], "kernel");
  EXPECT_EQ(kernel.pid, WorkloadProfiler::kFirstPid + 3);
  EXPECT_EQ(kernel.tid, 1);
  const std::map<std::string, std::string> expectedArgs{
      {"device", "3"},
      {"stream", "1"},
      {"correlation", "1"},
      {"Collective name", "allToAll"},
      {"Group size", "4"},
      {"Process Group Name", "a2a"},
      {"PackSim workload rank index", "0"},
      {"PackSim iteration", "2"}};
  EXPECT_EQ(argsOf(recorder, kernel), expectedArgs);
}

TEST_F(
    WorkloadProfilerTest,
    AReportedTimeOutsideTheLaneStandsForATimeTheRankDidNotSet) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler profiler(params(recorder, 0));
  profiler.beginRank(Time::fromNs(100));

  profiler.endRank(0, 0, Time::fromNs(1000));

  const auto kernels = eventsOf(recorder, 'X');
  ASSERT_EQ(kernels.size(), 1);
  EXPECT_EQ(kernels.front().beginFs, Time::fromNs(100).getFs());
  EXPECT_EQ(kernels.front().endFs, Time::fromNs(1000).getFs());
}

// A rank that starts at time 0 and never ends reports 0 as both its start and
// its end, which lie inside the time its lane was held.
TEST_F(
    WorkloadProfilerTest,
    ARankStillRunningWhenTheRunStoppedEndsItsKernelThen) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler profiler(params(recorder, 0));
  profiler.beginRank(Time());

  profiler.endRank(0, /*endTimeNs=*/std::nullopt, Time::fromNs(1000));

  const auto kernels = eventsOf(recorder, 'X');
  ASSERT_EQ(kernels.size(), 1);
  EXPECT_EQ(kernels.front().beginFs, 0);
  EXPECT_EQ(kernels.front().endFs, Time::fromNs(1000).getFs());
}

TEST_F(WorkloadProfilerTest, AComputeRankIsAPacksimComputeKernel) {
  auto workCfg = makeWorkload();
  workCfg.config()->compute() = packsim::workload::thrift::Compute();
  ProfileRecorder recorder(options(1));
  WorkloadProfiler profiler(paramsOf(recorder, workCfg, 0, kIteration));
  profiler.beginRank(Time::fromNs(100));

  profiler.endRank(100, 200, Time::fromNs(200));

  const auto kernels = eventsOf(recorder, 'X');
  ASSERT_EQ(kernels.size(), 1);
  EXPECT_EQ(recorder.strings()[kernels.front().name], "packsim_compute");
}

TEST_F(
    WorkloadProfilerTest,
    AMessageIsASendMarkerAndAnArriveMarkerThatShareAFlowKey) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler sender(params(recorder, 0));
  WorkloadProfiler receiver(params(recorder, 1));
  sender.beginRank(Time::fromNs(100));
  receiver.beginRank(Time::fromNs(100));
  const Message send = makeSend(0, 1, 11, 22, 256);

  sender.recordSend(send, Time::fromNs(200));
  receiver.recordArrival(receiveOf(send), Time::fromNs(300));

  const auto sends = eventsOf(recorder, 'S');
  const auto arrivals = eventsOf(recorder, 'F');
  ASSERT_EQ(sends.size(), 1);
  ASSERT_EQ(arrivals.size(), 1);
  EXPECT_EQ(sends.front().flowKey, arrivals.front().flowKey);
  EXPECT_EQ(sends.front().beginFs, Time::fromNs(200).getFs());
  EXPECT_EQ(recorder.strings()[sends.front().name], "send");
  EXPECT_EQ(recorder.strings()[sends.front().category], "packsim_message");
  EXPECT_EQ(sends.front().pid, WorkloadProfiler::kFirstPid + 3);
  EXPECT_EQ(sends.front().tid, 1);
  const std::map<std::string, std::string> sendArgs{
      {"bytes", "256"}, {"to GPU", "2"}};
  EXPECT_EQ(argsOf(recorder, sends.front()), sendArgs);
  EXPECT_EQ(arrivals.front().beginFs, Time::fromNs(300).getFs());
  EXPECT_EQ(recorder.strings()[arrivals.front().name], "arrive");
  EXPECT_EQ(arrivals.front().pid, WorkloadProfiler::kFirstPid + 2);
  const std::map<std::string, std::string> arrivalArgs{
      {"bytes", "256"}, {"from GPU", "3"}};
  EXPECT_EQ(argsOf(recorder, arrivals.front()), arrivalArgs);
}

// Two queue pairs complete their messages independently, so the second send
// can arrive first.
TEST_F(WorkloadProfilerTest, MessagesOnOtherQueuePairsPairByQueuePair) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler sender(params(recorder, 0));
  WorkloadProfiler receiver(params(recorder, 1));
  sender.beginRank(Time::fromNs(100));
  receiver.beginRank(Time::fromNs(100));
  const Message first = makeSend(0, 1, 11, 22, 256);
  const Message second = makeSend(0, 1, 12, 23, 256);

  sender.recordSend(first, Time::fromNs(200));
  sender.recordSend(second, Time::fromNs(210));
  receiver.recordArrival(receiveOf(second), Time::fromNs(300));
  receiver.recordArrival(receiveOf(first), Time::fromNs(310));

  const auto sends = eventsOf(recorder, 'S');
  const auto arrivals = eventsOf(recorder, 'F');
  ASSERT_EQ(sends.size(), 2);
  ASSERT_EQ(arrivals.size(), 2);
  EXPECT_NE(sends.front().flowKey, sends.back().flowKey);
  EXPECT_EQ(sends.front().flowKey, arrivals.back().flowKey);
  EXPECT_EQ(sends.back().flowKey, arrivals.front().flowKey);
}

TEST_F(WorkloadProfilerTest, MessagesThatShareEveryKeyFieldPairInOrder) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler sender(params(recorder, 0));
  WorkloadProfiler receiver(params(recorder, 1));
  sender.beginRank(Time::fromNs(100));
  receiver.beginRank(Time::fromNs(100));
  // Two pieces of one message on one queue pair, as a parallel queue pair
  // channel sends them.
  const Message piece = makeSend(0, 1, 11, 22, 256);

  sender.recordSend(piece, Time::fromNs(200));
  sender.recordSend(piece, Time::fromNs(210));
  receiver.recordArrival(receiveOf(piece), Time::fromNs(300));
  receiver.recordArrival(receiveOf(piece), Time::fromNs(310));

  const auto sends = eventsOf(recorder, 'S');
  const auto arrivals = eventsOf(recorder, 'F');
  ASSERT_EQ(sends.size(), 2);
  ASSERT_EQ(arrivals.size(), 2);
  EXPECT_NE(sends[0].flowKey, sends[1].flowKey);
  EXPECT_EQ(sends[0].flowKey, arrivals[0].flowKey);
  EXPECT_EQ(sends[1].flowKey, arrivals[1].flowKey);
}

// A queue pair that enters the error state completes an earlier receive in
// error and a later one that already holds its whole message normally.
TEST_F(
    WorkloadProfilerTest,
    AnArrivalAfterAReceiveCompletedInErrorPairsWithItsOwnSend) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler sender(params(recorder, 0));
  WorkloadProfiler receiver(params(recorder, 1));
  sender.beginRank(Time::fromNs(100));
  receiver.beginRank(Time::fromNs(100));
  const Message piece = makeSend(0, 1, 11, 22, 256);
  Message flushedInError = receiveOf(piece);
  flushedInError.completionStatus = Message::CompletionStatus::FLUSHED_IN_ERROR;
  Message completeFlushed = receiveOf(piece);
  completeFlushed.completionStatus =
      Message::CompletionStatus::COMPLETE_FLUSHED;

  sender.recordSend(piece, Time::fromNs(200));
  sender.recordSend(piece, Time::fromNs(210));
  receiver.recordArrival(flushedInError, Time::fromNs(300));
  receiver.recordArrival(completeFlushed, Time::fromNs(300));

  const auto sends = eventsOf(recorder, 'S');
  const auto arrivals = eventsOf(recorder, 'F');
  ASSERT_EQ(sends.size(), 2);
  ASSERT_EQ(arrivals.size(), 1);
  EXPECT_EQ(arrivals.front().flowKey, sends.back().flowKey);
}

TEST_F(WorkloadProfilerTest, MarkersNeedVerbosityOne) {
  ProfileRecorder recorder(options(0));
  WorkloadProfiler sender(params(recorder, 0));
  sender.beginRank(Time::fromNs(100));

  sender.recordSend(makeSend(0, 1, 11, 22, 256), Time::fromNs(200));

  EXPECT_TRUE(eventsOf(recorder, 'S').empty());
}

TEST_F(WorkloadProfilerTest, AMessageToARankTheProfilerSkipsGetsNoMarker) {
  // Trace rank 3 is rank 0; rank 1, on trace rank 2, is not recorded.
  ProfileRecorder recorder(options(1, {3}));
  WorkloadProfiler sender(params(recorder, 0));
  sender.beginRank(Time::fromNs(100));

  sender.recordSend(makeSend(0, 1, 11, 22, 256), Time::fromNs(200));

  EXPECT_TRUE(eventsOf(recorder, 'S').empty());
}

TEST_F(WorkloadProfilerTest, AMessageAfterTheRankEndedGetsNoMarker) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler sender(params(recorder, 0));
  sender.beginRank(Time::fromNs(100));
  sender.endRank(100, 200, Time::fromNs(200));

  sender.recordSend(makeSend(0, 1, 11, 22, 256), Time::fromNs(300));

  EXPECT_TRUE(eventsOf(recorder, 'S').empty());
}

TEST_F(
    WorkloadProfilerTest,
    AMessageAtTheKernelsEndKeepsItsLaneFromAKernelThatBeginsThen) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler first(params(recorder, 0));
  first.beginRank(Time::fromNs(100));
  first.recordArrival(
      receiveOf(makeSend(1, 0, 22, 11, 256)), Time::fromNs(500));
  first.endRank(100, 500, Time::fromNs(500));
  WorkloadProfiler next(params(recorder, 0, kIteration + 1));

  next.beginRank(Time::fromNs(500));
  next.endRank(500, 600, Time::fromNs(600));

  const auto kernels = eventsOf(recorder, 'X');
  ASSERT_EQ(kernels.size(), 2);
  EXPECT_EQ(kernels.back().tid, 2);
  ASSERT_EQ(recorder.rows().size(), 2);
  EXPECT_EQ(
      recorder.strings()[recorder.rows().back().name], "stream 2 a2a lane 2");
  EXPECT_EQ(
      recorder.rows().back().sortIndex, recorder.rows().front().sortIndex + 1);
}

TEST_F(
    WorkloadProfilerTest,
    AMessageInTheKernelsLastNsKeepsItsLaneFromAKernelThatBeginsThen) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler first(params(recorder, 0));
  first.beginRank(Time::fromNs(100));
  // 0.3 ns before the kernel's end, in the nanosecond the trace writes both
  // at.
  first.recordArrival(
      receiveOf(makeSend(1, 0, 22, 11, 256)),
      Time(Time::fromNs(500).getFs() + 200'000));
  first.endRank(100, 0, Time(Time::fromNs(500).getFs() + 500'000));
  WorkloadProfiler next(params(recorder, 0, kIteration + 1));

  next.beginRank(Time(Time::fromNs(500).getFs() + 800'000));
  next.endRank(0, 0, Time::fromNs(600));

  const auto kernels = eventsOf(recorder, 'X');
  ASSERT_EQ(kernels.size(), 2);
  EXPECT_EQ(kernels.back().tid, 2);
}

TEST_F(
    WorkloadProfilerTest,
    AKernelWrittenWithZeroLengthFromALaterStartKeepsItsLane) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler first(params(recorder, 0));
  first.beginRank(Time::fromNs(100));
  // Reports a start after its lane began, in the nanosecond it ends in.
  first.endRank(500, 500, Time(Time::fromNs(500).getFs() + 500'000));
  WorkloadProfiler next(params(recorder, 0, kIteration + 1));

  next.beginRank(Time(Time::fromNs(500).getFs() + 800'000));
  next.endRank(0, 0, Time::fromNs(600));

  const auto kernels = eventsOf(recorder, 'X');
  ASSERT_EQ(kernels.size(), 2);
  EXPECT_EQ(kernels.front().beginFs, Time::fromNs(500).getFs());
  EXPECT_EQ(kernels.front().endFs, Time::fromNs(500).getFs());
  EXPECT_EQ(kernels.back().tid, 2);
}

TEST_F(
    WorkloadProfilerTest,
    AMessageAtTheKernelsEndKeepsItsLaneAlsoWithoutMarkers) {
  ProfileRecorder recorder(options(0));
  WorkloadProfiler first(params(recorder, 0));
  first.beginRank(Time::fromNs(100));
  first.recordArrival(
      receiveOf(makeSend(1, 0, 22, 11, 256)), Time::fromNs(500));
  first.endRank(100, 500, Time::fromNs(500));
  WorkloadProfiler next(params(recorder, 0, kIteration + 1));

  next.beginRank(Time::fromNs(500));
  next.endRank(500, 600, Time::fromNs(600));

  const auto kernels = eventsOf(recorder, 'X');
  ASSERT_EQ(kernels.size(), 2);
  EXPECT_EQ(kernels.back().tid, 2);
}

TEST_F(
    WorkloadProfilerTest,
    AKernelWithoutAMessageAtItsEndLeavesItsLaneToAKernelThatBeginsThen) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler first(params(recorder, 0));
  first.beginRank(Time::fromNs(100));
  first.recordArrival(
      receiveOf(makeSend(1, 0, 22, 11, 256)), Time::fromNs(400));
  first.endRank(100, 500, Time::fromNs(500));
  WorkloadProfiler next(params(recorder, 0, kIteration + 1));

  next.beginRank(Time::fromNs(500));
  next.endRank(500, 600, Time::fromNs(600));

  const auto kernels = eventsOf(recorder, 'X');
  ASSERT_EQ(kernels.size(), 2);
  EXPECT_EQ(kernels.back().tid, 1);
  EXPECT_EQ(recorder.rows().size(), 1);
}

TEST_F(WorkloadProfilerTest, RowsSortByWorkloadThenKindThenLane) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler first(params(recorder, 0));
  WorkloadProfiler second(params(recorder, 0, kIteration + 1));
  auto laterWorkloadParams = params(recorder, 0);
  laterWorkloadParams.workloadId = kWorkloadId + 1;
  WorkloadProfiler laterWorkload(laterWorkloadParams);

  first.beginRank(Time::fromNs(100));
  second.beginRank(Time::fromNs(100));
  [[maybe_unused]] const auto compute = first.beginCompute(Time::fromNs(100));
  laterWorkload.beginRank(Time::fromNs(100));

  std::map<std::string, int64_t> sortIndices;
  for (const auto& row : recorder.rows()) {
    sortIndices[recorder.strings()[row.name]] = row.sortIndex;
  }
  ASSERT_EQ(sortIndices.size(), 4);
  EXPECT_LT(
      sortIndices.at("stream 1 a2a"), sortIndices.at("stream 2 a2a lane 2"));
  EXPECT_LT(
      sortIndices.at("stream 2 a2a lane 2"),
      sortIndices.at("stream 3 a2a COMPUTE"));
  EXPECT_LT(
      sortIndices.at("stream 3 a2a COMPUTE"), sortIndices.at("stream 4 a2a"));
}

TEST_F(WorkloadProfilerTest, AnOperationsKernelIsNamedForItsKindAndPeer) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler profiler(params(recorder, 0));
  const auto send =
      profiler.beginSend({.peer = 1, .channel = 2}, Time::fromNs(100));
  const auto compute = profiler.beginCompute(Time::fromNs(100));

  profiler.endOp(
      send,
      {.index = 0,
       .queue = 0,
       .message =
           WorkloadProfiler::OpMessage{
               .peer = 1, .channel = 2, .sizeBytes = 64}},
      Time::fromNs(200));
  profiler.endOp(compute, {.index = 1, .queue = 1}, Time::fromNs(200));

  // Rank 1 runs on trace rank 2.
  std::vector<std::string> names;
  for (const auto& kernel : eventsOf(recorder, 'X')) {
    names.emplace_back(recorder.strings()[kernel.name]);
  }
  const std::vector<std::string> expected{
      "ncclSend to GPU 2", "packsim_compute"};
  EXPECT_EQ(names, expected);
}

TEST_F(
    WorkloadProfilerTest,
    AnOperationWhosePeerHasNoAcceleratorNamesThePeerRank) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler profiler(rank1WithoutAcceleratorParams(recorder));
  const auto send =
      profiler.beginSend({.peer = 1, .channel = 0}, Time::fromNs(100));

  profiler.endOp(
      send,
      {.index = 0,
       .queue = 0,
       .message =
           WorkloadProfiler::OpMessage{
               .peer = 1, .channel = 0, .sizeBytes = 64}},
      Time::fromNs(200));

  const auto kernels = eventsOf(recorder, 'X');
  ASSERT_EQ(kernels.size(), 1);
  EXPECT_EQ(recorder.strings()[kernels.front().name], "ncclSend to rank 1");
  ASSERT_EQ(recorder.rows().size(), 1);
  EXPECT_EQ(
      recorder.strings()[recorder.rows().front().name],
      "stream 1 a2a peer rank 1");
}

TEST_F(WorkloadProfilerTest, ASendLeavesItsLaneToTheNextSendOfItsQueuePair) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler profiler(params(recorder, 0));
  const WorkloadProfiler::QueuePair queuePair{.peer = 1, .channel = 0};
  const auto send = profiler.beginSend(queuePair, Time::fromNs(100));
  profiler.endOp(
      send,
      {.index = 0,
       .queue = 0,
       .message =
           WorkloadProfiler::OpMessage{
               .peer = 1, .channel = 0, .sizeBytes = 64}},
      Time::fromNs(500));

  const auto next = profiler.beginSend(queuePair, Time::fromNs(500));

  EXPECT_EQ(next.lane.index, 0);
}

TEST_F(WorkloadProfilerTest, AnArrivalIsAnArriveMarkerOnTheRowOfItsQueuePair) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler sender(params(recorder, 0));
  WorkloadProfiler receiver(params(recorder, 1));
  const Message send = makeSend(0, 1, 11, 22, 256);
  const auto kernel =
      sender.beginSend({.peer = 1, .channel = 0}, Time::fromNs(100));
  sender.recordOpSend(kernel, send, Time::fromNs(100));

  receiver.recordOpArrival(
      {.peer = 0, .channel = 0}, receiveOf(send), Time::fromNs(300));

  const auto sends = eventsOf(recorder, 'S');
  const auto arrivals = eventsOf(recorder, 'F');
  ASSERT_EQ(sends.size(), 1);
  ASSERT_EQ(arrivals.size(), 1);
  EXPECT_EQ(arrivals.front().flowKey, sends.front().flowKey);
  EXPECT_EQ(arrivals.front().beginFs, Time::fromNs(300).getFs());
  // Rank 0 runs on trace rank 3, and rank 1 on trace rank 2.
  EXPECT_EQ(
      rowNameOf(recorder, sends.front().pid, sends.front().tid),
      "stream 1 a2a peer GPU 2");
  EXPECT_EQ(
      rowNameOf(recorder, arrivals.front().pid, arrivals.front().tid),
      "stream 1 a2a peer GPU 3");
}

TEST_F(WorkloadProfilerTest, ASendIsMarkedInTheKernelInProgressAtItsPost) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler profiler(params(recorder, 0));
  const auto earlier =
      profiler.beginSend({.peer = 1, .channel = 0}, Time::fromNs(100));

  profiler.recordOpSend(
      earlier, makeSend(0, 1, 11, 22, 256), Time::fromNs(200));

  const auto sends = eventsOf(recorder, 'S');
  ASSERT_EQ(sends.size(), 1);
  EXPECT_EQ(sends.front().tid, earlier.lane.tid);
  EXPECT_EQ(sends.front().beginFs, Time::fromNs(200).getFs());
}

TEST_F(WorkloadProfilerTest, AnArrivalDuringASendIsOnTheSendsRow) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler profiler(params(recorder, 1));
  const WorkloadProfiler::QueuePair queuePair{.peer = 0, .channel = 0};
  const auto send = profiler.beginSend(queuePair, Time::fromNs(100));

  profiler.recordOpArrival(
      queuePair, receiveOf(makeSend(0, 1, 11, 22, 256)), Time::fromNs(200));

  const auto arrivals = eventsOf(recorder, 'F');
  ASSERT_EQ(arrivals.size(), 1);
  EXPECT_EQ(arrivals.front().tid, send.lane.tid);
  EXPECT_EQ(recorder.rows().size(), 1);
}

TEST_F(WorkloadProfilerTest, AnArrivalNamesTheRowOfItsQueuePairAtVerbosity0) {
  ProfileRecorder recorder(options(0));
  WorkloadProfiler receiver(params(recorder, 1));

  receiver.recordOpArrival(
      {.peer = 0, .channel = 0},
      receiveOf(makeSend(0, 1, 11, 22, 256)),
      Time::fromNs(300));

  EXPECT_TRUE(recorder.events().empty());
  ASSERT_EQ(recorder.rows().size(), 1);
  EXPECT_EQ(
      recorder.strings()[recorder.rows().front().name],
      "stream 1 a2a peer GPU 3");
}

TEST_F(
    WorkloadProfilerTest,
    AnArrivalThatNamesARowHoldsItsFirstLaneUntilTheNextNanosecond) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler profiler(params(recorder, 1));
  const WorkloadProfiler::QueuePair queuePair{.peer = 0, .channel = 0};
  profiler.recordOpArrival(
      queuePair, receiveOf(makeSend(0, 1, 11, 22, 256)), Time::fromNs(300));

  const auto sameNs = profiler.beginSend(queuePair, Time::fromNs(300));
  const auto nextNs = profiler.beginSend(queuePair, Time::fromNs(301));

  EXPECT_EQ(sameNs.lane.index, 1);
  EXPECT_EQ(nextNs.lane.index, 0);
}

TEST_F(
    WorkloadProfilerTest,
    AJoinTakesALaneButRecordsNoInstantBelowVerbosity1) {
  ProfileRecorder recorder(options(0));
  WorkloadProfiler profiler(params(recorder, 0));

  profiler.recordJoin({.index = 3, .queue = 1}, Time::fromNs(100));

  EXPECT_TRUE(recorder.events().empty());
  EXPECT_EQ(recorder.rows().size(), 1);
}

TEST_F(WorkloadProfilerTest, RowsSortByKindThenQueuePairsByPeerThenChannel) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler profiler(phasedParams(recorder));

  // Taken in this order, the rows get tids 1 to 6, in an order that is
  // neither the peers' nor the channels'. Ranks 1 and 3 run on trace ranks 2
  // and 0.
  [[maybe_unused]] const auto toRank1OnChannel1 =
      profiler.beginSend({.peer = 1, .channel = 1}, Time::fromNs(100));
  [[maybe_unused]] const auto toRank3 =
      profiler.beginSend({.peer = 3, .channel = 0}, Time::fromNs(100));
  [[maybe_unused]] const auto toRank1 =
      profiler.beginSend({.peer = 1, .channel = 0}, Time::fromNs(100));
  [[maybe_unused]] const auto compute =
      profiler.beginCompute(Time::fromNs(100));
  [[maybe_unused]] const auto phase = profiler.beginPhase(0, Time::fromNs(100));
  profiler.recordJoin({.index = 5, .queue = 0}, Time::fromNs(100));

  const std::vector<std::string> expected{
      "stream 5 a2a phases",
      "stream 4 a2a COMPUTE",
      "stream 6 a2a JOIN",
      "stream 2 a2a peer GPU 0",
      "stream 3 a2a peer GPU 2",
      "stream 1 a2a peer GPU 2 channel 1"};
  EXPECT_EQ(rowNamesInSortOrder(recorder), expected);
}

TEST_F(WorkloadProfilerTest, AQueuePairWhosePeerHasNoAcceleratorSortsLast) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler profiler(rank1WithoutAcceleratorParams(recorder));

  // Rank 1 runs on no numbered accelerator, and rank 2 on trace rank 1.
  [[maybe_unused]] const auto toRank1 =
      profiler.beginSend({.peer = 1, .channel = 0}, Time::fromNs(100));
  [[maybe_unused]] const auto toRank2 =
      profiler.beginSend({.peer = 2, .channel = 0}, Time::fromNs(100));

  const std::vector<std::string> expected{
      "stream 2 a2a peer GPU 1", "stream 1 a2a peer rank 1"};
  EXPECT_EQ(rowNamesInSortOrder(recorder), expected);
}

TEST_F(
    WorkloadProfilerTest,
    QueuePairSortIndexesFitInt32WhenEveryFieldIsBeyondItsRange) {
  ProfileRecorder recorder(options(1));
  // Rank 1 runs on no numbered accelerator, so its queue pair takes the
  // largest peer value.
  auto lastWorkloadParams = rank1WithoutAcceleratorParams(recorder);
  lastWorkloadParams.workloadId = std::numeric_limits<uint32_t>::max();
  WorkloadProfiler profiler(lastWorkloadParams);
  // More SENDs in progress at once than a sort index has lanes for.
  constexpr uint32_t kSends = 70;

  for (uint32_t send = 0; send < kSends; ++send) {
    [[maybe_unused]] const auto span = profiler.beginSend(
        {.peer = 1, .channel = std::numeric_limits<uint32_t>::max()},
        Time::fromNs(100));
  }

  ASSERT_EQ(recorder.rows().size(), kSends);
  for (const auto& row : recorder.rows()) {
    EXPECT_GE(row.sortIndex, 0) << recorder.strings()[row.name];
    EXPECT_LE(row.sortIndex, std::numeric_limits<int32_t>::max())
        << recorder.strings()[row.name];
  }
}

TEST_F(WorkloadProfilerTest, PhasesRowsFromThe16383rdNamedRowShareASortIndex) {
  // Phase p is on the (p + 1)th row that phases name, "row p".
  constexpr uint32_t kNamedRows = 16'384;
  const auto workCfg = makeWorkloadWithARowPerPhase(kNamedRows);
  ProfileRecorder recorder(options(1));
  WorkloadProfiler profiler(paramsOf(recorder, workCfg, 0, kIteration));

  for (uint32_t phase = kNamedRows - 3; phase < kNamedRows; ++phase) {
    [[maybe_unused]] const auto span =
        profiler.beginPhase(phase, Time::fromNs(100));
  }

  std::map<std::string, int64_t> sortIndices;
  for (const auto& row : recorder.rows()) {
    sortIndices[recorder.strings()[row.name]] = row.sortIndex;
  }
  ASSERT_EQ(sortIndices.size(), 3);
  EXPECT_LT(
      sortIndices.at("stream 1 a2a phases row 16381"),
      sortIndices.at("stream 2 a2a phases row 16382"));
  EXPECT_EQ(
      sortIndices.at("stream 2 a2a phases row 16382"),
      sortIndices.at("stream 3 a2a phases row 16383"));
}

TEST_F(WorkloadProfilerTest, AComputeOfAPhaseIsNamedAfterThePhaseAndCarriesIt) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler profiler(phasedParams(recorder));
  // "wave 2 experts".
  constexpr uint32_t kExperts = 3;
  const auto compute = profiler.beginCompute(Time::fromNs(100));

  profiler.endOp(
      compute, {.index = 2, .queue = 0, .phase = kExperts}, Time::fromNs(200));

  const auto kernels = eventsOf(recorder, 'X');
  ASSERT_EQ(kernels.size(), 1);
  EXPECT_EQ(
      recorder.strings()[kernels.front().name],
      "packsim_compute wave 2 experts");
  EXPECT_EQ(
      argsOf(recorder, kernels.front()).at("PackSim phase"), "wave 2 experts");
}

TEST_F(WorkloadProfilerTest, AJoinOfAPhaseCarriesThePhase) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler profiler(phasedParams(recorder));
  // "combine".
  constexpr uint32_t kCombine = 1;

  profiler.recordJoin(
      {.index = 4, .queue = 0, .phase = kCombine}, Time::fromNs(100));

  const auto joins = eventsOf(recorder, 'i');
  ASSERT_EQ(joins.size(), 1);
  EXPECT_EQ(argsOf(recorder, joins.front()).at("PackSim phase"), "combine");
}

TEST_F(WorkloadProfilerTest, ASendOfAPhaseIsNamedAfterThePhaseAndCarriesIt) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler profiler(phasedParams(recorder));
  // "wave 1 dispatch".
  constexpr uint32_t kDispatch = 2;
  const auto send =
      profiler.beginSend({.peer = 1, .channel = 0}, Time::fromNs(100));

  profiler.endOp(
      send,
      {.index = 0,
       .queue = 0,
       .message =
           WorkloadProfiler::OpMessage{
               .peer = 1, .channel = 0, .sizeBytes = 64},
       .phase = kDispatch},
      Time::fromNs(200));

  const auto kernels = eventsOf(recorder, 'X');
  ASSERT_EQ(kernels.size(), 1);
  EXPECT_EQ(
      recorder.strings()[kernels.front().name], "ncclSend wave 1 dispatch");
  EXPECT_EQ(
      argsOf(recorder, kernels.front()).at("PackSim phase"), "wave 1 dispatch");
}

TEST_F(WorkloadProfilerTest, APhaseIsAnAnnotationSpanOnThePhasesRow) {
  ProfileRecorder recorder(options(0));
  WorkloadProfiler profiler(phasedParams(recorder));
  // "wave 1 dispatch", which names no row.
  constexpr uint32_t kDispatch = 2;
  const auto span = profiler.beginPhase(kDispatch, Time::fromNs(100));

  profiler.endPhase(span, kDispatch, Time::fromNs(300));

  // Recorded at verbosity 0, as the kernels are.
  const auto spans = eventsOf(recorder, 'X');
  ASSERT_EQ(spans.size(), 1);
  const ProfileEvent& phase = spans.front();
  EXPECT_EQ(recorder.strings()[phase.name], "wave 1 dispatch");
  EXPECT_EQ(recorder.strings()[phase.category], "gpu_user_annotation");
  // HTA counts an event with a "stream" arg as a GPU kernel.
  const auto args = argsOf(recorder, phase);
  EXPECT_EQ(args.at("device"), "3");
  EXPECT_FALSE(args.contains("stream"));
  EXPECT_FALSE(args.contains("correlation"));
  EXPECT_EQ(phase.beginFs, Time::fromNs(100).getFs());
  EXPECT_EQ(phase.endFs, Time::fromNs(300).getFs());
  ASSERT_EQ(recorder.rows().size(), 1);
  EXPECT_EQ(phase.tid, recorder.rows().front().tid);
  EXPECT_EQ(
      recorder.strings()[recorder.rows().front().name], "stream 1 a2a phases");
}

TEST_F(WorkloadProfilerTest, PhasesThatNameARowShareIt) {
  ProfileRecorder recorder(options(0));
  WorkloadProfiler profiler(phasedParams(recorder));
  // "wave 1 experts" and "wave 1 combine" name the row "wave 1".
  constexpr uint32_t kExperts = 6;
  constexpr uint32_t kCombine = 5;
  const auto experts = profiler.beginPhase(kExperts, Time::fromNs(100));
  profiler.endPhase(experts, kExperts, Time::fromNs(200));

  const auto combine = profiler.beginPhase(kCombine, Time::fromNs(200));
  profiler.endPhase(combine, kCombine, Time::fromNs(300));

  const auto spans = eventsOf(recorder, 'X');
  ASSERT_EQ(spans.size(), 2);
  EXPECT_EQ(spans[0].tid, spans[1].tid);
  const std::vector<std::string> expected{"stream 1 a2a phases wave 1"};
  EXPECT_EQ(rowNamesInSortOrder(recorder), expected);
}

TEST_F(WorkloadProfilerTest, APhaseThatOverlapsAnotherOfItsRowTakesALaneOfIt) {
  ProfileRecorder recorder(options(0));
  WorkloadProfiler profiler(phasedParams(recorder));
  // "wave 1 combine" is in progress when "wave 1 experts", of the same row,
  // begins.
  constexpr uint32_t kCombine = 5;
  constexpr uint32_t kExperts = 6;
  [[maybe_unused]] const auto combine =
      profiler.beginPhase(kCombine, Time::fromNs(100));

  [[maybe_unused]] const auto experts =
      profiler.beginPhase(kExperts, Time::fromNs(200));

  const std::vector<std::string> expected{
      "stream 1 a2a phases wave 1", "stream 2 a2a phases wave 1 lane 2"};
  EXPECT_EQ(rowNamesInSortOrder(recorder), expected);
}

TEST_F(
    WorkloadProfilerTest,
    NamedPhaseRowsSortAfterThePhasesRowInWorkloadOrder) {
  ProfileRecorder recorder(options(0));
  WorkloadProfiler profiler(phasedParams(recorder));
  // Taken in this order, the rows get tids 1 to 3: "wave 1", the workload's
  // phases row, then "wave 2", which the workload names before "wave 1".
  constexpr uint32_t kWave1Combine = 5;
  constexpr uint32_t kDispatch = 0;
  constexpr uint32_t kWave2Combine = 4;

  [[maybe_unused]] const auto wave1 =
      profiler.beginPhase(kWave1Combine, Time::fromNs(100));
  [[maybe_unused]] const auto dispatch =
      profiler.beginPhase(kDispatch, Time::fromNs(100));
  [[maybe_unused]] const auto wave2 =
      profiler.beginPhase(kWave2Combine, Time::fromNs(100));

  const std::vector<std::string> expected{
      "stream 2 a2a phases",
      "stream 3 a2a phases wave 2",
      "stream 1 a2a phases wave 1"};
  EXPECT_EQ(rowNamesInSortOrder(recorder), expected);
}

} // namespace packsim
