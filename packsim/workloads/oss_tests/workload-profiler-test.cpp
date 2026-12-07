/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/workloads/rank/workload-profiler.h"

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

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
    return {
        .recorder = recorder,
        .deviceRanks = *deviceRanks_,
        .workCfg = workCfg_,
        .workloadId = kWorkloadId,
        .rank = rank,
        .traceRank = kNumRanks - 1 - rank,
        .iteration = iteration};
  }

  const packsim::workload::thrift::Workload workCfg_ = makeWorkload();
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
  WorkloadProfiler profiler(
      {.recorder = recorder,
       .deviceRanks = *deviceRanks_,
       .workCfg = workCfg,
       .workloadId = kWorkloadId,
       .rank = 0,
       .traceRank = 3,
       .iteration = kIteration});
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
  [[maybe_unused]] const auto send =
      first.beginOp(WorkloadProfileRow::SEND, Time::fromNs(100));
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
      sortIndices.at("stream 3 a2a SEND"));
  EXPECT_LT(
      sortIndices.at("stream 3 a2a SEND"), sortIndices.at("stream 4 a2a"));
}

TEST_F(WorkloadProfilerTest, AnOperationsKernelIsNamedForItsKindAndPeer) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler profiler(params(recorder, 0));
  const auto send =
      profiler.beginOp(WorkloadProfileRow::SEND, Time::fromNs(100));
  const auto recv =
      profiler.beginOp(WorkloadProfileRow::RECV, Time::fromNs(100));
  const auto compute =
      profiler.beginOp(WorkloadProfileRow::COMPUTE, Time::fromNs(100));

  profiler.endOp(
      send,
      {.index = 0,
       .queue = 0,
       .message =
           WorkloadProfiler::OpMessage{
               .peer = 1, .channel = 2, .sizeBytes = 64}},
      Time::fromNs(200));
  profiler.endOp(
      recv,
      {.index = 1,
       .queue = 1,
       .message =
           WorkloadProfiler::OpMessage{
               .peer = 1, .channel = 2, .sizeBytes = 64}},
      Time::fromNs(200));
  profiler.endOp(compute, {.index = 2, .queue = 2}, Time::fromNs(200));

  // Rank 1 runs on trace rank 2.
  std::vector<std::string> names;
  for (const auto& kernel : eventsOf(recorder, 'X')) {
    names.emplace_back(recorder.strings()[kernel.name]);
  }
  const std::vector<std::string> expected{
      "ncclSend to GPU 2", "ncclRecv from GPU 2", "packsim_compute"};
  EXPECT_EQ(names, expected);
}

TEST_F(
    WorkloadProfilerTest,
    AnOperationWhosePeerHasNoAcceleratorNamesThePeerRank) {
  auto workCfg = makeWorkload();
  workCfg.rankToId()->erase(1);
  ProfileRecorder recorder(options(1));
  WorkloadProfiler profiler(
      {.recorder = recorder,
       .deviceRanks = *deviceRanks_,
       .workCfg = workCfg,
       .workloadId = kWorkloadId,
       .rank = 0,
       .traceRank = 3,
       .iteration = kIteration});
  const auto send =
      profiler.beginOp(WorkloadProfileRow::SEND, Time::fromNs(100));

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
}

TEST_F(WorkloadProfilerTest, ARecvKeepsItsLaneBusyAtItsEndAndASendDoesNot) {
  ProfileRecorder recorder(options(1));
  WorkloadProfiler profiler(params(recorder, 0));
  const WorkloadProfiler::Op message{
      .index = 0,
      .queue = 0,
      .message = WorkloadProfiler::OpMessage{
          .peer = 1, .channel = 0, .sizeBytes = 64}};
  const auto recv =
      profiler.beginOp(WorkloadProfileRow::RECV, Time::fromNs(100));
  const auto send =
      profiler.beginOp(WorkloadProfileRow::SEND, Time::fromNs(100));
  profiler.endOp(recv, message, Time::fromNs(500));
  profiler.endOp(send, message, Time::fromNs(500));

  const auto nextRecv =
      profiler.beginOp(WorkloadProfileRow::RECV, Time::fromNs(500));
  const auto nextSend =
      profiler.beginOp(WorkloadProfileRow::SEND, Time::fromNs(500));

  EXPECT_EQ(nextRecv.lane.index, 1);
  EXPECT_EQ(nextSend.lane.index, 0);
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

} // namespace packsim
