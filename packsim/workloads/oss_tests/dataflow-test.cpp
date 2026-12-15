/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <map>
#include <memory>
#include <numeric>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "packsim/if/gen-cpp2/workload_types.h"
#include "packsim/kernel/profile-device-ranks.h"
#include "packsim/kernel/profile-recorder.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/transport/transport.h"
#include "packsim/workloads/dataflow.h"
#include "packsim/workloads/oss_tests/rank-harness.h"
#include "packsim/workloads/rank/workload-profiler.h"
#include "packsim/workloads/rank/workload-rank.h"

namespace wt = packsim::workload::thrift;

using ::testing::ElementsAre;
using ::testing::HasSubstr;
using ::testing::IsEmpty;
using ::testing::Ne;
using ::testing::Pair;
using ::testing::ThrowsMessage;
using ::testing::UnorderedElementsAre;

namespace packsim {

namespace {

constexpr uint32_t kMessageBytes = 1000;
constexpr uint64_t kComputeNs = 5000;
constexpr uint64_t kStartDelayNs = 3000;
// Longer than the harness takes to deliver and acknowledge several messages of
// kMessageBytes on one queue pair.
constexpr uint64_t kLateAckNs = 10000;

wt::DataflowOp makeOp(
    const wt::DataflowOpKind kind,
    const uint32_t queue,
    const std::vector<uint32_t>& deps) {
  wt::DataflowOp op;
  op.kind() = kind;
  op.queue() = queue;
  op.deps() = deps;
  return op;
}

// A RECV of kMessageBytes from an ABSOLUTE peer on channel 0.
wt::DataflowOp recvOp(
    const uint32_t peer,
    const uint32_t queue,
    const std::vector<uint32_t>& deps = {}) {
  auto op = makeOp(wt::DataflowOpKind::RECV, queue, deps);
  op.peer() = peer;
  op.sizeBytes() = kMessageBytes;
  return op;
}

// A SEND of kMessageBytes to an ABSOLUTE peer on channel 0.
wt::DataflowOp sendOp(
    const uint32_t peer,
    const uint32_t queue,
    const std::vector<uint32_t>& deps = {}) {
  auto op = makeOp(wt::DataflowOpKind::SEND, queue, deps);
  op.peer() = peer;
  op.sizeBytes() = kMessageBytes;
  return op;
}

wt::DataflowOp computeOp(
    const uint64_t durationNs,
    const uint32_t queue,
    const std::vector<uint32_t>& deps = {}) {
  auto op = makeOp(wt::DataflowOpKind::COMPUTE, queue, deps);
  op.durationNs() = durationNs;
  return op;
}

wt::DataflowOp withChannel(wt::DataflowOp op, const uint32_t channel) {
  op.channel() = channel;
  return op;
}

wt::DataflowOp withPhase(wt::DataflowOp op, const uint32_t phase) {
  op.phase() = phase;
  return op;
}

// Phases named `names`, in order, on the workload's phases row.
std::vector<wt::DataflowPhase> phasesNamed(
    const std::vector<std::string>& names) {
  std::vector<wt::DataflowPhase> phases;
  phases.reserve(names.size());
  for (const auto& name : names) {
    phases.emplace_back().name() = name;
  }
  return phases;
}

wt::DataflowOp withPeerMode(
    wt::DataflowOp op,
    const wt::DataflowPeerMode mode) {
  op.peerMode() = mode;
  return op;
}

wt::DataflowOp withQueueWait(
    wt::DataflowOp op,
    const wt::DataflowQueueWait queueWait) {
  op.queueWait() = queueWait;
  return op;
}

wt::DataflowProgram makeProgram(std::vector<wt::DataflowOp> ops) {
  wt::DataflowProgram program;
  program.ops() = std::move(ops);
  return program;
}

wt::Workload makeWorkload(
    std::vector<wt::DataflowProgram> programs,
    std::vector<uint32_t> rankPrograms) {
  wt::Workload w;
  w.name() = "Dataflow";
  w.workloadId() = 0;
  w.numEndpoints() = static_cast<uint32_t>(rankPrograms.size());
  wt::Dataflow dataflow;
  dataflow.programs() = std::move(programs);
  dataflow.rankPrograms() = std::move(rankPrograms);
  w.config()->dataflow() = std::move(dataflow);
  return w;
}

// One program per rank: rank i runs programs[i].
wt::Workload makeWorkload(std::vector<wt::DataflowProgram> programs) {
  std::vector<uint32_t> rankPrograms(programs.size());
  std::iota(rankPrograms.begin(), rankPrograms.end(), 0);
  return makeWorkload(std::move(programs), std::move(rankPrograms));
}

wt::QPNPair makeQpnPair(const uint32_t local, const uint32_t remote) {
  wt::QPNPair pair;
  pair.local() = local;
  pair.remote() = remote;
  return pair;
}

// A recorded event, with its name and the name of its row.
struct TraceEvent {
  std::string name;
  std::string row;
  std::string category;
  ProfileEvent event;
};

// The events of `recorder` whose phase is `phase`, in the order recorded.
std::vector<TraceEvent> traceEventsOf(
    const ProfileRecorder& recorder,
    const char phase) {
  std::map<std::pair<uint32_t, uint32_t>, std::string> rowNames;
  for (const auto& row : recorder.rows()) {
    rowNames[{row.pid, row.tid}] = recorder.strings()[row.name];
  }
  std::vector<TraceEvent> events;
  for (const auto& event : recorder.events()) {
    if (event.phase == phase) {
      events.emplace_back(
          TraceEvent{
              .name = recorder.strings()[event.name],
              .row = rowNames[{event.pid, event.tid}],
              .category = recorder.strings()[event.category],
              .event = event});
    }
  }
  return events;
}

// `row` without its leading "stream <tid> ", e.g. "Dataflow COMPUTE".
std::string withoutTid(const std::string& row) {
  return row.substr(row.find(' ', row.find(' ') + 1) + 1);
}

// Whether `event` is the span of a phase, on a lane of a phases row.
bool isPhaseSpan(const TraceEvent& event) {
  return event.category == "gpu_user_annotation";
}

// By trace rank and name, the begin and end in femtoseconds of each complete
// event of one kind, e.g. {1, "dispatch"} for rank 1's span of phase
// "dispatch".
using SpanTimes =
    std::map<std::pair<uint32_t, std::string>, std::pair<uint64_t, uint64_t>>;

// The times of the phase spans and of the kernels of a profiler trace, and the
// time of each message's arrival, by the receiver's trace rank.
struct TraceTimes {
  SpanTimes phases;
  SpanTimes kernels;
  std::multimap<uint32_t, uint64_t> arrivals;
};

TraceTimes traceTimesOf(const ProfileRecorder& recorder) {
  TraceTimes times;
  for (const auto& event : traceEventsOf(recorder, 'X')) {
    auto& spans = isPhaseSpan(event) ? times.phases : times.kernels;
    spans[{event.event.pid - WorkloadProfiler::kFirstPid, event.name}] = {
        event.event.beginFs, event.event.endFs};
  }
  for (const auto& arrival : traceEventsOf(recorder, 'F')) {
    times.arrivals.emplace(
        arrival.event.pid - WorkloadProfiler::kFirstPid, arrival.event.beginFs);
  }
  return times;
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

} // namespace

class DataflowTest : public WorkloadRankTestHarness, public ::testing::Test {
 protected:
  struct SentMessage {
    uint32_t dstRank{0};
    uint32_t localQpn{0};
    uint64_t timeNs{0};
  };

  void sendMessage(Message* msg) override {
    sentBy_[msg->srcRank].emplace_back(
        SentMessage{
            .dstRank = msg->dstRank,
            .localQpn = msg->localQPN,
            .timeNs = simCtx_.nowNs()});
    WorkloadRankTestHarness::sendMessage(msg);
  }

  void setWorkload(wt::Workload w) {
    workCfg_ = std::move(w);
    sentBy_.assign(*workCfg_.numEndpoints(), {});
  }

  // Rank 0 sends one message to rank 1.
  void setPair() {
    setWorkload(makeWorkload(
        {makeProgram({sendOp(1, 0)}), makeProgram({recvOp(0, 0)})}));
  }

  wt::DataflowOp& opOf(const uint32_t program, const uint32_t op) {
    return workCfg_.config()->dataflow()->programs()->at(program).ops()->at(op);
  }

  void expectRunRejects(const std::string& message) {
    EXPECT_THAT(
        [&]() { run(); },
        ThrowsMessage<std::invalid_argument>(HasSubstr(message)));
  }

  void expectCheckRejects(const std::string& message) {
    EXPECT_THAT(
        [&]() { DataflowRank::checkWorkload(workCfg_); },
        ThrowsMessage<std::invalid_argument>(HasSubstr(message)));
  }

  // Give the harness's context a profiler at verbosity 1 that numbers the
  // accelerators of the ranks as the simulation does: the harness runs rank r
  // on the accelerator [r] (populateRankToId), whose trace rank is then r.
  void addProfiler() {
    std::vector<std::vector<uint32_t>> deviceIds;
    for (uint32_t rank = 0; rank < *workCfg_.numEndpoints(); ++rank) {
      deviceIds.emplace_back(/*count=*/1, rank);
    }
    simCtx_.profiler = std::make_unique<ProfileRecorder>(ProfileRecorderOptions{
        .verbosity = 1,
        .deviceRanks =
            std::make_shared<const ProfileDeviceRanks>(std::move(deviceIds))});
  }

  // Rank 0 computes, then sends to rank 1; rank 1 receives, joins and
  // computes.
  void setComputeSendRecvJoin() {
    setWorkload(makeWorkload(
        {makeProgram({computeOp(kComputeNs, 0), sendOp(1, 0, {0})}),
         makeProgram(
             {recvOp(0, 0),
              makeOp(wt::DataflowOpKind::JOIN, 1, {0}),
              computeOp(kComputeNs, 0, {1})})}));
  }

  // In phase "dispatch" rank 0 sends to rank 1; in "experts" rank 1 computes
  // on what arrived; in "combine" rank 1 sends the result back to rank 0.
  void setPhasedExchange() {
    auto w = makeWorkload(
        {makeProgram({withPhase(sendOp(1, 0), 0), withPhase(recvOp(1, 1), 2)}),
         makeProgram(
             {withPhase(recvOp(0, 0), 0),
              withPhase(computeOp(kComputeNs, 1, {0}), 1),
              withPhase(sendOp(0, 2, {1}), 2)})});
    w.config()->dataflow()->phases() =
        phasesNamed({"dispatch", "experts", "combine"});
    setWorkload(std::move(w));
  }

  // Rank 1's phase "experts" holds its RECV and a COMPUTE that runs after a
  // COMPUTE of phase "router", which runs after the RECV.
  void setPhaseOfAReceiveAndALaterCompute() {
    auto w = makeWorkload(
        {makeProgram({sendOp(1, 0)}),
         makeProgram(
             {withPhase(recvOp(0, 0), 0),
              withPhase(computeOp(kComputeNs, 1, {0}), 1),
              withPhase(computeOp(kComputeNs, 1, {1}), 0)})});
    w.config()->dataflow()->phases() = phasesNamed({"experts", "router"});
    setWorkload(std::move(w));
  }

  // The ranks that rank sent messages to, in the order it sent them.
  std::vector<uint32_t> dstRanksSentBy(const uint32_t rank) const {
    std::vector<uint32_t> dstRanks;
    for (const auto& msg : sentBy_.at(rank)) {
      dstRanks.emplace_back(msg.dstRank);
    }
    return dstRanks;
  }

  // Messages each rank has sent, in the order it sent them.
  std::vector<std::vector<SentMessage>> sentBy_;
};

TEST_F(DataflowTest, MessageBetweenTwoRanksCompletesBoth) {
  setPair();
  run();
  validateStats();
  EXPECT_EQ(ranks_.at(0)->getExpectedBytes(), 0U);
  EXPECT_EQ(ranks_.at(1)->getExpectedBytes(), kMessageBytes);
}

TEST_F(DataflowTest, SharedRingProgramSendsToTheNextRank) {
  constexpr uint32_t kNumRanks = 8;
  const auto left = [](wt::DataflowOp op) {
    op.peer() = kNumRanks - 1;
    return withPeerMode(std::move(op), wt::DataflowPeerMode::RELATIVE);
  };
  const auto right = [](wt::DataflowOp op) {
    op.peer() = 1;
    return withPeerMode(std::move(op), wt::DataflowPeerMode::RELATIVE);
  };
  // Each rank sends one piece and forwards the piece it receives first.
  setWorkload(makeWorkload(
      {makeProgram(
          {left(recvOp(0, 0)),
           right(sendOp(0, 1)),
           left(recvOp(0, 0)),
           right(sendOp(0, 1, {0}))})},
      std::vector<uint32_t>(kNumRanks, 0)));
  run();
  validateStats();
  for (uint32_t rank = 0; rank < kNumRanks; ++rank) {
    ASSERT_EQ(sentBy_.at(rank).size(), 2U) << "rank " << rank;
    for (const auto& msg : sentBy_.at(rank)) {
      EXPECT_EQ(msg.dstRank, (rank + 1) % kNumRanks) << "rank " << rank;
    }
  }
}

TEST_F(DataflowTest, GroupRelativePeersStayInTheGroup) {
  constexpr uint32_t kNumRanks = 8;
  constexpr uint32_t kGroupSize = 4;
  auto recv = withPeerMode(recvOp(0, 0), wt::DataflowPeerMode::GROUP_RELATIVE);
  recv.peer() = kGroupSize - 1;
  auto send = withPeerMode(sendOp(0, 1), wt::DataflowPeerMode::GROUP_RELATIVE);
  send.peer() = 1;
  auto program = makeProgram({recv, send});
  program.groupSize() = kGroupSize;
  setWorkload(
      makeWorkload({std::move(program)}, std::vector<uint32_t>(kNumRanks, 0)));
  run();
  validateStats();
  for (uint32_t rank = 0; rank < kNumRanks; ++rank) {
    const uint32_t base = rank - rank % kGroupSize;
    ASSERT_EQ(sentBy_.at(rank).size(), 1U) << "rank " << rank;
    EXPECT_EQ(
        sentBy_.at(rank).at(0).dstRank, base + (rank - base + 1) % kGroupSize)
        << "rank " << rank;
  }
}

TEST_F(DataflowTest, OperationWaitsForTheOperationAheadOfItInItsQueue) {
  // Operation 2 has no dependencies, but operation 1 ahead of it in queue 0
  // waits for the COMPUTE.
  setWorkload(makeWorkload(
      {makeProgram({computeOp(kComputeNs, 1), sendOp(1, 0, {0}), sendOp(1, 0)}),
       makeProgram({recvOp(0, 0), recvOp(0, 0)})}));
  run();
  validateStats();
  ASSERT_EQ(sentBy_.at(0).size(), 2U);
  EXPECT_EQ(sentBy_.at(0).at(0).timeNs, kComputeNs);
  EXPECT_EQ(sentBy_.at(0).at(1).timeNs, kComputeNs);
}

TEST_F(DataflowTest, QueuesIssueIndependently) {
  // As above, but operation 2 has a queue and channel of its own.
  setWorkload(makeWorkload(
      {makeProgram(
           {computeOp(kComputeNs, 1),
            sendOp(1, 0, {0}),
            withChannel(sendOp(1, 2), 1)}),
       makeProgram({recvOp(0, 0), withChannel(recvOp(0, 0), 1)})}));
  run();
  validateStats();
  ASSERT_EQ(sentBy_.at(0).size(), 2U);
  EXPECT_EQ(sentBy_.at(0).at(0).timeNs, 0U);
  EXPECT_EQ(sentBy_.at(0).at(1).timeNs, kComputeNs);
}

TEST_F(DataflowTest, QueuesReadyAtTheStartIssueInAscendingOrder) {
  // Queue 0 holds the SEND to rank 2, queue 1 the one to rank 3, and queue 2
  // the one to rank 1.
  setWorkload(makeWorkload(
      {makeProgram({sendOp(1, 2), sendOp(2, 0), sendOp(3, 1)}),
       makeProgram({recvOp(0, 0)}),
       makeProgram({recvOp(0, 0)}),
       makeProgram({recvOp(0, 0)})}));
  run();
  validateStats();
  EXPECT_THAT(dstRanksSentBy(0), ElementsAre(2U, 3U, 1U));
}

TEST_F(DataflowTest, QueuesFreedByOneOperationIssueInProgramOrder) {
  // The RECV frees the SEND to rank 3 in queue 2 and then the SEND to rank 2
  // in queue 1.
  setWorkload(makeWorkload(
      {makeProgram({recvOp(1, 0), sendOp(3, 2, {0}), sendOp(2, 1, {0})}),
       makeProgram({sendOp(0, 0)}),
       makeProgram({recvOp(0, 0)}),
       makeProgram({recvOp(0, 0)})}));
  run();
  validateStats();
  EXPECT_THAT(dstRanksSentBy(0), ElementsAre(3U, 2U));
}

TEST_F(DataflowTest, QueueWaitAllWaitsForEarlierOperationsOfTheQueue) {
  setWorkload(makeWorkload(
      {makeProgram(
           {sendOp(1, 0),
            withQueueWait(sendOp(1, 0), wt::DataflowQueueWait::ALL)}),
       makeProgram({recvOp(0, 0), recvOp(0, 0)})}));
  run();
  validateStats();
  ASSERT_EQ(sentBy_.at(0).size(), 2U);
  // The second SEND waits for the first one's acknowledgement.
  EXPECT_GT(sentBy_.at(0).at(1).timeNs, sentBy_.at(0).at(0).timeNs);
}

TEST_F(DataflowTest, QueueWaitRecvsWaitsForAnEarlierRecv) {
  // Rank 1 answers only after rank 0's message, sent after the COMPUTE, has
  // arrived. The two messages use channel 0 in opposite directions.
  setWorkload(makeWorkload(
      {makeProgram({computeOp(kComputeNs, 0), sendOp(1, 0, {0}), recvOp(1, 1)}),
       makeProgram(
           {recvOp(0, 0),
            withQueueWait(sendOp(0, 0), wt::DataflowQueueWait::RECVS)})}));
  run();
  validateStats();
  ASSERT_EQ(sentBy_.at(1).size(), 1U);
  EXPECT_GT(sentBy_.at(1).at(0).timeNs, kComputeNs);
}

TEST_F(DataflowTest, QueueWaitRecvsDoesNotWaitForAnEarlierSend) {
  setWorkload(makeWorkload(
      {makeProgram(
           {sendOp(1, 0),
            withQueueWait(sendOp(1, 0), wt::DataflowQueueWait::RECVS)}),
       makeProgram({recvOp(0, 0), recvOp(0, 0)})}));
  run();
  validateStats();
  ASSERT_EQ(sentBy_.at(0).size(), 2U);
  EXPECT_EQ(sentBy_.at(0).at(1).timeNs, sentBy_.at(0).at(0).timeNs);
}

TEST_F(DataflowTest, FenceHoldsBackLaterOperationsOfTheQueue) {
  auto fenced = sendOp(1, 0);
  fenced.fence() = true;
  setWorkload(makeWorkload(
      {makeProgram({fenced, sendOp(1, 0)}),
       makeProgram({recvOp(0, 0), recvOp(0, 0)})}));
  run();
  validateStats();
  ASSERT_EQ(sentBy_.at(0).size(), 2U);
  EXPECT_GT(sentBy_.at(0).at(1).timeNs, sentBy_.at(0).at(0).timeNs);
}

TEST_F(DataflowTest, ComputeDelaysItsDependentsByItsDuration) {
  setWorkload(makeWorkload(
      {makeProgram({computeOp(kComputeNs, 0), sendOp(1, 1, {0})}),
       makeProgram({recvOp(0, 0)})}));
  run();
  validateStats();
  ASSERT_EQ(sentBy_.at(0).size(), 1U);
  EXPECT_EQ(sentBy_.at(0).at(0).timeNs, kComputeNs);
}

TEST_F(DataflowTest, JoinCompletesWhenItsLastDependencyCompletes) {
  setWorkload(makeWorkload(
      {makeProgram(
           {computeOp(kComputeNs / 2, 0),
            computeOp(kComputeNs, 1),
            makeOp(wt::DataflowOpKind::JOIN, 2, {0, 1}),
            sendOp(1, 3, {2})}),
       makeProgram({recvOp(0, 0)})}));
  run();
  validateStats();
  ASSERT_EQ(sentBy_.at(0).size(), 1U);
  EXPECT_EQ(sentBy_.at(0).at(0).timeNs, kComputeNs);
}

TEST_F(DataflowTest, StartDelayHoldsSendsButNotRecvs) {
  // Rank 0's message reaches rank 1 during rank 1's start delay; the harness
  // throws if no receive is posted for it.
  setWorkload(makeWorkload(
      {makeProgram({sendOp(1, 0), recvOp(1, 1)}),
       makeProgram({recvOp(0, 0), sendOp(0, 1)})}));
  workCfg_.explicitStaggeredStartTimeNs() = {0, kStartDelayNs};
  run();
  validateStats();
  ASSERT_EQ(sentBy_.at(1).size(), 1U);
  EXPECT_EQ(sentBy_.at(1).at(0).timeNs, kStartDelayNs);
  EXPECT_EQ(*ranks_.at(1)->getThriftResult().startTimeNs(), kStartDelayNs);
}

TEST_F(DataflowTest, RankWithoutOperationsCompletesAtItsStart) {
  setWorkload(makeWorkload(
      {makeProgram({sendOp(1, 0)}),
       makeProgram({recvOp(0, 0)}),
       makeProgram({})}));
  workCfg_.explicitStaggeredStartTimeNs() = {0, 0, kStartDelayNs};
  run();
  validateStats();
  const auto result = ranks_.at(2)->getThriftResult();
  EXPECT_EQ(*result.startTimeNs(), kStartDelayNs);
  EXPECT_EQ(*result.endTimeNs(), kStartDelayNs);
}

TEST_F(DataflowTest, RankPairGetsQueuePairsUpToItsHighestChannelPlusNotify) {
  // Ranks 0 and 1 use channels 0 and 2, so their pair gets data queue pairs
  // 0, 1 and 2 and the notify queue pair; rank 2 exchanges nothing.
  setWorkload(makeWorkload(
      {makeProgram(
           {withChannel(sendOp(1, 0), 2), withChannel(recvOp(1, 1), 0)}),
       makeProgram(
           {withChannel(recvOp(0, 0), 2), withChannel(sendOp(0, 1), 0)}),
       makeProgram({})}));
  run();
  validateStats();
  EXPECT_EQ(workCfg_.qpnPairMap()->at(0).at(1).size(), 4U);
  EXPECT_EQ(workCfg_.qpnPairMap()->at(1).at(0).size(), 4U);
  EXPECT_FALSE(workCfg_.qpnPairMap()->contains(2));
}

TEST_F(DataflowTest, ChannelsUseDistinctQueuePairs) {
  setWorkload(makeWorkload(
      {makeProgram({sendOp(1, 0), withChannel(sendOp(1, 1), 1)}),
       makeProgram({recvOp(0, 0), withChannel(recvOp(0, 0), 1)})}));
  run();
  validateStats();
  ASSERT_EQ(sentBy_.at(0).size(), 2U);
  EXPECT_NE(sentBy_.at(0).at(0).localQpn, sentBy_.at(0).at(1).localQpn);
}

// A DataflowTest that records the connection message id of every receive a
// rank posts.
class DataflowPostedReceivesTest : public DataflowTest {
 protected:
  void recvMessage(Message* msg) override {
    postedIds_.emplace_back(msg->connectionMessageId);
    DataflowTest::recvMessage(msg);
  }

  // The connection message ids of the posted receives, in posting order.
  std::vector<uint32_t> postedIds_;
};

TEST_F(DataflowPostedReceivesTest, RanksPostNoNotifyReceive) {
  // The pair gets a notify queue pair, but neither rank posts a receive on it:
  // rank 1's RECV is the only receive of the run.
  setPair();

  run();

  validateStats();
  EXPECT_THAT(postedIds_, ElementsAre(Ne(kNotifyConnectionMessageId)));
}

TEST_F(DataflowTest, GetChannelCountsTakesTheHighestChannelOfEitherRank) {
  // Only rank 0 uses channel 2 with rank 1; rank 2 exchanges nothing.
  const auto w = makeWorkload(
      {makeProgram({withChannel(sendOp(1, 0), 2)}),
       makeProgram({withChannel(recvOp(0, 0), 0)}),
       makeProgram({})});
  const auto counts = DataflowRank::getChannelCounts(w);
  ASSERT_EQ(counts.size(), 3U);
  EXPECT_THAT(counts.at(0), UnorderedElementsAre(Pair(1U, 3U)));
  EXPECT_THAT(counts.at(1), UnorderedElementsAre(Pair(0U, 3U)));
  EXPECT_THAT(counts.at(2), IsEmpty());
}

TEST_F(DataflowTest, GetChannelCountsRejectsAnotherWorkloadType) {
  wt::Workload w;
  w.name() = "Compute";
  w.numEndpoints() = 2;
  w.config()->compute() = wt::Compute();
  EXPECT_THAT(
      [&]() { DataflowRank::getChannelCounts(w); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("is not a Dataflow workload")));
}

TEST_F(DataflowTest, CheckWorkloadAcceptsMessagesThatPairUp) {
  // Two channels from rank 0 to rank 1, which rank 1 posts in the other
  // order, one channel back, and a rank without operations.
  setWorkload(makeWorkload(
      {makeProgram({sendOp(1, 0), withChannel(sendOp(1, 1), 1), recvOp(1, 2)}),
       makeProgram({withChannel(recvOp(0, 0), 1), recvOp(0, 1), sendOp(0, 2)}),
       makeProgram({})}));
  EXPECT_NO_THROW(DataflowRank::checkWorkload(workCfg_));
}

TEST_F(DataflowTest, CheckWorkloadRejectsASendWithoutARecv) {
  setWorkload(makeWorkload(
      {makeProgram({sendOp(1, 0), sendOp(1, 0)}),
       makeProgram({recvOp(0, 0)})}));
  expectCheckRejects(
      "on channel 0 from rank 0 to rank 1, the number of SENDs (2) differs "
      "from the number of RECVs (1)");
}

TEST_F(DataflowTest, CheckWorkloadRejectsASendWithoutARecvOnALowerChannel) {
  // Channel 1 pairs up; channel 0 has only the SEND.
  setWorkload(makeWorkload(
      {makeProgram({sendOp(1, 0), withChannel(sendOp(1, 1), 1)}),
       makeProgram({withChannel(recvOp(0, 0), 1)})}));
  expectCheckRejects(
      "on channel 0 from rank 0 to rank 1, the number of SENDs (1) differs "
      "from the number of RECVs (0)");
}

TEST_F(DataflowTest, CheckWorkloadRejectsARecvWithoutASendOnALowerChannel) {
  // Channel 1 pairs up; channel 0 has only the RECV.
  setWorkload(makeWorkload(
      {makeProgram({withChannel(sendOp(1, 0), 1)}),
       makeProgram({recvOp(0, 0), withChannel(recvOp(0, 1), 1)})}));
  expectCheckRejects(
      "on channel 0 from rank 0 to rank 1, the number of SENDs (0) differs "
      "from the number of RECVs (1)");
}

TEST_F(DataflowTest, CheckWorkloadRejectsMessagesOfDifferentSizes) {
  setPair();
  opOf(1, 0).sizeBytes() = kMessageBytes / 2;
  expectCheckRejects(
      "rank 0 operation 0 sends 1000 bytes to rank 1 on channel 0, but the "
      "RECV that matches it, rank 1 operation 0, receives 500 bytes");
}

TEST_F(DataflowTest, CheckWorkloadPairsMessagesInProgramOrder) {
  // Both ranks list a 1000-byte and a 500-byte message, in opposite orders.
  setWorkload(makeWorkload(
      {makeProgram({sendOp(1, 0), sendOp(1, 0)}),
       makeProgram({recvOp(0, 0), recvOp(0, 0)})}));
  opOf(0, 1).sizeBytes() = kMessageBytes / 2;
  opOf(1, 0).sizeBytes() = kMessageBytes / 2;
  expectCheckRejects(
      "rank 0 operation 0 sends 1000 bytes to rank 1 on channel 0, but the "
      "RECV that matches it, rank 1 operation 0, receives 500 bytes");
}

TEST_F(DataflowTest, CheckWorkloadRejectsChannelSettings) {
  setPair();
  workCfg_.channelSettings() = wt::ChannelSettings();
  expectCheckRejects("a Dataflow workload cannot set channelSettings");
}

TEST_F(DataflowTest, RejectsDependencyOnALaterOperation) {
  setPair();
  opOf(1, 0).deps() = {1};
  workCfg_.config()->dataflow()->programs()->at(1).ops()->emplace_back(
      makeOp(wt::DataflowOpKind::JOIN, 0, {}));
  expectRunRejects("depends on operation 1, which does not come before it");
}

TEST_F(DataflowTest, RejectsDependencyOnItself) {
  setPair();
  opOf(1, 0).deps() = {0};
  expectRunRejects("depends on operation 0, which does not come before it");
}

TEST_F(DataflowTest, RejectsAPhaseBeyondThePhases) {
  setPair();
  opOf(0, 0).phase() = 1;
  workCfg_.config()->dataflow()->phases() = phasesNamed({"only"});

  expectRunRejects("phase 1 is not below the workload's 1 phases");
}

TEST_F(DataflowTest, RejectsZeroByteMessage) {
  setPair();
  opOf(0, 0).sizeBytes() = 0;
  expectRunRejects("a RECV or SEND moves at least 1 byte");
}

TEST_F(DataflowTest, RejectsPeerThatIsTheRankItself) {
  setPair();
  opOf(0, 0).peer() = 0;
  expectRunRejects("its peer is the rank itself");
}

TEST_F(DataflowTest, RejectsAbsolutePeerOutsideTheWorkload) {
  setPair();
  opOf(0, 0).peer() = 5;
  expectRunRejects("peer 5 is not below the 2 ranks");
}

TEST_F(DataflowTest, RejectsRelativePeerNotBelowTheRankCount) {
  setPair();
  opOf(0, 0) = withPeerMode(opOf(0, 0), wt::DataflowPeerMode::RELATIVE);
  opOf(0, 0).peer() = 2;
  expectRunRejects("RELATIVE peer 2 is not below the 2 ranks");
}

TEST_F(DataflowTest, RejectsGroupSizeThatDoesNotDivideTheRanks) {
  setPair();
  opOf(0, 0) = withPeerMode(opOf(0, 0), wt::DataflowPeerMode::GROUP_RELATIVE);
  workCfg_.config()->dataflow()->programs()->at(0).groupSize() = 3;
  expectRunRejects("GROUP_RELATIVE needs a groupSize that divides the 2 ranks");
}

TEST_F(DataflowTest, RejectsGroupRelativePeerNotBelowTheGroupSize) {
  setPair();
  opOf(0, 0) = withPeerMode(opOf(0, 0), wt::DataflowPeerMode::GROUP_RELATIVE);
  opOf(0, 0).peer() = 2;
  workCfg_.config()->dataflow()->programs()->at(0).groupSize() = 2;
  expectRunRejects("GROUP_RELATIVE peer 2 is not below groupSize 2");
}

TEST_F(DataflowTest, RejectsChannelAtTheLimit) {
  setPair();
  opOf(0, 0).channel() = 2047;
  expectRunRejects("channel 2047 is not below 2047");
}

TEST_F(DataflowTest, RejectsQueueNotBelowTheOperationCount) {
  setPair();
  opOf(1, 0).queue() = 1;
  expectRunRejects("queue 1 is not below the program's 1 operations");
}

TEST_F(DataflowTest, RejectsAnOperationWithoutAKind) {
  setPair();
  opOf(1, 0).kind() = wt::DataflowOpKind::UNKNOWN;
  expectRunRejects("its kind is not set");
}

TEST_F(DataflowTest, RejectsUnknownKind) {
  setPair();
  workCfg_.config()->dataflow()->programs()->at(1).ops()->emplace_back(
      makeOp(static_cast<wt::DataflowOpKind>(7), 0, {}));
  expectRunRejects("unknown kind 7");
}

TEST_F(DataflowTest, RejectsUnknownQueueWait) {
  setPair();
  opOf(0, 0).queueWait() = static_cast<wt::DataflowQueueWait>(7);
  expectRunRejects("unknown queueWait 7");
}

TEST_F(DataflowTest, RejectsUnknownPeerMode) {
  setPair();
  opOf(0, 0).peerMode() = static_cast<wt::DataflowPeerMode>(7);
  expectRunRejects("unknown peerMode 7");
}

TEST_F(DataflowTest, RejectsTwoQueuesSendingOnOneChannel) {
  setWorkload(makeWorkload(
      {makeProgram({sendOp(1, 0), sendOp(1, 1)}),
       makeProgram({recvOp(0, 0), recvOp(0, 0)})}));
  expectRunRejects(
      "queues 0 and 1 both send to rank 1 on channel 0; one queue must own "
      "each (peer, channel, direction)");
}

TEST_F(DataflowTest, RejectsRankProgramsOfAnotherLength) {
  setWorkload(makeWorkload({makeProgram({})}, {0}));
  workCfg_.numEndpoints() = 2;
  expectRunRejects("Dataflow rankPrograms has 1 entries for 2 ranks");
}

TEST_F(DataflowTest, RejectsProgramIndexOutOfRange) {
  setWorkload(makeWorkload({makeProgram({})}, {0, 3}));
  expectRunRejects("rank 1 runs program 3, but there are 1 programs");
}

TEST_F(DataflowTest, RejectsChannelSettings) {
  setPair();
  workCfg_.channelSettings() = wt::ChannelSettings();
  expectRunRejects("a Dataflow workload cannot set channelSettings");
}

TEST_F(DataflowTest, RejectsBeingABatchChild) {
  setPair();
  auto child = workCfg_;
  child.name() = "DataflowChild";
  workCfg_.config()->batch() = wt::Batch();
  workCfg_.config()->batch()->children()->emplace_back(std::move(child));
  expectRunRejects("a Dataflow workload cannot be a Batch child");
}

TEST_F(DataflowTest, RejectsChannelWithoutAQueuePair) {
  setPair();
  opOf(0, 0).channel() = 1;
  opOf(1, 0).channel() = 1;
  // One data queue pair and the notify queue pair.
  workCfg_.qpnPairMap() = {
      {0, {{1, {makeQpnPair(1, 11), makeQpnPair(2, 12)}}}},
      {1, {{0, {makeQpnPair(11, 1), makeQpnPair(12, 2)}}}}};
  expectRunRejects("the rank pair has only 1 data queue pairs");
}

TEST_F(DataflowTest, RejectsQueuePairsListedInDifferentOrders) {
  setPair();
  // Rank 1 lists the two data queue pairs in the opposite order.
  workCfg_.qpnPairMap() = {
      {0, {{1, {makeQpnPair(1, 11), makeQpnPair(2, 12), makeQpnPair(3, 13)}}}},
      {1, {{0, {makeQpnPair(12, 2), makeQpnPair(11, 1), makeQpnPair(13, 3)}}}}};
  expectRunRejects("the two ranks name different queue pairs");
}

TEST_F(DataflowTest, ProfilerShowsAComputeAndASendOnTheirRowsAndNoRecv) {
  setComputeSendRecvJoin();
  addProfiler();

  run();

  // In the order the operations complete. Rank 1's first row is the one its
  // RECV's message arrives on.
  std::vector<std::pair<std::string, std::string>> kernels;
  for (const auto& kernel : traceEventsOf(*simCtx_.profiler, 'X')) {
    kernels.emplace_back(kernel.name, kernel.row);
  }
  EXPECT_THAT(
      kernels,
      ElementsAre(
          Pair("packsim_compute", "stream 1 Dataflow COMPUTE"),
          Pair("ncclSend to GPU 1", "stream 2 Dataflow peer GPU 1"),
          Pair("packsim_compute", "stream 3 Dataflow COMPUTE")));
}

TEST_F(DataflowTest, ProfilerShowsAComputeOfNoDurationAsAZeroLengthKernel) {
  setWorkload(makeWorkload(
      {makeProgram({computeOp(0, 0), computeOp(0, 0)}), makeProgram({})}));
  addProfiler();

  run();

  const auto kernels = traceEventsOf(*simCtx_.profiler, 'X');
  ASSERT_EQ(kernels.size(), 2U);
  for (const auto& kernel : kernels) {
    EXPECT_EQ(kernel.name, "packsim_compute");
    EXPECT_EQ(kernel.event.endFs, kernel.event.beginFs);
  }
  // A zero-length kernel keeps its lane until the next nanosecond, so the
  // second COMPUTE, issued at the same time, takes another.
  EXPECT_EQ(kernels[0].row, "stream 1 Dataflow COMPUTE");
  EXPECT_EQ(kernels[1].row, "stream 2 Dataflow COMPUTE lane 2");
  EXPECT_TRUE(completedRanks_.contains(0));
}

TEST_F(DataflowTest, ProfilerKernelsLastFromTheirBeginToTheirCompletion) {
  setComputeSendRecvJoin();
  addProfiler();

  run();

  const auto times = traceTimesOf(*simCtx_.profiler);
  const auto compute0 = times.kernels.at({0, "packsim_compute"});
  const auto send = times.kernels.at({0, "ncclSend to GPU 1"});
  const auto compute1 = times.kernels.at({1, "packsim_compute"});
  ASSERT_EQ(times.arrivals.size(), 1U);
  const uint64_t arrivalFs = times.arrivals.find(1)->second;
  const uint64_t computeFs = Time::fromNs(kComputeNs).getFs();
  EXPECT_EQ(compute0.second - compute0.first, computeFs);
  // The SEND depends on the COMPUTE, and its queue pair holds no earlier SEND.
  EXPECT_EQ(send.first, compute0.second);
  // The second COMPUTE depends on the RECV, through the JOIN.
  EXPECT_EQ(compute1.first, arrivalFs);
  EXPECT_EQ(compute1.second - compute1.first, computeFs);
  // A SEND completes when its message is acknowledged, after it arrives.
  EXPECT_GT(send.second, arrivalFs);
}

TEST_F(DataflowTest, ProfilerBeginsASendWhenTheSendBeforeItOnItsQueuePairEnds) {
  // Rank 0 posts two SENDs to rank 1 on one queue pair at once.
  setWorkload(makeWorkload(
      {makeProgram({sendOp(1, 0), sendOp(1, 0)}),
       makeProgram({recvOp(0, 0), recvOp(0, 0)})}));
  addProfiler();

  run();

  const auto kernels = traceEventsOf(*simCtx_.profiler, 'X');
  ASSERT_EQ(kernels.size(), 2U);
  EXPECT_EQ(kernels[0].row, "stream 1 Dataflow peer GPU 1");
  EXPECT_EQ(kernels[1].row, "stream 1 Dataflow peer GPU 1");
  EXPECT_EQ(kernels[1].event.beginFs, kernels[0].event.endFs);
}

TEST_F(DataflowTest, ProfilerMarksAQueuedSendWhenItIsPosted) {
  // Rank 0 posts two SENDs to rank 1 on one queue pair at once.
  setWorkload(makeWorkload(
      {makeProgram({sendOp(1, 0), sendOp(1, 0)}),
       makeProgram({recvOp(0, 0), recvOp(0, 0)})}));
  addProfiler();

  run();

  const auto kernels = traceEventsOf(*simCtx_.profiler, 'X');
  const auto sends = traceEventsOf(*simCtx_.profiler, 'S');
  ASSERT_EQ(kernels.size(), 2U);
  ASSERT_EQ(sends.size(), 2U);
  // The second SEND's arrow starts at its post, in the first SEND's kernel.
  EXPECT_EQ(sends[1].row, "stream 1 Dataflow peer GPU 1");
  EXPECT_EQ(sends[1].event.beginFs, 0U);
  EXPECT_LT(sends[1].event.beginFs, kernels[1].event.beginFs);
}

TEST_F(DataflowTest, ProfilerGivesEachQueuePairOfARankARowOfItsOwn) {
  // Rank 0 posts a SEND to each of ranks 1 and 2 at once.
  setWorkload(makeWorkload(
      {makeProgram({sendOp(1, 0), sendOp(2, 1)}),
       makeProgram({recvOp(0, 0)}),
       makeProgram({recvOp(0, 0)})}));
  addProfiler();

  run();

  std::map<std::string, uint64_t> beginByRow;
  for (const auto& kernel : traceEventsOf(*simCtx_.profiler, 'X')) {
    beginByRow[kernel.row] = kernel.event.beginFs;
  }
  const std::map<std::string, uint64_t> expected{
      {"stream 1 Dataflow peer GPU 1", 0}, {"stream 2 Dataflow peer GPU 2", 0}};
  EXPECT_EQ(beginByRow, expected);
}

TEST_F(DataflowTest, ProfilerShowsAJoinAsAnInstantWhenItIsIssued) {
  setComputeSendRecvJoin();
  addProfiler();

  run();

  const auto joins = traceEventsOf(*simCtx_.profiler, 'i');
  ASSERT_EQ(joins.size(), 1U);
  EXPECT_EQ(joins.front().name, "join");
  EXPECT_EQ(joins.front().row, "stream 2 Dataflow JOIN");
  const auto arrivals = traceEventsOf(*simCtx_.profiler, 'F');
  ASSERT_EQ(arrivals.size(), 1U);
  // The JOIN waits for the RECV.
  EXPECT_EQ(joins.front().event.beginFs, arrivals.front().event.beginFs);
}

TEST_F(DataflowTest, ProfilerJoinsEachSendToItsArrivalWithAnArrow) {
  setComputeSendRecvJoin();
  addProfiler();

  run();

  const auto sends = traceEventsOf(*simCtx_.profiler, 'S');
  const auto arrivals = traceEventsOf(*simCtx_.profiler, 'F');
  ASSERT_EQ(sends.size(), 1U);
  ASSERT_EQ(arrivals.size(), 1U);
  EXPECT_EQ(sends.front().event.flowKey, arrivals.front().event.flowKey);
  EXPECT_EQ(sends.front().row, "stream 2 Dataflow peer GPU 1");
  EXPECT_EQ(arrivals.front().row, "stream 1 Dataflow peer GPU 0");
  const auto kernels = traceEventsOf(*simCtx_.profiler, 'X');
  ASSERT_EQ(kernels.size(), 3U);
  // The queue pair starts the SEND as it is posted, so its marker is at its
  // kernel's begin; the second COMPUTE waits for the arrival.
  EXPECT_EQ(sends.front().event.beginFs, kernels[1].event.beginFs);
  EXPECT_EQ(arrivals.front().event.beginFs, kernels[2].event.beginFs);
}

TEST_F(DataflowTest, ProfilerGivesAKernelTheRanksAndTheOperationsArgs) {
  setComputeSendRecvJoin();
  addProfiler();

  run();

  const auto kernels = traceEventsOf(*simCtx_.profiler, 'X');
  ASSERT_EQ(kernels.size(), 3U);
  auto args = argsOf(*simCtx_.profiler, kernels[1].event);
  EXPECT_EQ(args.erase("correlation"), 1U);
  const std::map<std::string, std::string> expected{
      {"device", "0"},
      {"stream", "2"},
      {"Collective name", "dataflow"},
      {"Group size", "2"},
      {"Process Group Name", "Dataflow"},
      {"PackSim workload rank index", "0"},
      {"PackSim iteration", "1"},
      {"PackSim operation index", "1"},
      {"PackSim queue", "0"},
      {"PackSim peer workload rank index", "1"},
      {"channel", "0"},
      {"bytes", std::to_string(kMessageBytes)}};
  EXPECT_EQ(args, expected);
}

TEST_F(DataflowTest, ProfilerNamesTheKernelOfAnOperationOfAPhaseAfterIt) {
  setPhasedExchange();
  addProfiler();

  run();

  // By kernel name, each kernel's row and its phase; no two kernels share a
  // name here.
  std::map<std::string, std::string> rows;
  std::map<std::string, std::string> phaseArgs;
  for (const auto& kernel : traceEventsOf(*simCtx_.profiler, 'X')) {
    if (!isPhaseSpan(kernel)) {
      rows[kernel.name] = withoutTid(kernel.row);
      phaseArgs[kernel.name] =
          argsOf(*simCtx_.profiler, kernel.event).at("PackSim phase");
    }
  }
  const std::map<std::string, std::string> expectedRows{
      {"ncclSend dispatch", "Dataflow peer GPU 1"},
      {"packsim_compute experts", "Dataflow COMPUTE"},
      {"ncclSend combine", "Dataflow peer GPU 0"}};
  EXPECT_EQ(rows, expectedRows);
  const std::map<std::string, std::string> expectedPhaseArgs{
      {"ncclSend dispatch", "dispatch"},
      {"packsim_compute experts", "experts"},
      {"ncclSend combine", "combine"}};
  EXPECT_EQ(phaseArgs, expectedPhaseArgs);
}

TEST_F(DataflowTest, ProfilerShowsAPhaseOfKernelsFromItsFirstKernelToItsEnd) {
  setPhasedExchange();
  addProfiler();

  run();

  // Each of these phases holds one kernel and no RECV.
  const auto times = traceTimesOf(*simCtx_.profiler);
  EXPECT_EQ(
      times.phases.at({0, "dispatch"}),
      times.kernels.at({0, "ncclSend dispatch"}));
  EXPECT_EQ(
      times.phases.at({1, "experts"}),
      times.kernels.at({1, "packsim_compute experts"}));
  EXPECT_EQ(
      times.phases.at({1, "combine"}),
      times.kernels.at({1, "ncclSend combine"}));
}

TEST_F(DataflowTest, ProfilerShowsAPhaseOfRecvsOnlyAtItsArrival) {
  setPhasedExchange();
  addProfiler();

  run();

  // Rank 0's "combine" and rank 1's "dispatch" each hold one RECV and no other
  // operation.
  const auto times = traceTimesOf(*simCtx_.profiler);
  ASSERT_EQ(times.arrivals.size(), 2U);
  const uint64_t arrival0 = times.arrivals.find(0)->second;
  const uint64_t arrival1 = times.arrivals.find(1)->second;
  EXPECT_EQ(times.phases.at({0, "combine"}), std::pair(arrival0, arrival0));
  EXPECT_EQ(times.phases.at({1, "dispatch"}), std::pair(arrival1, arrival1));
}

TEST_F(DataflowTest, ProfilerKeepsAPhaseThatFollowsAnotherOnTheSameRow) {
  // Rank 0 posts two SENDs to rank 1 on one queue pair at once, each in a
  // phase of its own.
  auto w = makeWorkload(
      {makeProgram({withPhase(sendOp(1, 0), 0), withPhase(sendOp(1, 0), 1)}),
       makeProgram({recvOp(0, 0), recvOp(0, 0)})});
  w.config()->dataflow()->phases() = phasesNamed({"first", "second"});
  setWorkload(std::move(w));
  addProfiler();

  run();

  std::vector<TraceEvent> phases;
  std::ranges::copy_if(
      traceEventsOf(*simCtx_.profiler, 'X'),
      std::back_inserter(phases),
      isPhaseSpan);
  ASSERT_EQ(phases.size(), 2U);
  ASSERT_EQ(phases[0].name, "first");
  ASSERT_EQ(phases[1].name, "second");
  // The completion of the first SEND ends "first" and begins the second SEND,
  // which opens "second".
  EXPECT_EQ(phases[1].event.beginFs, phases[0].event.endFs);
  EXPECT_EQ(phases[1].row, phases[0].row);
}

TEST_F(DataflowTest, ProfilerShowsEachPhaseOnTheRowItNames) {
  setPhasedExchange();
  // "experts" and "combine" name the row "wave 1"; "dispatch" names none.
  auto& phases = *workCfg_.config()->dataflow()->phases();
  phases[1].row() = "wave 1";
  phases[2].row() = "wave 1";
  addProfiler();

  run();

  // By trace rank and phase, the row of each phase span.
  std::map<std::pair<uint32_t, std::string>, std::string> rows;
  for (const auto& event : traceEventsOf(*simCtx_.profiler, 'X')) {
    if (isPhaseSpan(event)) {
      rows[{event.event.pid - WorkloadProfiler::kFirstPid, event.name}] =
          withoutTid(event.row);
    }
  }
  const std::map<std::pair<uint32_t, std::string>, std::string> expected{
      {{0, "dispatch"}, "Dataflow phases"},
      {{0, "combine"}, "Dataflow phases wave 1"},
      {{1, "dispatch"}, "Dataflow phases"},
      {{1, "experts"}, "Dataflow phases wave 1"},
      {{1, "combine"}, "Dataflow phases wave 1"}};
  EXPECT_EQ(rows, expected);
}

TEST_F(DataflowTest, ProfilerBeginsAPhaseAtAnEarlierArrivalAndEndsItAtItsLast) {
  setPhaseOfAReceiveAndALaterCompute();
  addProfiler();

  run();

  const auto [phases, kernels, arrivals] = traceTimesOf(*simCtx_.profiler);
  ASSERT_EQ(arrivals.size(), 1U);
  const uint64_t arrival = arrivals.find(1)->second;
  const auto router = kernels.at({1, "packsim_compute router"});
  const auto experts = kernels.at({1, "packsim_compute experts"});
  ASSERT_LT(arrival, experts.first);
  // "experts" begins when its RECV's message arrives, before its COMPUTE is
  // issued. Rank 0's SEND is in no phase.
  const SpanTimes expected{
      {{1, "experts"}, {arrival, experts.second}}, {{1, "router"}, router}};
  EXPECT_EQ(phases, expected);
}

// A DataflowTest in which the first message that rank 0 sends is acknowledged
// after the messages it sends after it, as a transport that stripes a larger
// message over several planes can acknowledge a smaller one first.
class DataflowReorderedAckTest : public DataflowTest {
 protected:
  Time ackDelayOf(Message* msg) override {
    if (msg->srcRank == 0 && !hasDelayedAnAck_) {
      hasDelayedAnAck_ = true;
      return Time::fromNs(kLateAckNs);
    }
    return DataflowTest::ackDelayOf(msg);
  }

 private:
  bool hasDelayedAnAck_{false};
};

TEST_F(
    DataflowReorderedAckTest,
    ProfilerShowsASendThatCompletesBeforeAnEarlierOneBesideIt) {
  // Rank 0 posts three SENDs to rank 1 on one queue pair at once. The second
  // and the third complete before the first.
  setWorkload(makeWorkload(
      {makeProgram({sendOp(1, 0), sendOp(1, 0), sendOp(1, 0)}),
       makeProgram({recvOp(0, 0), recvOp(0, 0), recvOp(0, 0)})}));
  addProfiler();

  run();

  // In the order the SENDs complete: the second, the third, then the first.
  const auto kernels = traceEventsOf(*simCtx_.profiler, 'X');
  ASSERT_EQ(kernels.size(), 3U);
  std::vector<std::pair<std::string, uint64_t>> rowsAndBegins;
  std::ranges::transform(
      kernels, std::back_inserter(rowsAndBegins), [](const TraceEvent& kernel) {
        return std::pair(kernel.row, kernel.event.beginFs);
      });
  // The second SEND's kernel begins at its post, since no SEND of the queue
  // pair had completed, and the third's at the second's completion. Both
  // overlap the first SEND's kernel.
  const std::vector<std::pair<std::string, uint64_t>> expected{
      {"stream 2 Dataflow peer GPU 1 lane 2", 0},
      {"stream 2 Dataflow peer GPU 1 lane 2", kernels[0].event.endFs},
      {"stream 1 Dataflow peer GPU 1", 0}};
  EXPECT_EQ(rowsAndBegins, expected);
}

// A DataflowTest in which the transport completes every receive in error.
class DataflowErrorTest : public DataflowTest {
 protected:
  void recvMessage(Message* msg) override {
    msg->completionStatus = Message::CompletionStatus::FLUSHED_IN_ERROR;
    DataflowTest::recvMessage(msg);
  }
};

TEST_F(DataflowErrorTest, ProfilerRecordsNoArrivalOfAReceiveCompletedInError) {
  setComputeSendRecvJoin();
  addProfiler();

  run();

  EXPECT_EQ(traceEventsOf(*simCtx_.profiler, 'S').size(), 1U);
  EXPECT_TRUE(traceEventsOf(*simCtx_.profiler, 'F').empty());
  // The RECV still completes, so the second COMPUTE runs.
  EXPECT_EQ(traceEventsOf(*simCtx_.profiler, 'X').size(), 3U);
}

// A DataflowTest in which rank 0's messages never reach their receiver.
class DataflowStoppedTest : public DataflowTest {
 protected:
  void sendMessage(Message* msg) override {
    if (msg->srcRank != 0) {
      DataflowTest::sendMessage(msg);
    }
  }
};

TEST_F(DataflowStoppedTest, ProfilerEndsASendInProgressWhereTheRunStopped) {
  // Rank 0's SEND is still in progress when the run stops.
  setComputeSendRecvJoin();
  addProfiler();
  run();
  // The last event is rank 0's COMPUTE completing, which issues its SEND.
  ASSERT_EQ(simCtx_.now(), Time::fromNs(kComputeNs));

  // As the simulation does after the run.
  for (const auto& rank : ranks_) {
    rank->recordProfile();
  }

  std::map<std::string, std::pair<uint64_t, uint64_t>> kernels;
  for (const auto& kernel : traceEventsOf(*simCtx_.profiler, 'X')) {
    kernels[kernel.name + " on " + kernel.row] = {
        kernel.event.beginFs, kernel.event.endFs};
  }
  const uint64_t stopFs = Time::fromNs(kComputeNs).getFs();
  const std::map<std::string, std::pair<uint64_t, uint64_t>> expected{
      {"packsim_compute on stream 1 Dataflow COMPUTE", {0, stopFs}},
      {"ncclSend to GPU 1 on stream 2 Dataflow peer GPU 1", {stopFs, stopFs}}};
  EXPECT_EQ(kernels, expected);
}

TEST_F(
    DataflowStoppedTest,
    ProfilerRecordsNoKernelForASendQueuedWhenTheRunStopped) {
  // Rank 0 posts two SENDs to rank 1 on one queue pair at once, and neither
  // completes.
  setWorkload(makeWorkload(
      {makeProgram({sendOp(1, 0), sendOp(1, 0)}),
       makeProgram({recvOp(0, 0), recvOp(0, 0)})}));
  addProfiler();
  run();

  for (const auto& rank : ranks_) {
    rank->recordProfile();
  }

  // The second SEND waited behind the first, so its kernel never began.
  std::vector<std::string> kernels;
  std::ranges::transform(
      traceEventsOf(*simCtx_.profiler, 'X'),
      std::back_inserter(kernels),
      [](const TraceEvent& kernel) {
        return kernel.name + " on " + kernel.row;
      });
  const std::vector<std::string> expected{
      "ncclSend to GPU 1 on stream 1 Dataflow peer GPU 1"};
  EXPECT_EQ(kernels, expected);
}

TEST_F(DataflowStoppedTest, ProfilerEndsAPhaseInProgressWhereTheRunStopped) {
  setComputeSendRecvJoin();
  // Rank 0's COMPUTE and SEND are phase "work", rank 1's RECV phase "wait".
  opOf(0, 0).phase() = 0;
  opOf(0, 1).phase() = 0;
  opOf(1, 0).phase() = 1;
  workCfg_.config()->dataflow()->phases() = phasesNamed({"work", "wait"});
  addProfiler();
  run();
  ASSERT_EQ(simCtx_.now(), Time::fromNs(kComputeNs));

  for (const auto& rank : ranks_) {
    rank->recordProfile();
  }

  // Rank 0's SEND never completes, so "work" ends where the run stopped. Rank
  // 1's RECV never completes either, so "wait" never began.
  const SpanTimes expected{
      {{0, "work"}, {0, Time::fromNs(kComputeNs).getFs()}}};
  EXPECT_EQ(traceTimesOf(*simCtx_.profiler).phases, expected);
}

} // namespace packsim
