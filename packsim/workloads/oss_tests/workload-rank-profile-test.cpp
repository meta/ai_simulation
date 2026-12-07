/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include "packsim/if/gen-cpp2/workload_types.h"
#include "packsim/kernel/profile-device-ranks.h"
#include "packsim/kernel/profile-recorder.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/transport/transport.h"
#include "packsim/workloads/oss_tests/rank-harness.h"
#include "packsim/workloads/rank/workload-rank.h"

namespace packsim {
namespace {

constexpr uint32_t kNumRanks = 4;
constexpr uint32_t kNumChunks = 2;

// The workload rank that the kernel `event` stands for.
uint64_t rankOfKernel(
    const ProfileRecorder& recorder,
    const ProfileEvent& event) {
  for (const auto& arg :
       recorder.args().subspan(event.firstArg, event.numArgs)) {
    if (recorder.strings()[arg.key] == "PackSim workload rank index") {
      return arg.value;
    }
  }
  ADD_FAILURE() << "kernel " << recorder.strings()[event.name]
                << " names no rank";
  return 0;
}

// The flow keys of the markers of `recorder` whose phase is `phase`.
std::multiset<uint64_t> flowKeysOf(
    const ProfileRecorder& recorder,
    const char phase) {
  std::multiset<uint64_t> keys;
  for (const auto& event : recorder.events()) {
    if (event.phase == phase) {
      keys.insert(event.flowKey);
    }
  }
  return keys;
}

// A recorder at verbosity 1 that numbers the accelerators [0] to
// [numRanks - 1], on which the harness runs ranks 0 to numRanks - 1
// (populateRankToId).
std::unique_ptr<ProfileRecorder> makeRecorder(const uint32_t numRanks) {
  std::vector<std::vector<uint32_t>> deviceIds;
  deviceIds.reserve(numRanks);
  for (uint32_t rank = 0; rank < numRanks; ++rank) {
    deviceIds.emplace_back(/*count=*/1, rank);
  }
  return std::make_unique<ProfileRecorder>(ProfileRecorderOptions{
      .verbosity = 1,
      .deviceRanks =
          std::make_shared<const ProfileDeviceRanks>(std::move(deviceIds))});
}

// A four-rank incast, in which ranks 1 to 3 each send two chunks to rank 0.
void configureIncast(packsim::workload::thrift::Workload& workCfg) {
  workCfg.name() = "incast";
  workCfg.workloadId() = 0;
  workCfg.numEndpoints() = kNumRanks;
  packsim::workload::thrift::Incast incast;
  incast.sizeBytes() = 4096;
  incast.numChunks() = kNumChunks;
  incast.numSources() = kNumRanks - 1;
  workCfg.config()->incast() = incast;
}

} // namespace

// The incast of configureIncast, run with a profiler at verbosity 1. The
// ranks start 100 ns apart, so each reports a start later than the time its
// kernel's lane opens, when every rank starts.
class WorkloadRankProfileTest : public WorkloadRankTestHarness,
                                public ::testing::Test {
 protected:
  void SetUp() override {
    configureIncast(workCfg_);
    workCfg_.explicitStaggeredStartTimeNs() = {0, 100, 200, 300};
    simCtx_.profiler = makeRecorder(kNumRanks);
    run();
  }

  const ProfileRecorder& recorder() const {
    return *simCtx_.profiler;
  }
};

TEST_F(WorkloadRankProfileTest, EachRankIsOneKernelOverTheTimesItReports) {
  std::map<uint64_t, std::pair<uint64_t, uint64_t>> kernels;
  uint32_t numKernels = 0;
  for (const auto& event : recorder().events()) {
    if (event.phase == 'X') {
      kernels[rankOfKernel(recorder(), event)] = {event.beginFs, event.endFs};
      ++numKernels;
    }
  }
  ASSERT_EQ(numKernels, kNumRanks);

  std::map<uint64_t, std::pair<uint64_t, uint64_t>> expected;
  for (const auto& rank : ranks_) {
    expected[rank->rank_] = {
        Time::fromNs(rank->startTimeNs_).getFs(),
        Time::fromNs(rank->endTimeNs_).getFs()};
  }
  EXPECT_EQ(kernels, expected);
}

TEST_F(WorkloadRankProfileTest, EachDataMessageIsAnArrowAndANotifyIsNot) {
  const auto sends = flowKeysOf(recorder(), 'S');
  const auto arrivals = flowKeysOf(recorder(), 'F');

  // Rank 0 notifies each source before the source sends it its chunks.
  EXPECT_EQ(sends.size(), (kNumRanks - 1) * kNumChunks);
  EXPECT_EQ(sends, arrivals);
  EXPECT_EQ(
      std::set<uint64_t>(sends.begin(), sends.end()).size(), sends.size());
}

// A two-rank all-to-all whose ranks push their chunks with WRITEs (PUSH), run
// with a profiler at verbosity 1. A WRITE completes no receive at its
// destination, so the harness delivers none: it counts the WRITEs the ranks
// post and hands each to the profiler as the workload node does.
class WorkloadRankPushProfileTest : public WorkloadRankTestHarness,
                                    public ::testing::Test {
 protected:
  void SetUp() override {
    workCfg_.name() = "push";
    workCfg_.workloadId() = 0;
    workCfg_.numEndpoints() = 2;
    packsim::workload::thrift::AllToAll allToAll;
    allToAll.sizeBytes() = 1024;
    allToAll.numChunks() = kNumChunks;
    allToAll.numGpusPerNvDomain() = 1;
    allToAll.workloadMode() = packsim::workload::thrift::WorkloadMode::PUSH;
    workCfg_.config()->allToAll() = allToAll;
    simCtx_.profiler = std::make_unique<ProfileRecorder>(ProfileRecorderOptions{
        .verbosity = 1,
        .deviceRanks = std::make_shared<const ProfileDeviceRanks>(
            std::vector<std::vector<uint32_t>>{{0}, {1}})});
    run();
  }

  void sendMessage(Message* msg) override {
    if (msg->isWrite) {
      ++writes_;
    }
    ranks_.at(msg->srcRank)->recordSend(*msg);
  }

  uint32_t writes_{0};
};

TEST_F(WorkloadRankPushProfileTest, AWriteGetsNoMarker) {
  uint32_t markers = 0;
  for (const auto& event : simCtx_.profiler->events()) {
    if (event.phase == 'S' || event.phase == 'F') {
      ++markers;
    }
  }

  // Both ranks are recorded, so a marker would be kept.
  ASSERT_EQ(simCtx_.profiler->processes().size(), 2);
  // Each rank pushes its chunks to the other.
  EXPECT_EQ(writes_, 2 * kNumChunks);
  EXPECT_EQ(markers, 0);
}

// A two-rank ring all-reduce over one channel of one queue pair, whose
// messages are four times the channel's message size: each message goes as
// four pieces that share their connectionMessageId and queue pair. Run with a
// profiler at verbosity 1.
class WorkloadRankChannelProfileTest : public WorkloadRankTestHarness,
                                       public ::testing::Test {
 protected:
  void SetUp() override {
    workCfg_.name() = "ring";
    workCfg_.workloadId() = 0;
    workCfg_.numEndpoints() = 2;
    packsim::workload::thrift::ChannelSettings channelSettings;
    channelSettings.numChannels() = 1;
    channelSettings.numQPsPerChannel() = 1;
    channelSettings.channelMessageSizeBytes() = 1024;
    workCfg_.channelSettings() = channelSettings;
    packsim::workload::thrift::AllReduce allReduce;
    // 4096 bytes per rank and step.
    allReduce.sizeBytes() = 2 * 4096;
    allReduce.numChunks() = 1;
    allReduce.algorithm() = packsim::workload::thrift::AllReduceAlgorithm::RING;
    workCfg_.config()->allReduce() = allReduce;
    simCtx_.profiler = makeRecorder(2);
    run();
  }

  void sendMessage(Message* msg) override {
    if (msg->connectionMessageId != kNotifyConnectionMessageId) {
      ++dataMessages_;
    }
    WorkloadRankTestHarness::sendMessage(msg);
  }

  uint32_t dataMessages_{0};
};

TEST_F(WorkloadRankChannelProfileTest, EachPieceOfAMessageIsAnArrow) {
  const auto sends = flowKeysOf(*simCtx_.profiler, 'S');
  const auto arrivals = flowKeysOf(*simCtx_.profiler, 'F');

  // Two steps of one 4096-byte message from each rank, in 1024-byte pieces.
  EXPECT_EQ(dataMessages_, 2 * 2 * 4);
  EXPECT_EQ(sends.size(), dataMessages_);
  EXPECT_EQ(sends, arrivals);
  EXPECT_EQ(
      std::set<uint64_t>(sends.begin(), sends.end()).size(), sends.size());
}

// The incast of configureIncast, in which rank 3's chunks never reach rank 0,
// so rank 0 is still running, its kernel open, when the run stops. Each test
// hands rank 0 one more arrival, as the workload node does.
class WorkloadRankArrivalProfileTest : public WorkloadRankTestHarness,
                                       public ::testing::Test {
 protected:
  void SetUp() override {
    configureIncast(workCfg_);
    simCtx_.profiler = makeRecorder(kNumRanks);
    run();
  }

  void sendMessage(Message* msg) override {
    if (msg->srcRank != 3) {
      WorkloadRankTestHarness::sendMessage(msg);
    }
  }

  // A chunk from rank 3 to rank 0, as the transport completes it.
  static Message chunkFromRank3() {
    Message msg;
    msg.workloadId = 0;
    msg.srcRank = 3;
    msg.dstRank = 0;
    msg.connectionMessageId = 1;
    msg.sizeBytes = 2048;
    return msg;
  }

  size_t numArriveMarkers() const {
    return flowKeysOf(*simCtx_.profiler, 'F').size();
  }
};

TEST_F(WorkloadRankArrivalProfileTest, ADataReceiveIsAnArriveMarker) {
  ASSERT_FALSE(completedRanks_.contains(0));
  const size_t before = numArriveMarkers();

  ranks_.at(0)->recordArrival(chunkFromRank3());

  EXPECT_EQ(numArriveMarkers(), before + 1);
}

TEST_F(WorkloadRankArrivalProfileTest, AReceiveCompletedInErrorGetsNoMarker) {
  ASSERT_FALSE(completedRanks_.contains(0));
  const size_t before = numArriveMarkers();
  Message msg = chunkFromRank3();
  msg.completionStatus = Message::CompletionStatus::FLUSHED_IN_ERROR;

  ranks_.at(0)->recordArrival(msg);

  EXPECT_EQ(numArriveMarkers(), before);
}

TEST_F(WorkloadRankArrivalProfileTest, AWriteHandedToTheRankGetsNoMarker) {
  ASSERT_FALSE(completedRanks_.contains(0));
  const size_t before = numArriveMarkers();
  Message msg = chunkFromRank3();
  msg.writeAddr = 0x1000;

  ranks_.at(0)->recordArrival(msg);

  EXPECT_EQ(numArriveMarkers(), before);
}

// The incast of configureIncast, in which rank 3's chunks never reach rank 0,
// so ranks 0 and 3 are still running when the run stops. The simulation then
// records each rank's end-of-run events (WorkloadRank::recordProfile).
class WorkloadRankStoppedProfileTest : public WorkloadRankTestHarness,
                                       public ::testing::Test {
 protected:
  void SetUp() override {
    configureIncast(workCfg_);
    simCtx_.profiler = makeRecorder(kNumRanks);
    run();
    for (const auto& rank : ranks_) {
      rank->recordProfile();
    }
  }

  void sendMessage(Message* msg) override {
    if (msg->srcRank != 3) {
      WorkloadRankTestHarness::sendMessage(msg);
    }
  }
};

TEST_F(
    WorkloadRankStoppedProfileTest,
    ARankStillRunningEndsItsKernelWhereTheRunStopped) {
  std::map<uint64_t, uint64_t> kernelEnds;
  for (const auto& event : simCtx_.profiler->events()) {
    if (event.phase == 'X') {
      kernelEnds[rankOfKernel(*simCtx_.profiler, event)] = event.endFs;
    }
  }

  ASSERT_FALSE(completedRanks_.contains(0));
  ASSERT_FALSE(completedRanks_.contains(3));
  ASSERT_EQ(kernelEnds.size(), kNumRanks);
  EXPECT_EQ(kernelEnds.at(0), simCtx_.now().getFs());
  EXPECT_EQ(kernelEnds.at(3), simCtx_.now().getFs());
  EXPECT_EQ(kernelEnds.at(1), Time::fromNs(ranks_.at(1)->endTimeNs_).getFs());
}

} // namespace packsim
