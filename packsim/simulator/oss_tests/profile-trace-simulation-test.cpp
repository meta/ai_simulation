/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <fmt/core.h>
#include <folly/compression/Compression.h>
#include <folly/portability/GFlags.h>
#include <folly/testing/TestUtil.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/config_types.h"
#include "packsim/kernel/profile-device-ranks.h"
#include "packsim/kernel/profile-recorder.h"
#include "packsim/kernel/random.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/simulator/packsim-simulation.h"
#include "packsim/util/builders.h"

DECLARE_uint64(packsim_max_wall_time_sec);
DECLARE_uint64(packsim_report_interval_sec);

namespace packsim {
namespace {

using ::testing::EndsWith;
using ::testing::HasSubstr;
using ::testing::Not;
using ::testing::StartsWith;
using ::testing::ThrowsMessage;

std::string readFile(const std::filesystem::path& path) {
  std::ifstream in(path, std::ios::binary);
  return std::string(std::istreambuf_iterator<char>(in), {});
}

// A two-rank Clos simulation whose profiler writes `tracePath` and uploads
// nothing.
packsim::thrift::Simulation profiledConfig(const std::string& tracePath) {
  auto simCfg = packsim::buildFourZoneClosConfig(2);
  auto& profiler = simCfg.profiler().emplace();
  profiler.tracePath() = tracePath;
  profiler.upload() = false;
  return simCfg;
}

// Records a span named "probe" from 1 ns to 6 ns into `ctx`'s recorder.
void recordProbe(SimContext& ctx) {
  ProfileRecorder& recorder = *ctx.profiler;
  recorder.recordSpan(
      ProfileLevel::KINETO,
      Time::fromNs(1),
      Time::fromNs(6),
      recorder.intern("probe"),
      recorder.intern("test"),
      0,
      0);
}

TEST(ProfileTraceSimulationTest, WritesTheRecordedEventsUnderAKinetoHeader) {
  folly::test::TemporaryDirectory dir;
  const auto path = (dir.path() / "t.json").string();
  auto simCfg = profiledConfig(path);
  PackSimSimulation sim(&simCfg);
  auto& simCtxs = sim.getFlexTopology()->simCtxs_;
  ASSERT_FALSE(simCtxs.empty());
  for (const auto& ctx : simCtxs) {
    EXPECT_NE(ctx->profiler, nullptr);
  }
  SimContext* const ctx = simCtxs.front().get();
  ctx->schedule(Time::fromNs(1), [ctx] { recordProbe(*ctx); });
  sim.run();

  const auto trace = sim.writeProfileTrace(
      {.defaultDirectory = dir.path().string(), .runId = "r1"});

  ASSERT_TRUE(trace.has_value());
  EXPECT_EQ(*trace->localPath(), path);
  EXPECT_EQ(*trace->events(), 1);
  EXPECT_EQ(*trace->droppedEvents(), 0);
  const auto text = readFile(path);
  EXPECT_THAT(
      text,
      StartsWith(
          "{\n  \"schemaVersion\": 1,\n  \"deviceProperties\": [],\n"
          "  \"packsim\": {"));
  EXPECT_THAT(text, HasSubstr("\"runId\":\"r1\""));
  EXPECT_THAT(
      text,
      HasSubstr(
          "{\"name\": \"probe\", \"cat\": \"test\", \"ph\": \"X\", "
          "\"ts\": 0.001, \"dur\": 0.005"));
}

TEST(ProfileTraceSimulationTest, EveryRecorderRecordsOnlyTheConfiguredRanks) {
  auto simCfg = profiledConfig("");
  simCfg.profiler()->ranks() = {3, 1};
  PackSimSimulation sim(&simCfg);

  const auto& simCtxs = sim.getFlexTopology()->simCtxs_;
  ASSERT_FALSE(simCtxs.empty());
  for (const auto& ctx : simCtxs) {
    ASSERT_NE(ctx->profiler, nullptr);
    EXPECT_TRUE(ctx->profiler->recordsRank(1));
    EXPECT_TRUE(ctx->profiler->recordsRank(3));
    EXPECT_FALSE(ctx->profiler->recordsRank(0));
    EXPECT_FALSE(ctx->profiler->recordsRank(2));
  }
}

TEST(
    ProfileTraceSimulationTest,
    EveryRecorderNumbersOnlyTheAcceleratorsThatRunWorkloadRanks) {
  Random random;
  auto simCfg = buildFourZoneClosWorkloadSim(
      random,
      {.workloadType = packsim::thrift::WorkloadType::INCAST,
       .numAccel = 64,
       .sizeBytes = 4096,
       .numCopies = 4,
       .numChunks = 1});
  // Two of the four 16-rank incasts are kept, so 32 of the 64 accelerators
  // run no workload rank.
  auto& workloads = *simCfg.newWorkloadSchedule()->workloads();
  const std::vector<uint32_t> idleId =
      workloads.back().rankToId()->begin()->second;
  workloads.resize(2);
  simCfg.profiler().emplace().upload() = false;
  // The device ids of both workloads' ranks, each once, in device id order.
  std::vector<std::vector<uint32_t>> deviceIds;
  for (const auto& workload : *simCfg.newWorkloadSchedule()->workloads()) {
    for (const auto& [_, deviceId] : *workload.rankToId()) {
      deviceIds.emplace_back(deviceId);
    }
  }
  std::ranges::sort(deviceIds);
  const auto [end, _] = std::ranges::unique(deviceIds);
  deviceIds.erase(end, deviceIds.end());
  ASSERT_EQ(deviceIds.size(), 32);
  ASSERT_FALSE(std::ranges::binary_search(deviceIds, idleId));

  PackSimSimulation sim(&simCfg);

  const auto& simCtxs = sim.getFlexTopology()->simCtxs_;
  ASSERT_FALSE(simCtxs.empty());
  for (const auto& ctx : simCtxs) {
    ASSERT_NE(ctx->profiler, nullptr);
    const ProfileDeviceRanks* ranks = ctx->profiler->deviceRanks();
    ASSERT_NE(ranks, nullptr);
    EXPECT_EQ(ranks->size(), deviceIds.size());
    for (uint32_t rank = 0; rank < deviceIds.size(); ++rank) {
      EXPECT_EQ(ranks->rankOf(deviceIds[rank]), rank);
    }
    EXPECT_EQ(ranks->rankOf(idleId), std::nullopt);
  }
}

TEST(
    ProfileTraceSimulationTest,
    EveryIncastRankIsAKernelAndEveryDataMessageAnArrow) {
  constexpr uint32_t kNumAccel = 32;
  constexpr uint32_t kNumChunks = 2;
  Random random;
  auto simCfg = buildFourZoneClosWorkloadSim(
      random,
      {.workloadType = packsim::thrift::WorkloadType::INCAST,
       .numAccel = kNumAccel,
       .sizeBytes = 4096,
       .numCopies = 1,
       .numChunks = kNumChunks});
  auto& profiler = simCfg.profiler().emplace();
  profiler.upload() = false;
  profiler.verbosity() = 1;
  PackSimSimulation sim(&simCfg);

  sim.run();

  uint32_t kernels = 0;
  std::multiset<uint64_t> sends;
  std::multiset<uint64_t> arrivals;
  for (const auto& ctx : sim.getFlexTopology()->simCtxs_) {
    const ProfileRecorder& recorder = *ctx->profiler;
    for (const auto& event : recorder.events()) {
      if (event.phase == 'X' &&
          recorder.strings()[event.name] == "ncclDevKernel_Incast") {
        ++kernels;
      } else if (event.phase == 'S') {
        sends.insert(event.flowKey);
      } else if (event.phase == 'F') {
        arrivals.insert(event.flowKey);
      }
    }
  }
  EXPECT_EQ(kernels, kNumAccel);
  // Each source sends its chunks to rank 0; the notifies get no arrows.
  EXPECT_EQ(sends.size(), (kNumAccel - 1) * kNumChunks);
  EXPECT_EQ(sends, arrivals);
  EXPECT_EQ(
      std::set<uint64_t>(sends.begin(), sends.end()).size(), sends.size());
}

TEST(ProfileTraceSimulationTest, WithoutAProfilerNothingIsRecordedOrWritten) {
  auto simCfg = packsim::buildFourZoneClosConfig(2);
  PackSimSimulation sim(&simCfg);
  for (const auto& ctx : sim.getFlexTopology()->simCtxs_) {
    EXPECT_EQ(ctx->profiler, nullptr);
  }
  sim.run();

  EXPECT_FALSE(sim.writeProfileTrace({.defaultDirectory = ".", .runId = "r"})
                   .has_value());
  EXPECT_FALSE(sim.getThriftResult().profileTrace().has_value());
}

TEST(
    ProfileTraceSimulationTest,
    AnUnsetPathNamesTheTraceAfterTheWorkloadAndTheRun) {
  folly::test::TemporaryDirectory dir;
  auto simCfg = profiledConfig("");
  PackSimSimulation sim(&simCfg);
  sim.run();

  const auto trace = sim.writeProfileTrace(
      {.defaultDirectory = dir.path().string(), .runId = "run7"});

  ASSERT_TRUE(trace.has_value());
  const std::filesystem::path path(*trace->localPath());
  EXPECT_EQ(path.parent_path(), dir.path());
  EXPECT_THAT(path.filename().string(), EndsWith(".run7.pt.trace.json.gz"));
  EXPECT_TRUE(std::filesystem::exists(path));
}

TEST(ProfileTraceSimulationTest, PerRankModeWritesOneFilePerRankInADirectory) {
  folly::test::TemporaryDirectory dir;
  auto simCfg = profiledConfig((dir.path() / "t.pt.trace.json.gz").string());
  simCfg.profiler()->outputMode() = thrift::ProfileOutputMode::PER_RANK;
  PackSimSimulation sim(&simCfg);
  ProfileRecorder& recorder =
      *sim.getFlexTopology()->simCtxs_.front()->profiler;
  for (const uint32_t rank : {0U, 1U}) {
    recorder.addProcess(
        {.pid = rank,
         .name = recorder.intern(fmt::format("rank {}", rank)),
         .labels = 0,
         .sortIndex = rank,
         .rank = rank});
    recorder.recordSpan(
        ProfileLevel::KINETO,
        Time::fromNs(1),
        Time::fromNs(2),
        recorder.intern(fmt::format("span of {}", rank)),
        recorder.intern("test"),
        rank,
        0);
  }
  sim.run();

  const auto trace = sim.writeProfileTrace(
      {.defaultDirectory = dir.path().string(), .runId = "r"});

  ASSERT_TRUE(trace.has_value());
  EXPECT_EQ(*trace->localPath(), (dir.path() / "t").string());
  EXPECT_EQ(*trace->events(), 2);
  for (const uint32_t rank : {0U, 1U}) {
    const auto file =
        dir.path() / "t" / fmt::format("rank{}.pt.trace.json.gz", rank);
    ASSERT_TRUE(std::filesystem::exists(file)) << file;
    const auto text =
        folly::compression::getCodec(folly::compression::CodecType::GZIP)
            ->uncompress(readFile(file));
    EXPECT_THAT(text, HasSubstr(fmt::format("\"span of {}\"", rank)));
    EXPECT_THAT(text, Not(HasSubstr(fmt::format("\"span of {}\"", 1 - rank))));
  }
}

TEST(ProfileTraceSimulationTest, RejectsAVerbosityAboveTwo) {
  auto simCfg = profiledConfig("");
  simCfg.profiler()->verbosity() = 3;

  EXPECT_THAT(
      [&]() { PackSimSimulation sim(&simCfg); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("Simulation.profiler.verbosity 3 is not 0, 1 or 2")));
}

TEST(ProfileTraceSimulationTest, RejectsAWindowThatStartsAfterItEnds) {
  auto simCfg = profiledConfig("");
  simCfg.profiler()->windowStartNs() = 20;
  simCfg.profiler()->windowEndNs() = 10;

  EXPECT_THAT(
      [&]() { PackSimSimulation sim(&simCfg); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Simulation.profiler: window 20:10 ns starts after it ends")));
}

TEST(
    ProfileTraceSimulationTest,
    ARunStoppedByTheWallTimeLimitStillWritesItsTrace) {
  gflags::FlagSaver flagSaver;
  FLAGS_packsim_report_interval_sec = 1;
  FLAGS_packsim_max_wall_time_sec = 1;
  folly::test::TemporaryDirectory dir;
  const auto path = (dir.path() / "t.json").string();
  auto simCfg = profiledConfig(path);
  PackSimSimulation sim(&simCfg);
  SimContext* const ctx = sim.getFlexTopology()->simCtxs_.front().get();
  // An event that records an instant and reschedules itself, capped at 30 s
  // so a limit that never fires fails the test instead of hanging it.
  constexpr uint64_t kMaxTicks = 600;
  uint64_t ticks = 0;
  std::function<void()> tick = [&]() {
    ProfileRecorder& recorder = *ctx->profiler;
    recorder.recordInstant(
        ProfileLevel::KINETO,
        ctx->now(),
        recorder.intern("tick"),
        recorder.intern("test"),
        0,
        0);
    /* sleep override */ std::this_thread::sleep_for(
        std::chrono::milliseconds(50));
    if (++ticks < kMaxTicks) {
      ctx->schedule(Time::fromNs(1000), tick);
    }
  };
  ctx->schedule(Time::fromNs(1), tick);
  ASSERT_THAT(
      [&]() { sim.run(); },
      ThrowsMessage<std::runtime_error>(HasSubstr("wall-clock limit")));

  const auto trace = sim.writeProfileTrace(
      {.defaultDirectory = dir.path().string(), .runId = "r"});

  ASSERT_TRUE(trace.has_value());
  EXPECT_EQ(*trace->events(), ticks);
  EXPECT_THAT(readFile(path), HasSubstr("\"name\": \"tick\""));
}

} // namespace
} // namespace packsim
