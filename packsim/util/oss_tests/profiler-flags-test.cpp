/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/util/profiler-flags.h"

#include <cstdint>
#include <optional>
#include <stdexcept>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/config_types.h"

namespace packsim {
namespace {

using ::testing::StrEq;
using ::testing::ThrowsMessage;

TEST(ProfilerFlagsTest, NoFlagLeavesTheProfilerOff) {
  thrift::Simulation simCfg;

  ProfilerFlags::apply({}, simCfg);

  EXPECT_FALSE(simCfg.profiler().has_value());
}

TEST(ProfilerFlagsTest, ProfileSetsTheProfilerWithItsDefaults) {
  thrift::Simulation simCfg;

  ProfilerFlags::apply({.profile = true}, simCfg);

  EXPECT_EQ(simCfg.profiler(), thrift::ProfilerConfig());
}

TEST(ProfilerFlagsTest, TracePathAloneTurnsTheProfilerOn) {
  thrift::Simulation simCfg;

  ProfilerFlags::apply({.tracePath = "t.json"}, simCfg);

  ASSERT_TRUE(simCfg.profiler().has_value());
  EXPECT_EQ(*simCfg.profiler()->tracePath(), "t.json");
}

TEST(ProfilerFlagsTest, OtherFlagsWithoutTheProfilerChangeNothing) {
  thrift::Simulation simCfg;

  ProfilerFlags::apply({.verbosity = 2, .upload = false}, simCfg);

  EXPECT_FALSE(simCfg.profiler().has_value());
}

TEST(ProfilerFlagsTest, FlagsOverrideTheConfigsProfiler) {
  thrift::Simulation simCfg;
  simCfg.profiler().emplace().verbosity() = 1;
  simCfg.profiler()->windowStartNs() = 5;

  ProfilerFlags::apply(
      {.verbosity = 2,
       .ranks = "0,3,8-10",
       .windowNs = ":2000",
       .maxEventsPerContext = 9,
       .upload = false,
       .perRank = true},
      simCfg);

  thrift::ProfilerConfig expected;
  expected.verbosity() = 2;
  expected.ranks() = {0, 3, 8, 9, 10};
  expected.windowEndNs() = 2000;
  expected.maxEventsPerContext() = 9;
  expected.upload() = false;
  expected.outputMode() = thrift::ProfileOutputMode::PER_RANK;
  EXPECT_EQ(simCfg.profiler(), expected);
}

TEST(ProfilerFlagsTest, AnEmptyRankListRecordsEveryRank) {
  thrift::Simulation simCfg;
  simCfg.profiler().emplace().ranks() = {1};

  ProfilerFlags::apply({.ranks = ""}, simCfg);

  EXPECT_TRUE(simCfg.profiler()->ranks()->empty());
}

TEST(ProfilerFlagsTest, RejectsAMalformedRankRange) {
  thrift::Simulation simCfg;

  EXPECT_THAT(
      [&]() {
        ProfilerFlags::apply({.profile = true, .ranks = "4-2"}, simCfg);
      },
      ThrowsMessage<std::invalid_argument>(
          StrEq("--packsim_profile_ranks: \"4-2\" is not a rank range")));
}

TEST(ProfilerFlagsTest, RejectsAWindowWithoutAColon) {
  thrift::Simulation simCfg;

  EXPECT_THAT(
      [&]() {
        ProfilerFlags::apply({.profile = true, .windowNs = "100"}, simCfg);
      },
      ThrowsMessage<std::invalid_argument>(StrEq(
          "--packsim_profile_window_ns: \"100\" is not <start>:<end>; "
          "either side may be empty")));
}

TEST(ProfilerFlagsTest, RejectsARankListOfMoreThan65536Ranks) {
  thrift::Simulation simCfg;

  EXPECT_THAT(
      [&]() {
        ProfilerFlags::apply(
            {.profile = true, .ranks = "0-4294967295"}, simCfg);
      },
      ThrowsMessage<std::invalid_argument>(StrEq(
          "--packsim_profile_ranks: \"0-4294967295\" names more than 65536 "
          "ranks")));
}

TEST(ProfilerFlagsTest, RejectsAWindowThatStartsAfterItEnds) {
  thrift::Simulation simCfg;

  EXPECT_THAT(
      [&]() {
        ProfilerFlags::apply({.profile = true, .windowNs = "20:10"}, simCfg);
      },
      ThrowsMessage<std::invalid_argument>(StrEq(
          "--packsim_profile_window_ns: window 20:10 ns starts after it "
          "ends")));
}

TEST(ProfilerFlagsTest, RejectsAWindowBoundPastTheLargestSimulatedTime) {
  thrift::Simulation simCfg;

  EXPECT_THAT(
      [&]() {
        ProfilerFlags::apply(
            {.profile = true, .windowNs = ":18446744073710"}, simCfg);
      },
      ThrowsMessage<std::invalid_argument>(StrEq(
          "--packsim_profile_window_ns: window :18446744073710 ns has a "
          "bound above 18446744073709 ns, the largest simulated time")));
}

TEST(ProfilerFlagsTest, AcceptsAWindowUpToTheLargestSimulatedTime) {
  thrift::Simulation simCfg;

  ProfilerFlags::apply(
      {.profile = true, .windowNs = "5:18446744073709"}, simCfg);

  EXPECT_EQ(*simCfg.profiler()->windowEndNs(), ProfilerFlags::kMaxWindowNs);
}

TEST(ProfilerFlagsTest, RejectsAVerbosityAboveTwo) {
  thrift::Simulation simCfg;

  EXPECT_THAT(
      [&]() {
        ProfilerFlags::apply({.profile = true, .verbosity = 3}, simCfg);
      },
      ThrowsMessage<std::invalid_argument>(
          StrEq("--packsim_profile_verbosity: 3 is not 0, 1 or 2")));
}

} // namespace
} // namespace packsim
