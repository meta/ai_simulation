/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/kernel/profile-recorder.h"

#include <cstdint>
#include <limits>
#include <span>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "packsim/kernel/time.h"

namespace packsim {
namespace {

// The begin times, in nanoseconds, of the events `recorder` kept.
std::vector<uint64_t> keptBeginNs(const ProfileRecorder& recorder) {
  std::vector<uint64_t> begins;
  for (const auto& event : recorder.events()) {
    begins.emplace_back(event.beginFs / 1'000'000);
  }
  return begins;
}

TEST(ProfileRecorderTest, InternGivesOneIdPerTextAndZeroToTheEmptyString) {
  ProfileRecorder recorder({});

  const auto span = recorder.intern("span");
  const auto other = recorder.intern("other");

  EXPECT_EQ(recorder.intern(""), 0);
  EXPECT_EQ(recorder.intern("span"), span);
  EXPECT_NE(other, span);
  EXPECT_EQ(recorder.strings()[span], "span");
}

TEST(ProfileRecorderTest, KeepsTheArgumentsOfEachEvent) {
  ProfileRecorder recorder({});
  const auto name = recorder.intern("n");
  const auto key = recorder.intern("k");
  const auto value = recorder.intern("v");

  recorder.recordSpan(
      ProfileLevel::KINETO,
      Time::fromNs(1),
      Time::fromNs(2),
      name,
      name,
      0,
      0,
      {ProfileArg::ofInt(key, -3), ProfileArg::ofString(key, value)});
  recorder.recordInstant(
      ProfileLevel::KINETO,
      Time::fromNs(3),
      name,
      name,
      0,
      0,
      {ProfileArg::ofUint(key, 7)});

  ASSERT_EQ(recorder.events().size(), 2);
  const auto& span = recorder.events()[0];
  const auto& instant = recorder.events()[1];
  EXPECT_EQ(span.phase, 'X');
  EXPECT_EQ(span.numArgs, 2);
  EXPECT_EQ(instant.phase, 'i');
  EXPECT_EQ(instant.firstArg, 2);
  EXPECT_EQ(recorder.args()[1].value, value);
  EXPECT_EQ(recorder.args()[2].value, 7);
}

TEST(ProfileRecorderTest, KeepsArgumentsBuiltAtRunTime) {
  ProfileRecorder recorder({});
  const auto name = recorder.intern("n");
  const auto key = recorder.intern("k");
  std::vector<ProfileArg> args{ProfileArg::ofUint(key, 1)};
  args.emplace_back(ProfileArg::ofUint(key, 2));

  recorder.recordSpan(
      ProfileLevel::KINETO,
      Time::fromNs(1),
      Time::fromNs(2),
      name,
      name,
      0,
      0,
      std::span<const ProfileArg>(args));
  recorder.recordInstant(
      ProfileLevel::KINETO,
      Time::fromNs(3),
      name,
      name,
      0,
      0,
      std::span<const ProfileArg>(args).first(1));

  ASSERT_EQ(recorder.events().size(), 2);
  EXPECT_EQ(recorder.events()[0].numArgs, 2);
  EXPECT_EQ(recorder.events()[1].firstArg, 2);
  EXPECT_EQ(recorder.events()[1].numArgs, 1);
  EXPECT_EQ(recorder.args()[1].value, 2);
}

TEST(ProfileRecorderTest, RecordsAFlowMarkerAsAZeroLengthEndOfItsFlow) {
  ProfileRecorder recorder({});
  const auto name = recorder.intern("n");
  const auto key = recorder.intern("k");

  recorder.recordFlowStartMarker(
      ProfileLevel::KINETO,
      Time::fromNs(4),
      9,
      name,
      name,
      1,
      2,
      {ProfileArg::ofUint(key, 64)});
  recorder.recordFlowEndMarker(
      ProfileLevel::KINETO, Time::fromNs(7), 9, name, name, 1, 3);

  ASSERT_EQ(recorder.events().size(), 2);
  const auto& start = recorder.events()[0];
  const auto& end = recorder.events()[1];
  EXPECT_EQ(start.phase, 'S');
  EXPECT_EQ(start.beginFs, Time::fromNs(4).getFs());
  EXPECT_EQ(start.endFs, start.beginFs);
  EXPECT_EQ(start.flowKey, 9);
  EXPECT_EQ(start.numArgs, 1);
  EXPECT_EQ(end.phase, 'F');
  EXPECT_EQ(end.beginFs, Time::fromNs(7).getFs());
  EXPECT_EQ(end.endFs, end.beginFs);
  EXPECT_EQ(end.flowKey, 9);
  EXPECT_EQ(end.numArgs, 0);
}

TEST(ProfileRecorderTest, RecordsEveryRankUnlessTheConfigNamesSome) {
  EXPECT_TRUE(ProfileRecorder({}).recordsRank(9));
  const ProfileRecorder some({.ranks = {8, 0, 3, 8}});
  EXPECT_TRUE(some.recordsRank(0));
  EXPECT_TRUE(some.recordsRank(3));
  EXPECT_TRUE(some.recordsRank(8));
  EXPECT_FALSE(some.recordsRank(4));
}

TEST(ProfileRecorderTest, RecordsOnlyLevelsUpToTheVerbosity) {
  ProfileRecorder recorder({.verbosity = 1});
  const auto name = recorder.intern("n");

  for (const auto level :
       {ProfileLevel::KINETO, ProfileLevel::ENGINE, ProfileLevel::DETAIL}) {
    recorder.recordInstant(
        level, Time::fromNs(static_cast<uint64_t>(level)), name, name, 0, 0);
  }

  EXPECT_TRUE(recorder.isOn(ProfileLevel::ENGINE));
  EXPECT_FALSE(recorder.isOn(ProfileLevel::DETAIL));
  EXPECT_EQ(keptBeginNs(recorder), (std::vector<uint64_t>{0, 1}));
}

TEST(ProfileRecorderTest, KeepsSpansThatOverlapTheWindowUnclipped) {
  ProfileRecorder recorder({.windowStartNs = 100, .windowEndNs = 200});
  const auto name = recorder.intern("n");
  const auto span = [&](const uint64_t beginNs, const uint64_t endNs) {
    recorder.recordSpan(
        ProfileLevel::KINETO,
        Time::fromNs(beginNs),
        Time::fromNs(endNs),
        name,
        name,
        0,
        0);
  };

  // Ends before the window, ends at its start, crosses it, begins at its
  // end.
  span(10, 99);
  span(20, 100);
  span(150, 300);
  span(200, 210);

  EXPECT_EQ(keptBeginNs(recorder), (std::vector<uint64_t>{20, 150}));
  EXPECT_EQ(recorder.events()[1].endFs, Time::fromNs(300).getFs());
}

TEST(ProfileRecorderTest, AWindowBoundPastTheLargestTimeSaturates) {
  constexpr uint64_t kMaxFs = std::numeric_limits<uint64_t>::max();
  constexpr uint64_t kPastMaxNs = kMaxFs / 1'000'000 + 1;
  ProfileRecorder unbounded({.windowEndNs = kPastMaxNs});
  ProfileRecorder late({.windowStartNs = kPastMaxNs});
  for (auto* recorder : {&unbounded, &late}) {
    const auto name = recorder->intern("n");
    recorder->recordInstant(
        ProfileLevel::KINETO, Time(kMaxFs - 1), name, name, 0, 0);
  }

  EXPECT_EQ(unbounded.events().size(), 1);
  EXPECT_TRUE(late.events().empty());
}

TEST(ProfileRecorderTest, MoreThan255ArgumentsAbort) {
  ProfileRecorder recorder({});
  const auto name = recorder.intern("n");
  const std::vector<ProfileArg> args(256, ProfileArg::ofUint(name, 0));

  EXPECT_DEATH(
      recorder.recordInstant(
          ProfileLevel::KINETO,
          Time::fromNs(1),
          name,
          name,
          0,
          0,
          std::span<const ProfileArg>(args)),
      "");
}

TEST(ProfileRecorderTest, CountsEventsPastTheCapAsDropped) {
  ProfileRecorder recorder({.maxEvents = 2});
  const auto name = recorder.intern("n");

  for (uint64_t ns = 0; ns < 5; ++ns) {
    recorder.recordFlowStart(
        ProfileLevel::KINETO, Time::fromNs(ns), ns + 1, name, name, 0, 0);
  }

  EXPECT_EQ(keptBeginNs(recorder), (std::vector<uint64_t>{0, 1}));
  EXPECT_EQ(recorder.droppedEvents(), 3);
}

TEST(ProfileRecorderTest, FilteredEventsDoNotCountAsDropped) {
  ProfileRecorder recorder({.verbosity = 0, .maxEvents = 0});
  const auto name = recorder.intern("n");

  recorder.recordInstant(
      ProfileLevel::DETAIL, Time::fromNs(1), name, name, 0, 0);

  EXPECT_EQ(recorder.droppedEvents(), 0);
}

} // namespace
} // namespace packsim
