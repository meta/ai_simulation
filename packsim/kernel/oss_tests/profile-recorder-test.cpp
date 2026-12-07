/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/kernel/profile-recorder.h"

#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <stdexcept>
#include <string>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "packsim/kernel/profile-device-ranks.h"
#include "packsim/kernel/time.h"

namespace packsim {
namespace {

using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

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

// `ns` nanoseconds and `fs` femtoseconds.
Time nsAndFs(const uint64_t ns, const uint64_t fs) {
  return Time(Time::fromNs(ns).getFs() + fs);
}

TEST(ProfileRecorderTest, OpenLaneAddsALaneWhenEveryLaneHoldsASpan) {
  ProfileRecorder recorder({});

  const auto first = recorder.openLane(1, 0, Time::fromNs(0));
  const auto second = recorder.openLane(1, 0, Time::fromNs(5));

  EXPECT_EQ(first.index, 0);
  EXPECT_EQ(first.tid, 1);
  EXPECT_TRUE(first.isNew);
  EXPECT_EQ(second.index, 1);
  EXPECT_EQ(second.tid, 2);
  EXPECT_TRUE(second.isNew);
}

TEST(ProfileRecorderTest, OpenLaneGivesASpanTheLowestLaneFreeAtItsBegin) {
  ProfileRecorder recorder({});
  const auto lane0 = recorder.openLane(1, 0, Time::fromNs(0));
  const auto lane1 = recorder.openLane(1, 0, Time::fromNs(1));
  const auto lane2 = recorder.openLane(1, 0, Time::fromNs(2));
  // Freed in the order 2, 0, 1: the lowest free lane is neither the first nor
  // the last one freed.
  recorder.closeLane(
      1, 0, lane2.index, Time::fromNs(5), ProfileLaneEnd::RELEASE);
  recorder.closeLane(
      1, 0, lane0.index, Time::fromNs(6), ProfileLaneEnd::RELEASE);
  recorder.closeLane(
      1, 0, lane1.index, Time::fromNs(7), ProfileLaneEnd::RELEASE);

  const auto next = recorder.openLane(1, 0, Time::fromNs(10));

  EXPECT_EQ(next.index, lane0.index);
  EXPECT_EQ(next.tid, lane0.tid);
  EXPECT_FALSE(next.isNew);
}

TEST(ProfileRecorderTest, ASpanThatReleasesItsEndFreesItsLaneAtThatTime) {
  ProfileRecorder recorder({});
  const auto released = recorder.openLane(1, 0, Time::fromNs(0));
  recorder.closeLane(
      1, 0, released.index, Time::fromNs(10), ProfileLaneEnd::RELEASE);

  const auto atEnd = recorder.openLane(1, 0, Time::fromNs(10));

  EXPECT_EQ(atEnd.index, released.index);
  EXPECT_FALSE(atEnd.isNew);
}

TEST(ProfileRecorderTest, ASpanThatHoldsItsEndKeepsItsLaneUntilTheNextNs) {
  ProfileRecorder recorder({});
  const auto held = recorder.openLane(1, 0, Time::fromNs(0));
  recorder.closeLane(
      1, 0, held.index, nsAndFs(10, 300'000), ProfileLaneEnd::HOLD);

  // Opens in the nanosecond the held span ends in, after its end.
  const auto sameNs = recorder.openLane(1, 0, nsAndFs(10, 600'000));
  const auto nextNs = recorder.openLane(1, 0, Time::fromNs(11));

  EXPECT_EQ(sameNs.index, 1);
  EXPECT_EQ(nextNs.index, held.index);
}

TEST(ProfileRecorderTest, ASpanWithinOneNsHoldsItsLaneUntilTheNextNs) {
  ProfileRecorder recorder({});
  // Written with zero length: it begins and ends in nanosecond 5.
  const auto brief = recorder.openLane(1, 0, nsAndFs(5, 100'000));
  recorder.closeLane(
      1, 0, brief.index, nsAndFs(5, 200'000), ProfileLaneEnd::RELEASE);

  const auto sameNs = recorder.openLane(1, 0, nsAndFs(5, 300'000));
  const auto nextNs = recorder.openLane(1, 0, Time::fromNs(6));

  EXPECT_EQ(sameNs.index, 1);
  EXPECT_EQ(nextNs.index, brief.index);
}

TEST(
    ProfileRecorderTest,
    ASpanThatHoldsAnEndOnAWholeNsKeepsItsLaneUntilTheNextNs) {
  ProfileRecorder recorder({});
  const auto held = recorder.openLane(1, 0, Time::fromNs(0));
  recorder.closeLane(1, 0, held.index, Time::fromNs(10), ProfileLaneEnd::HOLD);

  const auto atEnd = recorder.openLane(1, 0, Time::fromNs(10));
  const auto nextNs = recorder.openLane(1, 0, Time::fromNs(11));

  EXPECT_EQ(atEnd.index, 1);
  EXPECT_EQ(nextNs.index, held.index);
}

TEST(
    ProfileRecorderTest,
    ASpanUnderOneNsWrittenAcrossTwoNsFreesItsLaneAtItsEnd) {
  ProfileRecorder recorder({});
  // 0.2 ns long, but written from nanosecond 5 to nanosecond 6, so its
  // written length is not zero.
  const auto brief = recorder.openLane(1, 0, nsAndFs(5, 900'000));
  recorder.closeLane(
      1, 0, brief.index, nsAndFs(6, 100'000), ProfileLaneEnd::RELEASE);

  const auto atEnd = recorder.openLane(1, 0, nsAndFs(6, 100'000));

  EXPECT_EQ(atEnd.index, brief.index);
  EXPECT_FALSE(atEnd.isNew);
}

TEST(ProfileRecorderTest, EachProcessNumbersTheLanesOfAllItsGroupsFromOne) {
  ProfileRecorder recorder({});

  const auto groupA = recorder.openLane(1, 7, Time::fromNs(0));
  const auto groupB = recorder.openLane(1, 8, Time::fromNs(0));
  const auto otherPid = recorder.openLane(2, 7, Time::fromNs(0));

  EXPECT_EQ(groupA.index, 0);
  EXPECT_EQ(groupA.tid, 1);
  EXPECT_EQ(groupB.index, 0);
  EXPECT_EQ(groupB.tid, 2);
  EXPECT_EQ(otherPid.index, 0);
  EXPECT_EQ(otherPid.tid, 1);
}

TEST(ProfileRecorderTest, ClosingALaneThatHoldsNoSpanThrows) {
  ProfileRecorder recorder({});
  const auto lane = recorder.openLane(1, 0, Time::fromNs(0));
  recorder.closeLane(
      1, 0, lane.index, Time::fromNs(1), ProfileLaneEnd::RELEASE);

  EXPECT_THAT(
      [&]() {
        recorder.closeLane(
            1, 0, lane.index, Time::fromNs(2), ProfileLaneEnd::RELEASE);
      },
      ThrowsMessage<std::invalid_argument>(HasSubstr("holds no open span")));
}

TEST(ProfileRecorderTest, ClosingALanePastTheLastLaneOfItsGroupThrows) {
  ProfileRecorder recorder({});
  const auto lane = recorder.openLane(1, 0, Time::fromNs(0));

  EXPECT_THAT(
      [&]() {
        recorder.closeLane(
            1, 0, lane.index + 1, Time::fromNs(2), ProfileLaneEnd::RELEASE);
      },
      ThrowsMessage<std::invalid_argument>(HasSubstr("holds no open span")));
}

TEST(ProfileRecorderTest, ClosingALaneOfAGroupWithNoLanesThrows) {
  ProfileRecorder recorder({});

  EXPECT_THAT(
      [&]() {
        recorder.closeLane(1, 9, 0, Time::fromNs(2), ProfileLaneEnd::RELEASE);
      },
      ThrowsMessage<std::invalid_argument>(HasSubstr("holds no open span")));
}

TEST(ProfileRecorderTest, ClosingALaneBeforeItsSpanBeganThrows) {
  ProfileRecorder recorder({});
  const auto lane = recorder.openLane(1, 0, Time::fromNs(100));

  EXPECT_THAT(
      [&]() {
        recorder.closeLane(
            1, 0, lane.index, Time::fromNs(50), ProfileLaneEnd::RELEASE);
      },
      ThrowsMessage<std::invalid_argument>(HasSubstr("before its span began")));
}

TEST(ProfileRecorderTest, DeviceRanksIsNullWithoutATable) {
  const ProfileRecorder recorder({});

  EXPECT_EQ(recorder.deviceRanks(), nullptr);
}

TEST(ProfileRecorderTest, DeviceRanksIsTheTableTheOptionsGive) {
  const auto table = std::make_shared<const ProfileDeviceRanks>(
      std::vector<std::vector<uint32_t>>{{1, 2}, {0, 5}});

  const ProfileRecorder recorder({.deviceRanks = table});

  EXPECT_EQ(recorder.deviceRanks(), table.get());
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
