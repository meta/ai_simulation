/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/kernel/chrome-trace-writer.h"

#include <cstdint>
#include <fstream>
#include <iterator>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include <fmt/format.h>
#include <folly/compression/Compression.h>
#include <folly/json/dynamic.h>
#include <folly/testing/TestUtil.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "packsim/kernel/profile-recorder.h"
#include "packsim/kernel/time.h"

namespace packsim {
namespace {

using ::testing::HasSubstr;
using ::testing::Not;

constexpr uint32_t kPid = 3;
constexpr uint32_t kTid = 7;

std::string writeText(
    const std::vector<const ProfileRecorder*>& recorders,
    const ChromeTraceWriteOptions& options = {}) {
  std::string text;
  ChromeTraceWriter(recorders).write(
      [&](const std::string_view piece) { text.append(piece); }, options);
  return text;
}

// The lines of `text` that contain `needle`, without their indentation and
// trailing comma.
std::vector<std::string> linesWith(
    const std::string& text,
    const std::string& needle) {
  std::vector<std::string> lines;
  std::istringstream in(text);
  for (std::string line; std::getline(in, line);) {
    if (line.find(needle) == std::string::npos) {
      continue;
    }
    line.erase(0, line.find_first_not_of(' '));
    if (line.ends_with(',')) {
      line.pop_back();
    }
    lines.emplace_back(line);
  }
  return lines;
}

// A span named `name` on row (kPid, kTid) from `beginNs` to `endNs`.
void addSpan(
    ProfileRecorder& recorder,
    const std::string& name,
    const uint64_t beginNs,
    const uint64_t endNs,
    const uint32_t tid = kTid) {
  recorder.recordSpan(
      ProfileLevel::KINETO,
      Time::fromNs(beginNs),
      Time::fromNs(endNs),
      recorder.intern(name),
      recorder.intern("cat"),
      kPid,
      tid);
}

TEST(ChromeTraceWriterTest, WritesTheKinetoHeaderAndEveryRecordKind) {
  ProfileRecorder recorder({});
  recorder.addProcess(
      {.pid = kPid,
       .name = recorder.intern("P"),
       .labels = recorder.intern("L"),
       .sortIndex = 5,
       .rank = 3});
  recorder.addRow(
      {.pid = kPid,
       .tid = kTid,
       .name = recorder.intern("R"),
       .sortIndex = kTid,
       .laneTidStride = 0,
       .numberLanes = false});
  // A row and a process without events get no metadata records.
  recorder.addRow(
      {.pid = kPid,
       .tid = kTid + 1,
       .name = recorder.intern("empty row"),
       .sortIndex = kTid + 1,
       .laneTidStride = 0,
       .numberLanes = false});
  recorder.addProcess(
      {.pid = kPid + 1,
       .name = recorder.intern("empty process"),
       .labels = 0,
       .sortIndex = 6,
       .rank = 4});
  recorder.addDevice(
      {.rank = 3,
       .properties = folly::dynamic::object("id", 3)("name", "X"),
       .distributedBackend = "test"});
  const auto cat = recorder.intern("cat");
  const auto flow = recorder.intern("flow");
  recorder.recordSpan(
      ProfileLevel::KINETO,
      Time(1'234'999'999),
      Time(5'000'000'001),
      recorder.intern("span"),
      cat,
      kPid,
      kTid,
      {ProfileArg::ofInt(recorder.intern("stream"), 2)});
  recorder.recordInstant(
      ProfileLevel::KINETO,
      Time::fromNs(2000),
      recorder.intern("mark"),
      cat,
      kPid,
      kTid,
      {ProfileArg::ofString(recorder.intern("peer"), recorder.intern("x"))});
  recorder.recordFlowStart(
      ProfileLevel::KINETO,
      Time::fromNs(1500),
      9,
      flow,
      recorder.intern("fc"),
      kPid,
      kTid);
  recorder.recordFlowEnd(
      ProfileLevel::KINETO,
      Time::fromNs(4000),
      9,
      flow,
      recorder.intern("fc"),
      kPid,
      kTid);

  const std::string expected = R"({
  "schemaVersion": 1,
  "deviceProperties": [{"id":3,"name":"X"}],
  "packsim": {"droppedEvents":0,"events":4,"run":"r","unmatchedFlows":0},
  "displayTimeUnit": "ms",
  "baseTimeNanoseconds": 0,
  "traceEvents": [
    {"name": "process_name", "ph": "M", "ts": 0, "pid": 3, "tid": 0, "args": {"name": "P"}},
    {"name": "process_labels", "ph": "M", "ts": 0, "pid": 3, "tid": 0, "args": {"labels": "L"}},
    {"name": "process_sort_index", "ph": "M", "ts": 0, "pid": 3, "tid": 0, "args": {"sort_index": 5}},
    {"name": "thread_name", "ph": "M", "ts": 0, "pid": 3, "tid": 7, "args": {"name": "R"}},
    {"name": "thread_sort_index", "ph": "M", "ts": 0, "pid": 3, "tid": 7, "args": {"sort_index": 7}},
    {"name": "span", "cat": "cat", "ph": "X", "ts": 1.234, "dur": 3.766, "pid": 3, "tid": 7, "args": {"stream": 2}},
    {"name": "mark", "cat": "cat", "ph": "i", "ts": 2.000, "s": "t", "pid": 3, "tid": 7, "args": {"peer": "x"}},
    {"ph": "s", "id": 1, "pid": 3, "tid": 7, "ts": 1.500, "cat": "fc", "name": "flow"},
    {"ph": "f", "id": 1, "pid": 3, "tid": 7, "ts": 4.000, "cat": "fc", "name": "flow", "bp": "e"}
  ]
}
)";
  EXPECT_EQ(
      writeText(
          {&recorder},
          {.runMetadata = folly::dynamic::object("run", "r"), .rank = {}}),
      expected);
}

TEST(ChromeTraceWriterTest, FlooredEndpointsKeepANestedSpanInsideItsParent) {
  ProfileRecorder recorder({});
  const auto cat = recorder.intern("cat");
  // Parent 1000.9 ns to 2000.0 ns, child 1001.0 ns to 2000.0 ns. Flooring each
  // duration would end the parent at 1999 ns, before its child.
  recorder.recordSpan(
      ProfileLevel::KINETO,
      Time(1'000'900'000),
      Time::fromNs(2000),
      recorder.intern("parent"),
      cat,
      kPid,
      kTid);
  recorder.recordSpan(
      ProfileLevel::KINETO,
      Time::fromNs(1001),
      Time::fromNs(2000),
      recorder.intern("child"),
      cat,
      kPid,
      kTid);

  const auto text = writeText({&recorder});

  EXPECT_THAT(text, HasSubstr("\"ts\": 1.000, \"dur\": 1.000"));
  EXPECT_THAT(text, HasSubstr("\"ts\": 1.001, \"dur\": 0.999"));
}

TEST(
    ChromeTraceWriterTest,
    TextDoesNotDependOnHowEventsAreSplitAcrossRecorders) {
  const auto record = [](ProfileRecorder& recorder, const uint32_t i) {
    const auto key = recorder.intern("k");
    recorder.recordSpan(
        ProfileLevel::KINETO,
        Time::fromNs(10 * (i % 3)),
        Time::fromNs(100 - i),
        recorder.intern(i % 2 == 0 ? "even" : "odd"),
        recorder.intern("cat"),
        kPid + i % 2,
        kTid,
        {ProfileArg::ofUint(key, i)});
  };
  ProfileRecorder whole({});
  for (uint32_t i = 0; i < 8; ++i) {
    record(whole, i);
  }
  // Two recorders that intern the same strings in another order.
  ProfileRecorder first({});
  ProfileRecorder second({});
  std::ignore = second.intern("odd");
  std::ignore = second.intern("cat");
  for (uint32_t i = 8; i-- > 0;) {
    record(i % 3 == 0 ? first : second, i);
  }

  EXPECT_EQ(writeText({&first, &second}), writeText({&whole}));
  EXPECT_EQ(writeText({&second, &first}), writeText({&whole}));
}

TEST(ChromeTraceWriterTest, KeepsOnlyFlowsWithBothPointsAndNumbersThemByStart) {
  ProfileRecorder recorder({});
  const auto name = recorder.intern("f");
  const auto start = [&](const uint64_t ns, const uint64_t key) {
    recorder.recordFlowStart(
        ProfileLevel::KINETO, Time::fromNs(ns), key, name, name, kPid, kTid);
  };
  const auto end = [&](const uint64_t ns, const uint64_t key) {
    recorder.recordFlowEnd(
        ProfileLevel::KINETO, Time::fromNs(ns), key, name, name, kPid, kTid);
  };
  start(5, 100);
  end(9, 100);
  start(1, 200);
  end(2, 200);
  // A start without an end, and an end without a start.
  start(3, 300);
  end(4, 400);

  std::string text;
  const auto stats =
      ChromeTraceWriter({&recorder})
          .write([&](const std::string_view piece) { text.append(piece); }, {});

  const std::vector<std::string> expected{
      R"({"ph": "s", "id": 1, "pid": 3, "tid": 7, "ts": 0.001, "cat": "f", "name": "f"})",
      R"({"ph": "s", "id": 2, "pid": 3, "tid": 7, "ts": 0.005, "cat": "f", "name": "f"})",
      R"({"ph": "f", "id": 1, "pid": 3, "tid": 7, "ts": 0.002, "cat": "f", "name": "f", "bp": "e"})",
      R"({"ph": "f", "id": 2, "pid": 3, "tid": 7, "ts": 0.009, "cat": "f", "name": "f", "bp": "e"})"};
  EXPECT_EQ(linesWith(text, "\"id\": "), expected);
  EXPECT_EQ(stats.unmatchedFlows, 2);
  EXPECT_THAT(text, HasSubstr("\"unmatchedFlows\":2"));
}

TEST(ChromeTraceWriterTest, WritesEveryFlowStartBeforeAnyFlowEnd) {
  // The end sits on a pid that sorts before the start's pid, at the same time.
  ProfileRecorder recorder({});
  const auto name = recorder.intern("f");
  addSpan(recorder, "device", 10, 20, kTid);
  recorder.recordFlowStart(
      ProfileLevel::KINETO, Time::fromNs(10), 1, name, name, kPid + 1, kTid);
  recorder.recordFlowEnd(
      ProfileLevel::KINETO, Time::fromNs(10), 1, name, name, kPid, kTid);

  const std::vector<std::string> expected{
      R"({"name": "device", "cat": "cat", "ph": "X", "ts": 0.010, "dur": 0.010, "pid": 3, "tid": 7, "args": {}})",
      R"({"ph": "s", "id": 1, "pid": 4, "tid": 7, "ts": 0.010, "cat": "f", "name": "f"})",
      R"({"ph": "f", "id": 1, "pid": 3, "tid": 7, "ts": 0.010, "cat": "f", "name": "f", "bp": "e"})"};
  EXPECT_EQ(linesWith(writeText({&recorder}), "\"ts\": 0.010"), expected);
}

TEST(ChromeTraceWriterTest, BindsAFlowToItsMarkersAndWritesThemAfterTheSpans) {
  ProfileRecorder recorder({});
  const auto category = recorder.intern("msg");
  const auto bytes = recorder.intern("bytes");
  addSpan(recorder, "recv", 2, 9, kTid);
  addSpan(recorder, "send", 4, 6, kTid + 1);
  recorder.recordFlowStartMarker(
      ProfileLevel::KINETO,
      Time::fromNs(4),
      5,
      recorder.intern("leaves"),
      category,
      kPid,
      kTid + 1,
      {ProfileArg::ofUint(bytes, 64)});
  // The end marker's row sorts before the start marker's row.
  recorder.recordFlowEndMarker(
      ProfileLevel::KINETO,
      Time::fromNs(9),
      5,
      recorder.intern("arrives"),
      category,
      kPid,
      kTid,
      {ProfileArg::ofUint(bytes, 64)});

  const std::vector<std::string> expected{
      R"({"name": "recv", "cat": "cat", "ph": "X", "ts": 0.002, "dur": 0.007, "pid": 3, "tid": 7, "args": {}})",
      R"({"name": "send", "cat": "cat", "ph": "X", "ts": 0.004, "dur": 0.002, "pid": 3, "tid": 8, "args": {}})",
      R"({"name": "leaves", "cat": "msg", "ph": "X", "ts": 0.004, "dur": 0.000, "pid": 3, "tid": 8, "bind_id": 4294967296, "flow_out": true, "args": {"bytes": 64}})",
      R"({"name": "arrives", "cat": "msg", "ph": "X", "ts": 0.009, "dur": 0.000, "pid": 3, "tid": 7, "bind_id": 4294967296, "flow_in": true, "args": {"bytes": 64}})"};
  EXPECT_EQ(linesWith(writeText({&recorder}), "\"ph\": \"X\""), expected);
}

TEST(ChromeTraceWriterTest, KeepsOnlyMarkersWhoseFlowHasBothEnds) {
  ProfileRecorder recorder({});
  const auto name = recorder.intern("m");
  const auto start = [&](const uint64_t ns, const uint64_t key) {
    recorder.recordFlowStartMarker(
        ProfileLevel::KINETO, Time::fromNs(ns), key, name, name, kPid, kTid);
  };
  const auto end = [&](const uint64_t ns, const uint64_t key) {
    recorder.recordFlowEndMarker(
        ProfileLevel::KINETO, Time::fromNs(ns), key, name, name, kPid, kTid);
  };
  start(1, 100);
  end(2, 100);
  // A start without an end, and an end without a start.
  start(3, 200);
  end(4, 300);

  std::string text;
  const auto stats =
      ChromeTraceWriter({&recorder})
          .write([&](const std::string_view piece) { text.append(piece); }, {});

  EXPECT_THAT(
      linesWith(text, "\"bind_id\""),
      ::testing::ElementsAre(
          HasSubstr(
              "\"ts\": 0.001, \"dur\": 0.000, \"pid\": 3, \"tid\": 7, "
              "\"bind_id\": 4294967296, \"flow_out\": true"),
          HasSubstr(
              "\"ts\": 0.002, \"dur\": 0.000, \"pid\": 3, \"tid\": 7, "
              "\"bind_id\": 4294967296, \"flow_in\": true")));
  EXPECT_EQ(stats.events, 2);
  EXPECT_EQ(stats.unmatchedFlows, 2);
}

TEST(ChromeTraceWriterTest, ARepeatedStartMarkerOfAKeyJoinsNoFlow) {
  ProfileRecorder recorder({});
  const auto name = recorder.intern("m");
  recorder.recordFlowStartMarker(
      ProfileLevel::KINETO, Time::fromNs(1), 7, name, name, kPid, kTid);
  recorder.recordFlowStartMarker(
      ProfileLevel::KINETO, Time::fromNs(2), 7, name, name, kPid, kTid);
  recorder.recordFlowEndMarker(
      ProfileLevel::KINETO, Time::fromNs(3), 7, name, name, kPid, kTid);

  std::string text;
  const auto stats =
      ChromeTraceWriter({&recorder})
          .write([&](const std::string_view piece) { text.append(piece); }, {});

  EXPECT_THAT(
      linesWith(text, "\"bind_id\""),
      ::testing::ElementsAre(
          HasSubstr("\"ts\": 0.001, \"dur\": 0.000"),
          HasSubstr("\"ts\": 0.003, \"dur\": 0.000")));
  EXPECT_EQ(stats.unmatchedFlows, 1);
}

TEST(ChromeTraceWriterTest, NumbersTheFlowsOfMarkersAboveTheFlowsOfPoints) {
  ProfileRecorder recorder({});
  const auto name = recorder.intern("f");
  recorder.recordFlowStart(
      ProfileLevel::KINETO, Time::fromNs(1), 1, name, name, kPid, kTid);
  recorder.recordFlowEnd(
      ProfileLevel::KINETO, Time::fromNs(2), 1, name, name, kPid, kTid);
  recorder.recordFlowStartMarker(
      ProfileLevel::KINETO, Time::fromNs(1), 2, name, name, kPid, kTid);
  recorder.recordFlowEndMarker(
      ProfileLevel::KINETO, Time::fromNs(2), 2, name, name, kPid, kTid);
  recorder.recordFlowStartMarker(
      ProfileLevel::KINETO, Time::fromNs(3), 3, name, name, kPid, kTid);
  recorder.recordFlowEndMarker(
      ProfileLevel::KINETO, Time::fromNs(4), 3, name, name, kPid, kTid);

  const auto text = writeText({&recorder});

  // Perfetto numbers the flows of points from 0 with a 32-bit counter, in the
  // same table as the bind_id of each marker's flow.
  EXPECT_THAT(
      linesWith(text, "\"id\": "),
      ::testing::ElementsAre(HasSubstr("\"id\": 1,"), HasSubstr("\"id\": 1,")));
  // The starts, then the ends.
  EXPECT_THAT(
      linesWith(text, "\"bind_id\""),
      ::testing::ElementsAre(
          HasSubstr("\"bind_id\": 4294967296,"),
          HasSubstr("\"bind_id\": 4294967297,"),
          HasSubstr("\"bind_id\": 4294967296,"),
          HasSubstr("\"bind_id\": 4294967297,")));
}

TEST(ChromeTraceWriterTest, WritesFlowPointsBeforeMarkersOfTheSameTime) {
  ProfileRecorder recorder({});
  const auto name = recorder.intern("f");
  addSpan(recorder, "span", 1, 9);
  recorder.recordFlowStartMarker(
      ProfileLevel::KINETO, Time::fromNs(5), 1, name, name, kPid, kTid);
  recorder.recordFlowStart(
      ProfileLevel::KINETO, Time::fromNs(5), 1, name, name, kPid, kTid);
  recorder.recordFlowEndMarker(
      ProfileLevel::KINETO, Time::fromNs(9), 1, name, name, kPid, kTid);
  recorder.recordFlowEnd(
      ProfileLevel::KINETO, Time::fromNs(9), 1, name, name, kPid, kTid);

  const auto lines = linesWith(writeText({&recorder}), "\"pid\": 3");

  // Perfetto would bind a point read after a marker of its time and row to
  // that marker rather than to the span.
  EXPECT_THAT(
      lines,
      ::testing::ElementsAre(
          HasSubstr("\"name\": \"span\""),
          HasSubstr("\"ph\": \"s\""),
          HasSubstr("\"ph\": \"f\""),
          HasSubstr("\"flow_out\": true"),
          HasSubstr("\"flow_in\": true")));
}

TEST(ChromeTraceWriterTest, AMarkerTakesTheLaneOfTheInnermostSpanHoldingIt) {
  ProfileRecorder recorder({});
  recorder.addRow(
      {.pid = kPid,
       .tid = kTid,
       .name = recorder.intern("W"),
       .sortIndex = kTid,
       .laneTidStride = 100,
       .numberLanes = false});
  addSpan(recorder, "a", 0, 20);
  // Overlaps a without nesting: lane 1. Both spans hold 15 ns, and b, which
  // begins later, is the inner one.
  addSpan(recorder, "b", 5, 25);
  const auto name = recorder.intern("m");
  recorder.recordFlowStartMarker(
      ProfileLevel::KINETO, Time::fromNs(15), 1, name, name, kPid, kTid);
  // The flow's other end, without which the writer drops the marker.
  recorder.recordFlowEndMarker(
      ProfileLevel::KINETO, Time::fromNs(30), 1, name, name, kPid + 1, kTid);

  EXPECT_THAT(
      linesWith(writeText({&recorder}), "\"flow_out\""),
      ::testing::ElementsAre(HasSubstr("\"pid\": 3, \"tid\": 107")));
}

TEST(ChromeTraceWriterTest, AMarkerAtAZeroLengthSpanTakesThatSpansLane) {
  ProfileRecorder recorder({});
  recorder.addRow(
      {.pid = kPid,
       .tid = kTid,
       .name = recorder.intern("W"),
       .sortIndex = kTid,
       .laneTidStride = 100,
       .numberLanes = false});
  addSpan(recorder, "a", 0, 5);
  // Overlaps a without nesting: lane 1.
  addSpan(recorder, "c", 3, 10);
  // After a and c end: lane 0. Both c and z hold 10 ns, and z, which begins
  // later, is the inner one.
  addSpan(recorder, "z", 10, 10);
  const auto name = recorder.intern("m");
  recorder.recordFlowStartMarker(
      ProfileLevel::KINETO, Time::fromNs(10), 1, name, name, kPid, kTid);
  // The flow's other end, without which the writer drops the marker.
  recorder.recordFlowEndMarker(
      ProfileLevel::KINETO, Time::fromNs(30), 1, name, name, kPid + 1, kTid);

  EXPECT_THAT(
      linesWith(writeText({&recorder}), "\"flow_out\""),
      ::testing::ElementsAre(HasSubstr("\"pid\": 3, \"tid\": 7,")));
}

TEST(ChromeTraceWriterTest, PutsSpansOnLanesWhereTheyNestOrAreDisjoint) {
  ProfileRecorder recorder({});
  recorder.addRow(
      {.pid = kPid,
       .tid = kTid,
       .name = recorder.intern("W"),
       .sortIndex = kTid,
       .laneTidStride = 100,
       .numberLanes = true});
  addSpan(recorder, "a", 0, 10);
  // Nests in a: lane 0.
  addSpan(recorder, "b", 2, 5);
  // Overlaps a and b without nesting: lane 1.
  addSpan(recorder, "c", 3, 12);
  // Nests in a (lane 0) and in c (lane 1): c is the innermost.
  addSpan(recorder, "e", 5, 9);
  // Starts after a and b end: the lowest empty lane, 0.
  addSpan(recorder, "d", 11, 13);
  // The latest-starting open span holding it is c.
  recorder.recordInstant(
      ProfileLevel::KINETO,
      Time::fromNs(4),
      recorder.intern("mark"),
      recorder.intern("cat"),
      kPid,
      kTid);

  const auto text = writeText({&recorder});

  EXPECT_EQ(
      linesWith(text, "thread_name"),
      (std::vector<std::string>{
          R"({"name": "thread_name", "ph": "M", "ts": 0, "pid": 3, "tid": 7, "args": {"name": "W"}})",
          R"({"name": "thread_name", "ph": "M", "ts": 0, "pid": 3, "tid": 107, "args": {"name": "W 1"}})"}));
  // The tid of the one span or instant named `name`.
  const auto tidOf = [&](const std::string& name) -> uint64_t {
    const auto lines = linesWith(text, "\"name\": \"" + name + "\", \"cat\"");
    EXPECT_EQ(lines.size(), 1) << name;
    if (lines.size() != 1) {
      return 0;
    }
    if (lines[0].find("\"tid\": 107,") != std::string::npos) {
      return 107;
    }
    EXPECT_THAT(lines[0], HasSubstr(fmt::format("\"tid\": {},", kTid)));
    return kTid;
  };
  EXPECT_EQ(tidOf("a"), kTid);
  EXPECT_EQ(tidOf("b"), kTid);
  EXPECT_EQ(tidOf("c"), 107);
  EXPECT_EQ(tidOf("e"), 107);
  EXPECT_EQ(tidOf("d"), kTid);
  EXPECT_EQ(tidOf("mark"), 107);
}

TEST(ChromeTraceWriterTest, APointAtASpansEndStaysOnThatSpansLane) {
  ProfileRecorder recorder({});
  recorder.addRow(
      {.pid = kPid,
       .tid = kTid,
       .name = recorder.intern("W"),
       .sortIndex = kTid,
       .laneTidStride = 100,
       .numberLanes = false});
  addSpan(recorder, "a", 0, 10);
  addSpan(recorder, "b", 5, 20);
  const auto name = recorder.intern("f");
  recorder.recordFlowStart(
      ProfileLevel::KINETO, Time::fromNs(1), 1, name, name, kPid, kTid);
  recorder.recordFlowEnd(
      ProfileLevel::KINETO, Time::fromNs(20), 1, name, name, kPid, kTid);

  const auto text = writeText({&recorder});

  EXPECT_THAT(
      linesWith(text, "\"ph\": \"f\""),
      ::testing::ElementsAre(HasSubstr("\"tid\": 107, \"ts\": 0.020")));
  EXPECT_THAT(
      linesWith(text, "thread_name"),
      ::testing::ElementsAre(
          HasSubstr("\"tid\": 7, \"args\": {\"name\": \"W\"}"),
          HasSubstr("\"tid\": 107, \"args\": {\"name\": \"W\"}")));
}

TEST(
    ChromeTraceWriterTest,
    APointAtASpansEndTakesASpanThatBeginsThenElsewhere) {
  ProfileRecorder recorder({});
  recorder.addRow(
      {.pid = kPid,
       .tid = kTid,
       .name = recorder.intern("W"),
       .sortIndex = kTid,
       .laneTidStride = 100,
       .numberLanes = false});
  addSpan(recorder, "a", 0, 80);
  // Overlaps a without nesting: lane 1.
  addSpan(recorder, "wait", 50, 100);
  // Begins after a ends: lane 0 again.
  addSpan(recorder, "b", 100, 150);
  const auto name = recorder.intern("f");
  recorder.recordFlowStart(
      ProfileLevel::KINETO, Time::fromNs(10), 1, name, name, kPid, kTid);
  // Both wait and b hold 100; b begins then, so it is the innermost.
  recorder.recordFlowEnd(
      ProfileLevel::KINETO, Time::fromNs(100), 1, name, name, kPid, kTid);

  const auto text = writeText({&recorder});

  EXPECT_THAT(
      linesWith(text, "\"name\": \"wait\""),
      ::testing::ElementsAre(HasSubstr("\"tid\": 107,")));
  EXPECT_THAT(
      linesWith(text, "\"name\": \"b\""),
      ::testing::ElementsAre(HasSubstr("\"tid\": 7,")));
  EXPECT_THAT(
      linesWith(text, "\"ph\": \"f\""),
      ::testing::ElementsAre(HasSubstr("\"tid\": 7, \"ts\": 0.100")));
}

TEST(ChromeTraceWriterTest, PerRankFileHoldsOnlyThatRanksProcessesAndDevice) {
  ProfileRecorder recorder({});
  for (const uint32_t rank : {0U, 1U}) {
    recorder.addProcess(
        {.pid = rank,
         .name = recorder.intern(fmt::format("rank {}", rank)),
         .labels = 0,
         .sortIndex = rank,
         .rank = rank});
    recorder.addDevice(
        {.rank = rank,
         .properties = folly::dynamic::object("id", rank),
         .distributedBackend = "test",
         .worldSize = 4});
    recorder.recordSpan(
        ProfileLevel::KINETO,
        Time::fromNs(1),
        Time::fromNs(2),
        recorder.intern(fmt::format("span of {}", rank)),
        0,
        rank,
        0);
  }

  const auto text = writeText({&recorder}, {.rank = 1});

  EXPECT_THAT(text, HasSubstr("\"deviceProperties\": [{\"id\":1}]"));
  EXPECT_THAT(
      text,
      HasSubstr(
          "\"distributedInfo\": {\"backend\": \"test\", \"rank\": 1, "
          "\"world_size\": 4}"));
  EXPECT_THAT(text, HasSubstr("span of 1"));
  EXPECT_THAT(text, Not(HasSubstr("span of 0")));
  EXPECT_THAT(text, Not(HasSubstr("\"rank 0\"")));
  EXPECT_EQ(
      ChromeTraceWriter({&recorder}).ranks(), (std::vector<uint32_t>{0, 1}));
}

TEST(ChromeTraceWriterTest, PerRankFileOmitsTheWorldSizeOfARankWithNoDevice) {
  ProfileRecorder recorder({});
  recorder.addProcess(
      {.pid = 0,
       .name = recorder.intern("rank 0"),
       .labels = 0,
       .sortIndex = 0,
       .rank = 0});
  recorder.recordSpan(
      ProfileLevel::KINETO,
      Time::fromNs(1),
      Time::fromNs(2),
      recorder.intern("span"),
      0,
      0,
      0);

  EXPECT_THAT(
      writeText({&recorder}, {.rank = 0}),
      HasSubstr("\"distributedInfo\": {\"backend\": \"\", \"rank\": 0},"));
}

TEST(ChromeTraceWriterTest, PerRankFileCountsTheEventsOfUnregisteredPids) {
  ProfileRecorder recorder({});
  recorder.addProcess(
      {.pid = 0,
       .name = recorder.intern("rank 0"),
       .labels = 0,
       .sortIndex = 0,
       .rank = 0});
  for (const uint32_t pid : {0U, 5U, 5U}) {
    recorder.recordSpan(
        ProfileLevel::KINETO,
        Time::fromNs(1),
        Time::fromNs(2),
        recorder.intern(fmt::format("span of {}", pid)),
        0,
        pid,
        0);
  }
  const ChromeTraceWriter writer({&recorder});
  std::string text;

  const auto perRank = writer.write(
      [&](const std::string_view piece) { text.append(piece); }, {.rank = 0});
  const auto merged = writer.write([](const std::string_view) {}, {});

  EXPECT_EQ(perRank.events, 1);
  EXPECT_EQ(perRank.unregisteredPidEvents, 2);
  EXPECT_THAT(text, Not(HasSubstr("span of 5")));
  EXPECT_EQ(merged.events, 3);
  EXPECT_EQ(merged.unregisteredPidEvents, 0);
}

TEST(ChromeTraceWriterTest, EventsThatDifferOnlyInCategorySortByCategory) {
  const auto record = [](ProfileRecorder& recorder, const std::string& cat) {
    recorder.recordSpan(
        ProfileLevel::KINETO,
        Time::fromNs(1),
        Time::fromNs(2),
        recorder.intern("span"),
        recorder.intern(cat),
        kPid,
        kTid);
  };
  ProfileRecorder a({});
  ProfileRecorder b({});
  record(a, "b");
  record(b, "a");

  const auto text = writeText({&a, &b});

  EXPECT_EQ(text, writeText({&b, &a}));
  EXPECT_LT(text.find("\"cat\": \"a\""), text.find("\"cat\": \"b\""));
}

TEST(ChromeTraceWriterTest, PerRankFilesKeepTheMergedFlowIds) {
  ProfileRecorder recorder({});
  const auto name = recorder.intern("f");
  for (const uint32_t rank : {0U, 1U}) {
    recorder.addProcess(
        {.pid = rank,
         .name = recorder.intern(fmt::format("rank {}", rank)),
         .labels = 0,
         .sortIndex = rank,
         .rank = rank});
  }
  // Rank 0 starts flows 1 (to rank 1) and 2 (to itself); rank 1 starts flow 3
  // (to itself).
  recorder.recordFlowStart(
      ProfileLevel::KINETO, Time::fromNs(1), 10, name, name, 0, 0);
  recorder.recordFlowEnd(
      ProfileLevel::KINETO, Time::fromNs(5), 10, name, name, 1, 0);
  recorder.recordFlowStart(
      ProfileLevel::KINETO, Time::fromNs(2), 20, name, name, 0, 0);
  recorder.recordFlowEnd(
      ProfileLevel::KINETO, Time::fromNs(3), 20, name, name, 0, 0);
  recorder.recordFlowStart(
      ProfileLevel::KINETO, Time::fromNs(6), 30, name, name, 1, 0);
  recorder.recordFlowEnd(
      ProfileLevel::KINETO, Time::fromNs(7), 30, name, name, 1, 0);

  std::string text;
  const auto stats =
      ChromeTraceWriter({&recorder})
          .write(
              [&](const std::string_view piece) { text.append(piece); },
              {.rank = 1});

  EXPECT_EQ(
      linesWith(text, "\"id\": "),
      (std::vector<std::string>{
          R"({"ph": "s", "id": 3, "pid": 1, "tid": 0, "ts": 0.006, "cat": "f", "name": "f"})",
          R"({"ph": "f", "id": 1, "pid": 1, "tid": 0, "ts": 0.005, "cat": "f", "name": "f", "bp": "e"})",
          R"({"ph": "f", "id": 3, "pid": 1, "tid": 0, "ts": 0.007, "cat": "f", "name": "f", "bp": "e"})"}));
  EXPECT_EQ(stats.events, 3);
  EXPECT_EQ(stats.unmatchedFlows, 0);
}

TEST(ChromeTraceWriterTest, PointsOfOneKeyInTwoCategoriesAreTwoFlows) {
  ProfileRecorder recorder({});
  const auto name = recorder.intern("f");
  const auto a = recorder.intern("a");
  const auto b = recorder.intern("b");
  recorder.recordFlowStart(
      ProfileLevel::KINETO, Time::fromNs(1), 7, name, a, kPid, kTid);
  recorder.recordFlowEnd(
      ProfileLevel::KINETO, Time::fromNs(2), 7, name, b, kPid, kTid);

  std::string text;
  const auto stats =
      ChromeTraceWriter({&recorder})
          .write([&](const std::string_view piece) { text.append(piece); }, {});

  EXPECT_THAT(text, Not(HasSubstr("\"id\": ")));
  EXPECT_EQ(stats.unmatchedFlows, 2);
  EXPECT_EQ(stats.events, 0);
}

TEST(ChromeTraceWriterTest, AMarkerAndAPointOfOneKeyAreNotOneFlow) {
  ProfileRecorder recorder({});
  const auto name = recorder.intern("f");
  recorder.recordFlowStartMarker(
      ProfileLevel::KINETO, Time::fromNs(1), 7, name, name, kPid, kTid);
  recorder.recordFlowEnd(
      ProfileLevel::KINETO, Time::fromNs(2), 7, name, name, kPid, kTid);

  std::string text;
  const auto stats =
      ChromeTraceWriter({&recorder})
          .write([&](const std::string_view piece) { text.append(piece); }, {});

  // A marker binds its flow with bind_id and a point names it with id, so
  // they cannot join into one arrow.
  EXPECT_THAT(text, Not(HasSubstr("\"bind_id\"")));
  EXPECT_THAT(text, Not(HasSubstr("\"id\": ")));
  EXPECT_EQ(stats.unmatchedFlows, 2);
  EXPECT_EQ(stats.events, 0);
}

TEST(ChromeTraceWriterTest, HeaderCountsTheEventsTheRecordersDropped) {
  ProfileRecorder recorder({.maxEvents = 1});
  addSpan(recorder, "kept", 1, 2);
  addSpan(recorder, "dropped", 3, 4);

  std::string text;
  const auto stats =
      ChromeTraceWriter({&recorder})
          .write([&](const std::string_view piece) { text.append(piece); }, {});

  EXPECT_EQ(stats.events, 1);
  EXPECT_EQ(stats.droppedEvents, 1);
  EXPECT_THAT(text, HasSubstr("\"droppedEvents\":1,\"events\":1"));
}

TEST(ChromeTraceWriterTest, WritesGzipOrPlainTextByTheFileSuffix) {
  ProfileRecorder recorder({});
  // More text than one 1 MiB output buffer of the compressor holds.
  for (uint64_t i = 0; i < 20'000; ++i) {
    addSpan(recorder, fmt::format("span {}", i), i, i + 1);
  }
  const ChromeTraceWriter writer({&recorder});
  std::string expected;
  const auto stats = writer.write(
      [&](const std::string_view piece) { expected.append(piece); }, {});
  folly::test::TemporaryDirectory dir;
  const auto read = [](const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(in), {});
  };
  const std::string gzPath = (dir.path() / "sub" / "t.json.gz").string();
  const std::string plainPath = (dir.path() / "t.json").string();

  ASSERT_GT(stats.bytes, uint64_t{1} << 20);
  EXPECT_EQ(writer.writeFile(gzPath, {}).bytes, stats.bytes);
  writer.writeFile(plainPath, {});

  const auto compressed = read(gzPath);
  const auto uncompressed =
      folly::compression::getCodec(folly::compression::CodecType::GZIP)
          ->uncompress(compressed);
  EXPECT_EQ(uncompressed, expected);
  EXPECT_EQ(read(plainPath), expected);
}

} // namespace
} // namespace packsim
