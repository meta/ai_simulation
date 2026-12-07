/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <folly/Function.h>
#include <folly/json/dynamic.h>

#include "packsim/kernel/profile-recorder.h"

namespace packsim {

struct ChromeTraceWriteOptions {
  // The "packsim" member of the header. The writer adds "events",
  // "droppedEvents" and "unmatchedFlows" to it.
  folly::dynamic runMetadata = folly::dynamic::object();
  // Write only this rank's processes and device, and a distributedInfo member
  // naming the rank and, when the rank's device gives one, the world size.
  // Unset: every rank. A flow keeps the id it has in the file of every rank,
  // so per-rank files pair cross-rank flows. An event on a pid that no
  // recorder registered (ProfileRecorder::addProcess) belongs to no rank and
  // is left out of every per-rank file.
  std::optional<uint32_t> rank;
};

struct ChromeTraceWriteStats {
  // Span, instant, flow marker and flow point records written; metadata
  // records excluded.
  uint64_t events{0};
  // Events the recorders did not keep because they were full.
  uint64_t droppedEvents{0};
  // Flow points and markers of this file that join no flow, so are not
  // written: no recorder holds their flow's other end (a marker for a marker,
  // a point for a point), or they repeat a start or an end of a key whose
  // first start and first end, in the writer's sort order (pid, row, then
  // time), form its flow.
  uint64_t unmatchedFlows{0};
  // Events left out of a per-rank file because no recorder registered their
  // pid; always 0 when every rank is written.
  uint64_t unregisteredPidEvents{0};
  // Bytes of JSON text written, before compression.
  uint64_t bytes{0};
};

/**
 * Writes the events of every simulation context's ProfileRecorder as one
 * Kineto-format Chrome JSON trace.
 *
 * The constructor merges the recorders into one string table, sorts the
 * events by (pid, tid, begin, end descending, phase, name, category,
 * arguments), puts the spans of rows with lanes on lanes
 * (ProfileRow::laneTidStride) and numbers the flows in the order of their
 * starts: flows of points 1, 2, ..., and flows of markers 2^32, 2^32 + 1, ...
 * So the text depends only on what was recorded, not on which recorder held
 * an event. The file holds the spans and instants in that order, then every
 * flow start point, then every flow end point, then the flow markers, starts
 * before ends.
 * Timestamps are simulated time, written as microseconds with three decimals
 * from whole nanoseconds, floored; a span's duration is its floored end minus
 * its floored begin, so nested spans stay nested. Only processes and rows that
 * hold an event of the file get their metadata records.
 *
 * Example usage:
 *
 *      ChromeTraceWriter writer(recorders);
 *      const auto stats = writer.writeFile("run.pt.trace.json.gz", {});
 *
 * NOTE: Construct and write after the run, on one thread.
 */
class ChromeTraceWriter {
 public:
  explicit ChromeTraceWriter(
      const std::vector<const ProfileRecorder*>& recorders);

  // The ranks that have a process, in ascending order.
  std::vector<uint32_t> ranks() const;

  /**
   * Write the trace as text, in pieces, to `out`.
   *
   * @param out      Receives the text in order.
   * @param options  The header metadata and the rank to write.
   *
   * @return         What was written.
   */
  ChromeTraceWriteStats write(
      folly::FunctionRef<void(std::string_view)> out,
      const ChromeTraceWriteOptions& options) const;

  /**
   * Write the trace to `path`, gzip-compressed when `path` ends in ".gz",
   * creating its directory if needed.
   *
   * @param path     The file to write, replaced if it exists.
   * @param options  As for write().
   *
   * @return         What was written.
   *
   * @throw std::runtime_error if the file cannot be written.
   */
  ChromeTraceWriteStats writeFile(
      const std::string& path,
      const ChromeTraceWriteOptions& options) const;

 private:
  struct Event {
    ProfileEvent event;
    // The row tid after lanes are assigned.
    uint64_t tid;
    // The event's arguments written as JSON members, for sorting and output.
    std::string argsText;
    // A flow point's or marker's flow id; 0 when it joins no flow
    // (ChromeTraceWriteStats::unmatchedFlows).
    uint64_t flowId{0};
  };
  struct Row {
    ProfileRow row;
    // Lanes the row's spans take, at least 1.
    uint32_t lanes{1};
  };

  void merge(const std::vector<const ProfileRecorder*>& recorders);
  // Appends the events, processes, rows and devices of `recorder`, whose
  // string ids `remap` maps to ids of strings_.
  void mergeRecorder(
      const ProfileRecorder& recorder,
      std::span<const ProfileStringId> remap);
  // `args` written as JSON members, with string ids mapped by `remap`.
  std::string formatArgs(
      std::span<const ProfileArg> args,
      std::span<const ProfileStringId> remap) const;
  void dedupeProcesses();
  void dedupeRows();
  void dedupeDevices();
  void sortEvents();
  void assignLanes();
  // Lanes for the events [first, last) of one row, which are in sort order.
  static void assignRowLanes(
      std::vector<Event>::iterator first,
      std::vector<Event>::iterator last,
      Row& row);
  void assignFlowIds();
  // The registered process of `pid`, or null.
  const ProfileProcess* processOf(uint32_t pid) const;
  // The events the file of `options` holds, in sort order; fills every field
  // of `stats` but `bytes`.
  std::vector<const Event*> selectEvents(
      const ChromeTraceWriteOptions& options,
      ChromeTraceWriteStats& stats) const;
  // The text before the first record: the Kineto header up to "traceEvents".
  std::string headerText(
      const ChromeTraceWriteOptions& options,
      const ChromeTraceWriteStats& stats) const;
  // The metadata records of the processes and rows that hold a selected event.
  std::vector<std::string> metadataRecords(
      std::span<const Event* const> selected) const;
  // The record of one span, instant, flow marker or flow point.
  std::string eventRecord(const Event& item) const;

  std::vector<std::string> strings_;
  std::vector<Event> events_;
  std::vector<ProfileProcess> processes_;
  std::vector<Row> rows_;
  std::vector<ProfileDevice> devices_;
  uint64_t droppedEvents_{0};
};

} // namespace packsim
