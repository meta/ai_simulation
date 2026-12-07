/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <initializer_list>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include <folly/container/F14Map.h>
#include <folly/json/dynamic.h>

#include "packsim/kernel/time.h"

namespace packsim {

// The lowest profiler verbosity that keeps an event: KINETO events are the
// ones real Kineto records, ENGINE adds engine commands and phases, DETAIL
// adds per-chunk and per-packet events.
enum class ProfileLevel : uint8_t {
  KINETO = 0,
  ENGINE = 1,
  DETAIL = 2,
};

// An index into a ProfileRecorder's table of strings.
using ProfileStringId = uint32_t;

enum class ProfileArgKind : uint8_t {
  INT,
  UINT,
  // The value is a ProfileStringId of the same recorder.
  STRING,
};

// One argument of an event: a key and a number or a string, both interned.
struct ProfileArg {
  ProfileStringId key;
  ProfileArgKind kind;
  uint64_t value;

  static ProfileArg ofInt(ProfileStringId key, int64_t value) {
    return {key, ProfileArgKind::INT, static_cast<uint64_t>(value)};
  }
  static ProfileArg ofUint(ProfileStringId key, uint64_t value) {
    return {key, ProfileArgKind::UINT, value};
  }
  static ProfileArg ofString(ProfileStringId key, ProfileStringId value) {
    return {key, ProfileArgKind::STRING, value};
  }
};

// One recorded Chrome trace event. Times are femtoseconds of simulated time.
struct ProfileEvent {
  uint64_t beginFs;
  // Equal to beginFs for an instant, a flow point or a flow marker.
  uint64_t endFs;
  // The key both ends of a flow share; 0 for a span ('X') or an instant ('i').
  uint64_t flowKey;
  ProfileStringId name;
  ProfileStringId category;
  uint32_t pid;
  uint32_t tid;
  // The event's arguments are args()[firstArg, firstArg + numArgs).
  uint32_t firstArg;
  uint8_t numArgs;
  // 'X' (span), 'i' (instant), 's' (flow start point), 'f' (flow end point),
  // 'S' (flow start marker) or 'F' (flow end marker). 'S' and 'F' are codes of
  // this recorder only: the writer writes a marker as a zero-length 'X'
  // record, and in the Chrome trace format 'S' and 'F' are async events.
  char phase;
};

// A process of the trace, written as its process_name, process_labels and
// process_sort_index records.
struct ProfileProcess {
  uint32_t pid;
  ProfileStringId name;
  // Empty: no process_labels record.
  ProfileStringId labels;
  int64_t sortIndex;
  // The rank whose per-rank file holds the process.
  uint32_t rank;
};

// A row (thread) of the trace, written as its thread_name and
// thread_sort_index records.
struct ProfileRow {
  uint32_t pid;
  uint32_t tid;
  ProfileStringId name;
  int64_t sortIndex;
  // 0: every span stays on this row, overlapping or not. Otherwise the writer
  // puts each span on a lane: a span that nests in an open span takes the lane
  // of the innermost such span, and any other span takes the lowest lane with
  // no open span. Lane l > 0 is written as tid + l * laneTidStride.
  uint64_t laneTidStride;
  // Whether lane l > 0 is named "<name> <l>"; otherwise it keeps the name.
  bool numberLanes;
};

// A rank's entry in the trace's deviceProperties list.
struct ProfileDevice {
  uint32_t rank;
  folly::dynamic properties;
  // The "backend" of a per-rank file's distributedInfo, e.g. "hccl".
  std::string distributedBackend;
  // The "world_size" of a per-rank file's distributedInfo: the ranks of the
  // workload, recorded or not.
  uint32_t worldSize{0};
};

struct ProfileRecorderOptions {
  // 0, 1 or 2: the highest ProfileLevel recorded.
  uint32_t verbosity = 0;
  // Events that end before windowStartNs, or begin at or after windowEndNs,
  // are not recorded. A bound past the largest simulated time (UINT64_MAX
  // femtoseconds) is taken as that time.
  std::optional<uint64_t> windowStartNs;
  std::optional<uint64_t> windowEndNs;
  // The most events kept; later ones only count in droppedEvents().
  uint64_t maxEvents = 4'000'000;
  // The ranks recorded, in any order; empty records every rank. A model's
  // per-rank handle reads it (recordsRank); the recorder itself keeps every
  // event it is given.
  std::vector<uint32_t> ranks;
};

/**
 * The profiler's event buffer for one simulation context. Only events of
 * that context record into it, so it takes no lock; ChromeTraceWriter merges
 * every context's buffer after the run.
 *
 * Recording never schedules an event, reads another context's clock or draws
 * a random number, so a run records the same simulation with or without it.
 */
class ProfileRecorder {
 public:
  explicit ProfileRecorder(const ProfileRecorderOptions& options);

  ProfileRecorder(const ProfileRecorder&) = delete;
  ProfileRecorder& operator=(const ProfileRecorder&) = delete;
  ProfileRecorder(ProfileRecorder&&) = delete;
  ProfileRecorder& operator=(ProfileRecorder&&) = delete;
  ~ProfileRecorder() = default;

  /**
   * The id of `text` in this recorder's string table, adding it on first use.
   * Callers intern fixed names once, up front, and pass the ids to the
   * record calls.
   */
  [[nodiscard]] ProfileStringId intern(const std::string& text);

  // Whether the profiler records rank `rank` (ProfilerConfig.ranks).
  bool recordsRank(uint32_t rank) const;

  // Whether an event of `level` is recorded at this recorder's verbosity.
  bool isOn(const ProfileLevel level) const noexcept {
    return static_cast<uint32_t>(level) <= verbosity_;
  }

  /**
   * Record a span from `begin` to `end` (not before `begin`) on row
   * (pid, tid), unless `level` is above the verbosity, the span lies outside
   * the window, or the buffer is full (then it counts as dropped). An event
   * holds at most 255 arguments; more is a programming error and aborts.
   */
  void recordSpan(
      ProfileLevel level,
      Time begin,
      Time end,
      ProfileStringId name,
      ProfileStringId category,
      uint32_t pid,
      uint32_t tid,
      std::initializer_list<ProfileArg> args = {});

  // recordSpan with arguments built at run time.
  void recordSpan(
      ProfileLevel level,
      Time begin,
      Time end,
      ProfileStringId name,
      ProfileStringId category,
      uint32_t pid,
      uint32_t tid,
      std::span<const ProfileArg> args);

  // Record an instant at `at`, on the same terms as recordSpan.
  void recordInstant(
      ProfileLevel level,
      Time at,
      ProfileStringId name,
      ProfileStringId category,
      uint32_t pid,
      uint32_t tid,
      std::initializer_list<ProfileArg> args = {});

  // recordInstant with arguments built at run time.
  void recordInstant(
      ProfileLevel level,
      Time at,
      ProfileStringId name,
      ProfileStringId category,
      uint32_t pid,
      uint32_t tid,
      std::span<const ProfileArg> args);

  /**
   * Record the start ('s') or the end ('f') of the flow `flowKey` at `at`, on
   * the row of the span the point belongs to and within that span's begin and
   * end. The writer pairs the points of a flow by (category, flowKey), in any
   * recorders, keeps a flow only when both points were recorded, and puts each
   * point on the lane of the innermost span of its row that holds `at`, end
   * included. A span that begins at `at` is inner to one that ends at `at`, so
   * a point at a span's end lands on another lane's span that begins then; a
   * caller whose row can hold such a span records the point before the end.
   */
  void recordFlowStart(
      ProfileLevel level,
      Time at,
      uint64_t flowKey,
      ProfileStringId name,
      ProfileStringId category,
      uint32_t pid,
      uint32_t tid);
  void recordFlowEnd(
      ProfileLevel level,
      Time at,
      uint64_t flowKey,
      ProfileStringId name,
      ProfileStringId category,
      uint32_t pid,
      uint32_t tid);

  /**
   * Record a zero-length span at `at` on row (pid, tid) that starts ('S') or
   * ends ('F') the flow `flowKey`, on the same terms as recordSpan. Perfetto
   * draws a flow's arrow at times it takes from the two slices the flow joins,
   * not from the flow's own records, so an arrow between two markers runs
   * from the time the flow left to the time it arrived. The writer pairs
   * markers as it pairs points, by (category, flowKey), but never a marker
   * with a point: it keeps the first start and the first end of a key in its
   * sort order (pid, row, then time), and only when both were recorded. It
   * binds the flow to the two markers themselves, and puts a marker on a row
   * with lanes on the lane of the innermost span that holds `at`, end included.
   *
   * @param level     The level the marker is recorded at, e.g. ENGINE.
   * @param at        When the flow leaves (start) or arrives (end).
   * @param flowKey   The key both markers of the flow share.
   * @param name      The marker's name, e.g. "send".
   * @param category  The marker's category, which is part of the flow's key.
   * @param pid       The marker's process.
   * @param tid       The marker's row; on a row with lanes, its first lane.
   * @param args      The marker's arguments.
   */
  void recordFlowStartMarker(
      ProfileLevel level,
      Time at,
      uint64_t flowKey,
      ProfileStringId name,
      ProfileStringId category,
      uint32_t pid,
      uint32_t tid,
      std::initializer_list<ProfileArg> args = {});
  void recordFlowEndMarker(
      ProfileLevel level,
      Time at,
      uint64_t flowKey,
      ProfileStringId name,
      ProfileStringId category,
      uint32_t pid,
      uint32_t tid,
      std::initializer_list<ProfileArg> args = {});

  // Name a process or a row. The first registration of a pid or a (pid, tid)
  // in the trace wins.
  void addProcess(const ProfileProcess& process);
  void addRow(const ProfileRow& row);
  void addDevice(ProfileDevice device);

  std::span<const ProfileEvent> events() const noexcept {
    return events_;
  }
  std::span<const ProfileArg> args() const noexcept {
    return args_;
  }
  std::span<const std::string> strings() const noexcept {
    return strings_;
  }
  std::span<const ProfileProcess> processes() const noexcept {
    return processes_;
  }
  std::span<const ProfileRow> rows() const noexcept {
    return rows_;
  }
  std::span<const ProfileDevice> devices() const noexcept {
    return devices_;
  }
  uint64_t droppedEvents() const noexcept {
    return droppedEvents_;
  }

 private:
  void record(
      ProfileLevel level,
      const ProfileEvent& event,
      std::span<const ProfileArg> args = {});

  const uint32_t verbosity_;
  const uint64_t windowStartFs_;
  // UINT64_MAX when the window has no end.
  const uint64_t windowEndFs_;
  const uint64_t maxEvents_;
  // ProfileRecorderOptions::ranks, sorted and without duplicates.
  const std::vector<uint32_t> ranks_;
  uint64_t droppedEvents_{0};
  std::vector<ProfileEvent> events_;
  std::vector<ProfileArg> args_;
  // Id 0 is the empty string.
  std::vector<std::string> strings_;
  folly::F14FastMap<std::string, ProfileStringId> stringIds_;
  std::vector<ProfileProcess> processes_;
  std::vector<ProfileRow> rows_;
  std::vector<ProfileDevice> devices_;
};

} // namespace packsim
