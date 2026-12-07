/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <initializer_list>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include <folly/CppAttributes.h>
#include <folly/container/F14Map.h>
#include <folly/hash/Hash.h>
#include <folly/json/dynamic.h>

#include "packsim/kernel/profile-device-ranks.h"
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

// How a span that ProfileRecorder::closeLane closes holds its lane at its end.
enum class ProfileLaneEnd : uint8_t {
  // Nothing is recorded on the lane's row in the nanosecond the span ends in:
  // a span that opens at this one's end may take the lane.
  RELEASE,
  // Something is recorded on the lane's row in the nanosecond the span ends
  // in, e.g. a flow marker at its end: no span that opens before the next
  // nanosecond takes the lane. The trace writes times in whole nanoseconds,
  // and of the records at one time Perfetto reads the longer slices first, so
  // anything written in that nanosecond would nest in a span of the lane that
  // begins in it.
  HOLD,
};

// The lane ProfileRecorder::openLane gave a span.
struct ProfileLane {
  // The lane's index in its group, from 0, in the order the lanes were first
  // needed.
  uint32_t index;
  // The tid of the lane's row: the next tid of its process in this recorder,
  // from 1, when the lane was first needed.
  uint32_t tid;
  // Whether this call needed the lane for the first time; the caller names
  // its row (addRow) then.
  bool isNew;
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
  // The trace rank of each accelerator that runs a workload rank: one table,
  // which every context's recorder shares. A profiled simulation always sets
  // it, empty when it schedules no workload; it is null in a recorder built
  // without it, as unit tests build one.
  std::shared_ptr<const ProfileDeviceRanks> deviceRanks;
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

  // The trace rank of each accelerator (ProfileRecorderOptions::deviceRanks);
  // null when the recorder was built without the table.
  const ProfileDeviceRanks* FOLLY_NULLABLE deviceRanks() const noexcept {
    return deviceRanks_.get();
  }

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

  /**
   * Give a span that begins at `begin` a lane of group `group` of process
   * `pid`: the lowest lane of the group that is free at `begin`, or a new
   * lane. Each lane is a row of its own, so the spans of a group never
   * overlap on a row, and the caller knows the row of each span while it
   * runs, to record a marker on it. A new lane takes the next tid of its
   * process in this recorder, from 1, so a process that takes all its rows
   * here has them numbered in the order they were first needed. The lane is
   * busy until closeLane frees it.
   *
   * The spans of a group open in time order, as the events of one context
   * run, and all the lanes of a process open in one recorder. Lanes are kept
   * whatever the verbosity, window or event cap, so a span's row does not
   * depend on which events are recorded.
   *
   * @param pid    The process of the group's rows.
   * @param group  The caller's key of the group, e.g. one per workload row.
   * @param begin  When the span begins.
   *
   * @return       The lane, its row's tid, and whether the lane is new.
   */
  [[nodiscard]] ProfileLane openLane(uint32_t pid, uint64_t group, Time begin);

  /**
   * Close the span that lane `lane` of group `group` of process `pid` holds,
   * which ends at `end`, and free the lane at `end`, or at the next
   * nanosecond as `laneEnd` says. A span that the trace writes with zero
   * length, as it begins and ends in one nanosecond, keeps its lane as HOLD
   * does, whatever `laneEnd` says: Perfetto would nest it in a longer span of
   * the lane that begins in the same nanosecond. That is judged from the
   * `begin` given to openLane, so a caller that records the span from a later
   * begin passes HOLD when that begin and `end` fall in one nanosecond.
   *
   * @param pid      The process of the group's rows.
   * @param group    The caller's key of the group, as given to openLane.
   * @param lane     The lane's index in its group (ProfileLane::index), not
   *                 its tid.
   * @param end      When the span ends; not before it began.
   * @param laneEnd  HOLD when anything is recorded on the lane's row in the
   *                 nanosecond `end` falls in; RELEASE otherwise.
   *
   * @throw std::invalid_argument if the lane does not exist, holds no span,
   *        or `end` is before the span's begin.
   */
  void closeLane(
      uint32_t pid,
      uint64_t group,
      uint32_t lane,
      Time end,
      ProfileLaneEnd laneEnd);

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
  const std::shared_ptr<const ProfileDeviceRanks> deviceRanks_;
  uint64_t droppedEvents_{0};
  std::vector<ProfileEvent> events_;
  std::vector<ProfileArg> args_;
  // Id 0 is the empty string.
  std::vector<std::string> strings_;
  folly::F14FastMap<std::string, ProfileStringId> stringIds_;
  std::vector<ProfileProcess> processes_;
  std::vector<ProfileRow> rows_;
  std::vector<ProfileDevice> devices_;
  struct Lane {
    uint32_t tid{0};
    // When the lane is free again: a span opened at or after this time may
    // take it. Unset while the lane holds an open span.
    std::optional<uint64_t> freeFromFs;
    // When the lane's open span began.
    uint64_t openFs{0};
  };
  // The lanes of each (pid, group), in the order they were first needed.
  folly::F14FastMap<
      std::pair<uint32_t, uint64_t>,
      std::vector<Lane>,
      folly::hasher<std::pair<uint32_t, uint64_t>>>
      laneGroups_;
  // The last tid each process gave a lane; 0 before its first.
  folly::F14FastMap<uint32_t, uint32_t> laneTids_;
};

} // namespace packsim
