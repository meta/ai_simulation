/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/kernel/profile-recorder.h"

#include <algorithm>
#include <cstdint>
#include <initializer_list>
#include <limits>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include <folly/logging/xlog.h>

namespace packsim {

namespace {
constexpr uint64_t kFsPerNs = 1'000'000;
constexpr uint64_t kMaxTimeFs = std::numeric_limits<uint64_t>::max();
// ProfileEvent::numArgs is a uint8_t.
constexpr size_t kMaxArgs = std::numeric_limits<uint8_t>::max();

// `ns` in femtoseconds, or kMaxTimeFs when that does not fit.
uint64_t nsToFsSaturated(const uint64_t ns) {
  return ns > kMaxTimeFs / kFsPerNs ? kMaxTimeFs : ns * kFsPerNs;
}

std::vector<uint32_t> sortedUnique(std::vector<uint32_t> ranks) {
  std::ranges::sort(ranks);
  const auto [end, _] = std::ranges::unique(ranks);
  ranks.erase(end, ranks.end());
  return ranks;
}

ProfileEvent makeEvent(
    const char phase,
    const Time begin,
    const Time end,
    const uint64_t flowKey,
    const ProfileStringId name,
    const ProfileStringId category,
    const uint32_t pid,
    const uint32_t tid) {
  return ProfileEvent{
      .beginFs = begin.getFs(),
      .endFs = end.getFs(),
      .flowKey = flowKey,
      .name = name,
      .category = category,
      .pid = pid,
      .tid = tid,
      .firstArg = 0,
      .numArgs = 0,
      .phase = phase};
}
} // namespace

ProfileRecorder::ProfileRecorder(const ProfileRecorderOptions& options)
    : verbosity_{options.verbosity},
      windowStartFs_{nsToFsSaturated(options.windowStartNs.value_or(0))},
      windowEndFs_{
          options.windowEndNs.has_value()
              ? nsToFsSaturated(*options.windowEndNs)
              : kMaxTimeFs},
      maxEvents_{options.maxEvents},
      ranks_{sortedUnique(options.ranks)},
      strings_{std::string()},
      stringIds_{{std::string(), ProfileStringId{0}}} {}

ProfileStringId ProfileRecorder::intern(const std::string& text) {
  const auto [it, inserted] = stringIds_.try_emplace(
      text, static_cast<ProfileStringId>(strings_.size()));
  if (inserted) {
    strings_.emplace_back(text);
  }
  return it->second;
}

bool ProfileRecorder::recordsRank(const uint32_t rank) const {
  return ranks_.empty() || std::ranges::binary_search(ranks_, rank);
}

void ProfileRecorder::record(
    const ProfileLevel level,
    const ProfileEvent& event,
    const std::span<const ProfileArg> args) {
  XCHECK_LE(args.size(), kMaxArgs);
  if (!isOn(level) || event.endFs < windowStartFs_ ||
      event.beginFs >= windowEndFs_) {
    return;
  }
  if (events_.size() >= maxEvents_) {
    ++droppedEvents_;
    return;
  }
  // ProfileEvent::firstArg holds the offset in 32 bits.
  XCHECK_LE(args_.size() + args.size(), std::numeric_limits<uint32_t>::max());
  auto& kept = events_.emplace_back(event);
  kept.firstArg = static_cast<uint32_t>(args_.size());
  kept.numArgs = static_cast<uint8_t>(args.size());
  args_.insert(args_.end(), args.begin(), args.end());
}

void ProfileRecorder::recordSpan(
    const ProfileLevel level,
    const Time begin,
    const Time end,
    const ProfileStringId name,
    const ProfileStringId category,
    const uint32_t pid,
    const uint32_t tid,
    const std::initializer_list<ProfileArg> args) {
  recordSpan(
      level,
      begin,
      end,
      name,
      category,
      pid,
      tid,
      std::span<const ProfileArg>(args.begin(), args.size()));
}

void ProfileRecorder::recordSpan(
    const ProfileLevel level,
    const Time begin,
    const Time end,
    const ProfileStringId name,
    const ProfileStringId category,
    const uint32_t pid,
    const uint32_t tid,
    const std::span<const ProfileArg> args) {
  XDCHECK_GE(end.getFs(), begin.getFs());
  record(level, makeEvent('X', begin, end, 0, name, category, pid, tid), args);
}

void ProfileRecorder::recordInstant(
    const ProfileLevel level,
    const Time at,
    const ProfileStringId name,
    const ProfileStringId category,
    const uint32_t pid,
    const uint32_t tid,
    const std::initializer_list<ProfileArg> args) {
  recordInstant(
      level,
      at,
      name,
      category,
      pid,
      tid,
      std::span<const ProfileArg>(args.begin(), args.size()));
}

void ProfileRecorder::recordInstant(
    const ProfileLevel level,
    const Time at,
    const ProfileStringId name,
    const ProfileStringId category,
    const uint32_t pid,
    const uint32_t tid,
    const std::span<const ProfileArg> args) {
  record(level, makeEvent('i', at, at, 0, name, category, pid, tid), args);
}

void ProfileRecorder::recordFlowStart(
    const ProfileLevel level,
    const Time at,
    const uint64_t flowKey,
    const ProfileStringId name,
    const ProfileStringId category,
    const uint32_t pid,
    const uint32_t tid) {
  record(level, makeEvent('s', at, at, flowKey, name, category, pid, tid));
}

void ProfileRecorder::recordFlowEnd(
    const ProfileLevel level,
    const Time at,
    const uint64_t flowKey,
    const ProfileStringId name,
    const ProfileStringId category,
    const uint32_t pid,
    const uint32_t tid) {
  record(level, makeEvent('f', at, at, flowKey, name, category, pid, tid));
}

void ProfileRecorder::recordFlowStartMarker(
    const ProfileLevel level,
    const Time at,
    const uint64_t flowKey,
    const ProfileStringId name,
    const ProfileStringId category,
    const uint32_t pid,
    const uint32_t tid,
    const std::initializer_list<ProfileArg> args) {
  record(
      level,
      makeEvent('S', at, at, flowKey, name, category, pid, tid),
      std::span<const ProfileArg>(args.begin(), args.size()));
}

void ProfileRecorder::recordFlowEndMarker(
    const ProfileLevel level,
    const Time at,
    const uint64_t flowKey,
    const ProfileStringId name,
    const ProfileStringId category,
    const uint32_t pid,
    const uint32_t tid,
    const std::initializer_list<ProfileArg> args) {
  record(
      level,
      makeEvent('F', at, at, flowKey, name, category, pid, tid),
      std::span<const ProfileArg>(args.begin(), args.size()));
}

void ProfileRecorder::addProcess(const ProfileProcess& process) {
  processes_.emplace_back(process);
}

void ProfileRecorder::addRow(const ProfileRow& row) {
  rows_.emplace_back(row);
}

void ProfileRecorder::addDevice(ProfileDevice device) {
  devices_.emplace_back(std::move(device));
}

} // namespace packsim
