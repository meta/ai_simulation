/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/lsmr/lsmr-run-flags.h"

#include <algorithm>
#include <array>
#include <optional>
#include <set>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <folly/Indestructible.h>
#include <folly/Synchronized.h>
#include <gflags/gflags.h>

namespace packsim::lsmr {

namespace {

// lsmr's flags that change only what lsmr logs, audits or profiles, and so
// no simulated result. They are the only lsmr flags that a run may leave to
// the command line.
constexpr auto kDiagnosticFlags = std::to_array<std::string_view>({
    "libsoftmetaroce_audit_posn_state",
    "libsoftmetaroce_profile_send_egress",
    "libsoftmetaroce_qp_teardown_log_limit",
});

constexpr char kTxFlowsFlag[] = "libsoftmetaroce_txflows";
constexpr char kRxFlowsFlag[] = "libsoftmetaroce_rxflows";

// The transmit and receive flow counts that lsmr reads, as gflags prints them.
using FlowCounts = std::pair<std::string, std::string>;

struct ProcessState {
  // The flag values of the run in progress, while a transport of the run
  // holds them.
  std::weak_ptr<const LsmrRunFlags::FlagValues> run;
  // The flow counts that lsmr read, once a transport records them. Transports
  // record them from the threads that run their events.
  folly::Synchronized<std::optional<FlowCounts>> flowCountsRead;
};

ProcessState& processState() {
  static folly::Indestructible<ProcessState> state;
  return *state;
}

// Whether `name` names one of lsmr's flags. modifier_config is the former name
// that lsmr still accepts for libsoftmetaroce_modifier_config.
bool isLsmrFlag(const std::string& name) {
  return name.starts_with("libsoftmetaroce_") || name == "modifier_config";
}

bool isDiagnosticFlag(const std::string& name) {
  return std::ranges::find(kDiagnosticFlags, name) != kDiagnosticFlags.end();
}

// What `values` does with flag `name`, for an error message.
std::string describeSetting(
    const LsmrRunFlags::FlagValues& values,
    const std::string& name) {
  const auto it = values.find(name);
  return it == values.end() ? std::string("leaves it unset")
                            : fmt::format("sets it to '{}'", it->second);
}

// Names the first flag, in name order, that `run` and `asked` set differently.
std::string describeDifference(
    const LsmrRunFlags::FlagValues& run,
    const LsmrRunFlags::FlagValues& asked) {
  std::set<std::string> names;
  for (const auto& [name, value] : run) {
    names.emplace(name);
  }
  for (const auto& [name, value] : asked) {
    names.emplace(name);
  }
  for (const std::string& name : names) {
    const std::string runSetting = describeSetting(run, name);
    const std::string askedSetting = describeSetting(asked, name);
    if (runSetting != askedSetting) {
      return fmt::format(
          "every lsmr NIC of a run must set libsoftmetaroce's flags alike, but "
          "for {} the run {} and this NIC {}",
          name,
          runSetting,
          askedSetting);
    }
  }
  return "the lsmr flag values differ";
}

/**
 * Checks that every lsmr flag that `values` leaves out is unset: at its
 * default value, and not marked as set. The diagnostic flags may be set.
 *
 * @throw    std::invalid_argument naming the first lsmr flag that is set.
 */
void checkOthersUnset(const LsmrRunFlags::FlagValues& values) {
  std::vector<gflags::CommandLineFlagInfo> flags;
  gflags::GetAllFlags(&flags);
  for (const gflags::CommandLineFlagInfo& flag : flags) {
    if (!isLsmrFlag(flag.name) || isDiagnosticFlag(flag.name) ||
        values.contains(flag.name)) {
      continue;
    }
    if (!flag.is_default || flag.current_value != flag.default_value) {
      throw std::invalid_argument(
          fmt::format(
              "libsoftmetaroce's flag {} is set to '{}', but the lsmr "
              "transport's config leaves it unset. Set lsmr's flags only "
              "through the config. A process that runs several simulations "
              "restores the flags between them, for example with "
              "gflags::FlagSaver.",
              flag.name,
              flag.current_value));
    }
  }
}

// Returns the value that lsmr reads for `flag` once `values` are written: the
// value given, or else the flag's default. The flag must exist.
std::string valueAfterWriting(
    const LsmrRunFlags::FlagValues& values,
    const std::string& flag) {
  if (const auto it = values.find(flag); it != values.end()) {
    return it->second;
  }
  return gflags::GetCommandLineFlagInfoOrDie(flag.c_str()).default_value;
}

/**
 * @return    The current value of lsmr's flag `flag`.
 *
 * @throw     std::runtime_error if gflags does not know the flag.
 */
std::string currentValue(const std::string& flag) {
  gflags::CommandLineFlagInfo info;
  if (!gflags::GetCommandLineFlagInfo(flag.c_str(), &info)) {
    throw std::runtime_error(
        fmt::format("libsoftmetaroce has no flag {}", flag));
  }
  return info.current_value;
}

/**
 * Checks that `values` give lsmr the flow counts that it has read, if a
 * transport has recorded them.
 *
 * @throw    std::invalid_argument for other flow counts.
 */
void checkFlowCounts(const LsmrRunFlags::FlagValues& values) {
  const std::optional<FlowCounts> read = *processState().flowCountsRead.rlock();
  if (!read.has_value()) {
    return;
  }
  // Both flags exist, because the record holds their values.
  const FlowCounts asked{
      valueAfterWriting(values, kTxFlowsFlag),
      valueAfterWriting(values, kRxFlowsFlag)};
  if (asked != *read) {
    throw std::invalid_argument(
        fmt::format(
            "lsmr keeps the flow counts that it read at the first queue pair "
            "of the process, {} transmit and {} receive flows, but this run "
            "asks for {} and {}",
            read->first,
            read->second,
            asked.first,
            asked.second));
  }
}

/**
 * Checks that gflags knows each flag of `values` and accepts its value. Each
 * flag is set under a FlagSaver, which restores every flag on return.
 *
 * @throw    std::invalid_argument for the first flag gflags does not know or
 *           whose value it rejects.
 */
void checkAccepted(const LsmrRunFlags::FlagValues& values) {
  const gflags::FlagSaver saver;
  for (const auto& [name, value] : values) {
    gflags::CommandLineFlagInfo info;
    if (!gflags::GetCommandLineFlagInfo(name.c_str(), &info)) {
      throw std::invalid_argument(
          fmt::format("libsoftmetaroce has no flag {}", name));
    }
    if (gflags::SetCommandLineOption(name.c_str(), value.c_str()).empty()) {
      throw std::invalid_argument(
          fmt::format(
              "libsoftmetaroce's flag {} does not accept the value '{}'",
              name,
              value));
    }
  }
}

} // namespace

LsmrRunFlags::Run LsmrRunFlags::apply(FlagValues values) {
  ProcessState& state = processState();
  if (Run run = state.run.lock()) {
    if (values != *run) {
      throw std::invalid_argument(describeDifference(*run, values));
    }
    return run;
  }
  checkOthersUnset(values);
  checkFlowCounts(values);
  checkAccepted(values);
  for (const auto& [name, value] : values) {
    if (gflags::SetCommandLineOption(name.c_str(), value.c_str()).empty()) {
      throw std::runtime_error(
          fmt::format(
              "libsoftmetaroce's flag {} refused the value '{}' that it "
              "accepted a moment before",
              name,
              value));
    }
  }
  Run run = std::make_shared<const FlagValues>(std::move(values));
  state.run = run;
  return run;
}

void LsmrRunFlags::recordFlowCountsRead() {
  const auto read = processState().flowCountsRead.wlock();
  if (!read->has_value()) {
    *read = FlowCounts{currentValue(kTxFlowsFlag), currentValue(kRxFlowsFlag)};
  }
}

} // namespace packsim::lsmr
