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
#include <string>
#include <vector>

#include <fmt/core.h>
#include <folly/Conv.h>
#include <folly/String.h>
#include <folly/logging/xlog.h>
#include <thrift/lib/cpp2/FieldRef.h>

namespace packsim {

namespace {
constexpr uint32_t kMaxVerbosity = 2;
// The most ranks a rank list may name, which bounds the memory a range such
// as "0-4294967295" would take.
constexpr uint64_t kMaxListedRanks = 1 << 16;

uint64_t parseNumber(const std::string& text, const std::string& flag) {
  const auto value = folly::tryTo<uint64_t>(folly::trimWhitespace(text));
  if (!value.hasValue()) {
    throw std::invalid_argument(
        fmt::format("--{}: \"{}\" is not a whole number", flag, text));
  }
  return *value;
}

// "0,3,8-15" lists ranks 0, 3 and 8 to 15; an empty list means every rank.
std::vector<uint32_t> parseRanks(const std::string& text) {
  constexpr auto kFlag = "packsim_profile_ranks";
  if (folly::trimWhitespace(text).empty()) {
    return {};
  }
  std::vector<std::string> items;
  folly::split(',', text, items);
  std::vector<uint32_t> ranks;
  for (const auto& item : items) {
    std::string first;
    std::string last;
    if (!folly::split('-', item, first, last)) {
      first = item;
      last = item;
    }
    const uint64_t from = parseNumber(first, kFlag);
    const uint64_t to = parseNumber(last, kFlag);
    if (from > to || to > UINT32_MAX) {
      throw std::invalid_argument(
          fmt::format("--{}: \"{}\" is not a rank range", kFlag, item));
    }
    if (to - from + 1 > kMaxListedRanks - ranks.size()) {
      throw std::invalid_argument(
          fmt::format(
              "--{}: \"{}\" names more than {} ranks",
              kFlag,
              text,
              kMaxListedRanks));
    }
    for (uint64_t rank = from; rank <= to; ++rank) {
      ranks.emplace_back(static_cast<uint32_t>(rank));
    }
  }
  return ranks;
}

// "<start>:<end>", either side empty for no bound.
void applyWindow(const std::string& text, thrift::ProfilerConfig& profiler) {
  constexpr auto kFlag = "packsim_profile_window_ns";
  std::string start;
  std::string end;
  if (!folly::split(':', text, start, end)) {
    throw std::invalid_argument(
        fmt::format(
            "--{}: \"{}\" is not <start>:<end>; either side may be empty",
            kFlag,
            text));
  }
  if (folly::trimWhitespace(start).empty()) {
    profiler.windowStartNs().reset();
  } else {
    profiler.windowStartNs() = parseNumber(start, kFlag);
  }
  if (folly::trimWhitespace(end).empty()) {
    profiler.windowEndNs().reset();
  } else {
    profiler.windowEndNs() = parseNumber(end, kFlag);
  }
  if (const auto error = ProfilerFlags::windowError(profiler)) {
    throw std::invalid_argument(fmt::format("--{}: {}", kFlag, *error));
  }
}

// "<start>:<end>" of a window, with an empty side for no bound.
std::string windowText(const thrift::ProfilerConfig& profiler) {
  const auto side = [](const std::optional<uint64_t> bound) {
    return bound.has_value() ? fmt::format("{}", *bound) : std::string();
  };
  return fmt::format(
      "{}:{}",
      side(profiler.windowStartNs().to_optional()),
      side(profiler.windowEndNs().to_optional()));
}

bool changesProfiler(const ProfilerFlagValues& flags) {
  return flags.verbosity.has_value() || flags.ranks.has_value() ||
      flags.windowNs.has_value() || flags.maxEventsPerContext.has_value() ||
      flags.upload.has_value() || flags.perRank;
}
} // namespace

std::optional<std::string> ProfilerFlags::windowError(
    const thrift::ProfilerConfig& profiler) {
  for (const std::optional<uint64_t> bound :
       {profiler.windowStartNs().to_optional(),
        profiler.windowEndNs().to_optional()}) {
    if (bound.has_value() && *bound > kMaxWindowNs) {
      return fmt::format(
          "window {} ns has a bound above {} ns, the largest simulated time",
          windowText(profiler),
          kMaxWindowNs);
    }
  }
  if (profiler.windowStartNs().has_value() &&
      profiler.windowEndNs().has_value() &&
      *profiler.windowStartNs() > *profiler.windowEndNs()) {
    return fmt::format(
        "window {} ns starts after it ends", windowText(profiler));
  }
  return std::nullopt;
}

void ProfilerFlags::apply(
    const ProfilerFlagValues& flags,
    packsim::thrift::Simulation& simCfg) {
  if ((flags.profile || flags.tracePath.has_value()) &&
      !simCfg.profiler().has_value()) {
    simCfg.profiler().emplace();
  }
  if (!simCfg.profiler().has_value()) {
    if (changesProfiler(flags)) {
      XLOGF(
          WARN,
          "Ignoring --packsim_profile_* flags: the profiler is off; turn it "
          "on with --packsim_profile");
    }
    return;
  }
  auto& profiler = *simCfg.profiler();
  if (flags.tracePath.has_value()) {
    profiler.tracePath() = *flags.tracePath;
  }
  if (flags.verbosity.has_value()) {
    if (*flags.verbosity > kMaxVerbosity) {
      throw std::invalid_argument(
          fmt::format(
              "--packsim_profile_verbosity: {} is not 0, 1 or 2",
              *flags.verbosity));
    }
    profiler.verbosity() = *flags.verbosity;
  }
  if (flags.ranks.has_value()) {
    profiler.ranks() = parseRanks(*flags.ranks);
  }
  if (flags.windowNs.has_value()) {
    applyWindow(*flags.windowNs, profiler);
  }
  if (flags.maxEventsPerContext.has_value()) {
    profiler.maxEventsPerContext() = *flags.maxEventsPerContext;
  }
  if (flags.upload.has_value()) {
    profiler.upload() = *flags.upload;
  }
  if (flags.perRank) {
    profiler.outputMode() = thrift::ProfileOutputMode::PER_RANK;
  }
}

} // namespace packsim
