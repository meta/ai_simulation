/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <optional>
#include <string>

#include "packsim/if/gen-cpp2/config_types.h"

namespace packsim {

// The --packsim_profile* flags of the packsim binary, each unset when the flag
// was not given.
struct ProfilerFlagValues {
  // --packsim_profile.
  bool profile = false;
  // --packsim_profile_trace=<path>.
  std::optional<std::string> tracePath;
  // --packsim_profile_verbosity=0|1|2.
  std::optional<uint32_t> verbosity;
  // --packsim_profile_ranks, e.g. "0,3,8-15".
  std::optional<std::string> ranks;
  // --packsim_profile_window_ns, e.g. "1000:20000", ":20000" or "1000:".
  std::optional<std::string> windowNs;
  // --packsim_profile_max_events.
  std::optional<uint64_t> maxEventsPerContext;
  // --packsim_profile_upload.
  std::optional<bool> upload;
  // --packsim_profile_per_rank.
  bool perRank = false;
};

class ProfilerFlags {
 public:
  // The largest window bound, in ns: the largest simulated time, UINT64_MAX
  // femtoseconds.
  static constexpr uint64_t kMaxWindowNs = UINT64_MAX / 1'000'000;

  /**
   * Why the window of `profiler` is invalid: a bound above kMaxWindowNs, or a
   * start after its end. Both the config and the flags are checked with it.
   *
   * @param profiler  The profiler settings.
   *
   * @return          The reason, e.g. "window 20:10 ns starts after it ends",
   *                  or nothing when the window is valid.
   */
  static std::optional<std::string> windowError(
      const packsim::thrift::ProfilerConfig& profiler);

  /**
   * Write the flags into `simCfg.profiler`, after the config is read, so the
   * replay snapshot records them. --packsim_profile and
   * --packsim_profile_trace set the profiler when the config has none; the
   * other flags change a profiler that the config or those two flags set,
   * and are ignored with a warning otherwise.
   *
   * @param flags   The flags given.
   * @param simCfg  The simulation config to change.
   *
   * @throw std::invalid_argument for a malformed rank list, a list of more
   *        than 65536 ranks, a malformed or invalid window (windowError), or
   *        a verbosity above 2.
   */
  static void apply(
      const ProfilerFlagValues& flags,
      packsim::thrift::Simulation& simCfg);
};

} // namespace packsim
