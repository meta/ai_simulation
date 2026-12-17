/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <map>
#include <memory>
#include <string>

namespace packsim::lsmr {

/**
 * Writes libsoftmetaroce's flags for a run. lsmr reads its settings from
 * gflags, which are global to the process, so every lsmr NIC of a run must ask
 * for the same values. Each NIC's transport calls apply() once the topology is
 * built, and keeps the result for as long as the transport lives:
 *
 * - The first call of a run checks that every lsmr flag that the run does not
 *   set is unset, apart from the flags that change only what lsmr logs,
 *   audits or profiles, and then writes the run's values. A flag set on the
 *   command line, by other code or by an earlier run of the process would
 *   otherwise reach lsmr without the run's config recording it.
 * - A later call of the same run must ask for exactly the same values, and
 *   gets the result of the first call.
 * - The run ends when its last transport releases the result. The flags keep
 *   their values, so a process that runs several simulations restores them
 *   between runs, for example with gflags::FlagSaver.
 *
 * Example usage:
 *
 *      const LsmrRunFlags::Run run =
 *          LsmrRunFlags::apply({{"libsoftmetaroce_min_rto_us", "1000"}});
 *      // Each lsmr instance built from now on reads a minimum RTO of 1000 us.
 *
 * NOTE: apply() is not thread-safe: PackSim builds and destroys a topology on
 * one thread.
 */
class LsmrRunFlags {
 public:
  // Flag names and values, as gflags names and parses them.
  using FlagValues = std::map<std::string, std::string>;
  // The flag values of a run, which the run's transports share.
  using Run = std::shared_ptr<const FlagValues>;

  /**
   * @param values    The value of each flag that the run sets.
   *
   * @return          The run's flag values, which the caller keeps for as
   *                  long as it takes part in the run.
   *
   * @throw           std::invalid_argument for values that differ from those
   *                  of the run in progress. At the start of a run also for a
   *                  flag that gflags does not know, a value that gflags
   *                  rejects, or an lsmr flag that is set but not among
   *                  `values`. No flag changes when it throws
   *                  std::invalid_argument. std::runtime_error if gflags
   *                  refuses, while the values are written, a value that it
   *                  accepted when they were checked; the flags written before
   *                  that one keep their new values.
   */
  [[nodiscard]] static Run apply(FlagValues values);
};

} // namespace packsim::lsmr
