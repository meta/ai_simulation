/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <folly/CppAttributes.h>

#include "packsim/kernel/sim-context.h"

namespace packsim::lsmr {

/**
 * Makes lsmr's protocol clock return simulated time. lsmr reads one clock for
 * the whole process, but each PackSim context keeps its own time, and
 * contexts can run on different threads. Each call into lsmr must therefore
 * run inside a Scope that names its context. A reading returns the time of
 * the innermost Scope's context on the calling thread, plus one second (see
 * install()).
 *
 * Example usage:
 *
 *      SimClockSource::install();
 *      const SimClockSource::Scope scope(ctx);
 *      verbs.ibv_post_send(qp, &wr, &bad); // lsmr reads ctx's time
 *
 * NOTE: install() may be called from any thread. A Scope affects only the
 * thread that opens it.
 */
class SimClockSource {
 public:
  /**
   * Installs the simulated clock for the rest of the process. A reading
   * returns the time of the innermost Scope's context plus one second, which
   * places a timestamp that lsmr initializes to zero far outside its protocol
   * windows. A reading on a thread with no Scope open throws
   * std::runtime_error.
   *
   * Only the first call installs the clock. A later call, from any thread,
   * returns once the first call has finished.
   *
   * Limitations: lsmr fixes its clock the first time it reads the time or
   * builds a HighResTimer. A first install() after that point fails a CHECK
   * in lsmr and aborts the process. With --libsoftmetaroce_ptp_dev set, lsmr
   * aborts the first time it reads the time or builds a HighResTimer.
   */
  static void install();

  /**
   * Names the context whose call into lsmr runs on this thread, for the
   * lifetime of the scope. Scopes nest, and each restores the context it
   * replaced.
   */
  class Scope {
   public:
    /**
     * @param ctx    The context whose time lsmr reads on this thread while
     *               the scope is open. It outlives the scope.
     */
    explicit Scope(const SimContext& ctx) noexcept;
    ~Scope();

    Scope(const Scope&) = delete;
    Scope& operator=(const Scope&) = delete;
    Scope(Scope&&) = delete;
    Scope& operator=(Scope&&) = delete;

   private:
    // The context of the enclosing scope, or null outside every scope.
    const SimContext* FOLLY_NULLABLE const replaced_;
  };
};

} // namespace packsim::lsmr
