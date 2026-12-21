/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <folly/CPortability.h>

namespace packsim::pdes {

class PdesEngine;
struct SimulationContext;

/**
 * The context whose events the calling thread is running. Any code can read
 * it, including code that cannot depend on the engine, such as
 * Event::cancel(). Only the engine writes it: its worker sets it when it
 * starts running a context's events and clears it when it stops.
 *
 * Example usage:
 *
 *      SimulationContext* runningContext = RunningContext::get();
 *
 * NOTE: Each thread has its own value. get() returns nullptr on a thread that
 * is not running a context's events.
 */
class RunningContext {
 public:
  /**
   * Returns the context whose events the calling thread is running.
   *
   * @return  That context, or nullptr when the calling thread is not running
   *          a context's events.
   */
  static FOLLY_ALWAYS_INLINE SimulationContext* get() noexcept {
    return current_;
  }

 private:
  friend class PdesEngine;

  /**
   * Record the context whose events the calling thread runs from now on. The
   * engine calls this around each context's events.
   *
   * @param context  That context, or nullptr when the thread stops running
   *                 a context's events.
   */
  static FOLLY_ALWAYS_INLINE void set(
      SimulationContext* const context) noexcept {
    current_ = context;
  }

  // The context whose events this thread is running; null when none.
  // constinit guarantees constant initialization, so a read needs no check for
  // first use.
  static inline constinit thread_local SimulationContext* current_{nullptr};
};

} // namespace packsim::pdes
