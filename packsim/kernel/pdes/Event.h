/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <atomic>
#include <cstdint>

#include "packsim/kernel/pdes/RawEvent.h"

namespace packsim::pdes {

/**
 * Handle to an event that `PdesEngine::scheduleAfter` scheduled. Use it to
 * cancel the event before it runs, or to ask whether it is still pending.
 *
 * The handle holds the event's pointer and version, so it may outlive the
 * event. It is valid only while the event waits in its context's queue. Once
 * the event starts running or is cancelled, the handle is stale: cancel() does
 * nothing and isActive() returns false. This holds inside the event's own
 * callback too.
 *
 * Example usage:
 *
 *      auto timeout = engine.scheduleAfter(ctx, delayFs, onTimeout);
 *      ...
 *      timeout.cancel(); // no-op once onTimeout has started
 *
 * NOTE: Use a handle only from its event's own context, or between runs.
 * cancel() checks this in every build. The one case it cannot check is a
 * cancel made during a run from a thread outside the worker pool, which is
 * just as unsafe.
 *
 * NOTE: cancel() destroys what the callback holds, possibly outside any
 * context. Those destructors must not schedule events or read the engine's
 * clock (PdesEngine::nowFs()).
 *
 * The accessors use relaxed atomics (see RawEvent::endHandles()). That is
 * enough because only scheduleAfter() returns a handle, and during a run it
 * schedules only on the running context; scheduleRemote() returns none. So one
 * worker cancels, runs and recycles each event, in program order. The engine's
 * barriers order the rare accesses made between runs, and every change of the
 * worker that runs a context: rebalancing moves contexts between frames, and
 * work sharing lets another worker run a context's frame only after every
 * worker has queued that frame's events. A handle used from another worker
 * during a frame races the event under any memory order.
 */
struct Event {
  Event() = default;

  explicit Event(RawEvent* rawEventPtr)
      : rawEvent(rawEventPtr),
        rawEventVersion(rawEventPtr->version.load(std::memory_order_relaxed)) {}

  /**
   * Stop the event's callback from running. The callback, and everything it
   * holds, is destroyed at once. The event itself stays in its context's
   * queue, no longer counted, until it reaches the front and its worker
   * recycles it, or until the queue drops cancelled entries
   * (EventQueue::compact()).
   *
   * Does nothing on an empty handle or a stale one (its event has started
   * running or was cancelled), so callers need not check isActive() first. On
   * a valid handle, aborts when called during a run from a context other than
   * the event's own.
   */
  void cancel() const noexcept;

  // True from scheduling until the event is cancelled or starts running.
  bool isActive() const noexcept {
    return isValid();
  }

  uint64_t getEventTimeFs() const noexcept {
    if (isValid()) {
      return rawEvent->timeFs;
    }
    return 0;
  }

  bool isValid() const noexcept {
    return rawEvent != nullptr &&
        rawEvent->version.load(std::memory_order_relaxed) == rawEventVersion;
  }

  RawEvent* rawEvent{nullptr};
  uint32_t rawEventVersion{};
};

} // namespace packsim::pdes
