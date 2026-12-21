/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <atomic>
#include <cstdint>

#include <folly/CPortability.h>
#include <folly/logging/xlog.h>

#include "packsim/kernel/pdes/EventQueue.h"
#include "packsim/kernel/pdes/RawEvent.h"
#include "packsim/kernel/pdes/RunningContext.h"
#include "packsim/kernel/pdes/SimulationContext.h"

namespace packsim::pdes {

/**
 * Handle to an event that `PdesEngine::scheduleAfter` scheduled. Use it to
 * cancel the event before it runs, or to ask whether it is still pending.
 *
 * The handle holds the event's pointer and version, so it may outlive the
 * event. It is active only while the event waits in its context's queue. Once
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

  FOLLY_ALWAYS_INLINE explicit Event(RawEvent* rawEventPtr)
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
   * an active handle, aborts when called during a run from a context other
   * than the event's own.
   */
  FOLLY_ALWAYS_INLINE void cancel() const noexcept {
    if (!isActive()) {
      return;
    }
    // From another context, marking the event would change a queue that
    // another worker may be using (see the NOTE on Event).
    const SimulationContext* const runningContext = RunningContext::get();
    if (runningContext == nullptr || runningContext == rawEvent->context) {
      // An active handle names an event that still waits in its context's
      // queue (see EventQueue). Marking the event cancelled ends its handles
      // before the callback is destroyed. So if a destructor of something the
      // callback holds cancels this event again, that second cancel does
      // nothing.
      rawEvent->context->eventQ_.markCancelled(rawEvent);
      rawEvent->func = nullptr;
    } else {
      abortNotTheRunningContext(*runningContext, *rawEvent->context);
    }
  }

  // True from scheduling until the event is cancelled or starts running.
  FOLLY_ALWAYS_INLINE bool isActive() const noexcept {
    return rawEvent != nullptr &&
        rawEvent->version.load(std::memory_order_relaxed) == rawEventVersion;
  }

  // The event's time in femtoseconds while the handle is active; 0 otherwise.
  FOLLY_ALWAYS_INLINE uint64_t getEventTimeFs() const noexcept {
    if (isActive()) {
      return rawEvent->timeFs;
    }
    return 0;
  }

  RawEvent* rawEvent{nullptr};
  uint32_t rawEventVersion{};

 private:
  /**
   * Abort the program for a cancel made during a run from a context other
   * than the event's own. cancel() calls this instead of using XCHECK: an
   * XCHECK tests the FATAL log level, which calls into folly, on every cancel
   * of an active handle, and the code that formats the message would be
   * copied into every inlined cancel().
   *
   * @param runningContext  The context whose event called cancel().
   * @param context         The context of the event it tried to cancel.
   */
  [[noreturn]] FOLLY_NOINLINE static void abortNotTheRunningContext(
      const SimulationContext& runningContext,
      const SimulationContext& context) noexcept {
    XLOGF(
        FATAL,
        "Context {} cancelled an event of context {}; cancel it from its own "
        "context",
        runningContext.nameWithPtr(),
        context.nameWithPtr());
  }
};

} // namespace packsim::pdes
