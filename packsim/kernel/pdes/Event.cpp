/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/kernel/pdes/Event.h"

#include <utility>

#include <fmt/format.h>
#include <folly/logging/xlog.h>

#include "packsim/kernel/pdes/EventQueue.h"
#include "packsim/kernel/pdes/RawEvent.h"
#include "packsim/kernel/pdes/RunningContext.h"
#include "packsim/kernel/pdes/SimulationContext.h"

namespace packsim::pdes {

namespace {
/**
 * Cancel `event` at once by marking it cancelled. A queued event's handles end
 * and its callback is destroyed now; the event stays in its context's queue
 * until it reaches the front or the queue drops cancelled entries
 * (EventQueue::compact()). Call it only on the thread that runs the event's
 * context, or between runs: the workers fill their queues between frames.
 *
 * @param event  Event to cancel, still under the version of the handle used.
 */
void cancelNow(RawEvent& event) noexcept {
  switch (event.queueIndex) {
    case RawEvent::kCancelled:
      return;
    case RawEvent::kNotQueued:
      // The event waits in a backlog or an outbox, and the thread that moves
      // it into its context's queue recycles it instead (see
      // PdesEngine::queueNewEvents()). Or it is running, and its worker
      // recycles it after the callback returns.
      event.queueIndex = RawEvent::kCancelled;
      return;
    default:
      // The event stays in its context's queue until it reaches the front,
      // where its worker recycles it, or until the queue drops cancelled
      // entries (EventQueue::compact()). As recycling would, end the handles
      // now and destroy what the callback holds.
      event.context->eventQ.markCancelled(&event);
      event.endHandles();
      event.func = nullptr;
  }
}
} // namespace

void Event::cancel() const noexcept {
  // cancel()'s noexcept guarantee depends on isValid() being noexcept; pin
  // that at compile time so a future logging/dispatch addition to isValid()
  // that introduces a throwing path fails to build here rather than silently
  // terminating from inside a noexcept call.
  static_assert(noexcept(std::declval<const Event&>().isValid()));
  if (isValid()) {
    // From another context, marking the event would change a queue that
    // another worker may be using (see the NOTE on Event).
    XDCHECK(
        RunningContext::get() == nullptr ||
        RunningContext::get() == rawEvent->context)
        << fmt::format(
               "Context {} cancelled an event of context {}; cancel it from "
               "its own context",
               RunningContext::get()->nameWithPtr(),
               rawEvent->context->nameWithPtr());
    cancelNow(*rawEvent);
  }
}

} // namespace packsim::pdes
