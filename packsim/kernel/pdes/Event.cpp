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

void Event::cancel() const noexcept {
  // cancel()'s noexcept guarantee depends on isValid() being noexcept; pin
  // that at compile time so a future logging/dispatch addition to isValid()
  // that introduces a throwing path fails to build here rather than silently
  // terminating from inside a noexcept call.
  static_assert(noexcept(std::declval<const Event&>().isValid()));
  if (!isValid()) {
    return;
  }
  // From another context, marking the event would change a queue that another
  // worker may be using (see the NOTE on Event).
  const SimulationContext* const runningContext = RunningContext::get();
  XCHECK(runningContext == nullptr || runningContext == rawEvent->context)
      << fmt::format(
             "Context {} cancelled an event of context {}; cancel it from "
             "its own context",
             runningContext->nameWithPtr(),
             rawEvent->context->nameWithPtr());
  switch (rawEvent->queueIndex) {
    case RawEvent::kCancelled:
      return;
    case RawEvent::kNotQueued:
      // An event waiting in an outbox is recycled at the frame boundary
      // (PdesEngine::queueNewEvents()). A running event is recycled when
      // its callback returns.
      rawEvent->queueIndex = RawEvent::kCancelled;
      return;
    default:
      // The event stays in its context's queue until it reaches the front,
      // where its worker recycles it, or until the queue drops cancelled
      // entries (EventQueue::compact()). As recycling would, end the handles
      // now and destroy what the callback holds.
      rawEvent->context->eventQ_.markCancelled(rawEvent);
      rawEvent->endHandles();
      rawEvent->func = nullptr;
  }
}

} // namespace packsim::pdes
