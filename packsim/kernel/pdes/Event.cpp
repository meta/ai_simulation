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
  // A valid handle names an event that still waits in its context's queue
  // (see EventQueue). Marking the event cancelled ends its handles before the
  // callback is destroyed. So if a destructor of something the callback holds
  // cancels this event again, that second cancel does nothing.
  rawEvent->context->eventQ_.markCancelled(rawEvent);
  rawEvent->func = nullptr;
}

} // namespace packsim::pdes
