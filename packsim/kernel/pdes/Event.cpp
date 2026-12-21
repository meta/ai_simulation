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
  // cancel() is noexcept, so an isActive() that could throw would end the
  // program here; this fails the build instead.
  static_assert(noexcept(std::declval<const Event&>().isActive()));
  if (!isActive()) {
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
  // An active handle names an event that still waits in its context's queue
  // (see EventQueue). Marking the event cancelled ends its handles before the
  // callback is destroyed. So if a destructor of something the callback holds
  // cancels this event again, that second cancel does nothing.
  rawEvent->context->eventQ_.markCancelled(rawEvent);
  rawEvent->func = nullptr;
}

} // namespace packsim::pdes
