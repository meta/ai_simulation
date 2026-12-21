/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <string>

#include <fmt/format.h>

#include "packsim/kernel/pdes/EventQueue.h"
#include "packsim/kernel/pdes/RawEvent.h"

namespace packsim::pdes {

struct SimulationContext {
  explicit SimulationContext(const std::string& name)
      : name(name), ctxIdx(idCtr_++) {}

  SimulationContext()
      : SimulationContext(fmt::format("SimContext{}", idCtr_)) {}

  SimulationContext(const SimulationContext&) = delete;
  SimulationContext(SimulationContext&&) = delete;
  SimulationContext& operator=(const SimulationContext&) = delete;
  SimulationContext& operator=(SimulationContext&&) = delete;

  ~SimulationContext() {
    eventQ_.clear([](RawEvent* event) { delete event; });
  }

  uint64_t nowFs() const noexcept {
    return currentTimeFs;
  }

  uint64_t nowPs() const noexcept {
    return currentTimeFs / 1'000UL;
  }

  uint64_t nowNs() const noexcept {
    return currentTimeFs / 1'000'000UL;
  }

  uint64_t nowUs() const noexcept {
    return currentTimeFs / 1'000'000'000UL;
  }

  uint64_t nowMs() const noexcept {
    return currentTimeFs / 1'000'000'000'000UL;
  }

  // Call only on the thread that runs this context, or between runs. Cancelled
  // events and incoming events still in worker outboxes are not counted.
  size_t pendingEventCount() const noexcept {
    return eventQ_.size();
  }

  std::string nameWithPtr() const;

  // Advanced as this context's events execute; atomic so other threads can
  // sample it while the engine is running.
  std::atomic_uint_fast64_t currentTimeFs{0};

  // Name used to identify this context in logs (see nameWithPtr()).
  std::string name;

  // Monotonic per-context event id, used to build a stable event sort key.
  uint32_t nextEventId{0};

  // Track active execution time of this context.
  int64_t cpuTimeSpentNs{0};

  // Unique index of this context, assigned at construction from idCtr_.
  const uint64_t ctxIdx;

  // Zero until registration, then the ID of this context's only engine.
  // Rebalancing changes assignedThreadIdx, never engineId.
  std::atomic_uint64_t engineId{0};

  // Index of the worker thread of engine `engineId` that this context is
  // assigned to. That worker's list holds the context, and after each frame
  // only that worker moves the remote events sent to this context into its
  // queue. Senders on other workers read it during a frame, so it must not
  // change then: rebalancing changes it only between frames. An event may
  // register a context during a frame, because another context learns of the
  // new one only through a remote event, which arrives after the frame. The
  // worker also runs the context's events, unless work sharing lets another
  // worker run some of its frames (see runningThreadIdx_).
  size_t assignedThreadIdx{0};

 private:
  friend class PdesEngine;
  friend struct Event;

  // Value of runningThreadIdx_ while no worker runs this context's events.
  static constexpr size_t kNoThread = std::numeric_limits<size_t>::max();

  // Index of the worker thread that is running this context's events, or
  // kNoThread. During a run, a local scheduling call on this context, or a
  // cancel of one of its events, must come from that worker.
  // PdesEngine::runContextFrame() sets it before the context's first event of
  // a frame and resets it after the last. With work sharing, the worker can
  // differ from assignedThreadIdx and change from one frame to the next. It is
  // atomic because a misplaced call reads it on another worker, possibly while
  // the running worker writes it. Relaxed order is enough: a worker finds its
  // own index here only while it runs the context, because it resets the
  // field after its own last event.
  std::atomic_size_t runningThreadIdx_{kNoThread};

  // During a frame, only this context's own events add to it directly. The
  // engine moves remote events in from the outboxes after the end barrier.
  EventQueue eventQ_;

  // Process-wide counter used to assign a unique ctxIdx to each context.
  static uint64_t idCtr_;
};

} // namespace packsim::pdes
