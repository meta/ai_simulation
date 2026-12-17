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
#include <folly/CppAttributes.h>
#include <folly/Function.h>
#include <folly/lang/Align.h>

namespace packsim::pdes {

struct SimulationContext;

struct RawEvent {
  RawEvent() = default;

  // Action to take when the time comes. Callables of up to 48 bytes that move
  // without throwing, such as a member function, its object and a PacketPtr,
  // are stored inline, so scheduling them does not allocate. A
  // folly::Function<void()> that holds such a callable does not allocate
  // either: the engine moves it in as it is (PdesEngine::setEventFunc).
  // 64 bytes, 16-byte aligned: declared first so that its alignment adds no
  // padding and the event packs into 96 bytes.
  folly::Function<void()> func;

  // Event time in femtoseconds (1e-15 seconds).
  // 8 bytes
  uint64_t timeFs = 0;

  // Index of context that scheduled this event, for consistent sorting
  // 8 bytes
  uint64_t sortId = 0;

  // Context used to schedule this event. Context is a pointer to something in
  // memory. Its purpose is to just glue the events together for the sake of
  // event scheduling. Events of the same context never run concurrently.
  // 8 bytes
  SimulationContext* context{};

  // Used to track "versions" in case something else holds a reference to this
  // event past its lifetime
  // 4 bytes
  std::atomic_uint32_t version{0};

  // Where the event is: kQueued in its context's queue, kNotQueued while it
  // waits in an outbox or runs, and kCancelled once it is cancelled, wherever
  // it is (see EventQueue::markCancelled).
  // 4 bytes
  uint32_t queueIndex = kNotQueued;

  // queueIndex of an active event outside its context's queue.
  static constexpr uint32_t kNotQueued = UINT32_MAX;

  // queueIndex of an active event in its context's queue.
  static constexpr uint32_t kQueued = 0;

  // queueIndex of a cancelled event. One in its context's queue stays there
  // until it reaches the front, where its worker recycles it, or until the
  // queue drops cancelled entries (EventQueue::compact()); the thread that
  // moves new events into their queues recycles one it finds instead of
  // queueing it; one already running finishes that run.
  static constexpr uint32_t kCancelled = kNotQueued - 1;

  // Number of low-order bits of sortId reserved for the per-context event id;
  // the scheduling context index is packed into the remaining high-order bits.
  static constexpr uint64_t kSortIdEventIdBits = 32;

  inline void setSortId(uint64_t ctxIdx, uint64_t eventId) noexcept {
    sortId = (ctxIdx << kSortIdEventIdBits) | eventId;
  }

  /**
   * Start loading every cache line of `event` into the cache. A prefetch never
   * faults, so `event` need not be a live event.
   *
   * @param event  Event to load.
   */
  static FOLLY_ALWAYS_INLINE void prefetch(
      const RawEvent* FOLLY_NONNULL event) noexcept {
    // An event is not aligned to a cache line, so it may span three lines: its
    // first and last bytes alone would miss the middle one.
    static_assert(
        sizeof(RawEvent) <=
            2 * folly::hardware_constructive_interference_size + 1,
        "three prefetches no longer reach every cache line of an event");
    const auto* const bytes = reinterpret_cast<const char*>(event);
    __builtin_prefetch(bytes);
    __builtin_prefetch(bytes + folly::hardware_constructive_interference_size);
    __builtin_prefetch(bytes + sizeof(RawEvent) - 1);
  }

  // Every access to `version` is relaxed. One thread at a time uses an event:
  // the thread that schedules it (the caller between runs, or the worker that
  // runs the sending context, which queues it locally or appends it to an
  // outbox); for an outbox, the thread that moves it into its context's queue
  // after the frame (the context's worker, or the main thread while the workers
  // wait); and then the worker that runs the destination context, which pops,
  // runs, cancels and resets the event. A handle may read or cancel the event
  // only on the thread that runs its context or between runs: the workers fill
  // their queues between frames. Program order or the frame barriers (which
  // also order a context's move to another thread) order each access against
  // those it must see, and none of them publishes other data, so they only need
  // to be tear-free: the bump needs no read-modify-write and no store a fence.
  // `queueIndex` follows the same rule, and no thread reads it while another
  // may write it, so it is a plain field. A handle used from another thread
  // within a frame races the event under any memory order.
  void endHandles() noexcept {
    version.store(
        version.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
  }

  // End the handles and clear the event for reuse.
  void reset() {
    endHandles();
    sortId = 0;
    timeFs = 0;
    func = nullptr;
    context = nullptr;
    queueIndex = kNotQueued;
  }
};

static_assert(
    sizeof(RawEvent) <= 96,
    "RawEvent outgrew 96 bytes; keep func first so that its 16-byte alignment "
    "adds no padding");

} // namespace packsim::pdes
