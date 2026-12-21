/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

#include <folly/CPortability.h>
#include <folly/Likely.h>
#include <folly/logging/xlog.h>

#include "packsim/kernel/pdes/RawEvent.h"

namespace packsim::pdes {

/**
 * A context's pending events, earliest first: by time, then by sort id. A heap
 * of four children per node, whose entries hold each event's time and sort id
 * beside the event: ordering the heap reads only the heap's own array, never
 * the events, which lie scattered in memory.
 *
 * A cancelled event stays in the heap until it reaches the front: cancelling
 * marks it (markCancelled), and popFront() hands it back for recycling instead
 * of running. empty() and size() count only the events still to run. Once
 * cancelled entries outnumber the rest, compact() drops them all; the engine
 * checks at the start of each frame of the context (see shouldCompact).
 *
 * The queue ends an event's handles when it marks the event cancelled, and
 * when it hands the event back to run. So an active handle (Event) always
 * names an event that still waits in its context's queue.
 *
 * Example usage:
 *
 *      EventQueue queue;
 *      queue.push(event);
 *      queue.markCancelled(event); // the event was cancelled
 *      RawEvent* front = queue.popFront(); // cancelled: recycle, do not run
 *
 * NOTE: Not thread-safe. Only the worker that runs the context touches its
 * queue during a frame. Between frames, the context's assigned worker drains
 * incoming outboxes into it, or the main thread does while the workers wait.
 * Before and between runs, the caller has exclusive access.
 */
class EventQueue {
 public:
  EventQueue() = default;

  EventQueue(const EventQueue&) = delete;
  EventQueue(EventQueue&&) = delete;
  EventQueue& operator=(const EventQueue&) = delete;
  EventQueue& operator=(EventQueue&&) = delete;

  ~EventQueue() = default;

  // True if no queued event is still to run.
  bool empty() const noexcept {
    return heap_.size() == numCancelled_;
  }

  // Number of queued events still to run.
  size_t size() const noexcept {
    return heap_.size() - numCancelled_;
  }

  // Time of the front entry, which may be a cancelled event; the queue must
  // not be empty.
  uint64_t frontTimeFs() const noexcept {
    return heap_.front().timeFs;
  }

  /**
   * Queue `event`, which must be neither queued nor cancelled.
   *
   * @param event  Event to queue.
   */
  void push(RawEvent* const event) {
    XDCHECK(!event->cancelled);
    // The entry is built from these separate values, never from a local Entry:
    // one passed by reference would be stored to memory field by field and
    // then copied with a wider load, which cannot take its bytes from several
    // pending stores and waits for them to reach the cache.
    const uint64_t timeFs = event->timeFs;
    const uint64_t sortId = event->sortId;
    heap_.emplace_back(timeFs, sortId, event);
    siftUp(heap_.size() - 1, timeFs, sortId, event);
  }

  /**
   * Remove the front entry and return its event. The caller recycles the
   * event if it was cancelled, and runs it otherwise; its handles have then
   * already ended. The queue must hold an entry, which it does whenever it is
   * not empty().
   *
   * @return  The event of the front entry.
   */
  RawEvent* popFront() noexcept {
    RawEvent* const event = heap_.front().event;
    removeFront();
    if (event->cancelled) {
      --numCancelled_;
    } else {
      event->endHandles();
    }
    return event;
  }

  /**
   * Mark `event`, which is queued here, cancelled, and end its handles. The
   * event stays in the heap, no longer counted, until popFront() returns it or
   * compact() drops it.
   *
   * @param event  Queued event to cancel.
   */
  void markCancelled(RawEvent* const event) noexcept {
    XDCHECK(!event->cancelled);
    // A queued event that is still to run is one of the size() uncancelled
    // entries, so at least one exists.
    XDCHECK_LT(numCancelled_, heap_.size());
    event->cancelled = true;
    event->endHandles();
    ++numCancelled_;
  }

  // True if cancelled entries outnumber the events still to run and number
  // at least kMinCancelledToCompact: a model that restarts a timer by
  // cancelling and rescheduling it leaves one such entry per restart.
  bool shouldCompact() const noexcept {
    return numCancelled_ >= kMinCancelledToCompact && numCancelled_ > size();
  }

  /**
   * Drop every cancelled entry and hand its event to `release`. The events
   * still to run keep their order.
   *
   * @param release  Called with each cancelled event. An exception from it
   *                 would leave some entries both moved and in place, so it
   *                 terminates the process (noexcept).
   */
  template <typename TRelease>
  void compact(TRelease&& release) noexcept {
    size_t kept = 0;
    for (const Entry& entry : heap_) {
      if (entry.event->cancelled) {
        release(entry.event);
      } else {
        heap_[kept++] = entry;
      }
    }
    heap_.resize(kept);
    numCancelled_ = 0;
    // Floyd's method: restore the order of each subtree, the last parent
    // first.
    for (size_t index = kept / kArity + 1; index-- > 0;) {
      if (index < kept) {
        siftDownFrom(index);
      }
    }
  }

  /**
   * Start loading the front event into the cache, so that it is there if it
   * runs next. Reads nothing from the event itself.
   */
  void prefetchFront() const noexcept {
    if (!heap_.empty()) {
      RawEvent::prefetch(heap_.front().event);
    }
  }

  /**
   * Remove every entry, cancelled or not, and hand each event to `release`, in
   * no particular order.
   *
   * @param release  Called with each event the queue held.
   */
  template <typename TRelease>
  void clear(TRelease&& release) {
    for (const Entry& entry : heap_) {
      release(entry.event);
    }
    heap_.clear();
    numCancelled_ = 0;
  }

 private:
  // An event with the two fields that order it, copied from it when queued.
  struct Entry {
    uint64_t timeFs;
    uint64_t sortId;
    RawEvent* event;
  };

  /**
   * Compare two entries by when their events run: by time, then by sort id.
   *
   * @param lhs  Entry to compare.
   * @param rhs  Entry to compare it with.
   *
   * @return     True if the event of `lhs` runs before that of `rhs`.
   */
  static FOLLY_ALWAYS_INLINE bool runsBefore(
      const Entry& lhs,
      const Entry& rhs) noexcept {
    return runsBefore(lhs.timeFs, lhs.sortId, rhs);
  }

  /**
   * Compare an event, given by its time and sort id, with an entry.
   *
   * @param timeFs  Time of the event.
   * @param sortId  Sort id of the event.
   * @param rhs     Entry to compare it with.
   *
   * @return        True if the event runs before that of `rhs`.
   */
  static FOLLY_ALWAYS_INLINE bool runsBefore(
      const uint64_t timeFs,
      const uint64_t sortId,
      const Entry& rhs) noexcept {
    if (LIKELY(timeFs != rhs.timeFs)) {
      return timeFs < rhs.timeFs;
    }
    return sortId < rhs.sortId;
  }

  // Children per heap node.
  static constexpr size_t kArity = 4;

  // Cancelled entries below which compact() is not worth its pass over the
  // heap.
  static constexpr size_t kMinCancelledToCompact = 64;

  /**
   * Compare two entries without a branch: a branch on which child runs first
   * goes either way at random, and each wrong guess costs a pipeline flush.
   *
   * @param lhs  Entry to compare.
   * @param rhs  Entry to compare it with.
   *
   * @return     True if the event of `lhs` runs before that of `rhs`.
   */
  static FOLLY_ALWAYS_INLINE bool runsBeforeNoBranch(
      const Entry& lhs,
      const Entry& rhs) noexcept {
    const auto lhsKey = (static_cast<unsigned __int128>(lhs.timeFs) << 64) |
        static_cast<unsigned __int128>(lhs.sortId);
    const auto rhsKey = (static_cast<unsigned __int128>(rhs.timeFs) << 64) |
        static_cast<unsigned __int128>(rhs.sortId);
    return lhsKey < rhsKey;
  }

  /**
   * Position of the earliest child among the `kArity` children starting at
   * `first`, all within the heap.
   *
   * @param first  Position of the first child.
   *
   * @return       Position of the earliest child.
   */
  FOLLY_ALWAYS_INLINE size_t
  earliestOfFullGroup(const size_t first) const noexcept {
    const size_t left =
        first + size_t{runsBeforeNoBranch(heap_[first + 1], heap_[first])};
    const size_t right = first + 2 +
        size_t{runsBeforeNoBranch(heap_[first + 3], heap_[first + 2])};
    return runsBeforeNoBranch(heap_[right], heap_[left]) ? right : left;
  }

  /**
   * Remove the front entry and restore the heap order. The heap must not be
   * empty.
   */
  FOLLY_ALWAYS_INLINE void removeFront() noexcept {
    const uint64_t lastTimeFs = heap_.back().timeFs;
    const uint64_t lastSortId = heap_.back().sortId;
    RawEvent* const lastEvent = heap_.back().event;
    heap_.pop_back();
    const size_t size = heap_.size();
    if (size == 0) {
      return;
    }
    // Move the hole down to a leaf along the earliest child, then bring the
    // last entry up from there, as std::pop_heap does.
    size_t hole = 0;
    for (size_t first = 1; first < size; first = kArity * hole + 1) {
      size_t earliest = first;
      if (first + kArity <= size) {
        earliest = earliestOfFullGroup(first);
      } else {
        for (size_t child = first + 1; child < size; ++child) {
          if (runsBefore(heap_[child], heap_[earliest])) {
            earliest = child;
          }
        }
      }
      heap_[hole] = heap_[earliest];
      hole = earliest;
    }
    siftUp(hole, lastTimeFs, lastSortId, lastEvent);
  }

  /**
   * Place an event, given field by field (see push()), in a hole at `index`,
   * by moving later parents down.
   *
   * @param index   Position of the hole.
   * @param timeFs  Time of the event.
   * @param sortId  Sort id of the event.
   * @param event   The event.
   */
  void siftUp(
      size_t index,
      const uint64_t timeFs,
      const uint64_t sortId,
      RawEvent* const event) noexcept {
    while (index > 0) {
      const size_t parent = (index - 1) / kArity;
      if (!runsBefore(timeFs, sortId, heap_[parent])) {
        break;
      }
      heap_[index] = heap_[parent];
      index = parent;
    }
    Entry& entry = heap_[index];
    entry.timeFs = timeFs;
    entry.sortId = sortId;
    entry.event = event;
  }

  /**
   * Move the entry at `index` down past every earlier child, so that its
   * subtree is a heap if its children's subtrees are.
   *
   * @param index  Position of the entry.
   */
  void siftDownFrom(const size_t index) noexcept {
    const Entry entry = heap_[index];
    const size_t size = heap_.size();
    size_t hole = index;
    for (size_t first = kArity * hole + 1; first < size;
         first = kArity * hole + 1) {
      size_t earliest = first;
      if (first + kArity <= size) {
        earliest = earliestOfFullGroup(first);
      } else {
        for (size_t child = first + 1; child < size; ++child) {
          if (runsBefore(heap_[child], heap_[earliest])) {
            earliest = child;
          }
        }
      }
      if (runsBefore(entry, heap_[earliest])) {
        break;
      }
      heap_[hole] = heap_[earliest];
      hole = earliest;
    }
    heap_[hole] = entry;
  }

  // Heap of kArity children per node, earliest entry at the front.
  std::vector<Entry> heap_;

  // Entries of cancelled events still in the heap.
  size_t numCancelled_ = 0;
};

} // namespace packsim::pdes
