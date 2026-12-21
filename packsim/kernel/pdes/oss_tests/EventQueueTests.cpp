/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <random>
#include <set>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include "packsim/kernel/pdes/Event.h"
#include "packsim/kernel/pdes/EventQueue.h"
#include "packsim/kernel/pdes/RawEvent.h"

namespace packsim::pdes {

namespace {
// One event per time, each with its index as sort id.
std::vector<std::unique_ptr<RawEvent>> makeEvents(
    const std::vector<uint64_t>& timesFs) {
  std::vector<std::unique_ptr<RawEvent>> events;
  events.reserve(timesFs.size());
  for (size_t i = 0; i < timesFs.size(); ++i) {
    auto& event = events.emplace_back(std::make_unique<RawEvent>());
    event->timeFs = timesFs[i];
    event->sortId = i;
  }
  return events;
}

// `count` events at distinct times, each with its index as sort id.
std::vector<std::unique_ptr<RawEvent>> makeEventsAtDistinctTimes(
    const size_t count) {
  std::vector<uint64_t> timesFs;
  timesFs.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    // Queued in an order unrelated to their times.
    timesFs.emplace_back((i * 37) % count);
  }
  return makeEvents(timesFs);
}

void pushAll(
    EventQueue& queue,
    const std::vector<std::unique_ptr<RawEvent>>& events) {
  for (const auto& event : events) {
    queue.push(event.get());
  }
}

// Pops every event still to run, returning the events in the order popped.
// Cancelled entries after the last of them stay queued.
std::vector<RawEvent*> popAll(EventQueue& queue) {
  std::vector<RawEvent*> popped;
  while (!queue.empty()) {
    popped.emplace_back(queue.popFront());
  }
  return popped;
}

std::pair<uint64_t, uint64_t> sortKey(const RawEvent* event) {
  return {event->timeFs, event->sortId};
}

// The events in run order: by time, then by sort id.
std::vector<RawEvent*> sortedByKey(std::vector<RawEvent*> events) {
  std::sort(events.begin(), events.end(), [](RawEvent* lhs, RawEvent* rhs) {
    return sortKey(lhs) < sortKey(rhs);
  });
  return events;
}
} // namespace

TEST(EventQueue, PopsByTimeThenSortId) {
  const auto events = makeEvents({30, 10, 20, 10});
  EventQueue queue;
  pushAll(queue, events);

  const std::vector<RawEvent*> expected{
      events[1].get(), events[3].get(), events[2].get(), events[0].get()};
  EXPECT_EQ(popAll(queue), expected);
}

TEST(EventQueue, CancelledEventsComeBackMarkedAndAreNotCounted) {
  const auto events = makeEvents({50, 10, 40, 20, 30});
  EventQueue queue;
  pushAll(queue, events);

  queue.markCancelled(events[1].get()); // the earliest
  queue.markCancelled(events[2].get()); // one in the middle
  queue.markCancelled(events[0].get()); // the latest

  EXPECT_EQ(queue.size(), 2);
  std::vector<RawEvent*> popped;
  std::vector<bool> cancelled;
  // The front entry is the cancelled earliest event, so the queue is not empty
  // while the two live events remain behind it.
  while (!queue.empty()) {
    RawEvent* const event = queue.popFront();
    popped.emplace_back(event);
    cancelled.emplace_back(event->cancelled);
  }
  const std::vector<RawEvent*> expectedPopped{
      events[1].get(), events[3].get(), events[4].get()};
  const std::vector<bool> expectedCancelled{true, false, false};
  EXPECT_EQ(popped, expectedPopped);
  EXPECT_EQ(cancelled, expectedCancelled);
}

TEST(EventQueue, PopFrontEndsTheHandlesOfAnEventItHandsBackToRun) {
  const auto events = makeEvents({10, 20});
  EventQueue queue;
  pushAll(queue, events);
  const Event frontHandle(events[0].get());
  const Event nextHandle(events[1].get());

  queue.popFront();

  EXPECT_FALSE(frontHandle.isActive());
  EXPECT_TRUE(nextHandle.isActive());
}

TEST(EventQueue, MarkCancelledEndsTheHandlesOfTheEvent) {
  const auto events = makeEvents({10, 20});
  EventQueue queue;
  pushAll(queue, events);
  const Event cancelledHandle(events[1].get());
  const Event pendingHandle(events[0].get());

  queue.markCancelled(events[1].get());

  EXPECT_FALSE(cancelledHandle.isActive());
  EXPECT_TRUE(pendingHandle.isActive());
}

TEST(EventQueue, EmptyWhenOnlyCancelledEventsRemain) {
  const auto events = makeEvents({10, 20});
  EventQueue queue;
  pushAll(queue, events);

  queue.markCancelled(events[0].get());
  queue.markCancelled(events[1].get());

  EXPECT_TRUE(queue.empty());
  EXPECT_EQ(queue.size(), 0);
}

TEST(EventQueue, ShouldCompactOnceCancelledEventsOutnumberTheRest) {
  constexpr size_t kLive = 100;
  const auto events = makeEventsAtDistinctTimes(2 * kLive);
  EventQueue queue;
  pushAll(queue, events);

  for (size_t i = 0; i < kLive; ++i) {
    queue.markCancelled(events[i].get());
  }
  // As many cancelled as live: not yet.
  EXPECT_FALSE(queue.shouldCompact());
  queue.markCancelled(events[kLive].get());
  EXPECT_TRUE(queue.shouldCompact());
}

TEST(EventQueue, ShouldNotCompactBelowTheMinimumCancelledCount) {
  const auto events = makeEventsAtDistinctTimes(10);
  EventQueue queue;
  pushAll(queue, events);

  // Nine of ten cancelled, but too few to be worth a pass over the heap.
  for (size_t i = 0; i < 9; ++i) {
    queue.markCancelled(events[i].get());
  }
  EXPECT_FALSE(queue.shouldCompact());
}

TEST(EventQueue, CompactReleasesCancelledEventsAndKeepsTheOrder) {
  const auto events = makeEventsAtDistinctTimes(300);
  EventQueue queue;
  pushAll(queue, events);
  std::vector<RawEvent*> cancelled;
  std::vector<RawEvent*> live;
  for (size_t i = 0; i < events.size(); ++i) {
    if (i % 3 == 0) {
      live.emplace_back(events[i].get());
    } else {
      queue.markCancelled(events[i].get());
      cancelled.emplace_back(events[i].get());
    }
  }

  std::vector<RawEvent*> released;
  queue.compact([&released](RawEvent* event) { released.emplace_back(event); });

  EXPECT_EQ(sortedByKey(released), sortedByKey(cancelled));
  EXPECT_EQ(queue.size(), live.size());
  EXPECT_FALSE(queue.shouldCompact());
  EXPECT_EQ(popAll(queue), sortedByKey(live));
}

TEST(EventQueue, ClearReleasesEveryEvent) {
  const auto events = makeEvents({30, 10, 20});
  EventQueue queue;
  pushAll(queue, events);
  queue.markCancelled(events[1].get());

  std::vector<RawEvent*> released;
  queue.clear([&released](RawEvent* event) { released.emplace_back(event); });

  const std::vector<RawEvent*> expected{
      events[0].get(), events[1].get(), events[2].get()};
  EXPECT_EQ(sortedByKey(released), sortedByKey(expected));
  EXPECT_TRUE(queue.empty());
}

TEST(EventQueue, MatchesASortedSetUnderRandomPushesPopsCancelsAndCompacts) {
  // Any fixed seed keeps the operations, and so the test, the same every run.
  constexpr uint32_t kSeed = 7;
  std::mt19937 rng(kSeed);
  std::vector<std::unique_ptr<RawEvent>> events;
  // The queued events still to run, and their keys in run order.
  std::vector<RawEvent*> live;
  std::set<std::pair<uint64_t, uint64_t>> liveKeys;
  EventQueue queue;

  for (int step = 0; step < 20'000; ++step) {
    // Push on half the steps, so the queue grows to dozens of events, and
    // cancel on a quarter, so compaction has entries to drop.
    const auto action = rng() % 8;
    if (action <= 3 || live.empty()) {
      auto& event = events.emplace_back(std::make_unique<RawEvent>());
      // Few distinct times, so the sort id often decides.
      event->timeFs = rng() % 100;
      event->sortId = events.size();
      queue.push(event.get());
      live.emplace_back(event.get());
      liveKeys.emplace(sortKey(event.get()));
    } else if (action <= 5) {
      RawEvent* popped = queue.popFront();
      while (popped->cancelled) {
        popped = queue.popFront();
      }
      ASSERT_EQ(sortKey(popped), *liveKeys.begin());
      liveKeys.erase(liveKeys.begin());
      std::erase(live, popped);
    } else {
      const size_t pick = rng() % live.size();
      RawEvent* const cancelled = live[pick];
      queue.markCancelled(cancelled);
      liveKeys.erase(sortKey(cancelled));
      live[pick] = live.back();
      live.pop_back();
    }
    if (queue.shouldCompact()) {
      queue.compact([](RawEvent* event) { ASSERT_TRUE(event->cancelled); });
    }
    ASSERT_EQ(queue.size(), liveKeys.size());
  }
}

} // namespace packsim::pdes
