/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "packsim/kernel/duration.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/time.h"

namespace packsim {

using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

// A 10 fs lookahead puts frame boundaries at 0, 10, 20 fs, ...
class SchedulerRunTest : public ::testing::Test {
 protected:
  void SetUp() override {
    sched_.setLookaheadTimeFs(10);
    sched_.registerContext(&ctx_);
  }

  // Schedule an event on ctx_ that appends `delayFs` to executedDelaysFs_,
  // `delayFs` after the running event's time, or between runs after the stop
  // time.
  void recordAfter(const uint64_t delayFs) {
    sched_.scheduleAfter(&ctx_, Duration(delayFs), [this, delayFs]() {
      executedDelaysFs_.emplace_back(delayFs);
    });
  }

  // Where the last run stopped.
  Time stopTime() const {
    return Time(sched_.getLastEventTimeFs());
  }

  // Scheduler under test.
  Scheduler sched_;
  // Context the recorded events run on.
  Scheduler::SimulationContext ctx_;
  // Delays, in fs, of the recorded events that ran, in order.
  std::vector<uint64_t> executedDelaysFs_;
};

TEST_F(SchedulerRunTest, ScheduleAfterUsesTheStopTimeForANewContext) {
  sched_.runUntil(Time(10));
  Scheduler::SimulationContext late;
  sched_.registerContext(&late);
  bool ran = false;
  const auto event =
      sched_.scheduleAfter(&late, Duration(3), [&ran] { ran = true; });
  EXPECT_EQ(event.getEventTimeFs(), 13);

  sched_.run();

  EXPECT_TRUE(ran);
  EXPECT_EQ(stopTime(), Time(13));
}

TEST_F(SchedulerRunTest, EventsDueAtAFrameBoundaryRunInSourceOrder) {
  // ctx_ was created first, so its event sorts before the receiver's own
  // events, which run in the order they were scheduled.
  Scheduler::SimulationContext receiver;
  sched_.registerContext(&receiver);
  std::vector<std::string> order;
  const auto record = [&](const char* source) { order.emplace_back(source); };
  sched_.scheduleAfter(&receiver, Time(10), record, "between runs");
  sched_.scheduleAfter(&receiver, Duration(2), [&] {
    sched_.scheduleAfter(&receiver, Duration(8), record, "local");
  });
  sched_.scheduleAfter(&ctx_, Duration(7), [&] {
    sched_.scheduleRemote(&ctx_, &receiver, Duration(3), record, "remote");
  });

  sched_.run();

  EXPECT_THAT(order, ::testing::ElementsAre("remote", "between runs", "local"));
  EXPECT_EQ(stopTime(), Time(10));
}

TEST_F(SchedulerRunTest, ScheduleAfterRejectsWrappedLocalTime) {
  sched_.scheduleAfter(&ctx_, Duration(5), [this] { recordAfter(UINT64_MAX); });

  EXPECT_THAT(
      [this] { sched_.run(); },
      ThrowsMessage<std::runtime_error>(HasSubstr("Time overflow")));
}

TEST_F(SchedulerRunTest, ScheduleRemoteRejectsATimeBeforeTheFrameEnd) {
  Scheduler::SimulationContext receiver;
  sched_.registerContext(&receiver);
  sched_.scheduleAfter(&ctx_, Duration(7), [&] {
    sched_.scheduleRemote(&ctx_, &receiver, Duration(2), [] {});
  });

  EXPECT_THAT(
      [this] { sched_.run(); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("before the end of the current frame")));
}

TEST_F(SchedulerRunTest, ScheduleAfterRejectsAnotherContextDuringARun) {
  Scheduler::SimulationContext receiver;
  sched_.registerContext(&receiver);
  bool received = false;
  sched_.scheduleAfter(&ctx_, Duration(7), [&] {
    sched_.scheduleAfter(&receiver, Time(20), [&received] { received = true; });
  });

  EXPECT_THAT(
      [this] { sched_.run(); },
      ThrowsMessage<std::invalid_argument>(HasSubstr("scheduleRemote")));
  EXPECT_FALSE(received);
}

TEST_F(SchedulerRunTest, ScheduleAfterRejectsNonWorkerDuringRun) {
  bool checkedOutsidePool = false;
  sched_.scheduleAfter(&ctx_, Duration(5), [this, &checkedOutsidePool] {
    std::jthread outsidePool([this, &checkedOutsidePool] {
      EXPECT_THAT(
          [this] { recordAfter(10); },
          ThrowsMessage<std::runtime_error>(
              HasSubstr("not part of the PDES thread pool")));
      checkedOutsidePool = true;
    });
  });

  sched_.run();
  EXPECT_TRUE(checkedOutsidePool);
  EXPECT_TRUE(executedDelaysFs_.empty());
}

TEST_F(SchedulerRunTest, RunUntilStopsAtAnAbsoluteTime) {
  // run(Time(15)) from 10 fs would end at 25 fs and run the event at 20 fs.
  recordAfter(5);
  recordAfter(12);
  recordAfter(20);

  sched_.runUntil(Time(10));
  sched_.runUntil(Time(15));

  EXPECT_EQ(executedDelaysFs_, (std::vector<uint64_t>{5, 12}));
  EXPECT_EQ(stopTime(), Time(15));
}

TEST_F(SchedulerRunTest, RunUntilLeavesTheEventAtTheEndPending) {
  recordAfter(5);
  recordAfter(10);

  sched_.runUntil(Time(10));
  EXPECT_EQ(executedDelaysFs_, (std::vector<uint64_t>{5}));
  EXPECT_EQ(stopTime(), Time(10));

  sched_.runUntil(Time(11));
  EXPECT_EQ(executedDelaysFs_, (std::vector<uint64_t>{5, 10}));
  EXPECT_EQ(stopTime(), Time(11));
}

TEST_F(SchedulerRunTest, RunUntilNowRunsNothing) {
  // A hand-rolled run(end - now) is run(Time(0)) here, which runs the event.
  recordAfter(5);

  sched_.runUntil(stopTime());

  EXPECT_TRUE(executedDelaysFs_.empty());
  EXPECT_EQ(stopTime(), Time(0));
}

TEST_F(SchedulerRunTest, RunUntilPastTimeThrows) {
  sched_.runUntil(Time(10));

  EXPECT_THAT(
      [this] { sched_.runUntil(Time(5)); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("before the current time")));
  EXPECT_EQ(stopTime(), Time(10));
}

TEST_F(SchedulerRunTest, RunUntilFromAnEventHasNoEffect) {
  // Without the running check, runUntil() in the event at 25 fs would read the
  // engine's time, 5 fs, the latest event time of the earlier frames, and the
  // past end would throw out of run().
  recordAfter(5);
  sched_.scheduleAfter(
      &ctx_, Duration(25), [this]() { sched_.runUntil(Time(1)); });

  EXPECT_NO_THROW(sched_.run());
  EXPECT_EQ(stopTime(), Time(25));
}

} // namespace packsim
