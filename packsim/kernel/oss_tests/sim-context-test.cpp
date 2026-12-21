/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <functional>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "packsim/kernel/duration.h"
#include "packsim/kernel/pdes/RunningContext.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"

namespace packsim {
namespace {

using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

// Appends `value` to `out`; scheduled as a plain function.
void appendValue(std::vector<int>& out, int value) {
  out.emplace_back(value);
}

// Same, as a callable object that adds `bump`.
struct AppendBumped {
  std::vector<int>& out;
  int bump;

  void operator()(int value) const {
    out.emplace_back(value + bump);
  }
};

// Neither call that schedules on another context returns a handle, so neither
// event can be cancelled.
static_assert(
    std::is_void_v<decltype(std::declval<SimContext&>().scheduleNextFrame(
        std::declval<SimContext&>(),
        [] {}))>);
static_assert(
    std::is_void_v<decltype(std::declval<SimContext&>().scheduleRemote(
        std::declval<SimContext&>(),
        Duration(),
        [] {}))>);

} // namespace

class SimContextTest : public ::testing::Test {
 protected:
  void SetUp() override {
    scheduler_.setLookaheadTimeFs(kLookaheadFs);
  }

  // 10ns. Large enough that events at 5ns and 15ns land in distinct frames.
  static constexpr int64_t kLookaheadFs = 10'000'000;

  Scheduler scheduler_;
};

TEST_F(SimContextTest, NameOnlyConstructorDelegatesWithSeedZero) {
  // Arrange / Act.
  SimContext ctx(&scheduler_, "unseeded");

  // Assert.
  EXPECT_EQ(ctx.random.getSeed(), 0u);
}

TEST_F(SimContextTest, GetLookaheadTimeReportsSchedulerLookahead) {
  // Arrange / Act.
  SimContext ctx(&scheduler_, "lookahead-ctx");

  // Assert.
  EXPECT_EQ(ctx.getLookaheadTime(), Time(kLookaheadFs));
}

TEST_F(SimContextTest, NowIsZeroBeforeRunStarts) {
  // Arrange / Act.
  SimContext ctx(&scheduler_, "fresh-ctx");

  // Assert.
  EXPECT_EQ(ctx.now(), Time(0));
}

TEST_F(SimContextTest, NowTracksEventTimeInFemtoseconds) {
  // Arrange.
  SimContext ctx(&scheduler_, "now-ctx");
  std::vector<uint64_t> observedFs;

  ctx.schedule(Time::fromNs(5), [&ctx, &observedFs]() {
    observedFs.emplace_back(ctx.now().getFs());
  });
  ctx.schedule(Time::fromNs(15), [&ctx, &observedFs]() {
    observedFs.emplace_back(ctx.now().getFs());
  });

  // Act.
  scheduler_.run();

  // Assert.
  EXPECT_EQ(observedFs, (std::vector<uint64_t>{5'000'000, 15'000'000}));
}

TEST_F(SimContextTest, ScheduleAddsDelayToCurrentSimTime) {
  // Arrange: the inner event is scheduled while the context is at 5ns, so its
  // delay is relative to that, not to the start of the simulation.
  SimContext ctx(&scheduler_, "delay-ctx");
  uint64_t innerFs = 0;

  ctx.schedule(Time::fromNs(5), [&ctx, &innerFs]() {
    ctx.schedule(
        Time::fromNs(30), [&ctx, &innerFs]() { innerFs = ctx.now().getFs(); });
  });

  // Act.
  scheduler_.run();

  // Assert.
  EXPECT_EQ(innerFs, 35'000'000u);
}

TEST_F(SimContextTest, ScheduleDurationAddsDelayToCurrentSimTime) {
  // Arrange: as above, through the Duration overload.
  SimContext ctx(&scheduler_, "duration-delay-ctx");
  uint64_t innerFs = 0;

  ctx.schedule(Duration::fromNs(5), [&ctx, &innerFs]() {
    ctx.schedule(Duration::fromNs(30), [&ctx, &innerFs]() {
      innerFs = ctx.now().getFs();
    });
  });

  // Act.
  scheduler_.run();

  // Assert.
  EXPECT_EQ(innerFs, 35'000'000u);
}

TEST_F(SimContextTest, ScheduleFreeFunctionForwardsArguments) {
  // Arrange.
  SimContext ctx(&scheduler_, "fn-ctx");
  std::vector<int> collected;
  // std::ref: schedule decay-copies its arguments into the event, which would
  // otherwise copy the vector instead of referring to it.
  ctx.schedule(Time::fromNs(5), &appendValue, std::ref(collected), 7);
  ctx.schedule(Time::fromNs(15), &appendValue, std::ref(collected), 9);

  // Act.
  scheduler_.run();

  // Assert.
  EXPECT_EQ(collected, (std::vector<int>{7, 9}));
}

TEST_F(SimContextTest, ScheduleFunctionReferenceForwardsArguments) {
  // Arrange.
  SimContext ctx(&scheduler_, "fn-ref-ctx");
  std::vector<int> collected;
  // Passing `appendValue` without `&`: the event must store it as a pointer.
  ctx.schedule(Time::fromNs(5), appendValue, std::ref(collected), 11);

  // Act.
  scheduler_.run();

  // Assert.
  EXPECT_EQ(collected, (std::vector<int>{11}));
}

TEST_F(SimContextTest, ScheduleFunctorForwardsArguments) {
  // Arrange.
  SimContext ctx(&scheduler_, "functor-ctx");
  std::vector<int> collected;
  ctx.schedule(Time::fromNs(5), AppendBumped{collected, /*bump=*/100}, 7);

  // Act.
  scheduler_.run();

  // Assert.
  EXPECT_EQ(collected, (std::vector<int>{107}));
}

TEST_F(SimContextTest, ScheduleNowAddsNoDelay) {
  // Arrange: scheduleNow from inside an event at 5ns must land at 5ns.
  SimContext ctx(&scheduler_, "now-delay-ctx");
  uint64_t innerFs = 0;

  ctx.schedule(Time::fromNs(5), [&]() {
    ctx.scheduleNow([&]() { innerFs = ctx.now().getFs(); });
  });

  // Act.
  scheduler_.run();

  // Assert.
  EXPECT_EQ(innerFs, 5'000'000u);
}

TEST_F(SimContextTest, ScheduleNextFrameDelaysByExactlyLookahead) {
  // Arrange: the causality guarantee. An event pushed onto another context
  // must be at least one lookahead period in the future, and scheduleNextFrame
  // must supply exactly that much.
  SimContext sender(&scheduler_, "sender");
  SimContext receiver(&scheduler_, "receiver");
  uint64_t receivedFs = 0;

  sender.schedule(Time::fromNs(5), [&]() {
    sender.scheduleNextFrame(
        receiver, [&]() { receivedFs = receiver.now().getFs(); });
  });

  // Act.
  scheduler_.run();

  // Assert.
  EXPECT_EQ(receivedFs, 5'000'000u + kLookaheadFs);
}

TEST_F(SimContextTest, ScheduleFromAnotherContextDuringARunThrows) {
  // Arrange: during a run, schedule() schedules only on the running context.
  SimContext sender(&scheduler_, "sender");
  SimContext receiver(&scheduler_, "receiver");
  bool received = false;

  sender.schedule(Time::fromNs(5), [&]() {
    receiver.schedule(Time::fromNs(20), [&]() { received = true; });
  });

  // Act and assert.
  EXPECT_THAT(
      [this] { scheduler_.run(); },
      ThrowsMessage<std::invalid_argument>(HasSubstr("scheduleRemote")));
  EXPECT_FALSE(received);
}

TEST_F(SimContextTest, ScheduleNowFromAnotherContextDuringARunThrows) {
  // Arrange: as above, for scheduleNow().
  SimContext sender(&scheduler_, "sender");
  SimContext receiver(&scheduler_, "receiver");
  bool received = false;

  sender.schedule(Time::fromNs(5), [&]() {
    receiver.scheduleNow([&]() { received = true; });
  });

  // Act and assert.
  EXPECT_THAT(
      [this] { scheduler_.run(); },
      ThrowsMessage<std::invalid_argument>(HasSubstr("scheduleRemote")));
  EXPECT_FALSE(received);
}

TEST_F(SimContextTest, ScheduleNextFrameReachesTheRunningContextToo) {
  // Arrange: a context schedules an event on itself for the next frame.
  SimContext ctx(&scheduler_, "self");
  uint64_t ranFs = 0;

  ctx.schedule(Time::fromNs(5), [&]() {
    ctx.scheduleNextFrame(ctx, [&]() { ranFs = ctx.now().getFs(); });
  });

  // Act.
  scheduler_.run();

  // Assert.
  EXPECT_EQ(ranFs, 5'000'000u + kLookaheadFs);
}

TEST_F(SimContextTest, ScheduleRemoteRunsOnTheDestinationAfterTheDelay) {
  // Arrange: the sending context schedules on another context, once with a
  // Duration delay and once with a Time delay.
  SimContext sender(&scheduler_, "sender");
  SimContext receiver(&scheduler_, "receiver");
  std::vector<uint64_t> receivedFs;
  std::vector<const pdes::SimulationContext*> ranOn;
  const auto record = [&]() {
    receivedFs.emplace_back(receiver.now().getFs());
    ranOn.emplace_back(pdes::RunningContext::get());
  };

  sender.schedule(Time::fromNs(5), [&]() {
    sender.scheduleRemote(receiver, Duration::fromNs(25), record);
    sender.scheduleRemote(receiver, Time::fromNs(30), record);
  });

  // Act.
  scheduler_.run();

  // Assert.
  EXPECT_EQ(receivedFs, (std::vector<uint64_t>{30'000'000, 35'000'000}));
  const pdes::SimulationContext* const receiverCtx = &receiver;
  EXPECT_THAT(ranOn, ::testing::Each(receiverCtx));
}

TEST_F(SimContextTest, ScheduleRemoteBeforeTheFrameEndThrows) {
  // Arrange: the first frame ends at the lookahead, 10ns. A remote event sent
  // at 5ns for 6ns would reach the receiver's queue only after its time.
  SimContext sender(&scheduler_, "sender");
  SimContext receiver(&scheduler_, "receiver");
  bool received = false;

  sender.schedule(Time::fromNs(5), [&]() {
    sender.scheduleRemote(
        receiver, Duration::fromNs(1), [&]() { received = true; });
  });

  // Act and assert.
  EXPECT_THAT(
      [this] { scheduler_.run(); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("before the end of the current frame")));
  EXPECT_FALSE(received);
}

TEST_F(SimContextTest, ScheduleRemoteOnAContextThatIsNotRunningThrows) {
  // Arrange: an event of `sender` sends as `bystander`. The delay is a full
  // lookahead, so only the sender is wrong.
  SimContext sender(&scheduler_, "sender");
  SimContext bystander(&scheduler_, "bystander");
  SimContext receiver(&scheduler_, "receiver");
  bool received = false;

  sender.schedule(Time::fromNs(5), [&]() {
    bystander.scheduleRemote(
        receiver, Duration(kLookaheadFs), [&]() { received = true; });
  });

  // Act and assert.
  EXPECT_THAT(
      [this] { scheduler_.run(); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("the sender is the running context")));
  EXPECT_FALSE(received);
}

} // namespace packsim
