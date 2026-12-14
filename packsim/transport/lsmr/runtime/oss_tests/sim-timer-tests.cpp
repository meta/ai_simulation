/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/lsmr/runtime/sim-timer.h"

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <folly/Function.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"

using std::chrono_literals::operator""us;
using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

namespace packsim::lsmr {

namespace {

using Callback = SimTimer::Callback;

} // namespace

class SimTimerTest : public ::testing::Test {
 protected:
  /**
   * @param name    The name the callback records each time it runs.
   *
   * @return        A callback that records its name and the simulated time
   *                it ran at in fired_.
   */
  Callback recorder(std::string name) {
    return Callback([this, name = std::move(name)] {
      fired_.emplace_back(name, ctx_.now().getNs());
    });
  }

  /**
   * @return        The names of the callbacks that ran, in the order they ran.
   */
  std::vector<std::string> firedNames() const {
    std::vector<std::string> names;
    names.reserve(fired_.size());
    for (const auto& [name, _] : fired_) {
      names.emplace_back(name);
    }
    return names;
  }

  Scheduler scheduler_;
  SimContext ctx_{&scheduler_, 0};
  int runCallFnCalls_{0};
  SimTimer timers_{ctx_, [this](folly::FunctionRef<void()> call) {
                     ++runCallFnCalls_;
                     call();
                   }};
  // Each expiry's callback name and simulated time in nanoseconds.
  std::vector<std::pair<std::string, uint64_t>> fired_;
};

TEST_F(SimTimerTest, ATimeoutFiresOnceItsDelayHasPassed) {
  Callback rto = recorder("rto");
  timers_.scheduleTimeout(7us, &rto);
  scheduler_.run();
  ASSERT_EQ(fired_.size(), 1u) << "an armed timeout fires exactly once";
  EXPECT_EQ(fired_[0].second, 7'000u)
      << "it fires when its 7 us delay has passed in simulated time";
  EXPECT_EQ(runCallFnCalls_, 1)
      << "the expiry runs through the run-call function";
}

TEST_F(SimTimerTest, RearmingReplacesThePendingExpiry) {
  Callback rto = recorder("rto");
  timers_.scheduleTimeout(5us, &rto);
  timers_.scheduleTimeout(9us, &rto);
  scheduler_.run();
  ASSERT_EQ(fired_.size(), 1u)
      << "the second scheduleTimeout replaced the first expiry";
  EXPECT_EQ(fired_[0].second, 9'000u) << "only the later expiry remains";
}

TEST_F(SimTimerTest, ACancelledTimeoutDoesNotFire) {
  Callback hrnr = recorder("hrnr");
  timers_.scheduleTimeout(4us, &hrnr);
  timers_.cancelCallback(&hrnr);
  timers_.cancelCallback(&hrnr);
  scheduler_.run();
  EXPECT_TRUE(fired_.empty())
      << "a cancelled timeout never fires, and cancelling it twice is harmless";
}

TEST_F(SimTimerTest, TimeoutsDueTogetherFireInTheOrderArmed) {
  Callback brnr = recorder("brnr");
  Callback rto = recorder("rto");
  Callback pacing = recorder("pacing");
  // Armed from an event, as lsmr arms its timeouts while the engine runs.
  ctx_.schedule(Time::fromUs(1), [&] {
    timers_.scheduleTimeout(4us, &brnr);
    timers_.scheduleTimeout(4us, &rto);
    timers_.scheduleTimeout(4us, &pacing);
  });
  scheduler_.run();
  EXPECT_EQ(firedNames(), (std::vector<std::string>{"brnr", "rto", "pacing"}))
      << "PackSim orders events due together by when they were scheduled";
}

TEST_F(SimTimerTest, ATimeoutArmedBeforeTheRunFiresAfterOneArmedDuringIt) {
  Callback armedBefore = recorder("armedBefore");
  Callback armedDuring = recorder("armedDuring");
  // Both are due at 5 us: one armed now, while the engine is stopped, and one
  // armed by an event at 1 us.
  timers_.scheduleTimeout(5us, &armedBefore);
  ctx_.schedule(
      Time::fromUs(1), [&] { timers_.scheduleTimeout(4us, &armedDuring); });
  scheduler_.run();
  EXPECT_EQ(
      firedNames(), (std::vector<std::string>{"armedDuring", "armedBefore"}))
      << "a timeout armed while the engine is stopped fires after every "
         "timeout due at the same instant that was armed while it runs";
}

TEST_F(SimTimerTest, ACallbackThatRearmsItselfFiresAgainLater) {
  std::vector<uint64_t> firedAtNs;
  std::unique_ptr<Callback> pacing;
  pacing = std::make_unique<Callback>([&] {
    firedAtNs.emplace_back(ctx_.now().getNs());
    if (firedAtNs.size() < 2) {
      timers_.scheduleTimeout(3us, pacing.get());
    }
  });
  timers_.scheduleTimeout(3us, pacing.get());
  scheduler_.run();
  EXPECT_EQ(firedAtNs, (std::vector<uint64_t>{3'000, 6'000}))
      << "a callback may re-arm itself while it runs";
}

TEST_F(SimTimerTest, AZeroDelayFiresAfterTheArmingCallReturns) {
  bool armingReturned = false;
  std::optional<uint64_t> firedAtNs;
  Callback immediate([&] {
    EXPECT_TRUE(armingReturned)
        << "a timeout never runs inside the arming call";
    firedAtNs = ctx_.now().getNs();
  });
  ctx_.schedule(Time::fromUs(2), [&] {
    timers_.scheduleTimeout(0us, &immediate);
    armingReturned = true;
  });
  scheduler_.run();
  EXPECT_EQ(firedAtNs, 2'000u)
      << "a zero delay fires at the same simulated instant";
}

TEST_F(SimTimerTest, ANegativeDelayFiresAtOnceAfterTheArmingCall) {
  bool armingReturned = false;
  std::optional<uint64_t> firedAtNs;
  Callback late([&] {
    EXPECT_TRUE(armingReturned)
        << "a timeout never runs inside the arming call";
    firedAtNs = ctx_.now().getNs();
  });
  ctx_.schedule(Time::fromUs(2), [&] {
    timers_.scheduleTimeout(-3us, &late);
    armingReturned = true;
  });
  scheduler_.run();
  EXPECT_EQ(firedAtNs, 2'000u)
      << "a negative delay expires at once, as on folly's timer wheel";
}

TEST_F(SimTimerTest, ArmingANullCallbackThrows) {
  EXPECT_THAT(
      [&] { timers_.scheduleTimeout(1us, static_cast<Callback*>(nullptr)); },
      ThrowsMessage<std::invalid_argument>(HasSubstr("null timeout callback")))
      << "a null callback could never fire, so arming one is refused";
}

TEST_F(SimTimerTest, ANullRunCallFunctionIsRefused) {
  EXPECT_THAT(
      [&] { SimTimer timers(ctx_, nullptr); },
      ThrowsMessage<std::invalid_argument>(HasSubstr("run-call function")))
      << "a timer that cannot run an expiry is refused when it is built, "
         "rather than when a timeout first expires inside a scheduler event";
}

TEST_F(SimTimerTest, DestroyingTheTimerCancelsWhatIsPending) {
  bool ran = false;
  Callback rto([&] { ran = true; });
  {
    SimTimer timers(ctx_, [](folly::FunctionRef<void()> call) { call(); });
    timers.scheduleTimeout(5us, &rto);
  }
  scheduler_.run();
  EXPECT_FALSE(ran) << "no timeout of a destroyed timer fires";
}

} // namespace packsim::lsmr
