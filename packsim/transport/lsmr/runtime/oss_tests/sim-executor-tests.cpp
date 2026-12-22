/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/lsmr/runtime/sim-executor.h"

#include <stdexcept>
#include <vector>

#include <folly/coro/AsyncScope.h>
#include <folly/coro/Baton.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Task.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

namespace packsim::lsmr {

namespace {

using ::testing::StrEq;
using ::testing::ThrowsMessage;

folly::coro::movable_task<void> markAfterBaton(
    folly::coro::Baton& baton,
    bool& resumed) {
  co_await baton;
  resumed = true;
}

// Work that throws std::runtime_error with `message`.
struct ThrowingWork {
  const char* message;

  [[noreturn]] void operator()() const {
    throw std::runtime_error(message);
  }
};

} // namespace

TEST(SimExecutorTest, WorkWaitsForDrainAndRunsInTheOrderAdded) {
  SimExecutor executor;
  std::vector<int> ran;
  executor.add([&] { ran.emplace_back(1); });
  executor.add([&] { ran.emplace_back(2); });
  EXPECT_TRUE(ran.empty()) << "work waits until the host drains the executor";
  executor.drain();
  EXPECT_EQ(ran, (std::vector<int>{1, 2})) << "work runs in the order added";
}

TEST(SimExecutorTest, WorkAddedWhileDrainingRunsInTheSameDrain) {
  SimExecutor executor;
  std::vector<int> ran;
  executor.add([&] {
    ran.emplace_back(1);
    executor.add([&] { ran.emplace_back(3); });
  });
  executor.add([&] { ran.emplace_back(2); });
  executor.drain();
  EXPECT_EQ(ran, (std::vector<int>{1, 2, 3}))
      << "work added while draining runs after the work already queued";
}

TEST(SimExecutorTest, ADrainCalledFromWorkKeepsTheOrder) {
  SimExecutor executor;
  std::vector<int> ran;
  executor.add([&] {
    ran.emplace_back(1);
    executor.drain();
    ran.emplace_back(2);
  });
  executor.add([&] { ran.emplace_back(3); });
  executor.drain();
  EXPECT_EQ(ran, (std::vector<int>{1, 2, 3}))
      << "a drain called from running work does not run later work early";
}

TEST(SimExecutorTest, AfterReleaseWorkRunsAsItIsAdded) {
  SimExecutor executor;
  std::vector<int> ran;
  executor.add([&] { ran.emplace_back(1); });
  executor.release();
  EXPECT_EQ(ran, (std::vector<int>{1})) << "release runs the queued work";
  executor.add([&] { ran.emplace_back(2); });
  EXPECT_EQ(ran, (std::vector<int>{1, 2}))
      << "after release, work runs inside the add that queued it";
}

TEST(SimExecutorTest, WorkAddedWhileReleaseDrainsRunsAfterTheWorkQueued) {
  SimExecutor executor;
  std::vector<int> ran;
  executor.add([&] {
    ran.emplace_back(1);
    executor.add([&] { ran.emplace_back(3); });
  });
  executor.add([&] { ran.emplace_back(2); });
  executor.release();
  EXPECT_EQ(ran, (std::vector<int>{1, 2, 3}))
      << "release drains in the order work was added, like drain";
}

TEST(SimExecutorTest, AReleaseCalledFromWorkLeavesTheQueueToTheDrain) {
  SimExecutor executor;
  std::vector<int> ran;
  executor.add([&] {
    ran.emplace_back(1);
    executor.release();
    executor.add([&] { ran.emplace_back(3); });
    ran.emplace_back(2);
  });
  executor.add([&] { ran.emplace_back(4); });
  executor.drain();
  EXPECT_EQ(ran, (std::vector<int>{1, 2, 4, 3}))
      << "work added during a drain that called release() still queues "
         "behind the work already waiting";
  executor.add([&] { ran.emplace_back(5); });
  EXPECT_EQ(ran, (std::vector<int>{1, 2, 4, 3, 5}))
      << "once the drain ends, released work runs as it is added";
}

TEST(SimExecutorTest, WorkBehindWorkThatThrowsStillRunsInTheSameDrain) {
  SimExecutor executor;
  std::vector<int> ran;
  executor.add(ThrowingWork{"first"});
  executor.add([&] { ran.emplace_back(2); });
  executor.add(ThrowingWork{"second"});
  executor.add([&] { ran.emplace_back(4); });
  EXPECT_THAT(
      [&] { executor.drain(); },
      ThrowsMessage<std::runtime_error>(StrEq("first")))
      << "drain rethrows the first exception and logs the later one";
  EXPECT_EQ(ran, (std::vector<int>{2, 4}))
      << "the work behind work that throws still runs at this instant";
}

TEST(SimExecutorTest, AReleaseThatThrowsStillRunsTheQueueAndReleases) {
  SimExecutor executor;
  std::vector<int> ran;
  executor.add(ThrowingWork{"failed"});
  executor.add([&] { ran.emplace_back(2); });
  EXPECT_THAT(
      [&] { executor.release(); },
      ThrowsMessage<std::runtime_error>(StrEq("failed")))
      << "release rethrows what the work threw";
  EXPECT_EQ(ran, (std::vector<int>{2}))
      << "no later drain runs after release, so release runs the rest now";
  executor.add([&] { ran.emplace_back(3); });
  EXPECT_EQ(ran, (std::vector<int>{2, 3}))
      << "the executor is released even so";
}

TEST(SimExecutorTest, AfterReleaseWorkThatThrowsIsLoggedInsteadOfThrown) {
  SimExecutor executor;
  executor.release();
  std::vector<int> ran;

  EXPECT_NO_THROW(executor.add(ThrowingWork{"late"}))
      << "work added after release runs inside the add that queued it, often "
         "in a destructor, which must not throw";
  executor.add([&] { ran.emplace_back(2); });
  EXPECT_EQ(ran, (std::vector<int>{2}))
      << "the executor still runs work after work that threw";
}

TEST(SimExecutorTest, ACoroutineResumesOnlyWhenTheExecutorIsDrained) {
  SimExecutor executor;
  folly::coro::Baton baton;
  bool resumed = false;
  folly::coro::AsyncScope scope;
  scope.add(co_withExecutor(
      folly::getKeepAliveToken(executor), markAfterBaton(baton, resumed)));
  executor.drain();
  baton.post();
  EXPECT_FALSE(resumed)
      << "posting the baton queues the coroutine's resumption on the executor";
  executor.drain();
  EXPECT_TRUE(resumed) << "the coroutine resumes when the host drains";
  folly::coro::blockingWait(scope.joinAsync());
}

} // namespace packsim::lsmr
