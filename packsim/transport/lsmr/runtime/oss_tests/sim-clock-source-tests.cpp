/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/lsmr/runtime/sim-clock-source.h"

#include <chrono>
#include <cstdint>
#include <stdexcept>

#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <libsoftmetaroce/ClockSource.h>

#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"

using std::chrono_literals::operator""us;
using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

namespace packsim::lsmr {

namespace {

// The reading lsmr takes at `simulated`: one second plus the simulated time.
uint64_t lsmrNsAt(std::chrono::microseconds simulated) {
  return static_cast<uint64_t>(
      std::chrono::nanoseconds(std::chrono::seconds(1) + simulated).count());
}

// A context whose time has reached `at`, by running one event there.
struct ContextAt {
  explicit ContextAt(std::chrono::microseconds at) {
    ctx.schedule(Time::fromUs(static_cast<uint64_t>(at.count())), [] {});
    scheduler.run();
  }

  Scheduler scheduler;
  SimContext ctx{&scheduler, 0};
};

} // namespace

class SimClockSourceTest : public ::testing::Test {
 protected:
  void SetUp() override {
    SimClockSource::install();
  }
};

TEST_F(SimClockSourceTest, TheProtocolClockReadsTheScopedContextsTime) {
  Scheduler scheduler;
  SimContext ctx{&scheduler, 0};
  uint64_t readNs = 0;
  ctx.schedule(Time::fromUs(5), [&] {
    const SimClockSource::Scope scope(ctx);
    readNs = libsoftmetaroce::getNowNs64();
  });
  scheduler.run();
  EXPECT_EQ(readNs, lsmrNsAt(5us))
      << "an event at 5 us reads one second plus 5 us of simulated time";
}

TEST_F(SimClockSourceTest, NestedScopesReadTheInnermostContext) {
  const ContextAt outer(3us);
  const ContextAt inner(7us);
  const SimClockSource::Scope outerScope(outer.ctx);
  EXPECT_EQ(libsoftmetaroce::getNowNs64(), lsmrNsAt(3us))
      << "precondition: the outer scope reads its context";
  {
    const SimClockSource::Scope innerScope(inner.ctx);
    EXPECT_EQ(libsoftmetaroce::getNowNs64(), lsmrNsAt(7us))
        << "the innermost scope decides which context's time lsmr reads";
  }
  EXPECT_EQ(libsoftmetaroce::getNowNs64(), lsmrNsAt(3us))
      << "closing the inner scope restores the outer context";
}

TEST_F(SimClockSourceTest, AReadingWithNoScopeThrows) {
  EXPECT_THAT(
      [] { (void)libsoftmetaroce::getNowNs64(); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("no SimClockSource::Scope open")))
      << "no context's time applies outside every scope";
}

} // namespace packsim::lsmr
