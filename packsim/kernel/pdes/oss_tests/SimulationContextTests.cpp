/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include <gtest/gtest.h>

#include "packsim/kernel/pdes/Event.h"
#include "packsim/kernel/pdes/PdesEngine.h"
#include "packsim/kernel/pdes/SimulationContext.h"

namespace packsim::pdes {

TEST(SimulationContext, NowFsAndNowPsTruncate) {
  SimulationContext ctx("time-accessors");
  ctx.currentTimeFs = 1'999;
  EXPECT_EQ(ctx.nowFs(), 1'999);
  EXPECT_EQ(ctx.nowPs(), 1);
}

TEST(SimulationContext, NowNsNowUsNowMsTruncate) {
  SimulationContext ctx("time-accessors");
  ctx.currentTimeFs = 123'456'789'012'345ULL;
  EXPECT_EQ(ctx.nowNs(), 123'456'789);
  EXPECT_EQ(ctx.nowUs(), 123'456);
  EXPECT_EQ(ctx.nowMs(), 123);
}

TEST(SimulationContext, NamedConstructorUsesGivenName) {
  SimulationContext ctx("my-context");
  EXPECT_EQ(ctx.name, "my-context");
}

TEST(SimulationContext, DefaultConstructorAutoNamesWithPrefix) {
  SimulationContext ctx;
  // Auto-generated name is "SimContext<n>".
  EXPECT_EQ(ctx.name.rfind("SimContext", 0), 0u);
}

TEST(SimulationContext, ContextIndicesAreDistinctAndIncreasing) {
  SimulationContext first("first");
  SimulationContext second("second");
  // ctxIdx is assigned from a process-global counter, so assert relative
  // ordering rather than absolute values.
  EXPECT_LT(first.ctxIdx, second.ctxIdx);
}

TEST(SimulationContext, NameWithPtrContainsNameAndPointer) {
  SimulationContext ctx("labelled");
  const std::string rendered = ctx.nameWithPtr();
  EXPECT_NE(rendered.find("labelled"), std::string::npos);
  EXPECT_NE(rendered.find("0x"), std::string::npos);
}

TEST(SimulationContext, DestructorReleasesPendingCallbacks) {
  PdesEngine engine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 1);
  auto held = std::make_shared<int>(0);
  const std::weak_ptr<int> watch = held;
  {
    SimulationContext ctx;
    engine.registerContext(&ctx);
    engine.scheduleAfter(&ctx, /* delayFs= */ 5, [held = std::move(held)] {});
    ASSERT_EQ(ctx.pendingEventCount(), 1u);
    ASSERT_FALSE(watch.expired());
  }

  EXPECT_TRUE(watch.expired());
}

// Only the leak checker of an address-sanitizer build sees whether the
// destructor frees the cancelled entry. Every build checks the pending one.
TEST(SimulationContext, DestructionFreesACancelledEventBehindAPendingOne) {
  PdesEngine engine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 1);
  auto pending = std::make_shared<int>(0);
  const std::weak_ptr<int> pendingWatch = pending;
  {
    SimulationContext ctx;
    engine.registerContext(&ctx);
    engine.scheduleAfter(
        &ctx, /* delayFs= */ 5, [held = std::move(pending)] {});
    const Event last = engine.scheduleAfter(&ctx, /* delayFs= */ 6, [] {});
    // The cancelled entry stays queued behind the pending one, with its
    // callback already destroyed.
    last.cancel();
    ASSERT_EQ(ctx.pendingEventCount(), 1u);
    ASSERT_FALSE(pendingWatch.expired());
  }

  EXPECT_TRUE(pendingWatch.expired());
}

} // namespace packsim::pdes
