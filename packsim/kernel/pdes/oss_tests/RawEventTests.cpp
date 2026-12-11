/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>

#include <gtest/gtest.h>

#include "packsim/kernel/pdes/RawEvent.h"

namespace packsim::pdes {

TEST(RawEvent, SetSortIdPacksContextIndexAndEventId) {
  RawEvent event;
  event.setSortId(/*ctxIdx=*/3, /*eventId=*/7);
  EXPECT_EQ(event.sortId, (uint64_t{3} << RawEvent::kSortIdEventIdBits) | 7u);
}

TEST(RawEvent, ResetClearsFieldsAndBumpsVersion) {
  int sentinel = 0;
  RawEvent event;
  event.timeFs = 123;
  event.sortId = 456;
  event.queueIndex = RawEvent::kCancelled;
  event.func = [] {
  }; // set non-empty so the post-reset func check is meaningful
  event.context = reinterpret_cast<SimulationContext*>(&sentinel); // non-null
  const uint32_t versionBefore = event.version.load();

  event.reset();

  EXPECT_EQ(event.timeFs, 0);
  EXPECT_EQ(event.sortId, 0u);
  EXPECT_EQ(event.queueIndex, RawEvent::kNotQueued);
  EXPECT_FALSE(static_cast<bool>(event.func));
  EXPECT_EQ(event.context, nullptr);
  EXPECT_EQ(event.version.load(), versionBefore + 1);
}

} // namespace packsim::pdes
