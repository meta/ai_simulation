/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/kernel/profile-device-ranks.h"

#include <cstdint>
#include <optional>
#include <vector>

#include <gtest/gtest.h>

namespace packsim {

TEST(ProfileDeviceRanksTest, NumbersEachAcceleratorOnceInDeviceIdOrder) {
  const ProfileDeviceRanks ranks({{1, 2}, {0, 5}, {1, 2}, {0, 4, 9}});

  EXPECT_EQ(ranks.size(), 3);
  EXPECT_EQ(ranks.rankOf({0, 4, 9}), 0);
  EXPECT_EQ(ranks.rankOf({0, 5}), 1);
  EXPECT_EQ(ranks.rankOf({1, 2}), 2);
}

TEST(
    ProfileDeviceRanksTest,
    IdsThatDifferOnlyInTrailingZerosNameOneAccelerator) {
  const ProfileDeviceRanks ranks({{1, 0, 2}, {1, 0, 2, 0, 0}, {1}});

  EXPECT_EQ(ranks.size(), 2);
  // [1] padded with zeros sorts before [1, 0, 2].
  EXPECT_EQ(ranks.rankOf({1, 0, 0}), 0);
  EXPECT_EQ(ranks.rankOf({1, 0, 2, 0}), 1);
}

TEST(ProfileDeviceRanksTest, AnIdThatWasNotNumberedHasNoRank) {
  const ProfileDeviceRanks ranks({{1, 2}});

  EXPECT_EQ(ranks.rankOf({1, 3}), std::nullopt);
  EXPECT_EQ(ranks.rankOf({}), std::nullopt);
}

} // namespace packsim
