/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/util/oss_tests/scoped-warning-collector.h"

#include <algorithm>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <folly/logging/LogCategory.h>
#include <folly/logging/LogConfig.h>
#include <folly/logging/LogHandler.h>
#include <folly/logging/LoggerDB.h>
#include <folly/logging/xlog.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

using ::testing::ElementsAre;

namespace packsim {

namespace {
// The root log category, whose handlers see every message.
folly::LogCategory& getRootCategory() {
  return *folly::LoggerDB::get().getCategory("");
}
} // namespace

TEST(ScopedWarningCollectorTest, CollectsTheWarningsOnly) {
  const ScopedWarningCollector warnings;

  XLOG(ERR, "an error");
  XLOG(WARN, "a warning");

  EXPECT_THAT(warnings.getWarnings(), ElementsAre("a warning"));
}

TEST(ScopedWarningCollectorTest, PutsTheRootHandlersBack) {
  const std::vector<std::shared_ptr<folly::LogHandler>> before =
      getRootCategory().getHandlers();

  {
    const ScopedWarningCollector warnings;
  }

  EXPECT_EQ(getRootCategory().getHandlers(), before);
}

TEST(ScopedWarningCollectorTest, KeepsItsWarningsWhenFlushed) {
  const ScopedWarningCollector warnings;
  XLOG(WARN, "a warning");

  folly::LoggerDB::get().flushAllHandlers();

  EXPECT_THAT(warnings.getWarnings(), ElementsAre("a warning"));
}

TEST(ScopedWarningCollectorTest, ShowsInTheLoggingConfig) {
  const ScopedWarningCollector warnings;

  const folly::LogConfig config = folly::LoggerDB::get().getConfig();

  EXPECT_TRUE(
      std::ranges::any_of(
          config.getHandlerConfigs(), [](const auto& nameAndConfig) {
            return nameAndConfig.second.type == "warning-collector";
          }));
}

} // namespace packsim
