/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <memory>
#include <string>
#include <vector>

#include <folly/logging/LogCategory.h>
#include <folly/logging/LogHandler.h>
#include <folly/logging/LogHandlerConfig.h>
#include <folly/logging/LogLevel.h>
#include <folly/logging/LogMessage.h>
#include <folly/logging/LoggerDB.h>

namespace packsim {

/**
 * Collects the text of every WARN message logged while it is alive: it attaches
 * a handler to the root log category, which sees every message, and puts the
 * category's earlier handlers back when it goes away, also when a test fails.
 *
 * Example usage:
 *
 *      const ScopedWarningCollector warnings;
 *      fixupSimCfg(simCfg);
 *      EXPECT_THAT(warnings.getWarnings(), ElementsAre(HasSubstr("NIC 0")));
 *
 * NOTE: Not thread-safe; create, read and destroy it on one thread.
 */
class ScopedWarningCollector {
 public:
  ScopedWarningCollector() : savedHandlers_{getRootCategory().getHandlers()} {
    getRootCategory().addHandler(handler_);
  }

  ~ScopedWarningCollector() {
    getRootCategory().replaceHandlers(savedHandlers_);
  }

  ScopedWarningCollector(const ScopedWarningCollector&) = delete;
  ScopedWarningCollector& operator=(const ScopedWarningCollector&) = delete;
  ScopedWarningCollector(ScopedWarningCollector&&) = delete;
  ScopedWarningCollector& operator=(ScopedWarningCollector&&) = delete;

  // The text of each WARN message logged so far, oldest first.
  const std::vector<std::string>& getWarnings() const noexcept {
    return handler_->getWarnings();
  }

 private:
  // Keeps the text of every WARN message it handles.
  class Handler : public folly::LogHandler {
   public:
    void handleMessage(
        const folly::LogMessage& message,
        const folly::LogCategory* /* handlerCategory */) override {
      if (message.getLevel() == folly::LogLevel::WARN) {
        warnings_.emplace_back(message.getMessage());
      }
    }

    void flush() override {}

    folly::LogHandlerConfig getConfig() const override {
      return folly::LogHandlerConfig("warning-collector");
    }

    // The text of each WARN message, oldest first.
    const std::vector<std::string>& getWarnings() const noexcept {
      return warnings_;
    }

   private:
    // The text of each WARN message this handler received, oldest first.
    std::vector<std::string> warnings_;
  };

  // The root log category, whose handlers see every message.
  static folly::LogCategory& getRootCategory() {
    return *folly::LoggerDB::get().getCategory("");
  }

  // Collects the warnings.
  std::shared_ptr<Handler> handler_{std::make_shared<Handler>()};
  // The root category's handlers before this collector, put back after it.
  std::vector<std::shared_ptr<folly::LogHandler>> savedHandlers_;
};

} // namespace packsim
