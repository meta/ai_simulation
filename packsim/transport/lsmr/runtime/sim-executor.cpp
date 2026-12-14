/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/lsmr/runtime/sim-executor.h"

#include <exception>
#include <utility>

#include <folly/ScopeGuard.h>

namespace packsim::lsmr {

void SimExecutor::add(folly::Func func) {
  // During release()'s drain, work still queues behind the work already
  // waiting, so that it keeps the order it was added in.
  if (isReleased_ && !isDraining_) {
    folly::Executor::invokeCatchingExns("SimExecutor: work", std::move(func));
    return;
  }
  queue_.emplace_back(std::move(func));
}

void SimExecutor::drain() {
  if (isDraining_) {
    return;
  }
  isDraining_ = true;
  SCOPE_EXIT {
    isDraining_ = false;
  };
  // Work that throws does not end the drain: the work behind it belongs to
  // this instant too, and once the executor is released no later drain runs.
  std::exception_ptr firstError;
  while (!queue_.empty()) {
    folly::Func func = std::move(queue_.front());
    queue_.pop_front();
    if (firstError) {
      folly::Executor::invokeCatchingExns("SimExecutor: work", std::move(func));
    } else {
      try {
        func();
      } catch (...) {
        firstError = std::current_exception();
      }
    }
  }
  if (firstError) {
    std::rethrow_exception(firstError);
  }
}

void SimExecutor::release() {
  isReleased_ = true;
  drain();
}

} // namespace packsim::lsmr
