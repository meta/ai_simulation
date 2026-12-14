/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <deque>

#include <folly/Executor.h>

namespace packsim::lsmr {

/**
 * The executor that one host's lsmr coroutines resume on. It queues work
 * instead of running it, and drain() runs after every call into lsmr on the
 * host's context. The work therefore runs on that context, in the order it
 * was queued, at the simulated instant of the call that queued it.
 *
 * release() makes the executor run work as soon as it is added. The host
 * calls it at shutdown: destroying a queue pair waits for the pair's
 * coroutines to finish, and no simulation event drains the executor then.
 *
 * Example usage:
 *
 *      SimExecutor executor;
 *      runtime.executor = folly::getKeepAliveToken(executor);
 *      verbs.ibv_post_send(qp, &wr, &bad); // queues coroutine steps
 *      executor.drain();                   // runs them at this instant
 *
 * The executor does not count keep-alive tokens, so a token does not keep it
 * alive: it must outlive every lsmr object that holds one.
 *
 * NOTE: Not thread-safe. Only the host's context adds and drains work.
 */
class SimExecutor final : public folly::Executor {
 public:
  SimExecutor() = default;
  ~SimExecutor() override = default;

  SimExecutor(const SimExecutor&) = delete;
  SimExecutor& operator=(const SimExecutor&) = delete;
  SimExecutor(SimExecutor&&) = delete;
  SimExecutor& operator=(SimExecutor&&) = delete;

  void add(folly::Func func) override;

  /**
   * Runs queued work, and the work that this work queues, until the queue is
   * empty. A call made from work that drain() is running returns at once, so
   * work still runs in the order it was queued.
   *
   * @throw    the first exception a piece of work throws, once the queue is
   *           empty. The work queued after it still runs, and exceptions from
   *           that work are logged.
   */
  void drain();

  /**
   * Drains the queue, then runs each later piece of work inside the add()
   * that queues it. The executor logs an exception from such work instead
   * of propagating it, because add() is often called from a destructor. A
   * call made from work that drain() is running returns at once: that
   * drain() empties the queue, and work added before it finishes still runs
   * in queue order.
   *
   * @throw    what drain() throws. The executor is released even so.
   */
  void release();

 private:
  // Work waiting for drain(), oldest first.
  std::deque<folly::Func> queue_;
  // True while drain() runs, so that a nested drain() returns at once.
  bool isDraining_{false};
  // Set by release(); from then on add() runs work at once, unless a drain is
  // running.
  bool isReleased_{false};
};

} // namespace packsim::lsmr
