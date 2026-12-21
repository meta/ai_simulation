/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstddef>
#include <cstdint>

#include <folly/CPortability.h>

namespace packsim::pdes {

class PdesEngine;

/**
 * The PDES worker thread that is calling: the ID of its engine and its index
 * in that engine's pool. Any code can read it, including code that cannot
 * depend on the engine, such as Event::cancel(). Only the engine writes it:
 * each worker thread records itself once, when it starts.
 *
 * Example usage:
 *
 *      if (CurrentWorker::isWorkerThread() &&
 *          CurrentWorker::engineId() == context.engineId.load()) {
 *        const size_t worker = CurrentWorker::threadIdx();
 *        ...
 *      }
 *
 * NOTE: Each thread has its own value. On a thread outside every engine's
 * pool, engineId() returns 0, which no engine uses.
 */
class CurrentWorker {
 public:
  // ID of the engine whose worker the calling thread is; 0 on any other thread.
  static FOLLY_ALWAYS_INLINE uint64_t engineId() noexcept {
    return engineId_;
  }

  // True on a worker thread of any engine; false on every other thread, such
  // as the main thread.
  static FOLLY_ALWAYS_INLINE bool isWorkerThread() noexcept {
    return engineId_ != 0;
  }

  // Index of the calling thread in its engine's pool. Meaningful only when
  // isWorkerThread() is true.
  static FOLLY_ALWAYS_INLINE size_t threadIdx() noexcept {
    return threadIdx_;
  }

 private:
  friend class PdesEngine;

  /**
   * Record that the calling thread is worker `threadIdx` of engine `engineId`.
   * A worker thread calls this once, before it runs any event.
   *
   * @param engineId   ID of the engine that owns the worker.
   * @param threadIdx  Index of the worker in that engine's pool.
   */
  static FOLLY_ALWAYS_INLINE void set(
      const uint64_t engineId,
      const size_t threadIdx) noexcept {
    engineId_ = engineId;
    threadIdx_ = threadIdx;
  }

  // constinit guarantees constant initialization, so a read of either value
  // needs no check for first use.
  static inline constinit thread_local uint64_t engineId_{0};
  static inline constinit thread_local size_t threadIdx_{0};
};

} // namespace packsim::pdes
