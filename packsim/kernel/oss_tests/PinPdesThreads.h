/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>

#include <gflags/gflags.h>

DECLARE_uint32(pdes_threads);

namespace packsim {

/**
 * Sets `--pdes_threads` while it lives and restores every gflag when it is
 * destroyed. A `Scheduler` reads the flag once, in its constructor, so a
 * fixture declares this member before its `Scheduler`.
 *
 * Example usage:
 *
 *      class OneWorkerTest : public ::testing::Test {
 *       protected:
 *        PinPdesThreads pinPdesThreads_{1};
 *        Scheduler scheduler_;
 *      };
 */
class PinPdesThreads {
 public:
  /**
   * @param numThreads  Worker count of each `Scheduler` constructed while this
   *                    object lives.
   */
  explicit PinPdesThreads(uint32_t numThreads) {
    FLAGS_pdes_threads = numThreads;
  }

 private:
  // Saves every flag before the constructor body changes one.
  gflags::FlagSaver flagSaver_;
};

} // namespace packsim
