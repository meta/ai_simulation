/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/lsmr/lsmr-run-flags.h"

#include <stdexcept>

#include <gflags/gflags.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

// Stand-ins for lsmr's flow-count flags, with lsmr's names and defaults. The
// test binary does not link libsoftmetaroce.
DEFINE_int32(libsoftmetaroce_txflows, 8, "A stand-in.");
DEFINE_int32(libsoftmetaroce_rxflows, 64, "A stand-in.");

using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

namespace packsim::lsmr {

namespace {

// Restores every flag after the case.
class LsmrRunFlagsFlowCountTest : public ::testing::Test {
 private:
  const gflags::FlagSaver flagSaver_;
};

} // namespace

// The flow counts that recordFlowCountsRead() records stay recorded for the
// rest of the process, so this case has a test binary of its own.
TEST_F(LsmrRunFlagsFlowCountTest, FlowCountsOtherThanThoseLsmrReadAreRefused) {
  LsmrRunFlags::Run first = LsmrRunFlags::apply({});
  LsmrRunFlags::recordFlowCountsRead();
  first.reset();

  EXPECT_THAT(
      [] { (void)LsmrRunFlags::apply({{"libsoftmetaroce_txflows", "16"}}); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("8 transmit and 64 receive flows")))
      << "lsmr keeps the flow counts that it reads at the first queue pair of "
         "a process, so a later run could not change them";
}

} // namespace packsim::lsmr
