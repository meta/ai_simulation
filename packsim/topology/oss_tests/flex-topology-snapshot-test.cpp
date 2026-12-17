/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "packsim/if/gen-cpp2/results_types.h"
#include "packsim/if/gen-cpp2/switches_types.h"
#include "packsim/topology/flex-topology.h"

namespace packsim {

namespace {

// Past 2^32 ns (about 4.3 s of simulated time), so a 32-bit time cannot hold
// it.
constexpr uint64_t kSnapshotTimeNs = 5'000'000'123;

packsim::switches::thrift::Switch makeSwitch(const std::string& name) {
  packsim::switches::thrift::Switch sw;
  sw.name() = name;
  return sw;
}

packsim::thrift::NicSummary makeNic(const std::string& name) {
  packsim::thrift::NicSummary nic;
  nic.name() = name;
  return nic;
}

} // namespace

TEST(FlexTopologySnapshotTest, ToThriftKeepsTheTimeAndEveryDeviceInOrder) {
  Snapshot snapshot;
  snapshot.timeNs = kSnapshotTimeNs;
  snapshot.switches = {makeSwitch("switch-b"), makeSwitch("switch-a")};
  snapshot.nics = {makeNic("nic-b"), makeNic("nic-a")};
  const std::vector<packsim::switches::thrift::Switch> expectedSwitches{
      makeSwitch("switch-b"), makeSwitch("switch-a")};
  const std::vector<packsim::thrift::NicSummary> expectedNics{
      makeNic("nic-b"), makeNic("nic-a")};

  const packsim::thrift::Snapshot result = snapshot.toThrift();

  EXPECT_EQ(*result.timeNs(), kSnapshotTimeNs);
  EXPECT_EQ(*result.switchStats(), expectedSwitches);
  EXPECT_EQ(*result.nicStats(), expectedNics);
}

} // namespace packsim
