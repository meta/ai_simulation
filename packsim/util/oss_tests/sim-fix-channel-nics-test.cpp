/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <initializer_list>
#include <optional>
#include <stdexcept>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "packsim/if/gen-cpp2/config_types.h"
#include "packsim/if/gen-cpp2/workload_types.h"
#include "packsim/kernel/random.h"
#include "packsim/util/sim-fix.h"

using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

namespace packsim {
namespace {

// Give each rank of `wkld`'s rankToId `numNics` NIC addresses: rank r's NIC k
// is {r, k + 1}.
void setNumNics(packsim::workload::thrift::Workload& wkld, uint32_t numNics) {
  for (const auto& [rank, _] : *wkld.rankToId()) {
    auto& nicIds = (*wkld.rankToIdList())[rank];
    nicIds.clear();
    for (uint32_t nicIdx = 0; nicIdx < numNics; ++nicIdx) {
      nicIds.emplace_back(std::initializer_list<uint32_t>{rank, nicIdx + 1});
    }
  }
}

// An all-to-all "a2a" between ranks 0 and 1, each with `numNics` NIC
// addresses, and with one channel of `numQPsPerChannel` QPs if that is set.
packsim::thrift::Simulation makeAllToAllSimCfg(
    uint32_t numNics,
    std::optional<uint32_t> numQPsPerChannel) {
  packsim::thrift::Simulation simCfg;
  auto& wkld = simCfg.newWorkloadSchedule()->workloads()->emplace_back();
  wkld.name() = "a2a";
  wkld.config()->allToAll() = packsim::workload::thrift::AllToAll{};
  wkld.numEndpoints() = 2;
  wkld.rankToId() = {{0, {0}}, {1, {1}}};
  setNumNics(wkld, numNics);
  if (numQPsPerChannel.has_value()) {
    wkld.channelSettings().ensure().numQPsPerChannel() = *numQPsPerChannel;
  }
  return simCfg;
}

packsim::workload::thrift::Workload& getOnlyWorkload(
    packsim::thrift::Simulation& simCfg) {
  return simCfg.newWorkloadSchedule()->workloads()->at(0);
}

} // namespace

// ---------------------------------------------------------------------------
// fixupSimCfg: channels spread over NICs
// ---------------------------------------------------------------------------

TEST(FixupSimCfgChannelNics, RejectsNumQPsPerChannelNotAMultipleOfTheNics) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/3);
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload a2a: rank pair (0, 1) has 2 NIC addresses per rank in "
          "rankToIdList, but numQPsPerChannel 3 is not a multiple of 2")));
}

TEST(FixupSimCfgChannelNics, RejectsChannelRanksWithDifferentNicCounts) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/2);
  getOnlyWorkload(simCfg).rankToIdList()->at(1).pop_back();
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload a2a: ranks 0 and 1 have 2 and 1 NIC addresses in "
          "rankToIdList")));
}

TEST(FixupSimCfgChannelNics, AcceptsNumQPsPerChannelAMultipleOfTheNics) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/4);
  Random random(/* seed= */ 0);

  EXPECT_NO_THROW(fixupSimCfg(simCfg, random));
}

TEST(FixupSimCfgChannelNics, RejectsChannelRanksWithoutNicAddresses) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/0, /*numQPsPerChannel=*/2);
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload a2a: ranks 0 and 1 have no NIC address in rankToIdList, "
          "but a channel needs at least one at each rank")));
}

TEST(FixupSimCfgChannelNics, RejectsAChannelRankMissingFromRankToIdList) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/1, /*numQPsPerChannel=*/2);
  getOnlyWorkload(simCfg).rankToIdList()->erase(1);
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload a2a: ranks 0 and 1 have 1 and 0 NIC addresses in "
          "rankToIdList")));
}

TEST(FixupSimCfgChannelNics, AcceptsDifferentNicCountsWithoutChannels) {
  auto simCfg =
      makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/std::nullopt);
  getOnlyWorkload(simCfg).rankToIdList()->at(1).pop_back();
  Random random(/* seed= */ 0);

  EXPECT_NO_THROW(fixupSimCfg(simCfg, random));
}

} // namespace packsim
