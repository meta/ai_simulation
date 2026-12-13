/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <initializer_list>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <folly/container/F14Map.h>
#include <folly/lang/Hint.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/FieldRef.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include "packsim/if/gen-cpp2/config_types.h"
#include "packsim/if/gen-cpp2/qp_pair_config_types.h"
#include "packsim/if/gen-cpp2/topology_types.h"
#include "packsim/if/gen-cpp2/workload_types.h"
#include "packsim/kernel/random.h"
#include "packsim/util/oss_tests/scoped-warning-collector.h"
#include "packsim/util/oss_tests/sim-fix-test-fixture.h"
#include "packsim/util/sim-fix.h"

using ::testing::ElementsAre;
using ::testing::HasSubstr;
using ::testing::IsEmpty;
using ::testing::ThrowsMessage;

namespace packsim {
namespace {

packsim::thrift::RankPair makeRankPair(uint32_t srcRank, uint32_t dstRank) {
  packsim::thrift::RankPair rankPair;
  rankPair.srcRank() = srcRank;
  rankPair.dstRank() = dstRank;
  return rankPair;
}

// One nicWeightsPct entry: weightsPct for the data srcRank sends dstRank.
packsim::workload::thrift::RankPairNicWeights makeNicWeights(
    uint32_t srcRank,
    uint32_t dstRank,
    std::vector<int16_t> weightsPct) {
  packsim::workload::thrift::RankPairNicWeights entry;
  entry.ranks() = makeRankPair(srcRank, dstRank);
  entry.weightsPct() = std::move(weightsPct);
  return entry;
}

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

/**
 * Queue pair templates, one each way between the two ranks of each of
 * `rankPairs` on NIC pair (k, k) for each k in `nicIdxs`: e.g. rank pair
 * (0, 1) and {0, 1} give ranks 0 and 1 queue pairs on NIC pairs (0, 0) and
 * (1, 1).
 *
 * @param rankPairs  The rank pairs, each of which gets templates both ways.
 * @param nicIdxs    The NIC indices k of the NIC pairs (k, k).
 *
 * @return           The templates.
 */
std::vector<packsim::thrift::QueuePairTemplate> makeQpTemplates(
    const std::vector<packsim::thrift::RankPair>& rankPairs,
    const std::vector<uint32_t>& nicIdxs) {
  std::vector<packsim::thrift::QueuePairTemplate> qpTemplates;
  qpTemplates.reserve(2 * rankPairs.size() * nicIdxs.size());
  for (const auto& rankPair : rankPairs) {
    const uint32_t srcRank = *rankPair.srcRank();
    const uint32_t dstRank = *rankPair.dstRank();
    for (const uint32_t nicIdx : nicIdxs) {
      qpTemplates.emplace_back(
          SimFixTestFixture::createQpTemplate(
              srcRank, dstRank, nicIdx, nicIdx, {0}, {0}));
      qpTemplates.emplace_back(
          SimFixTestFixture::createQpTemplate(
              dstRank, srcRank, nicIdx, nicIdx, {0}, {0}));
    }
  }
  return qpTemplates;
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

// A RING all-gather "ag" on rails 0 (ranks 0 and 2) and 1 (ranks 1 and 3)
// whose ranks have 2 NIC addresses each and queue pairs on NIC pairs (0, 0) and
// (1, 1), with nicSelectionMode `mode`.
packsim::thrift::Simulation makeTwoRailRingSimCfg(
    packsim::workload::thrift::RingNicSelectionMode mode) {
  auto simCfg = SimFixTestFixture::makeTwoRailAllGatherSimCfg(
      makeQpTemplates({makeRankPair(0, 2), makeRankPair(1, 3)}, {0, 1}));
  auto& wkld = getOnlyWorkload(simCfg);
  wkld.config()->allGather()->nicSelectionMode() = mode;
  setNumNics(wkld, /*numNics=*/2);
  return simCfg;
}

// makeTwoRailRingSimCfg as an all-reduce "ar" instead of an all-gather.
packsim::thrift::Simulation makeTwoRailAllReduceRingSimCfg(
    packsim::workload::thrift::RingNicSelectionMode mode) {
  auto simCfg = makeTwoRailRingSimCfg(mode);
  auto& wkld = getOnlyWorkload(simCfg);
  wkld.name() = "ar";
  packsim::workload::thrift::AllReduce allReduce;
  allReduce.sizeBytes() = *wkld.config()->allGather()->sizeBytes();
  allReduce.numRails() = 2;
  allReduce.algorithm() = packsim::workload::thrift::AllReduceAlgorithm::RING;
  allReduce.nicSelectionMode() = mode;
  wkld.config()->allReduce() = std::move(allReduce);
  return simCfg;
}

// A one-rail RING ReduceScatter "rs" between ranks 0 and 1, each with 2 NIC
// addresses, with QP templates on NIC pairs (0, 0) and (1, 1) and `mode`.
packsim::thrift::Simulation makeRingReduceScatterSimCfg(
    packsim::workload::thrift::RingNicSelectionMode mode) {
  auto simCfg =
      makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/std::nullopt);
  auto& wkld = getOnlyWorkload(simCfg);
  wkld.name() = "rs";
  auto& reduceScatter = wkld.config()->reduceScatter().ensure();
  reduceScatter.sizeBytes() = 1000000;
  reduceScatter.numRails() = 1;
  reduceScatter.algorithm() =
      packsim::workload::thrift::AllReduceAlgorithm::RING;
  reduceScatter.nicSelectionMode() = mode;
  wkld.qpTemplates() = makeQpTemplates({makeRankPair(0, 1)}, {0, 1});
  return simCfg;
}

// Put each rank of `simCfg`'s only workload on its own node of the topology,
// with `numEndpoints` NIC endpoints.
void addRankNodes(packsim::thrift::Simulation& simCfg, uint32_t numEndpoints) {
  for (const auto& [rank, nodeId] : *getOnlyWorkload(simCfg).rankToId()) {
    auto& node =
        (*simCfg.flex_topology()->nodes())["accel" + std::to_string(rank)];
    node.id() = nodeId;
    node.endpointCfgs()->resize(numEndpoints);
  }
}

} // namespace

// ---------------------------------------------------------------------------
// fixupSimCfg: channels spread over NICs, and Workload.nicWeightsPct
// ---------------------------------------------------------------------------

TEST(FixupSimCfgChannelNics, MapsWeightsOverTwoNicsByRankPair) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/2);
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(0, 1, {42, 58}));
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(1, 0, {50, 50}));
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  const packsim::workload::thrift::NicWeightsPctMapMap expected{
      {0, {{1, {42, 58}}}}, {1, {{0, {50, 50}}}}};
  EXPECT_EQ(*getOnlyWorkload(simCfg).nicWeightsPctMap(), expected);
}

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

TEST(FixupSimCfgChannelNics, RejectsWeightsOfTheWrongLength) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/2);
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(0, 1, {30, 30, 40}));
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload a2a: nicWeightsPct of rank pair (0, 1) has 3 weights, but "
          "its ranks have 2 NIC addresses each in rankToIdList")));
}

TEST(FixupSimCfgChannelNics, RejectsAWeightOfZero) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/2);
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(0, 1, {0, 100}));
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload a2a: nicWeightsPct of rank pair (0, 1) gives NIC 0 a "
          "weight of 0, but each weight must be in [1, 100]")));
}

TEST(FixupSimCfgChannelNics, RejectsTooFewWeights) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/2);
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(0, 1, {100}));
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload a2a: nicWeightsPct of rank pair (0, 1) has 1 weights, "
          "but its ranks have 2 NIC addresses each")));
}

TEST(FixupSimCfgChannelNics, RejectsWeightsSummingAbove100) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/2);
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(0, 1, {60, 50}));
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload a2a: nicWeightsPct of rank pair (0, 1) sums to 110")));
}

TEST(FixupSimCfgChannelNics, AcceptsAWeightOf1) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/2);
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(0, 1, {1, 99}));
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  const packsim::workload::thrift::NicWeightsPctMapMap expected{
      {0, {{1, {1, 99}}}}};
  EXPECT_EQ(*getOnlyWorkload(simCfg).nicWeightsPctMap(), expected);
}

TEST(FixupSimCfgChannelNics, RejectsAWeightAbove100) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/2);
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(1, 0, {101, -1}));
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload a2a: nicWeightsPct of rank pair (1, 0) gives NIC 0 a "
          "weight of 101")));
}

TEST(FixupSimCfgChannelNics, RejectsWeightsNotSummingTo100) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/2);
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(0, 1, {40, 50}));
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload a2a: nicWeightsPct of rank pair (0, 1) sums to 90, but "
          "the weights must sum to 100")));
}

TEST(FixupSimCfgChannelNics, RejectsWeightsOfARankPairWithoutQueuePairs) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/2);
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(0, 0, {50, 50}));
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload a2a: nicWeightsPct has rank pair (0, 0), but the workload "
          "has no queue pairs from rank 0 to rank 0")));
}

TEST(FixupSimCfgChannelNics, RejectsWeightsOfARankOutsideTheWorkload) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/2);
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(0, 2, {50, 50}));
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload a2a: nicWeightsPct has rank pair (0, 2), but rank 2 is not "
          "a rank of the workload: it has no entry in rankToId")));
}

TEST(FixupSimCfgChannelNics, RejectsARankPairListedTwice) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/2);
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(0, 1, {42, 58}));
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(0, 1, {50, 50}));
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload a2a: nicWeightsPct lists rank pair (0, 1) twice, but a "
          "rank pair can have only one entry")));
}

// nicWeightsPctMap is derived: what the input gives is replaced by what
// nicWeightsPct says.
TEST(FixupSimCfgChannelNics, ReplacesTheWeightsMapTheInputGives) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/2);
  auto& wkld = getOnlyWorkload(simCfg);
  wkld.nicWeightsPct()->emplace_back(makeNicWeights(0, 1, {42, 58}));
  wkld.nicWeightsPctMap() = {{0, {{1, {10, 90}}}}, {1, {{0, {30, 70}}}}};
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  const packsim::workload::thrift::NicWeightsPctMapMap expected{
      {0, {{1, {42, 58}}}}};
  EXPECT_EQ(*getOnlyWorkload(simCfg).nicWeightsPctMap(), expected);
}

TEST(FixupSimCfgChannelNics, ClearsTheWeightsMapWhenNoWeightsAreListed) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/2);
  getOnlyWorkload(simCfg).nicWeightsPctMap() = {{0, {{1, {10, 90}}}}};
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(*getOnlyWorkload(simCfg).nicWeightsPctMap(), IsEmpty());
}

// A result echoes the built config, nicWeightsPctMap filled; written as Simple
// JSON and read back, as when a run is replayed, it builds again to the same
// map.
TEST(FixupSimCfgChannelNics, ABuiltConfigReadBackBuildsTheSameWeightsMap) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/2);
  getOnlyWorkload(simCfg).nicWeightsPct() = {
      makeNicWeights(0, 1, {42, 58}), makeNicWeights(1, 0, {33, 67})};
  Random random(/* seed= */ 0);
  fixupSimCfg(simCfg, random);
  const auto builtMap = *getOnlyWorkload(simCfg).nicWeightsPctMap();
  auto readBack = apache::thrift::SimpleJSONSerializer::deserialize<
      packsim::thrift::Simulation>(
      apache::thrift::SimpleJSONSerializer::serialize<std::string>(simCfg));

  ASSERT_NO_THROW(fixupSimCfg(readBack, random));

  EXPECT_EQ(*getOnlyWorkload(readBack).nicWeightsPctMap(), builtMap);
}

// Checked before the rail split, which would drop an AllGather child's weights.
TEST(FixupSimCfgChannelNics, RejectsWeightsOnABatchChild) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/2);
  auto& wkld = getOnlyWorkload(simCfg);
  auto child = wkld;
  child.name() = "ag-child";
  auto& allGather = child.config()->allGather().ensure();
  allGather.numRails() = 1;
  allGather.algorithm() = packsim::workload::thrift::AllReduceAlgorithm::RING;
  child.nicWeightsPct()->emplace_back(makeNicWeights(0, 1, {30, 70}));
  wkld.name() = "batch";
  wkld.config()->batch().ensure().children()->emplace_back(std::move(child));
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload batch: its batch child ag-child sets nicWeightsPct")));
}

TEST(FixupSimCfgChannelNics, MapsWeightsOfATopLevelBatch) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/2);
  auto& wkld = getOnlyWorkload(simCfg);
  auto child = wkld;
  child.name() = "a2a-child";
  wkld.name() = "batch";
  wkld.config()->batch().ensure().children()->emplace_back(std::move(child));
  wkld.nicWeightsPct()->emplace_back(makeNicWeights(0, 1, {30, 70}));
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  const packsim::workload::thrift::NicWeightsPctMapMap expected{
      {0, {{1, {30, 70}}}}};
  EXPECT_EQ(*getOnlyWorkload(simCfg).nicWeightsPctMap(), expected);
}

TEST(FixupSimCfgChannelNics, RejectsWeightsOnANestedBatchChild) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/2);
  auto& wkld = getOnlyWorkload(simCfg);
  auto child = wkld;
  child.name() = "a2a-child";
  child.nicWeightsPct()->emplace_back(makeNicWeights(0, 1, {30, 70}));
  auto innerBatch = wkld;
  innerBatch.name() = "inner-batch";
  innerBatch.config()->batch().ensure().children()->emplace_back(
      std::move(child));
  wkld.name() = "batch";
  wkld.config()->batch().ensure().children()->emplace_back(
      std::move(innerBatch));
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload inner-batch: its batch child a2a-child sets "
          "nicWeightsPct")));
}

TEST(FixupSimCfgChannelNics, RejectsWeightsWithoutChannelSettings) {
  auto simCfg =
      makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/std::nullopt);
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(0, 1, {42, 58}));
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload a2a: nicWeightsPct has rank pair (0, 1), but only "
          "channels and a RING AllReduce or AllGather with nicSelectionMode "
          "ALL_AVAILABLE_NICS read nicWeightsPct, and the workload has no "
          "channelSettings and is not such a RING")));
}

TEST(FixupSimCfgChannelNics, MapsWeightsOfAnAllGatherRingOverAllNics) {
  auto simCfg = makeTwoRailRingSimCfg(
      packsim::workload::thrift::RingNicSelectionMode::ALL_AVAILABLE_NICS);
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(0, 2, {40, 60}));
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  const packsim::workload::thrift::NicWeightsPctMapMap expectedRail0{
      {0, {{1, {40, 60}}}}};
  EXPECT_EQ(
      *simCfg.newWorkloadSchedule()->workloads()->at(0).nicWeightsPctMap(),
      expectedRail0);
}

TEST(FixupSimCfgChannelNics, MapsWeightsOfAnAllReduceRingOverAllNics) {
  auto simCfg = makeTwoRailAllReduceRingSimCfg(
      packsim::workload::thrift::RingNicSelectionMode::ALL_AVAILABLE_NICS);
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(3, 1, {40, 60}));
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  const packsim::workload::thrift::NicWeightsPctMapMap expectedRail1{
      {1, {{0, {40, 60}}}}};
  EXPECT_EQ(
      *simCfg.newWorkloadSchedule()->workloads()->at(1).nicWeightsPctMap(),
      expectedRail1);
}

TEST(FixupSimCfgChannelNics, RejectsWeightsOnARingPairThatIsNoRingEdge) {
  // One rail of 4 ranks, whose ring sends 0 -> 1 -> 2 -> 3 -> 0.
  auto simCfg = SimFixTestFixture::makeTwoRailAllGatherSimCfg(makeQpTemplates(
      {makeRankPair(0, 1),
       makeRankPair(1, 2),
       makeRankPair(2, 3),
       makeRankPair(3, 0)},
      {0, 1}));
  auto& wkld = getOnlyWorkload(simCfg);
  wkld.config()->allGather()->numRails() = 1;
  wkld.config()->allGather()->nicSelectionMode() =
      packsim::workload::thrift::RingNicSelectionMode::ALL_AVAILABLE_NICS;
  setNumNics(wkld, /*numNics=*/2);
  wkld.nicWeightsPct()->emplace_back(makeNicWeights(1, 0, {40, 60}));
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "nicWeightsPct has rank pair (1, 0), but its RING sends from rank 1 "
          "only to rank 2, so no ring edge reads it")));
}

TEST(FixupSimCfgChannelNics, RejectsWeightsOnASingleNicAllReduceRing) {
  auto simCfg = makeTwoRailAllReduceRingSimCfg(
      packsim::workload::thrift::RingNicSelectionMode::SINGLE_NIC);
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(3, 1, {40, 60}));
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload ar-rail1: nicWeightsPct has rank pair (1, 0), but only "
          "channels and a RING AllReduce or AllGather with nicSelectionMode "
          "ALL_AVAILABLE_NICS read nicWeightsPct")));
}

TEST(FixupSimCfgChannelNics, RejectsWeightsOnASingleNicRing) {
  auto simCfg = makeTwoRailRingSimCfg(
      packsim::workload::thrift::RingNicSelectionMode::SINGLE_NIC);
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(0, 2, {40, 60}));
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload ag-rail0: nicWeightsPct has rank pair (0, 1), but only "
          "channels and a RING AllReduce or AllGather with nicSelectionMode "
          "ALL_AVAILABLE_NICS read nicWeightsPct")));
}

TEST(FixupSimCfgChannelNics, RejectsWeightsOnAReduceScatterRingOverAllNics) {
  auto simCfg = makeRingReduceScatterSimCfg(
      packsim::workload::thrift::RingNicSelectionMode::ALL_AVAILABLE_NICS);
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(0, 1, {40, 60}));
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "nicWeightsPct has rank pair (0, 1), but only channels and a RING "
          "AllReduce or AllGather with nicSelectionMode ALL_AVAILABLE_NICS "
          "read nicWeightsPct")));
}

TEST(FixupSimCfgChannelNics, RejectsWeightsOfRanksWithOneNicAddress) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/1, /*numQPsPerChannel=*/2);
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(0, 1, {100}));
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { fixupSimCfg(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload a2a: nicWeightsPct has rank pair (0, 1), whose ranks have "
          "1 NIC address(es) each in rankToIdList")));
}

// ---------------------------------------------------------------------------
// Rail split of Workload.nicWeightsPct
// ---------------------------------------------------------------------------

// Rail 0 owns global ranks 0 and 2 as its ranks 0 and 1; rail 1 owns 1 and 3.
TEST(FixWorkloadsNicWeightsPct, KeepsEachRailsWeightsRenumbered) {
  auto simCfg = SimFixTestFixture::makeTwoRailAllGatherSimCfg({});
  getOnlyWorkload(simCfg).nicWeightsPct() = {
      makeNicWeights(0, 2, {42, 58}), makeNicWeights(3, 1, {33, 67})};
  Random random(/* seed= */ 0);

  validateAndFixWorkloads(simCfg, random);

  const auto& workloads = *simCfg.newWorkloadSchedule()->workloads();
  ASSERT_EQ(workloads.size(), 2);
  const std::vector<packsim::workload::thrift::RankPairNicWeights>
      expectedRail0{makeNicWeights(0, 1, {42, 58})};
  const std::vector<packsim::workload::thrift::RankPairNicWeights>
      expectedRail1{makeNicWeights(1, 0, {33, 67})};
  EXPECT_EQ(*workloads[0].nicWeightsPct(), expectedRail0);
  EXPECT_EQ(*workloads[1].nicWeightsPct(), expectedRail1);
}

// Each rail's channels read the rail's own weights, renumbered.
TEST(FixupSimCfgChannelNics, EachRailMapsItsOwnWeights) {
  auto simCfg = SimFixTestFixture::makeTwoRailAllGatherSimCfg({});
  auto& wkld = getOnlyWorkload(simCfg);
  setNumNics(wkld, /*numNics=*/2);
  wkld.channelSettings().ensure().numQPsPerChannel() = 2;
  wkld.nicWeightsPct() = {
      makeNicWeights(0, 2, {30, 70}), makeNicWeights(3, 1, {20, 80})};
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  const auto& workloads = *simCfg.newWorkloadSchedule()->workloads();
  ASSERT_EQ(workloads.size(), 2);
  const packsim::workload::thrift::NicWeightsPctMapMap expectedRail0{
      {0, {{1, {30, 70}}}}};
  const packsim::workload::thrift::NicWeightsPctMapMap expectedRail1{
      {1, {{0, {20, 80}}}}};
  EXPECT_EQ(*workloads[0].nicWeightsPctMap(), expectedRail0);
  EXPECT_EQ(*workloads[1].nicWeightsPctMap(), expectedRail1);
}

TEST(FixWorkloadsNicWeightsPct, RejectsWeightsOfRanksOnTwoRails) {
  auto simCfg = SimFixTestFixture::makeTwoRailAllGatherSimCfg({});
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(0, 1, {42, 58}));
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { validateAndFixWorkloads(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload ag: nicWeightsPct has rank pair (0, 1), but the workload "
          "is split into 2 rails and these ranks are on rails 0 and 1")));
}

TEST(FixWorkloadsNicWeightsPct, RejectsWeightsOfARankOutsideARailSplit) {
  auto simCfg = SimFixTestFixture::makeTwoRailAllGatherSimCfg({});
  getOnlyWorkload(simCfg).nicWeightsPct()->emplace_back(
      makeNicWeights(0, 5, {30, 70}));
  Random random(/* seed= */ 0);

  EXPECT_THAT(
      [&] { validateAndFixWorkloads(simCfg, random); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Workload ag: nicWeightsPct has rank pair (0, 5), but rank 5 is not "
          "a rank of the workload")));
}

// ---------------------------------------------------------------------------
// fixupSimCfg: the warning about a multi-NIC workload that uses NIC 0 alone
// ---------------------------------------------------------------------------

/**
 * Collects the warnings of one test.
 */
class FixupSimCfgNicZeroWarningTest : public ::testing::Test {
 protected:
  /**
   * The warnings fixupSimCfg logged about using NIC 0 alone.
   *
   * @return  The text of each such warning, oldest first.
   */
  std::vector<std::string> getNicZeroWarnings() const {
    return getWarningsWith("sends on NIC 0 alone");
  }

  // The warnings fixupSimCfg logged about channel ranks with one address.
  std::vector<std::string> getOneAddressWarnings() const {
    return getWarningsWith("have one NIC address in rankToIdList");
  }

 private:
  // The collected warnings that contain `text`, oldest first.
  std::vector<std::string> getWarningsWith(const std::string& text) const {
    std::vector<std::string> warnings;
    for (const auto& warning : warnings_.getWarnings()) {
      if (warning.find(text) != std::string::npos) {
        warnings.emplace_back(warning);
      }
    }
    return warnings;
  }

  // Collects the warnings of the test.
  const ScopedWarningCollector warnings_;
};

TEST_F(FixupSimCfgNicZeroWarningTest, WarnsOfAMultiNicWorkloadOnNicZeroAlone) {
  auto simCfg =
      makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/std::nullopt);
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(
      getNicZeroWarnings(),
      ElementsAre(
          "Workload a2a: its ranks have up to 2 NIC addresses in "
          "rankToIdList, but it sends on NIC 0 alone: the queue pairs it "
          "sends on across the network are all on NIC pair (0, 0) and it has "
          "no channelSettings"));
}

TEST_F(FixupSimCfgNicZeroWarningTest, DoesNotWarnOfAChannelWorkload) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/2);
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(getNicZeroWarnings(), IsEmpty());
}

// An AllToAll counts every NIC pair of a rank pair, whichever ones its chunks
// use.
TEST_F(
    FixupSimCfgNicZeroWarningTest,
    DoesNotWarnOfAnAllToAllWithQpsOnAnotherNicPair) {
  auto simCfg =
      makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/std::nullopt);
  getOnlyWorkload(simCfg).qpTemplates() =
      makeQpTemplates({makeRankPair(0, 1)}, {0, 1});
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(getNicZeroWarnings(), IsEmpty());
}

// A RING over all NICs takes its NIC paths from nicQpnPairMap, which has only
// NIC pair (0, 0) here, so each rail sends on NIC 0 alone.
TEST_F(FixupSimCfgNicZeroWarningTest, WarnsOfARingOverAllNicsOnNicZeroAlone) {
  auto simCfg = SimFixTestFixture::makeTwoRailAllGatherSimCfg({});
  auto& wkld = getOnlyWorkload(simCfg);
  wkld.config()->allGather()->nicSelectionMode() =
      packsim::workload::thrift::RingNicSelectionMode::ALL_AVAILABLE_NICS;
  setNumNics(wkld, /*numNics=*/2);
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(
      getNicZeroWarnings(),
      ElementsAre(
          HasSubstr("Workload ag-rail0: "), HasSubstr("Workload ag-rail1: ")));
}

// A SINGLE_NIC RING sends on the first NIC pair of each rank pair alone, here
// (0, 0), and never on the queue pairs of NIC pair (1, 1).
TEST_F(
    FixupSimCfgNicZeroWarningTest,
    WarnsOfASingleNicRingWithQpsOnAnotherNicPair) {
  auto simCfg = SimFixTestFixture::makeTwoRailAllGatherSimCfg(
      makeQpTemplates({makeRankPair(0, 2), makeRankPair(1, 3)}, {0, 1}));
  setNumNics(getOnlyWorkload(simCfg), /*numNics=*/2);
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(
      getNicZeroWarnings(),
      ElementsAre(
          HasSubstr("Workload ag-rail0: "), HasSubstr("Workload ag-rail1: ")));
}

TEST_F(
    FixupSimCfgNicZeroWarningTest,
    DoesNotWarnOfARingOverAllNicsWithQpsOnAnotherNicPair) {
  auto simCfg = SimFixTestFixture::makeTwoRailAllGatherSimCfg(
      makeQpTemplates({makeRankPair(0, 2), makeRankPair(1, 3)}, {0, 1}));
  auto& wkld = getOnlyWorkload(simCfg);
  wkld.config()->allGather()->nicSelectionMode() =
      packsim::workload::thrift::RingNicSelectionMode::ALL_AVAILABLE_NICS;
  setNumNics(wkld, /*numNics=*/2);
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(getNicZeroWarnings(), IsEmpty());
}

// A SINGLE_NIC RING whose rank pairs start at NIC pair (1, 1) sends on NIC 1.
TEST_F(
    FixupSimCfgNicZeroWarningTest,
    DoesNotWarnOfASingleNicRingOnAnotherNicPair) {
  auto simCfg = SimFixTestFixture::makeTwoRailAllGatherSimCfg(
      makeQpTemplates({makeRankPair(0, 2), makeRankPair(1, 3)}, {1}));
  setNumNics(getOnlyWorkload(simCfg), /*numNics=*/2);
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(getNicZeroWarnings(), IsEmpty());
}

// A SINGLE_NIC RING ReduceScatter, the default, sends on the first NIC pair of
// each rank pair alone.
TEST_F(
    FixupSimCfgNicZeroWarningTest,
    WarnsOfARingReduceScatterWithQpsOnAnotherNicPair) {
  auto simCfg = makeRingReduceScatterSimCfg(
      packsim::workload::thrift::RingNicSelectionMode::SINGLE_NIC);
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(
      getNicZeroWarnings(), ElementsAre(HasSubstr("Workload rs-rail0: ")));
}

TEST_F(
    FixupSimCfgNicZeroWarningTest,
    DoesNotWarnOfARingReduceScatterOverAllNicsWithQpsOnAnotherNicPair) {
  auto simCfg = makeRingReduceScatterSimCfg(
      packsim::workload::thrift::RingNicSelectionMode::ALL_AVAILABLE_NICS);
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(getNicZeroWarnings(), IsEmpty());
}

// A DOUBLE_BINARY_TREE AllReduce sends on the first NIC pair of each rank pair
// alone too.
TEST_F(
    FixupSimCfgNicZeroWarningTest,
    WarnsOfATreeAllReduceWithQpsOnAnotherNicPair) {
  auto simCfg =
      makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/std::nullopt);
  auto& wkld = getOnlyWorkload(simCfg);
  wkld.name() = "ar";
  auto& allReduce = wkld.config()->allReduce().ensure();
  allReduce.sizeBytes() = 1000000;
  allReduce.numRails() = 1;
  allReduce.algorithm() =
      packsim::workload::thrift::AllReduceAlgorithm::DOUBLE_BINARY_TREE;
  wkld.qpTemplates() = makeQpTemplates({makeRankPair(0, 1)}, {0, 1});
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(
      getNicZeroWarnings(), ElementsAre(HasSubstr("Workload ar-rail0: ")));
}

TEST_F(FixupSimCfgNicZeroWarningTest, DoesNotWarnOfAOneNicWorkload) {
  auto simCfg =
      makeAllToAllSimCfg(/*numNics=*/1, /*numQPsPerChannel=*/std::nullopt);
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(getNicZeroWarnings(), IsEmpty());
}

TEST_F(FixupSimCfgNicZeroWarningTest, DoesNotWarnOfAWorkloadWithoutQueuePairs) {
  auto simCfg =
      makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/std::nullopt);
  auto& wkld = getOnlyWorkload(simCfg);
  wkld.numEndpoints() = 1;
  wkld.rankToId()->erase(1);
  wkld.rankToIdList()->erase(1);
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(getNicZeroWarnings(), IsEmpty());
}

// An AllToAll sends nothing over the network between ranks of one NV domain.
TEST_F(FixupSimCfgNicZeroWarningTest, DoesNotWarnOfAWorkloadWithinOneNvDomain) {
  auto simCfg =
      makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/std::nullopt);
  getOnlyWorkload(simCfg).rankToNvDomain() = {{0, 0}, {1, 0}};
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(getNicZeroWarnings(), IsEmpty());
}

// A RING AllReduce sends nothing over the network between ranks of one NV
// domain.
TEST_F(
    FixupSimCfgNicZeroWarningTest,
    DoesNotWarnOfARingAllReduceWithinOneNvDomain) {
  auto simCfg =
      makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/std::nullopt);
  auto& wkld = getOnlyWorkload(simCfg);
  auto& allReduce = wkld.config()->allReduce().ensure();
  allReduce.sizeBytes() = 1000000;
  allReduce.numRails() = 1;
  allReduce.algorithm() = packsim::workload::thrift::AllReduceAlgorithm::RING;
  wkld.rankToNvDomain() = {{0, 0}, {1, 0}};
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(getNicZeroWarnings(), IsEmpty());
}

// A RING ReduceScatter sends nothing over the network between ranks of one NV
// domain.
TEST_F(
    FixupSimCfgNicZeroWarningTest,
    DoesNotWarnOfARingReduceScatterWithinOneNvDomain) {
  auto simCfg =
      makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/std::nullopt);
  auto& wkld = getOnlyWorkload(simCfg);
  auto& reduceScatter = wkld.config()->reduceScatter().ensure();
  reduceScatter.sizeBytes() = 1000000;
  reduceScatter.numRails() = 1;
  reduceScatter.algorithm() =
      packsim::workload::thrift::AllReduceAlgorithm::RING;
  wkld.rankToNvDomain() = {{0, 0}, {1, 0}};
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(getNicZeroWarnings(), IsEmpty());
}

// An incast sends to the peers in its own NV domain as well.
TEST_F(FixupSimCfgNicZeroWarningTest, WarnsOfAnIncastWithinOneNvDomain) {
  auto simCfg =
      makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/std::nullopt);
  auto& wkld = getOnlyWorkload(simCfg);
  wkld.name() = "incast";
  wkld.config()->incast().ensure();
  wkld.rankToNvDomain() = {{0, 0}, {1, 0}};
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(
      getNicZeroWarnings(),
      ElementsAre(HasSubstr(
          "Workload incast: its ranks have up to 2 NIC addresses in "
          "rankToIdList, but it sends on NIC 0 alone")));
}

// Each rail's two ranks share an NV domain, so no rail sends anything over the
// network.
TEST_F(
    FixupSimCfgNicZeroWarningTest,
    DoesNotWarnOfARingWithinOneNvDomainPerRail) {
  auto simCfg = SimFixTestFixture::makeTwoRailAllGatherSimCfg({});
  auto& wkld = getOnlyWorkload(simCfg);
  wkld.config()->allGather()->nicSelectionMode() =
      packsim::workload::thrift::RingNicSelectionMode::ALL_AVAILABLE_NICS;
  wkld.rankToNvDomain() = {{0, 0}, {2, 0}, {1, 1}, {3, 1}};
  setNumNics(wkld, /*numNics=*/2);
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(getNicZeroWarnings(), IsEmpty());
}

// A recursive AllGather sends to the peers in its own NV domain as well.
TEST_F(
    FixupSimCfgNicZeroWarningTest,
    WarnsOfARecursiveAllGatherWithinOneNvDomainPerRail) {
  auto simCfg = SimFixTestFixture::makeTwoRailAllGatherSimCfg({});
  auto& wkld = getOnlyWorkload(simCfg);
  wkld.config()->allGather()->algorithm() =
      packsim::workload::thrift::AllReduceAlgorithm::RECURSIVE_MSG_OPT;
  wkld.rankToNvDomain() = {{0, 0}, {2, 0}, {1, 1}, {3, 1}};
  setNumNics(wkld, /*numNics=*/2);
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(
      getNicZeroWarnings(),
      ElementsAre(
          HasSubstr("Workload ag-rail0: "), HasSubstr("Workload ag-rail1: ")));
}

// Only the pair inside NV domain 0 is off NIC pair (0, 0); the pairs with rank
// 2, which cross the network, are all on it.
TEST_F(
    FixupSimCfgNicZeroWarningTest,
    WarnsWhenOnlyAPairInsideAnNvDomainLeavesNicZero) {
  auto simCfg =
      makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/std::nullopt);
  auto& wkld = getOnlyWorkload(simCfg);
  wkld.numEndpoints() = 3;
  (*wkld.rankToId())[2] = {2};
  setNumNics(wkld, /*numNics=*/2);
  wkld.rankToNvDomain() = {{0, 0}, {1, 0}, {2, 1}};
  auto& qpTemplates = *wkld.qpTemplates();
  qpTemplates.emplace_back(
      SimFixTestFixture::createQpTemplate(0, 1, 1, 1, {0}, {0}));
  qpTemplates.emplace_back(
      SimFixTestFixture::createQpTemplate(1, 0, 1, 1, {0}, {0}));
  for (const uint32_t rank : {0U, 1U}) {
    qpTemplates.emplace_back(
        SimFixTestFixture::createQpTemplate(rank, 2, 0, 0, {0}, {0}));
    qpTemplates.emplace_back(
        SimFixTestFixture::createQpTemplate(2, rank, 0, 0, {0}, {0}));
  }
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(
      getNicZeroWarnings(),
      ElementsAre(
          HasSubstr("Workload a2a: its ranks have up to 2 NIC addresses")));
}

// When a workload has no rankToIdList, fixRankToIdList gives each rank its
// node's id alone, so on a node with two NIC endpoints its channels use NIC 0
// alone.
TEST_F(
    FixupSimCfgNicZeroWarningTest,
    WarnsOfChannelRanksWithOneAddressOnNodesWithTwoNics) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/1, /*numQPsPerChannel=*/2);
  getOnlyWorkload(simCfg).rankToIdList()->clear();
  addRankNodes(simCfg, /*numEndpoints=*/2);
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(
      getOneAddressWarnings(),
      ElementsAre(HasSubstr(
          "Workload a2a: 2 of its ranks are on nodes with up to 2 NIC "
          "endpoints but have one NIC address in rankToIdList, so their "
          "channels use NIC 0 alone")));
}

// Only a channel workload is checked, and only its ranks on nodes with several
// endpoints count.
TEST_F(FixupSimCfgNicZeroWarningTest, CountsOnlyChannelRanksOnMultiNicNodes) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/1, /*numQPsPerChannel=*/2);
  getOnlyWorkload(simCfg).rankToIdList()->clear();
  addRankNodes(simCfg, /*numEndpoints=*/1);
  (*simCfg.flex_topology()->nodes())["accel0"].endpointCfgs()->resize(4);
  auto withoutChannels = getOnlyWorkload(simCfg);
  withoutChannels.name() = "a2a-without-channels";
  withoutChannels.channelSettings().reset();
  simCfg.newWorkloadSchedule()->workloads()->emplace_back(
      std::move(withoutChannels));
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(
      getOneAddressWarnings(),
      ElementsAre(HasSubstr(
          "Workload a2a: 1 of its ranks are on nodes with up to 4 NIC "
          "endpoints")));
}

// The simulator places a rank on the node whose id equals its own once both
// are padded with zero fields.
TEST_F(FixupSimCfgNicZeroWarningTest, MatchesNodeIdsPaddedWithZeros) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/1, /*numQPsPerChannel=*/2);
  getOnlyWorkload(simCfg).rankToIdList()->clear();
  addRankNodes(simCfg, /*numEndpoints=*/2);
  for (auto& [name, node] : *simCfg.flex_topology()->nodes()) {
    node.id()->resize(3);
  }
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(
      getOneAddressWarnings(),
      ElementsAre(HasSubstr("Workload a2a: 2 of its ranks are on nodes")));
}

TEST_F(FixupSimCfgNicZeroWarningTest, DoesNotWarnOfAnAddressPerNic) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/2, /*numQPsPerChannel=*/2);
  addRankNodes(simCfg, /*numEndpoints=*/2);
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(getOneAddressWarnings(), IsEmpty());
}

TEST_F(
    FixupSimCfgNicZeroWarningTest,
    SkipsChannelRanksOnNodesNotInTheTopology) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/1, /*numQPsPerChannel=*/2);
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(getOneAddressWarnings(), IsEmpty());
}

TEST_F(FixupSimCfgNicZeroWarningTest, DoesNotWarnOfOneAddressOnOneNicNodes) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/1, /*numQPsPerChannel=*/2);
  addRankNodes(simCfg, /*numEndpoints=*/1);
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(getOneAddressWarnings(), IsEmpty());
}

TEST_F(FixupSimCfgNicZeroWarningTest, DoesNotWarnOfOneAddressWithoutChannels) {
  auto simCfg =
      makeAllToAllSimCfg(/*numNics=*/1, /*numQPsPerChannel=*/std::nullopt);
  getOnlyWorkload(simCfg).rankToIdList()->clear();
  addRankNodes(simCfg, /*numEndpoints=*/2);
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(getOneAddressWarnings(), IsEmpty());
}

TEST_F(
    FixupSimCfgNicZeroWarningTest,
    DoesNotWarnOfChannelRanksWithinOneNvDomain) {
  auto simCfg = makeAllToAllSimCfg(/*numNics=*/1, /*numQPsPerChannel=*/2);
  getOnlyWorkload(simCfg).rankToIdList()->clear();
  getOnlyWorkload(simCfg).rankToNvDomain() = {{0, 0}, {1, 0}};
  addRankNodes(simCfg, /*numEndpoints=*/2);
  Random random(/* seed= */ 0);

  fixupSimCfg(simCfg, random);

  EXPECT_THAT(getOneAddressWarnings(), IsEmpty());
}

} // namespace packsim
