/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <map>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <folly/container/F14Map.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "packsim/if/gen-cpp2/qp_pair_config_types.h"
#include "packsim/if/gen-cpp2/workload_types.h"
#include "packsim/transport/transport.h"
#include "packsim/util/oss_tests/scoped-warning-collector.h"
#include "packsim/workloads/oss_tests/rank-harness.h"

using packsim::workload::thrift::AllReduceAlgorithm;
using packsim::workload::thrift::RingNicSelectionMode;
using ::testing::ElementsAre;
using ::testing::HasSubstr;
using ::testing::IsEmpty;
using ::testing::Pair;
using ::testing::ThrowsMessage;
using ::testing::UnorderedElementsAre;

namespace packsim {

class RingNicStripingTest : public WorkloadRankTestHarness,
                            public ::testing::Test {
 protected:
  static constexpr uint32_t kNumRanks = 4;
  static constexpr uint32_t kNumNics = 4;
  static constexpr uint32_t kNumChunks = 4;
  // Each NIC pair has one data QP followed by one notification QP.
  static constexpr uint32_t kQpsPerNic = 2;
  // Chunks each rank sends in an all-reduce: kNumChunks per step over
  // 2 * (kNumRanks - 1) steps.
  static constexpr uint32_t kNumAllReduceChunks =
      kNumChunks * 2 * (kNumRanks - 1);
  // Chunks each rank sends in a reduce-scatter: kNumChunks per step over
  // kNumRanks - 1 steps.
  static constexpr uint32_t kNumReduceScatterChunks =
      kNumChunks * (kNumRanks - 1);
  // Bytes per chunk.
  static constexpr uint32_t kChunkBytes = 1024;

  // Records the NIC of each chunk a rank sends, in send order, which is chunk
  // order.
  void sendMessage(Message* msg) override {
    sentNicsByRank_[msg->srcRank].emplace_back(msg->endpointId);
    WorkloadRankTestHarness::sendMessage(msg);
  }

  // The NIC of each of `numChunks` chunks that take the NICs in turn: 0, 1, 2,
  // 3, 0, 1, ...
  static std::vector<uint32_t> getNicsInTurn(const uint32_t numChunks) {
    std::vector<uint32_t> nics;
    nics.reserve(numChunks);
    for (uint32_t chunk = 0; chunk < numChunks; ++chunk) {
      nics.emplace_back(chunk % kNumNics);
    }
    return nics;
  }

  // Weight rank 0's edge to rank 1 by `weightsPct`, as building the simulation
  // would from Workload.nicWeightsPct, a step the harness skips.
  void setRank0To1Weights(std::vector<int16_t> weightsPct) {
    (*workCfg_.nicWeightsPctMap())[0][1] = std::move(weightsPct);
  }

  // Weight rank 0's edge to rank 1 of an all-reduce over all NICs, with
  // `numChunks` chunks per step, by [10, 20, 30, 40].
  void configureWeightedAllReduce(const uint32_t numChunks) {
    configureTopology(/*isAsymmetric=*/false);
    configureAllReduce(RingNicSelectionMode::ALL_AVAILABLE_NICS);
    workCfg_.config()->allReduce()->numChunks() = numChunks;
    workCfg_.config()->allReduce()->sizeBytes() =
        kNumRanks * numChunks * kChunkBytes;
    setRank0To1Weights({10, 20, 30, 40});
  }

  void configureTopology(
      const bool isAsymmetric,
      const bool requiresRematching = false,
      const uint32_t numPairedNics = kNumNics) {
    workCfg_.name() = "RING_NIC_STRIPING_TEST";
    workCfg_.workloadId() = 0;
    workCfg_.numEndpoints() = kNumRanks;

    for (uint32_t rank = 0; rank < kNumRanks; ++rank) {
      workCfg_.rankToId()->emplace(rank, std::vector<uint32_t>{rank, 0});
      std::vector<std::vector<uint32_t>> endpointIds;
      endpointIds.reserve(kNumNics);
      for (uint32_t nic = 0; nic < kNumNics; ++nic) {
        endpointIds.emplace_back(std::vector<uint32_t>{rank, nic});
      }
      workCfg_.rankToIdList()->emplace(rank, std::move(endpointIds));
    }

    for (uint32_t srcRank = 0; srcRank < kNumRanks; ++srcRank) {
      const uint32_t dstRank = (srcRank + 1) % kNumRanks;
      for (uint32_t srcNic = 0; srcNic < numPairedNics; ++srcNic) {
        std::vector<uint32_t> dstNics;
        if (requiresRematching && srcNic == 0) {
          dstNics = {0, 1};
        } else if (requiresRematching && srcNic == 1) {
          dstNics = {0};
        } else {
          dstNics = {isAsymmetric ? (srcNic + 1) % kNumNics : srcNic};
        }
        for (const uint32_t dstNic : dstNics) {
          for (uint32_t qp = 0; qp < kQpsPerNic; ++qp) {
            packsim::thrift::QueuePairTemplate qpTemplate;
            qpTemplate.ranks()->srcRank() = srcRank;
            qpTemplate.ranks()->dstRank() = dstRank;
            qpTemplate.nics()->srcNicIdx() = srcNic;
            qpTemplate.nics()->dstNicIdx() = dstNic;
            qpTemplate.ports()->srcPorts() = {0};
            qpTemplate.ports()->dstPorts() = {0};
            workCfg_.qpTemplates()->emplace_back(std::move(qpTemplate));
          }
        }
      }
    }
  }

  void configureAllReduce(const RingNicSelectionMode mode) {
    packsim::workload::thrift::AllReduce allReduce;
    allReduce.sizeBytes() = kNumRanks * kNumChunks * kChunkBytes;
    allReduce.algorithm() = AllReduceAlgorithm::RING;
    allReduce.numChunks() = kNumChunks;
    allReduce.maxChunksInFlight() = kNumChunks;
    allReduce.numRails() = 1;
    allReduce.nicSelectionMode() = mode;
    workCfg_.config()->allReduce() = std::move(allReduce);
  }

  void configureAllGather(const RingNicSelectionMode mode) {
    packsim::workload::thrift::AllGather allGather;
    allGather.sizeBytes() = kNumRanks * kNumChunks * kChunkBytes;
    allGather.algorithm() = AllReduceAlgorithm::RING;
    allGather.numChunks() = kNumChunks;
    allGather.maxChunksInFlight() = kNumChunks;
    allGather.numRails() = 1;
    allGather.nicSelectionMode() = mode;
    workCfg_.config()->allGather() = std::move(allGather);
  }

  // A RING ReduceScatter whose nicSelectionMode is left at its default.
  void configureReduceScatter() {
    packsim::workload::thrift::ReduceScatter reduceScatter;
    reduceScatter.sizeBytes() = kNumRanks * kNumChunks * kChunkBytes;
    reduceScatter.algorithm() = AllReduceAlgorithm::RING;
    reduceScatter.numChunks() = kNumChunks;
    reduceScatter.maxChunksInFlight() = kNumChunks;
    reduceScatter.numRails() = 1;
    workCfg_.config()->reduceScatter() = std::move(reduceScatter);
  }

  void wrapAllReduceInBatch() {
    packsim::workload::thrift::Workload child;
    child.name() = "RING_CHILD";
    child.workloadId() = 0;
    child.numEndpoints() = kNumRanks;
    child.config() = *workCfg_.config();

    packsim::workload::thrift::Batch batch;
    batch.children()->emplace_back(std::move(child));
    workCfg_.config()->batch() = std::move(batch);
  }

  void expectEveryNicUsedEqually() const {
    for (const auto& stats : rankStats_) {
      ASSERT_EQ(stats.sentMsgsByEndpoint.size(), kNumNics);
      ASSERT_EQ(stats.rcvdMsgsByEndpoint.size(), kNumNics);
      const size_t sentPerNic = stats.sentMsgs / kNumNics;
      const size_t receivedPerNic = stats.rcvdMsgs / kNumNics;
      for (uint32_t nic = 0; nic < kNumNics; ++nic) {
        EXPECT_EQ(stats.sentMsgsByEndpoint.at(nic), sentPerNic);
        EXPECT_EQ(stats.rcvdMsgsByEndpoint.at(nic), receivedPerNic);
      }
    }
  }

  // Every rank sends and receives on endpoint 0 alone.
  void expectOnlyFirstNicUsed() const {
    for (const auto& stats : rankStats_) {
      EXPECT_THAT(
          stats.sentMsgsByEndpoint,
          UnorderedElementsAre(Pair(0u, stats.sentMsgs)));
      EXPECT_THAT(
          stats.rcvdMsgsByEndpoint,
          UnorderedElementsAre(Pair(0u, stats.rcvdMsgs)));
    }
  }

  void expectEveryNicUsedWithinOneMessage() const {
    for (const auto& stats : rankStats_) {
      ASSERT_EQ(stats.sentMsgsByEndpoint.size(), kNumNics);
      ASSERT_EQ(stats.rcvdMsgsByEndpoint.size(), kNumNics);
      std::vector<size_t> sentCounts;
      std::vector<size_t> receivedCounts;
      for (uint32_t nic = 0; nic < kNumNics; ++nic) {
        sentCounts.emplace_back(stats.sentMsgsByEndpoint.at(nic));
        receivedCounts.emplace_back(stats.rcvdMsgsByEndpoint.at(nic));
      }
      const auto [minSent, maxSent] =
          std::minmax_element(sentCounts.begin(), sentCounts.end());
      const auto [minReceived, maxReceived] =
          std::minmax_element(receivedCounts.begin(), receivedCounts.end());
      EXPECT_LE(*maxSent - *minSent, 1);
      EXPECT_LE(*maxReceived - *minReceived, 1);
    }
  }

  // NIC of each chunk each rank sent, in chunk order.
  folly::F14FastMap<uint32_t, std::vector<uint32_t>> sentNicsByRank_;
};

TEST_F(RingNicStripingTest, AllReduceUsesEveryNicWithAsymmetricMappings) {
  configureTopology(/*isAsymmetric=*/true);
  configureAllReduce(RingNicSelectionMode::ALL_AVAILABLE_NICS);

  run();

  validateStats();
  expectEveryNicUsedEqually();
}

TEST_F(RingNicStripingTest, AllGatherUsesEveryNic) {
  configureTopology(/*isAsymmetric=*/false);
  configureAllGather(RingNicSelectionMode::ALL_AVAILABLE_NICS);

  run();

  validateStats();
  expectEveryNicUsedEqually();
}

TEST_F(RingNicStripingTest, ReduceScatterUsesEveryNic) {
  configureTopology(/*isAsymmetric=*/false);
  configureReduceScatter();
  workCfg_.config()->reduceScatter()->nicSelectionMode() =
      RingNicSelectionMode::ALL_AVAILABLE_NICS;

  run();

  validateStats();
  expectEveryNicUsedEqually();
  EXPECT_EQ(sentNicsByRank_.at(0), getNicsInTurn(kNumReduceScatterChunks));
}

TEST_F(RingNicStripingTest, ReduceScatterDefaultsToTheFirstNicPair) {
  configureTopology(/*isAsymmetric=*/false);
  configureReduceScatter();

  run();

  validateStats();
  expectOnlyFirstNicUsed();
}

TEST_F(RingNicStripingTest, FindsFullNicMatchingWhenGreedyChoiceWouldFail) {
  configureTopology(/*isAsymmetric=*/false, /*requiresRematching=*/true);
  configureAllReduce(RingNicSelectionMode::ALL_AVAILABLE_NICS);

  run();

  validateStats();
  expectEveryNicUsedEqually();
}

TEST_F(RingNicStripingTest, UsesOnlyTheNicsThePeerCanPairWith) {
  // NIC 3 has no QP to the peer, as a flattened CLOS confines a same-rack
  // pair to its local NICs.
  constexpr uint32_t kNumPairedNics = kNumNics - 1;
  configureTopology(
      /*isAsymmetric=*/false,
      /*requiresRematching=*/false,
      kNumPairedNics);
  configureAllReduce(RingNicSelectionMode::ALL_AVAILABLE_NICS);
  workCfg_.config()->allReduce()->numChunks() = kNumPairedNics;
  workCfg_.config()->allReduce()->maxChunksInFlight() = kNumPairedNics;
  workCfg_.config()->allReduce()->sizeBytes() =
      kNumRanks * kNumPairedNics * 1024;

  run();

  validateStats();
  for (const auto& stats : rankStats_) {
    ASSERT_EQ(stats.sentMsgsByEndpoint.size(), kNumPairedNics);
    EXPECT_FALSE(stats.sentMsgsByEndpoint.contains(kNumNics - 1));
    for (uint32_t nic = 0; nic < kNumPairedNics; ++nic) {
      EXPECT_EQ(
          stats.sentMsgsByEndpoint.at(nic), stats.sentMsgs / kNumPairedNics);
    }
  }
}

TEST_F(RingNicStripingTest, BatchChildUsesParentNicPaths) {
  configureTopology(/*isAsymmetric=*/true);
  configureAllReduce(RingNicSelectionMode::ALL_AVAILABLE_NICS);
  wrapAllReduceInBatch();

  run();

  validateStats();
  expectEveryNicUsedEqually();
}

TEST_F(RingNicStripingTest, NonMultipleChunkCountStaysBalanced) {
  configureTopology(/*isAsymmetric=*/false);
  configureAllGather(RingNicSelectionMode::ALL_AVAILABLE_NICS);
  workCfg_.config()->allGather()->numChunks() = kNumChunks + 1;
  workCfg_.config()->allGather()->maxChunksInFlight() = kNumChunks + 1;

  run();

  validateStats();
  expectEveryNicUsedWithinOneMessage();
}

TEST_F(RingNicStripingTest, EdgeWithoutWeightsTakesTheNicsInTurn) {
  configureTopology(/*isAsymmetric=*/false);
  configureAllReduce(RingNicSelectionMode::ALL_AVAILABLE_NICS);

  run();

  validateStats();
  EXPECT_EQ(sentNicsByRank_.at(0), getNicsInTurn(kNumAllReduceChunks));
}

TEST_F(RingNicStripingTest, EdgeWithEvenWeightsTakesTheNicsInTurn) {
  configureTopology(/*isAsymmetric=*/false);
  configureAllReduce(RingNicSelectionMode::ALL_AVAILABLE_NICS);
  setRank0To1Weights({25, 25, 25, 25});

  run();

  validateStats();
  EXPECT_EQ(sentNicsByRank_.at(0), getNicsInTurn(kNumAllReduceChunks));
}

TEST_F(RingNicStripingTest, WeightedEdgeSplitsItsChunksByTheWeights) {
  // 5 chunks per step over 6 steps: 30 chunks, 3 for every 10% of weight.
  configureWeightedAllReduce(/*numChunks=*/5);

  run();

  validateStats();
  const folly::F14FastMap<uint32_t, size_t> expected{
      {0, 3}, {1, 6}, {2, 9}, {3, 12}};
  EXPECT_EQ(rankStats_.at(0).sentMsgsByEndpoint, expected);
  EXPECT_EQ(rankStats_.at(1).rcvdMsgsByEndpoint, expected);
}

TEST_F(RingNicStripingTest, WeightedEdgeSpreadsEachPeriodOverItsNics) {
  configureWeightedAllReduce(kNumChunks);

  run();

  validateStats();
  // The weights reduce to [1, 2, 3, 4]: a period of 10 chunks, in which each
  // chunk goes to the NIC furthest behind its share, the lower NIC on a tie.
  const std::vector<uint32_t> period{3, 2, 1, 3, 0, 2, 3, 1, 2, 3};
  std::vector<uint32_t> expected;
  expected.reserve(kNumAllReduceChunks);
  for (uint32_t chunk = 0; chunk < kNumAllReduceChunks; ++chunk) {
    expected.emplace_back(period.at(chunk % period.size()));
  }
  EXPECT_EQ(sentNicsByRank_.at(0), expected);
}

TEST_F(RingNicStripingTest, WarnsOfAWeightedEdgeItsWeightsSplitInexactly) {
  const ScopedWarningCollector warnings;
  configureWeightedAllReduce(kNumChunks);

  run();

  EXPECT_THAT(
      warnings.getWarnings(),
      ElementsAre(
          "Workload RING_NIC_STRIPING_TEST: ring edge 0 -> 1 sends 24 chunks, "
          "which its nicWeightsPct split exactly only in multiples of 10, so "
          "each NIC's share of them is off its weight by up to about one "
          "chunk, 4.2% of the edge's bytes"));
}

TEST_F(RingNicStripingTest, KeepsQuietAboutAnExactWeightedSplit) {
  const ScopedWarningCollector warnings;
  // 5 chunks per step over 6 steps: 30 chunks, 3 periods of 10.
  configureWeightedAllReduce(/*numChunks=*/5);

  run();

  EXPECT_THAT(warnings.getWarnings(), IsEmpty());
}

TEST_F(RingNicStripingTest, KeepsQuietAboutAWeightedEdgeOfManyChunks) {
  const ScopedWarningCollector warnings;
  // 17 chunks per step over 6 steps: 102 chunks, more than the weights' 100.
  configureWeightedAllReduce(/*numChunks=*/17);

  run();

  EXPECT_THAT(warnings.getWarnings(), IsEmpty());
}

TEST_F(RingNicStripingTest, RejectsWeightsOnAnEdgeWithANicWithoutAPath) {
  configureTopology(
      /*isAsymmetric=*/false,
      /*requiresRematching=*/false,
      /*numPairedNics=*/kNumNics - 1);
  configureAllReduce(RingNicSelectionMode::ALL_AVAILABLE_NICS);
  setRank0To1Weights({25, 25, 25, 25});

  EXPECT_THAT(
      [&]() { run(); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "Ring edge 0 -> 1 has nicWeightsPct for 4 NICs, but only 3 of them "
          "can be paired with a distinct NIC of the peer; a weighted edge "
          "needs a NIC path on every NIC")));
}

TEST_F(RingNicStripingTest, SingleNicModePreservesExistingRouting) {
  configureTopology(/*isAsymmetric=*/false);
  configureAllReduce(RingNicSelectionMode::SINGLE_NIC);

  run();

  validateStats();
  expectOnlyFirstNicUsed();
}

TEST_F(RingNicStripingTest, RejectsTooFewChunksToUseEveryNic) {
  configureTopology(/*isAsymmetric=*/false);
  configureAllReduce(RingNicSelectionMode::ALL_AVAILABLE_NICS);
  workCfg_.config()->allReduce()->numChunks() = kNumNics - 1;

  EXPECT_THAT(
      [&]() { run(); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("requires at least 4 chunks")));
}

TEST_F(RingNicStripingTest, RejectsTooSmallInFlightWindow) {
  configureTopology(/*isAsymmetric=*/false);
  configureAllReduce(RingNicSelectionMode::ALL_AVAILABLE_NICS);
  workCfg_.config()->allReduce()->maxChunksInFlight() = kNumNics - 1;

  EXPECT_THAT(
      [&]() { run(); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("requires at least 4 chunks in flight")));
}

TEST_F(RingNicStripingTest, RejectsChannelSettings) {
  configureTopology(/*isAsymmetric=*/false);
  configureAllReduce(RingNicSelectionMode::ALL_AVAILABLE_NICS);
  workCfg_.channelSettings() = packsim::workload::thrift::ChannelSettings();

  EXPECT_THAT(
      [&]() { run(); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("cannot be combined with channel settings")));
}

TEST_F(RingNicStripingTest, RejectsChannelSettingsOwnedByBatchParent) {
  configureTopology(/*isAsymmetric=*/false);
  configureAllReduce(RingNicSelectionMode::ALL_AVAILABLE_NICS);
  wrapAllReduceInBatch();
  workCfg_.channelSettings() = packsim::workload::thrift::ChannelSettings();

  EXPECT_THAT(
      [&]() { run(); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("cannot be combined with channel settings")));
}

} // namespace packsim
