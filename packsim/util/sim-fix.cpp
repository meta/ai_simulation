/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/util/sim-fix.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <iterator>
#include <map>
#include <numeric>
#include <optional>
#include <stdexcept>
#include <string>
#include <tuple>
#include <unordered_set>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <fmt/ranges.h>
#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <folly/container/HeterogeneousAccess.h>
#include <folly/hash/Hash.h>
#include <folly/lang/Assume.h>
#include <folly/lang/Hint.h>
#include <folly/logging/LogStreamProcessor.h>
#include <folly/logging/xlog.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/config_types.h"
#include "packsim/if/gen-cpp2/nic_config_types.h"
#include "packsim/if/gen-cpp2/qp_pair_config_types.h"
#include "packsim/if/gen-cpp2/topology_constants.h"
#include "packsim/if/gen-cpp2/topology_types.h"
#include "packsim/if/gen-cpp2/workload_constants.h"
#include "packsim/if/gen-cpp2/workload_types.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/random.h"
// @oss-disable
// @oss-disable
// @oss-disable
#include "packsim/workloads/builder.h"
#include "packsim/workloads/dataflow.h"

using packsim::workload::thrift::AllReduceAlgorithm;
using packsim::workload::thrift::RingNicSelectionMode;
using packsim::workload::thrift::Workload;
using packsim::workload::thrift::WorkloadSpecificConfig;

namespace packsim {

namespace {

// A nicWeightsPct weight is a whole percent of at least kMinNicWeightPct, and
// a rank pair's weights sum to the IDL's kTotalNicWeightPct, as NCCL's net_ib
// weighs the devices of a merged NIC (ncclIbComputeLbWeights,
// transport/net_ib/common.h).
constexpr int kMinNicWeightPct = 1;
constexpr int kTotalNicWeightPct =
    packsim::workload::thrift::workload_constants::kTotalNicWeightPct();
// Splitting data over NICs takes at least this many.
constexpr size_t kMinNumWeightedNics = 2;

// Build a RankPair from a source and destination rank.
packsim::thrift::RankPair makeRankPair(
    const uint32_t srcRank,
    const uint32_t dstRank) {
  packsim::thrift::RankPair rankPair;
  rankPair.srcRank() = srcRank;
  rankPair.dstRank() = dstRank;
  return rankPair;
}

// Build a NicPair from a source and destination NIC index.
packsim::thrift::NicPair makeNicPair(
    const uint32_t srcNicIdx,
    const uint32_t dstNicIdx) {
  packsim::thrift::NicPair nicPair;
  nicPair.srcNicIdx() = srcNicIdx;
  nicPair.dstNicIdx() = dstNicIdx;
  return nicPair;
}

template <typename T>
T makeRailConfigFromConfig(const T& conf, const std::string& workloadName) {
  const uint64_t sizeBytes = *conf.sizeBytes();
  const uint32_t numRails = *conf.numRails();
  if (numRails == 0) {
    throw std::runtime_error(
        fmt::format(
            "Workload {}: numRails must be at least 1, got 0", workloadName));
  }
  if (sizeBytes % numRails != 0) {
    throw std::runtime_error(
        fmt::format(
            "Workload {}: cannot spread {} bytes evenly over {} rails",
            workloadName,
            sizeBytes,
            numRails));
  }

  T ret = conf;
  ret.numRails() = 1;
  ret.sizeBytes() = sizeBytes / numRails;
  return ret;
}

/**
 * Split a workload's collective config across its rails.
 *
 * @param w  The workload.
 *
 * @return   The rail count and the per-rail config of a rail-splittable
 *           workload (AllGather, ReduceScatter or AllReduce), or std::nullopt
 *           for a workload type that is not split across rails.
 * @throw    std::runtime_error if numRails is 0 or the size does not divide
 *           evenly over the rails.
 */
std::optional<std::pair<uint32_t, WorkloadSpecificConfig>>
railConfigForWorkload(const Workload& w) {
  WorkloadSpecificConfig railConfig;
  switch (w.config()->getType()) {
    case WorkloadSpecificConfig::Type::allGather:
      railConfig.allGather() =
          makeRailConfigFromConfig(*w.config()->allGather(), *w.name());
      return std::make_pair(
          *w.config()->allGather()->numRails(), std::move(railConfig));
    case WorkloadSpecificConfig::Type::reduceScatter:
      railConfig.reduceScatter() =
          makeRailConfigFromConfig(*w.config()->reduceScatter(), *w.name());
      return std::make_pair(
          *w.config()->reduceScatter()->numRails(), std::move(railConfig));
    case WorkloadSpecificConfig::Type::allReduce:
      railConfig.allReduce() =
          makeRailConfigFromConfig(*w.config()->allReduce(), *w.name());
      return std::make_pair(
          *w.config()->allReduce()->numRails(), std::move(railConfig));
    case WorkloadSpecificConfig::Type::__EMPTY__:
    case WorkloadSpecificConfig::Type::allToAll:
    case WorkloadSpecificConfig::Type::incast:
    case WorkloadSpecificConfig::Type::permutation:
    // @oss-disable
    case WorkloadSpecificConfig::Type::batch:
    // @oss-disable
    // @oss-disable
    // @oss-disable
    // @oss-disable
    case WorkloadSpecificConfig::Type::compute:
    case WorkloadSpecificConfig::Type::dataflow:
      break;
  }
  return std::nullopt;
}

// Parameters describing how to build one rail's sub-workload.
struct RailSplitPlan {
  // Total number of rails the source workload is split into.
  uint32_t numRails;
  // Number of ranks in each rail (numEndpoints / numRails).
  uint32_t numRailRanks;
  // Per-rail workload config (1/numRails of the original transfer size).
  WorkloadSpecificConfig railConfig;
};

// Collect the queue-pair templates that belong to one rail, renumbered to
// rail-local ranks.
//
// Templates are keyed by global rank, but a rail sub-workload's rankToId holds
// only its own ranks, so copying the list wholesale would trip the rank
// presence check in buildNicQPNMapFromQpTemplates(). The rail split assigns
// globalRank = railRank * numRails + rail, so a global rank sits on this rail
// iff rank % numRails == rail, and its rail-local index is rank / numRails.
//
// Both endpoints must be on this rail: a template spanning two rails describes
// a connection the split does not produce.
std::vector<packsim::thrift::QueuePairTemplate> buildRailQpTemplates(
    const Workload& w,
    const RailSplitPlan& plan,
    const uint32_t rail) {
  const uint32_t numRails = plan.numRails;
  std::vector<packsim::thrift::QueuePairTemplate> railTemplates;
  for (const auto& qpTemplate : *w.qpTemplates()) {
    const uint32_t srcRank = *qpTemplate.ranks()->srcRank();
    const uint32_t dstRank = *qpTemplate.ranks()->dstRank();
    if (srcRank % numRails != rail || dstRank % numRails != rail) {
      continue;
    }
    auto& railTemplate = railTemplates.emplace_back(qpTemplate);
    railTemplate.ranks()->srcRank() = srcRank / numRails;
    railTemplate.ranks()->dstRank() = dstRank / numRails;
  }
  return railTemplates;
}

// Copy the nicQpnPairMap entries between two ranks on this rail into railW,
// renumbered as in buildRailQpTemplates.
void copyRailNicQpnPairMap(
    const Workload& w,
    const RailSplitPlan& plan,
    const uint32_t rail,
    Workload& railW) {
  const uint32_t numRails = plan.numRails;
  for (const auto& [rankPair, nicPairs] : *w.nicQpnPairMap()) {
    const uint32_t srcRank = *rankPair.srcRank();
    const uint32_t dstRank = *rankPair.dstRank();
    if (srcRank % numRails != rail || dstRank % numRails != rail) {
      continue;
    }
    railW.nicQpnPairMap()->emplace(
        makeRankPair(srcRank / numRails, dstRank / numRails), nicPairs);
  }
}

// Copy the legacy qpnPairMap entries between two ranks on this rail into
// railW, renumbered as in buildRailQpTemplates.
void copyRailQpnPairMap(
    const Workload& w,
    const RailSplitPlan& plan,
    const uint32_t rail,
    Workload& railW) {
  const uint32_t numRails = plan.numRails;
  for (const auto& [srcRank, peers] : *w.qpnPairMap()) {
    if (srcRank % numRails != rail) {
      continue;
    }
    for (const auto& [dstRank, qpnPairs] : peers) {
      if (dstRank % numRails != rail) {
        continue;
      }
      (*railW.qpnPairMap())[srcRank / numRails][dstRank / numRails] = qpnPairs;
    }
  }
}

// Copy the nicWeightsPct entries between two ranks on this rail into railW,
// renumbered as in buildRailQpTemplates.
void copyRailNicWeightsPct(
    const Workload& w,
    const RailSplitPlan& plan,
    const uint32_t rail,
    Workload& railW) {
  const uint32_t numRails = plan.numRails;
  for (const auto& entry : *w.nicWeightsPct()) {
    const uint32_t srcRank = *entry.ranks()->srcRank();
    const uint32_t dstRank = *entry.ranks()->dstRank();
    if (srcRank % numRails != rail || dstRank % numRails != rail) {
      continue;
    }
    auto& railEntry = railW.nicWeightsPct()->emplace_back();
    railEntry.ranks() = makeRankPair(srcRank / numRails, dstRank / numRails);
    railEntry.weightsPct() = *entry.weightsPct();
  }
}

/**
 * Reject a nicWeightsPct entry of a rail-split workload whose two ranks are on
 * different rails: no rail connects them, so no rail would read it. A rank
 * outside the workload is rejected first, so it is named as the config gives
 * it rather than renumbered.
 *
 * @param w         The workload to split.
 * @param numRails  The rails it is split into; rank r is on rail r % numRails.
 *
 * @throw std::invalid_argument  If an entry has a rank outside the workload,
 *                               or spans two rails.
 */
void rejectCrossRailNicWeightsPct(const Workload& w, const uint32_t numRails) {
  for (const auto& entry : *w.nicWeightsPct()) {
    const uint32_t srcRank = *entry.ranks()->srcRank();
    const uint32_t dstRank = *entry.ranks()->dstRank();
    if (!w.rankToId()->contains(srcRank) || !w.rankToId()->contains(dstRank)) {
      throw std::invalid_argument(
          fmt::format(
              "Workload {}: nicWeightsPct has rank pair ({}, {}), but rank {} "
              "is not a rank of the workload: it has no entry in rankToId",
              *w.name(),
              srcRank,
              dstRank,
              w.rankToId()->contains(srcRank) ? dstRank : srcRank));
    }
    if (srcRank % numRails != dstRank % numRails) {
      throw std::invalid_argument(
          fmt::format(
              "Workload {}: nicWeightsPct has rank pair ({}, {}), but the "
              "workload is split into {} rails and these ranks are on rails "
              "{} and {}, which no rail connects",
              *w.name(),
              srcRank,
              dstRank,
              numRails,
              srcRank % numRails,
              dstRank % numRails));
    }
  }
}

// The local QPNs of every QPN pair in w's nicQpnPairMap and qpnPairMap.
folly::F14FastSet<uint32_t> collectLocalQpns(const Workload& w) {
  folly::F14FastSet<uint32_t> localQpns;
  for (const auto& [rankPair, nicPairs] : *w.nicQpnPairMap()) {
    for (const auto& [nicPair, qpnPairs] : nicPairs) {
      for (const auto& qpnPair : qpnPairs) {
        localQpns.insert(*qpnPair.local());
      }
    }
  }
  for (const auto& [srcRank, peers] : *w.qpnPairMap()) {
    for (const auto& [dstRank, qpnPairs] : peers) {
      for (const auto& qpnPair : qpnPairs) {
        localQpns.insert(*qpnPair.local());
      }
    }
  }
  return localQpns;
}

// Copy a supplied nicQpnPairMap and qpnPairMap into one rail, keeping the
// entries between its own ranks and the qpnPortConfigs of their local QPNs.
// An entry spanning two rails describes a connection the split does not
// produce.
void copyRailQpnMaps(
    const Workload& w,
    const RailSplitPlan& plan,
    const uint32_t rail,
    Workload& railW) {
  copyRailNicQpnPairMap(w, plan, rail, railW);
  copyRailQpnPairMap(w, plan, rail, railW);
  const auto localQpns = collectLocalQpns(railW);
  for (const auto& [qpn, portConfig] : *w.qpnPortConfigs()) {
    if (localQpns.contains(qpn)) {
      railW.qpnPortConfigs()->emplace(qpn, portConfig);
    }
  }
}

// Build the sub-workload for a single rail, remapping global ranks to
// rail-local ranks via globalRank = railRank * numRails + rail.
Workload buildRailWorkload(
    const Workload& w,
    const RailSplitPlan& plan,
    const uint32_t rail) {
  Workload railW;
  railW.name() = fmt::format("{}-rail{}", *w.name(), rail);
  railW.numEndpoints() = plan.numRailRanks;
  railW.sortRanks() = *w.sortRanks();
  railW.startTimeNs() = *w.startTimeNs();
  railW.maxStaggeredStartTimeNs() = *w.maxStaggeredStartTimeNs();
  railW.config() = plan.railConfig;
  railW.metadata() = *w.metadata();
  railW.qpTemplates() = buildRailQpTemplates(w, plan, rail);
  copyRailQpnMaps(w, plan, rail, railW);
  copyRailNicWeightsPct(w, plan, rail, railW);
  if (w.channelSettings().has_value()) {
    railW.channelSettings() = w.channelSettings().value();
  }

  const bool hasExplicitStaggeredStartTimeNs =
      w.explicitStaggeredStartTimeNs()->size() > 0;
  for (uint32_t railRank = 0; railRank < plan.numRailRanks; railRank++) {
    const uint32_t globalRank = railRank * plan.numRails + rail;
    railW.rankToId()->try_emplace(railRank, w.rankToId()->at(globalRank));
    // rankToId is accel-level, but a caller may supply rankToIdList with the
    // per-NIC device ids. Dropping it lets fixRankToIdList() regenerate the
    // list from rankToId, which silently loses the NIC component and leaves
    // every destination unreachable.
    const auto rankToIdListIt = w.rankToIdList()->find(globalRank);
    if (rankToIdListIt != w.rankToIdList()->end()) {
      railW.rankToIdList()->try_emplace(railRank, rankToIdListIt->second);
    }
    if (hasExplicitStaggeredStartTimeNs) {
      railW.explicitStaggeredStartTimeNs()->emplace_back(
          w.explicitStaggeredStartTimeNs()->at(globalRank));
    }
    if (w.rankToNvDomain().has_value()) {
      const auto it = w.rankToNvDomain()->find(globalRank);
      if (it != w.rankToNvDomain()->end()) {
        railW.rankToNvDomain().ensure()[railRank] = it->second;
      }
    }
  }
  return railW;
}

// One direction of a queue-pair template's mapping: the rank/NIC endpoints,
// the local/remote QPNs, and the port config to store under the local QPN.
struct DirectionalQpnEntry {
  packsim::thrift::RankPair rankPair;
  packsim::thrift::NicPair nicPair;
  uint32_t localQpn;
  uint32_t remoteQpn;
  packsim::thrift::QpnPortConfig portConfig;
};

// Insert one directional QPN mapping into the workload's nicQpnPairMap and
// qpnPortConfigs (the latter keyed by the local QPN).
void insertDirectionalQpnEntry(
    packsim::workload::thrift::Workload& workload,
    DirectionalQpnEntry entry) {
  packsim::workload::thrift::QPNPair qpnPair;
  qpnPair.local() = entry.localQpn;
  qpnPair.remote() = entry.remoteQpn;
  (*workload.nicQpnPairMap())[entry.rankPair][entry.nicPair].emplace_back(
      std::move(qpnPair));
  (*workload.qpnPortConfigs())[entry.localQpn] = std::move(entry.portConfig);
}

// Throw if either endpoint rank of a template is absent from rankToId.
void validateTemplateRanksPresent(
    const packsim::workload::thrift::Workload& workload,
    const uint32_t srcRank,
    const uint32_t dstRank) {
  const auto& rankToId = *workload.rankToId();
  if (!rankToId.contains(srcRank)) {
    throw std::runtime_error(
        fmt::format(
            "Failed to find source rank {} in workload {}",
            srcRank,
            *workload.name()));
  } else if (!rankToId.contains(dstRank)) {
    throw std::runtime_error(
        fmt::format(
            "Failed to find destination rank {} in workload {}",
            dstRank,
            *workload.name()));
  }
}

// Assign a globally-unique forward+reverse QPN pair for one queue-pair template
// and record both directions in the workload's NIC-QPN maps.
void addQpTemplateToNicMaps(
    packsim::workload::thrift::Workload& workload,
    const packsim::thrift::QueuePairTemplate& qpTemplate,
    uint32_t& nextQpn) {
  const uint32_t srcRank = *qpTemplate.ranks()->srcRank();
  const uint32_t dstRank = *qpTemplate.ranks()->dstRank();
  const uint32_t srcNicIdx = *qpTemplate.nics()->srcNicIdx();
  const uint32_t dstNicIdx = *qpTemplate.nics()->dstNicIdx();

  validateTemplateRanksPresent(workload, srcRank, dstRank);

  // QPNs must be unique across all templates to avoid port-config collisions in
  // qpnPortConfigs, which is keyed only by QPN number.
  const uint32_t srcQpn = ++nextQpn;
  const uint32_t dstQpn = ++nextQpn;

  const auto& srcPorts = *qpTemplate.ports()->srcPorts();
  const auto& dstPorts = *qpTemplate.ports()->dstPorts();

  XLOGF(
      DBG,
      "nicQpnMap: QP template srcRank={} dstRank={} srcNicIdx={} dstNicIdx={} -> srcQpn={} dstQpn={} srcPorts=[{}] dstPorts=[{}]",
      srcRank,
      dstRank,
      srcNicIdx,
      dstNicIdx,
      srcQpn,
      dstQpn,
      fmt::join(srcPorts, ","),
      fmt::join(dstPorts, ","));

  // Forward src -> dst: the local (src) QPN exposes src ports as srcPorts.
  packsim::thrift::QpnPortConfig forwardPortConfig;
  forwardPortConfig.srcPorts() = srcPorts;
  forwardPortConfig.dstPorts() = dstPorts;
  insertDirectionalQpnEntry(
      workload,
      {.rankPair = makeRankPair(srcRank, dstRank),
       .nicPair = makeNicPair(srcNicIdx, dstNicIdx),
       .localQpn = srcQpn,
       .remoteQpn = dstQpn,
       .portConfig = std::move(forwardPortConfig)});

  // Reverse dst -> src: from the destination's view, src/dst ports are swapped.
  packsim::thrift::QpnPortConfig reversePortConfig;
  reversePortConfig.srcPorts() = dstPorts;
  reversePortConfig.dstPorts() = srcPorts;
  insertDirectionalQpnEntry(
      workload,
      {.rankPair = makeRankPair(dstRank, srcRank),
       .nicPair = makeNicPair(dstNicIdx, srcNicIdx),
       .localQpn = dstQpn,
       .remoteQpn = srcQpn,
       .portConfig = std::move(reversePortConfig)});
}

// Log a summary of the nicQpnPairMap built for a workload (rank/NIC/QPN pair
// counts and port-config count).
void logNicQpnMapSummary(
    const packsim::workload::thrift::Workload& workload,
    const uint32_t nextQpn) {
  const size_t numRankPairs = workload.nicQpnPairMap()->size();
  size_t totalNicPairs = 0;
  size_t totalQpnPairs = 0;
  for (const auto& [rankPair, nicMap] : *workload.nicQpnPairMap()) {
    totalNicPairs += nicMap.size();
    for (const auto& [nicPair, qpnList] : nicMap) {
      totalQpnPairs += qpnList.size();
    }
  }

  XLOGF(
      INFO,
      "Built nicQpnPairMap for workload {}: {} qpTemplates -> nextQpn={}, "
      "{} rank pairs, {} NIC pairs, {} QPN pairs, {} port configs",
      workload.name().value(),
      workload.qpTemplates()->size(),
      nextQpn,
      numRankPairs,
      totalNicPairs,
      totalQpnPairs,
      workload.qpnPortConfigs()->size());
}

// A config may leave `nicConfigMap` empty and set only `nic`; an empty map gets
// `nic` as its "default" entry.
void fixNicCfg(packsim::thrift::Simulation& simCfg) {
  if (simCfg.nicConfigMap()->size() == 0) {
    simCfg.nicConfigMap()
        [packsim::thrift::topology_constants::kDefaultNicConfig()] =
        *simCfg.nic();
  }
}

/**
 * Check that every rank key in `w`'s rankToId and rankToIdList is below its
 * numEndpoints.
 *
 * Ranks index per-rank arrays sized by numEndpoints, such as the rows and
 * columns of AllToAll.vectorizedSizesBytes, so a rank at or above numEndpoints
 * reads past their end.
 *
 * @param w  Workload to check.
 *
 * @throw std::invalid_argument  If a rankToId or rankToIdList key of `w` is not
 *                               below its numEndpoints.
 */
void validateRanksBelowNumEndpoints(const Workload& w) {
  const uint32_t numEndpoints = *w.numEndpoints();
  const auto validateRanks = [&](const auto& rankMap,
                                 const std::string& fieldName) {
    for (const auto& [rank, _] : rankMap) {
      if (rank >= numEndpoints) {
        throw std::invalid_argument(
            fmt::format(
                "Workload {}: {} has rank {}, but numEndpoints is {}; every "
                "rank must be below numEndpoints",
                *w.name(),
                fieldName,
                rank,
                numEndpoints));
      }
    }
  };
  validateRanks(*w.rankToId(), "rankToId");
  validateRanks(*w.rankToIdList(), "rankToIdList");
}

void fixRankToIdList(packsim::thrift::Simulation& simCfg) {
  for (auto& w : *simCfg.newWorkloadSchedule()->workloads()) {
    if (w.rankToIdList()->empty()) {
      for (auto& [rank, id] : *w.rankToId()) {
        w.rankToIdList()->insert({rank, {id}});
      }
    }
  }
}

/**
 * Populate a permutation workload's dstRanks with a random single cycle.
 *
 * The rank-based permutation requires a populated dstRanks array, which a
 * config may omit; a workload that already carries one is left alone.
 *
 * Degenerate endpoint counts are not derangements: a count of 1 yields the
 * self-mapping `{0}`, and a count of 0 yields an empty list that the
 * already-populated check reads as unpopulated on any later fixup pass.
 *
 * @param w       Permutation workload to fix up, modified in place.
 * @param random  Source of the shuffle.
 */
void fixOnePermutationWorkload(Workload& w, Random& random) {
  auto& perm = *w.config()->permutation();
  const uint32_t numAccel = *w.numEndpoints();
  if (perm.dstRanks()->size() != 0) {
    // Don't overwrite existing dstRanks
    return;
  }

  std::vector<uint32_t> ranks(numAccel);
  std::iota(ranks.begin(), ranks.end(), 0U);
  random.shuffle(ranks.begin(), ranks.end());

  auto dstRanks = perm.dstRanks();
  dstRanks->resize(numAccel);
  // `ranks` is a permutation of 0..numAccel-1, so the loop assigns every slot.
  for (uint32_t i = 0; i < numAccel; i++) {
    dstRanks[ranks[i]] = ranks[(i + 1) % numAccel];
  }
}

void fixOneBatchWorkload(Workload& w, Random& random) {
  auto& batch = *w.config()->batch();
  std::vector<Workload> newChildren;
  for (auto& child : *batch.children()) {
    // Children of a batch workload are expected to use the parent's rankToId
    // map; copy it into any child that leaves it empty.
    if (child.rankToId()->size() == 0) {
      child.rankToId() = *w.rankToId();
    }
    // Recursively make sure all children are fixed as well
    for (auto& c : fixOneWorkload(child, random)) {
      newChildren.emplace_back(std::move(c));
    }
  }

  uint32_t childId = 1;
  for (auto& c : newChildren) {
    c.workloadId() = childId++;
  }
  batch.children() = newChildren;
}

// Split a single workload configured for N rails into N workloads of 1/Nth the
// size on N different rails. We do this by rebuilding the rankToId map for each
// workload. Currently AllGather, ReduceScatter, and AllReduce are supported.
std::vector<Workload> splitWorkloadToRails(const Workload& w) {
  auto railCfg = railConfigForWorkload(w);
  if (!railCfg.has_value()) {
    // Workload type is not rail-split; return it unchanged.
    return {w};
  }
  auto [numRails, railConfig] = std::move(*railCfg);

  const auto numRanks = *w.numEndpoints();
  if ((numRanks % numRails) != 0) {
    throw std::runtime_error(
        fmt::format(
            "Workload {}: cannot split {} ranks evenly on {} rails",
            *w.name(),
            numRanks,
            numRails));
  }
  // @oss-disable
  rejectCrossRailNicWeightsPct(w, numRails);

  const RailSplitPlan plan{
      .numRails = numRails,
      .numRailRanks = numRanks / numRails,
      .railConfig = std::move(railConfig)};

  std::vector<Workload> railWorkloads;
  railWorkloads.reserve(numRails);
  for (uint32_t rail = 0; rail < numRails; rail++) {
    railWorkloads.emplace_back(buildRailWorkload(w, plan, rail));
  }

  return railWorkloads;
}

void checkSimCfg(const packsim::thrift::Simulation& simCfg) {
  if (*(simCfg.nic()->outofOrderPktSupport())) {
    if ((*simCfg.nic()->pktDropCfg()->dropPktType()) !=
        packsim::thrift::NicEgrPktDropType::NO_DROP) {
      throw std::runtime_error(
          "Error in Simulation Config. outofOrderPktSupport is set and Nic is configured for drops");
    }
    // Switch-side enableFatalOnDrop is deliberately left unchecked:
    // switchParamsToConfig() in config-builders.cpp clears it for any switch
    // carrying a lossy PG, so requiring it here would reject those topologies.
    // Recovering a switch drop is then the transport's job, and with OOO on
    // RoCEv2 repairs a PSN gap only when
    // GoBackNLrConfig.selectiveGapRepair is set: otherwise
    // GoBackNRecovery::checkPsn accepts every PSN without a gap NACK and no
    // retransmit timer runs, so neither resends the dropped packet. A lost data
    // packet leaves its message incomplete at the receiver, and a lost last
    // packet or ACK leaves it incomplete at the sender.
  }
}

/**
 * Check that a workload with channelSettings takes its notify QPs from the same
 * numbering as its channel QPs. Channel QPs come from qpnPairMap, while
 * notifies use nicQpnPairMap, which qpTemplates or a supplied map number
 * separately, so the two can name the same QP. Runs before buildQPNMap, while
 * an empty qpnPairMap still means none was supplied.
 *
 * @param simCfg  The simulation config to check.
 *
 * @throw std::invalid_argument  If a workload with channelSettings sets
 *                               qpTemplates, or supplies a nicQpnPairMap
 *                               without a qpnPairMap.
 */
void validateChannelQpSources(const packsim::thrift::Simulation& simCfg) {
  for (const auto& wkld : *simCfg.newWorkloadSchedule()->workloads()) {
    if (!wkld.channelSettings().has_value()) {
      continue;
    }
    const bool suppliesNicMapWithoutQpnMap =
        !wkld.nicQpnPairMap()->empty() && wkld.qpnPairMap()->empty();
    if (!wkld.qpTemplates()->empty() || suppliesNicMapWithoutQpnMap) {
      throw std::invalid_argument(
          fmt::format(
              "Workload {}: qpTemplates or a nicQpnPairMap supplied without its qpnPairMap cannot be combined with channel settings: channel QPs come from qpnPairMap, numbered separately, so they can be the notify QPs",
              *wkld.name()));
    }
  }
}

/**
 * Check that every rank pair of every workload keeps a QP for notifies alone.
 * A notify takes the last QP of the rank pair's first NIC pair, and data uses
 * that QP too when it is the only one there.
 *
 * @param workloads  The workloads, with nicQpnPairMap built.
 *
 * @throw std::invalid_argument  If a rank pair has fewer than two QPs on its
 *                               first NIC pair.
 */
void validateNotifyQpsAreSeparate(
    const std::vector<packsim::workload::thrift::Workload>& workloads) {
  for (const auto& wkld : workloads) {
    for (const auto& [rankPair, qpnsByNicPair] : *wkld.nicQpnPairMap()) {
      if (qpnsByNicPair.empty()) {
        continue;
      }
      // NicPairToQPNList is a std::map, so begin() is the lowest
      // (srcNicIdx, dstNicIdx): the entry WorkloadRank::getNotifyQPNs takes the
      // notify QP from.
      const auto& [nicPair, qpnPairs] = *qpnsByNicPair.begin();
      if (qpnPairs.size() < 2) {
        throw std::invalid_argument(
            fmt::format(
                "Workload {}: rank pair ({}, {}) has {} QP(s) on its first NIC pair ({}, {}), where notifies need a QP of their own: add another qpTemplate for this pair, for example the reverse direction",
                *wkld.name(),
                *rankPair.srcRank(),
                *rankPair.dstRank(),
                qpnPairs.size(),
                *nicPair.srcNicIdx(),
                *nicPair.dstNicIdx()));
      }
    }
  }
}

// The number of NIC addresses `rank` has in w's rankToIdList, 0 if it has no
// entry there.
size_t getNumNicAddresses(const Workload& w, const uint32_t rank) {
  const auto it = w.rankToIdList()->find(rank);
  return it == w.rankToIdList()->end() ? 0 : it->second.size();
}

/**
 * Check how a channel workload spreads its channel QPs over the NICs: QP q of
 * a channel uses NIC q % M at both ranks, M being the number of NIC addresses
 * each rank has in rankToIdList. Runs after buildQPNMap and fixRankToIdList.
 *
 * @param w  The workload to check.
 *
 * @throw std::invalid_argument  If the two ranks of a channel have different
 *                               numbers of NIC addresses or none, or M does
 *                               not divide numQPsPerChannel.
 */
void validateChannelNicCounts(const Workload& w) {
  if (!w.channelSettings().has_value()) {
    return;
  }
  const uint32_t numQPsPerChannel = *w.channelSettings()->numQPsPerChannel();
  for (const auto& [srcRank, peers] : *w.qpnPairMap()) {
    for (const auto& [dstRank, _] : peers) {
      // qpnPairMap is unordered, so name the pair lower rank first.
      const uint32_t lowRank = std::min(srcRank, dstRank);
      const uint32_t highRank = std::max(srcRank, dstRank);
      const size_t numNics = getNumNicAddresses(w, lowRank);
      const size_t peerNumNics = getNumNicAddresses(w, highRank);
      if (numNics != peerNumNics) {
        throw std::invalid_argument(
            fmt::format(
                "Workload {}: ranks {} and {} have {} and {} NIC addresses in "
                "rankToIdList, but QP q of a channel uses NIC q % M at both "
                "ranks, so they need the same number M",
                *w.name(),
                lowRank,
                highRank,
                numNics,
                peerNumNics));
      }
      if (numNics == 0) {
        throw std::invalid_argument(
            fmt::format(
                "Workload {}: ranks {} and {} have no NIC address in "
                "rankToIdList, but a channel needs at least one at each "
                "rank",
                *w.name(),
                lowRank,
                highRank));
      }
      if (numQPsPerChannel % numNics != 0) {
        throw std::invalid_argument(
            fmt::format(
                "Workload {}: rank pair ({}, {}) has {} NIC addresses per rank "
                "in rankToIdList, but numQPsPerChannel {} is not a multiple of "
                "{}, so its channel QPs cannot be spread evenly over the NICs",
                *w.name(),
                lowRank,
                highRank,
                numNics,
                numQPsPerChannel,
                numNics));
      }
    }
  }
}

/**
 * Check the ranks of a nicWeightsPct entry: both must be ranks of the
 * workload, and the workload must have queue pairs from one to the other.
 *
 * @param w        The workload.
 * @param srcRank  The rank the entry's data leaves.
 * @param dstRank  The rank it goes to.
 *
 * @throw std::invalid_argument  If a rank has no entry in rankToId, or the
 *                               workload has no queue pairs from srcRank to
 *                               dstRank.
 */
void validateNicWeightsPctRanks(
    const Workload& w,
    const uint32_t srcRank,
    const uint32_t dstRank) {
  for (const uint32_t rank : {srcRank, dstRank}) {
    if (!w.rankToId()->contains(rank)) {
      throw std::invalid_argument(
          fmt::format(
              "Workload {}: nicWeightsPct has rank pair ({}, {}), but rank {} "
              "is not a rank of the workload: it has no entry in rankToId",
              *w.name(),
              srcRank,
              dstRank,
              rank));
    }
  }
  const auto peersIt = w.qpnPairMap()->find(srcRank);
  if (peersIt == w.qpnPairMap()->end() || !peersIt->second.contains(dstRank)) {
    throw std::invalid_argument(
        fmt::format(
            "Workload {}: nicWeightsPct has rank pair ({}, {}), but the "
            "workload has no queue pairs from rank {} to rank {}",
            *w.name(),
            srcRank,
            dstRank,
            srcRank,
            dstRank));
  }
}

/**
 * Check the weights of a nicWeightsPct entry: one per NIC of srcRank, which
 * needs at least 2, each in [1, 100], summing to 100.
 *
 * @param w           The workload.
 * @param srcRank     The rank the entry's data leaves.
 * @param dstRank     The rank it goes to.
 * @param weightsPct  The entry's weights, by NIC index.
 *
 * @throw std::invalid_argument  If srcRank has fewer than 2 NIC addresses, or
 *                               the weights are not one per NIC, each in
 *                               [1, 100], summing to 100.
 */
void validateNicWeightsPctValues(
    const Workload& w,
    const uint32_t srcRank,
    const uint32_t dstRank,
    const std::vector<int16_t>& weightsPct) {
  const size_t numNics = getNumNicAddresses(w, srcRank);
  if (numNics < kMinNumWeightedNics) {
    throw std::invalid_argument(
        fmt::format(
            "Workload {}: nicWeightsPct has rank pair ({}, {}), whose ranks "
            "have {} NIC address(es) each in rankToIdList, but splitting data "
            "over NICs takes at least {}",
            *w.name(),
            srcRank,
            dstRank,
            numNics,
            kMinNumWeightedNics));
  }
  if (weightsPct.size() != numNics) {
    throw std::invalid_argument(
        fmt::format(
            "Workload {}: nicWeightsPct of rank pair ({}, {}) has {} weights, "
            "but its ranks have {} NIC addresses each in rankToIdList, and "
            "each NIC needs one",
            *w.name(),
            srcRank,
            dstRank,
            weightsPct.size(),
            numNics));
  }
  int sumPct = 0;
  for (size_t nicIdx = 0; nicIdx < weightsPct.size(); ++nicIdx) {
    if (weightsPct[nicIdx] < kMinNicWeightPct ||
        weightsPct[nicIdx] > kTotalNicWeightPct) {
      throw std::invalid_argument(
          fmt::format(
              "Workload {}: nicWeightsPct of rank pair ({}, {}) gives NIC {} "
              "a weight of {}, but each weight must be in [{}, {}]",
              *w.name(),
              srcRank,
              dstRank,
              nicIdx,
              weightsPct[nicIdx],
              kMinNicWeightPct,
              kTotalNicWeightPct));
    }
    sumPct += weightsPct[nicIdx];
  }
  if (sumPct != kTotalNicWeightPct) {
    throw std::invalid_argument(
        fmt::format(
            "Workload {}: nicWeightsPct of rank pair ({}, {}) sums to {}, but "
            "the weights must sum to {}",
            *w.name(),
            srcRank,
            dstRank,
            sumPct,
            kTotalNicWeightPct));
  }
}

/**
 * Reject nicWeightsPct on a batch child: a child's sends go through the
 * channels of the top-level workload, which read only its own weights.
 *
 * @param w  A workload; its batch children are checked at every depth.
 *
 * @throw std::invalid_argument  If a batch child of `w` sets nicWeightsPct.
 */
void rejectBatchChildNicWeightsPct(const Workload& w) {
  if (w.config()->getType() != WorkloadSpecificConfig::Type::batch) {
    return;
  }
  for (const auto& child : *w.config()->batch()->children()) {
    if (!child.nicWeightsPct()->empty()) {
      throw std::invalid_argument(
          fmt::format(
              "Workload {}: its batch child {} sets nicWeightsPct, but a "
              "child's sends go through the top-level workload's channels, "
              "which read only the top-level workload's; set it there",
              *w.name(),
              *child.name()));
    }
    rejectBatchChildNicWeightsPct(child);
  }
}

template <typename TCollectiveCfg>
bool isRingOverAllNics(const TCollectiveCfg& cfg);

/**
 * Whether `w` reads its nicWeightsPct: its channels do, and so does an
 * AllReduce or AllGather RING over all NICs (isRingOverAllNics), by its ring
 * edges.
 *
 * @param w  The workload.
 *
 * @return   True if `w` has channelSettings or is such a RING.
 */
bool readsNicWeightsPct(const Workload& w) {
  if (w.channelSettings().has_value()) {
    return true;
  }
  const auto& config = *w.config();
  if (config.getType() == WorkloadSpecificConfig::Type::allReduce) {
    return isRingOverAllNics(*config.allReduce());
  }
  return config.getType() == WorkloadSpecificConfig::Type::allGather &&
      isRingOverAllNics(*config.allGather());
}

/**
 * Check that a RING over all NICs reads a nicWeightsPct entry. It runs on each
 * rail, after the split renumbers its ranks, whose ring sends from srcRank only
 * to the next rank, e.g. on a rail of 4 ranks from rank 3 only to rank 0.
 *
 * @param w        A rail of a RING AllReduce or AllGather over all NICs.
 * @param srcRank  Source rank of the entry.
 * @param dstRank  Destination rank of the entry.
 *
 * @throw std::invalid_argument  If dstRank is not that next rank.
 */
void validateRingNicWeightsPctRanks(
    const Workload& w,
    const uint32_t srcRank,
    const uint32_t dstRank) {
  const uint32_t nextRank = (srcRank + 1) % *w.numEndpoints();
  if (dstRank != nextRank) {
    throw std::invalid_argument(
        fmt::format(
            "Workload {}: nicWeightsPct has rank pair ({}, {}), but its RING "
            "sends from rank {} only to rank {}, so no ring edge reads it",
            *w.name(),
            srcRank,
            dstRank,
            srcRank,
            nextRank));
  }
}

/**
 * Check a workload's nicWeightsPct and rebuild nicWeightsPctMap, which
 * channels and RINGs over all NICs read, from it, replacing what the config
 * held: a result echoes the built config, map included, and must run again.
 * The workload must read the weights (see readsNicWeightsPct); a rank pair can
 * have one entry, and each entry is checked as validateNicWeightsPctRanks,
 * validateRingNicWeightsPctRanks for a RING, and validateNicWeightsPctValues
 * do. Runs after buildQPNMap and fixRankToIdList.
 *
 * @param w  The workload.
 *
 * @throw std::invalid_argument  If the workload sets nicWeightsPct but does not
 *                               read it, lists a rank pair twice, or has an
 *                               invalid entry.
 */
void fixNicWeightsPct(Workload& w) {
  w.nicWeightsPctMap()->clear();
  if (w.nicWeightsPct()->empty()) {
    return;
  }
  if (!readsNicWeightsPct(w)) {
    const auto& firstRanks = *w.nicWeightsPct()->front().ranks();
    throw std::invalid_argument(
        fmt::format(
            "Workload {}: nicWeightsPct has rank pair ({}, {}), but only "
            "channels and a RING AllReduce or AllGather with nicSelectionMode "
            "ALL_AVAILABLE_NICS read nicWeightsPct, and the workload has no "
            "channelSettings and is not such a RING",
            *w.name(),
            *firstRanks.srcRank(),
            *firstRanks.dstRank()));
  }
  const bool isAllNicRing = !w.channelSettings().has_value();
  for (const auto& entry : *w.nicWeightsPct()) {
    const uint32_t srcRank = *entry.ranks()->srcRank();
    const uint32_t dstRank = *entry.ranks()->dstRank();
    validateNicWeightsPctRanks(w, srcRank, dstRank);
    if (isAllNicRing) {
      validateRingNicWeightsPctRanks(w, srcRank, dstRank);
    }
    auto& weightsByDstRank = (*w.nicWeightsPctMap())[srcRank];
    if (weightsByDstRank.contains(dstRank)) {
      throw std::invalid_argument(
          fmt::format(
              "Workload {}: nicWeightsPct lists rank pair ({}, {}) twice, but "
              "a rank pair can have only one entry",
              *w.name(),
              srcRank,
              dstRank));
    }
    validateNicWeightsPctValues(w, srcRank, dstRank, *entry.weightsPct());
    weightsByDstRank.emplace(dstRank, *entry.weightsPct());
  }
}

/**
 * Check, for every workload, how its channels spread over the NICs, and turn
 * its nicWeightsPct into nicWeightsPctMap; see validateChannelNicCounts and
 * fixNicWeightsPct.
 *
 * @param workloads  The workloads, after buildQPNMap and fixRankToIdList.
 *
 * @throw std::invalid_argument  As those two do.
 */
void fixChannelNics(std::vector<Workload>& workloads) {
  for (auto& w : workloads) {
    validateChannelNicCounts(w);
    fixNicWeightsPct(w);
  }
}

/**
 * Whether `w` sends nothing over the network between ranks of one NV domain
 * (see Workload.rankToNvDomain): AllToAll, and collectives whose algorithm is
 * RING.
 *
 * @param w  The workload.
 *
 * @return   True if `w` is an AllToAll, or an AllReduce, AllGather or
 *           ReduceScatter with algorithm RING.
 */
bool skipsNvDomainPeers(const Workload& w) {
  const auto& config = *w.config();
  const auto type = config.getType();
  if (type == WorkloadSpecificConfig::Type::allToAll) {
    return true;
  }
  if (type == WorkloadSpecificConfig::Type::allReduce) {
    return *config.allReduce()->algorithm() == AllReduceAlgorithm::RING;
  }
  if (type == WorkloadSpecificConfig::Type::allGather) {
    return *config.allGather()->algorithm() == AllReduceAlgorithm::RING;
  }
  if (type == WorkloadSpecificConfig::Type::reduceScatter) {
    return *config.reduceScatter()->algorithm() == AllReduceAlgorithm::RING;
  }
  return false;
}

/**
 * Whether the queue pairs between the ranks of `rankPair` carry data over the
 * network: not when `w` skips the peers in a rank's own NV domain and the two
 * ranks share one.
 *
 * @param w         The workload.
 * @param rankPair  A rank pair of the workload.
 *
 * @return          False if `w` skips the peers in a rank's own NV domain (see
 *                  skipsNvDomainPeers) and both ranks are in one NV domain,
 *                  true otherwise.
 */
bool isNetworkRankPair(
    const Workload& w,
    const packsim::thrift::RankPair& rankPair) {
  if (!w.rankToNvDomain().has_value() || !skipsNvDomainPeers(w)) {
    return true;
  }
  const auto& nvDomains = *w.rankToNvDomain();
  const auto srcIt = nvDomains.find(*rankPair.srcRank());
  const auto dstIt = nvDomains.find(*rankPair.dstRank());
  return srcIt == nvDomains.end() || dstIt == nvDomains.end() ||
      srcIt->second != dstIt->second;
}

/**
 * Whether `w` has a queue pair whose data crosses the network.
 *
 * @param w  The workload, after buildNicQPNMap.
 *
 * @return   True if a rank pair in nicQpnPairMap crosses the network (see
 *           isNetworkRankPair).
 */
bool hasNetworkQps(const Workload& w) {
  return std::ranges::any_of(*w.nicQpnPairMap(), [&w](const auto& entry) {
    return isNetworkRankPair(w, entry.first);
  });
}

/**
 * Whether a collective config sets algorithm RING with nicSelectionMode
 * ALL_AVAILABLE_NICS, so that each ring edge sends its chunks over one NIC pair
 * per NIC, in turn or by the edge's NIC weights (RingRank::buildNicPathOrder).
 *
 * @param cfg  An AllReduce, AllGather or ReduceScatter config.
 *
 * @return     True if `cfg` is a RING over all available NICs.
 */
template <typename TCollectiveCfg>
bool isRingOverAllNics(const TCollectiveCfg& cfg) {
  return *cfg.algorithm() == AllReduceAlgorithm::RING &&
      *cfg.nicSelectionMode() == RingNicSelectionMode::ALL_AVAILABLE_NICS;
}

/**
 * Whether `w` sends on the first NIC pair of each rank pair alone, in
 * (srcNicIdx, dstNicIdx) order: an AllReduce, AllGather or ReduceScatter
 * sends with WorkloadRank::send, which takes that NIC pair's queue pairs,
 * unless it is a RING over all available NICs (see isRingOverAllNics). Every
 * other workload counts as sending on every NIC pair, which can miss a workload
 * on NIC 0 alone but never warns of one that is not: AllToAll, incast and
 * permutation, for example, rotate their chunks over the data queue pairs of
 * all NIC pairs (WorkloadRank::sendWithQPIndex), so they reach a later NIC pair
 * only with more chunks than the data queue pairs before it.
 *
 * @param w  The workload.
 *
 * @return   True if `w` is an AllReduce, AllGather or ReduceScatter other
 *           than a RING over all available NICs.
 */
bool sendsOnFirstNicPairAlone(const Workload& w) {
  const auto& config = *w.config();
  const auto type = config.getType();
  if (type == WorkloadSpecificConfig::Type::allReduce) {
    return !isRingOverAllNics(*config.allReduce());
  }
  if (type == WorkloadSpecificConfig::Type::allGather) {
    return !isRingOverAllNics(*config.allGather());
  }
  if (type == WorkloadSpecificConfig::Type::reduceScatter) {
    return !isRingOverAllNics(*config.reduceScatter());
  }
  return false;
}

/**
 * Whether `w` sends data that crosses the network on a NIC pair other than
 * (0, 0). Only the NIC pairs `w` sends on count: the first one of each rank
 * pair if it sends there alone (see sendsOnFirstNicPairAlone), every one
 * otherwise.
 *
 * @param w  The workload, after buildNicQPNMap.
 *
 * @return   True if a rank pair that crosses the network (see
 *           isNetworkRankPair) has, among the NIC pairs `w` sends on in
 *           nicQpnPairMap, one other than (0, 0).
 */
bool sendsOffNicPairZero(const Workload& w) {
  const bool usesFirstNicPairOnly = sendsOnFirstNicPairAlone(w);
  for (const auto& [rankPair, qpnsByNicPair] : *w.nicQpnPairMap()) {
    if (!isNetworkRankPair(w, rankPair)) {
      continue;
    }
    for (const auto& [nicPair, qpnPairs] : qpnsByNicPair) {
      if (*nicPair.srcNicIdx() != 0 || *nicPair.dstNicIdx() != 0) {
        return true;
      }
      if (usesFirstNicPairOnly) {
        break;
      }
    }
  }
  return false;
}

/**
 * Warn about each workload whose ranks have several NIC addresses in
 * rankToIdList but that sends on NIC 0 alone: it has queue pairs whose data
 * crosses the network (see hasNetworkQps), sends that data on NIC pair (0, 0)
 * alone (see sendsOffNicPairZero), and has no channelSettings. So a
 * SINGLE_NIC RING whose rank pairs start at NIC pair (0, 0) is warned of even
 * with queue pairs on other NIC pairs, which it never sends on, and a RING
 * with nicSelectionMode ALL_AVAILABLE_NICS is warned of when every NIC pair of
 * its rank pairs that cross the network is (0, 0). Such a workload may mean to
 * use NIC 0 alone, so it is not rejected.
 *
 * @param workloads  The workloads, after buildNicQPNMap and fixRankToIdList.
 */
void warnOfWorkloadsOnFirstNicAlone(const std::vector<Workload>& workloads) {
  for (const auto& w : workloads) {
    size_t maxNumNics = 0;
    for (const auto& [rank, nicIds] : *w.rankToIdList()) {
      maxNumNics = std::max(maxNumNics, nicIds.size());
    }
    if (maxNumNics < 2 || !hasNetworkQps(w) ||
        w.channelSettings().has_value() || sendsOffNicPairZero(w)) {
      continue;
    }
    XLOGF(
        WARN,
        "Workload {}: its ranks have up to {} NIC addresses in rankToIdList, "
        "but it sends on NIC 0 alone: the queue pairs it sends on across the "
        "network are all on NIC pair (0, 0) and it has no channelSettings",
        *w.name(),
        maxNumNics);
  }
}

/**
 * Warn about each channel workload with ranks on nodes that have several NIC
 * endpoints but one NIC address each in rankToIdList: their channels then use
 * M = 1, NIC 0 alone, without an error. rankToIdList needs one address per
 * endpoint, in endpointCfgs order, for a channel to reach the node's NICs;
 * when a workload has no rankToIdList, fixRankToIdList gives each rank its
 * node's id alone. A rank whose node is not in flex_topology, and a workload
 * whose ranks exchange nothing over the network (see hasNetworkQps), are
 * skipped.
 *
 * @param simCfg  The simulation, after buildNicQPNMap and fixRankToIdList.
 */
void warnOfChannelRanksWithOneNicAddress(
    const packsim::thrift::Simulation& simCfg) {
  const auto& workloads = *simCfg.newWorkloadSchedule()->workloads();
  if (std::ranges::none_of(workloads, [](const Workload& w) {
        return w.channelSettings().has_value();
      })) {
    return;
  }
  // By FlexDeviceId, which pads an id with zero fields as the simulator does
  // when it places a rank on its node. A node with one endpoint is left out:
  // its ranks need only one address.
  folly::F14FastMap<FlexDeviceId, size_t> numEndpointsByNodeId;
  for (const auto& [name, node] : *simCfg.flex_topology()->nodes()) {
    if (node.endpointCfgs()->size() > 1) {
      numEndpointsByNodeId.emplace(
          FlexDeviceId(*node.id()), node.endpointCfgs()->size());
    }
  }
  for (const auto& w : workloads) {
    if (!w.channelSettings().has_value() || !hasNetworkQps(w)) {
      continue;
    }
    size_t numRanks = 0;
    size_t maxNumEndpoints = 0;
    for (const auto& [rank, nodeId] : *w.rankToId()) {
      const auto it = numEndpointsByNodeId.find(FlexDeviceId(nodeId));
      if (it != numEndpointsByNodeId.end() &&
          getNumNicAddresses(w, rank) == 1) {
        ++numRanks;
        maxNumEndpoints = std::max(maxNumEndpoints, it->second);
      }
    }
    if (numRanks == 0) {
      continue;
    }
    XLOGF(
        WARN,
        "Workload {}: {} of its ranks are on nodes with up to {} NIC "
        "endpoints but have one NIC address in rankToIdList, so their "
        "channels use NIC 0 alone; give each rank one address per endpoint, "
        "in endpointCfgs order",
        *w.name(),
        numRanks,
        maxNumEndpoints);
  }
}

// A QP end: a device index (forEachQpEnd numbers each rankToId), NIC, QPN.
using QpEnd = std::array<uint32_t, 3>;

// Call `fn(end, qpn)` on both ends of each QP pair `w` runs, at the NIC it runs
// on; `fn` may renumber `qpn` in place. A channel workload runs its qpnPairMap:
// channel c takes entries [c * Q, (c + 1) * Q) (ChannelManager::createChannels)
// and sends and receives on its QP q from NIC q % M at both ranks, M being the
// rank's NIC addresses in rankToIdList (Channel::send, Channel::recv and
// Channel::buildMessage); later entries run on NIC 0, the last as the notify QP
// (WorkloadRank::getNotifyQPNs). Any other workload runs its nicQpnPairMap.
template <typename TFn>
void forEachQpEnd(
    Workload& w,
    std::map<std::vector<uint32_t>, uint32_t>& devices,
    const TFn& fn) {
  const auto visit = [&](const auto rank, const auto nic, uint32_t& qpn) {
    if (const auto it = w.rankToId()->find(rank); it != w.rankToId()->end()) {
      const auto index = static_cast<uint32_t>(devices.size());
      const auto device = devices.try_emplace(it->second, index).first->second;
      fn(QpEnd{device, nic, qpn}, qpn);
    }
  };
  if (!w.channelSettings().has_value()) {
    for (auto& [ranks, qpnsByNicPair] : *w.nicQpnPairMap()) {
      for (auto& [nics, qpnPairs] : qpnsByNicPair) {
        for (auto& qpnPair : qpnPairs) {
          visit(*ranks.srcRank(), *nics.srcNicIdx(), *qpnPair.local());
          visit(*ranks.dstRank(), *nics.dstNicIdx(), *qpnPair.remote());
        }
      }
    }
    return;
  }
  const uint32_t numQps = *w.channelSettings()->numQPsPerChannel();
  const uint32_t numDataQps = *w.channelSettings()->numChannels() * numQps;
  const auto getNic = [&](const uint32_t rank, const uint32_t entry) {
    const auto it = w.rankToIdList()->find(rank);
    const auto numNics = it == w.rankToIdList()->end()
        ? 1U
        : std::max(1U, static_cast<uint32_t>(it->second.size()));
    return entry < numDataQps ? entry % numQps % numNics : 0U;
  };
  for (auto& [srcRank, peers] : *w.qpnPairMap()) {
    for (auto& [dstRank, qpnPairs] : peers) {
      for (uint32_t entry = 0; entry < qpnPairs.size(); ++entry) {
        visit(srcRank, getNic(srcRank, entry), *qpnPairs[entry].local());
        visit(dstRank, getNic(dstRank, entry), *qpnPairs[entry].remote());
      }
    }
  }
}

// Per workload, whether renumberRepeatedQpns() keeps its QPNs: the config
// supplies the QPNs it runs on, or they are shared QPs. Before buildQPNMap().
std::vector<bool> findKeptWorkloads(const std::vector<Workload>& workloads) {
  std::vector<bool> isKept;
  isKept.reserve(workloads.size());
  for (const auto& w : workloads) {
    bool keepsQpns = !w.nicQpnPairMap()->empty() ||
        (!w.qpnPairMap()->empty() && w.qpTemplates()->empty());
    // @oss-disable
    isKept.emplace_back(keepsQpns);
  }
  return isKept;
}

// Renumber each QPN a workload repeats on one NIC, as transports key sockets by
// QPN and buildQPNMap() and qpTemplates both count from 1. Kept QPNs claim
// first, then the others in schedule order; a repeat takes the next number
// above every QPN, so a simulation without repeats keeps all its numbers.
void renumberRepeatedQpns(
    std::vector<Workload>& workloads,
    const std::vector<bool>& isKept) {
  std::map<std::vector<uint32_t>, uint32_t> devices;
  std::map<QpEnd, size_t> owners;
  uint32_t highestQpn = 0;
  const auto claim = [&](const size_t i) {
    forEachQpEnd(
        workloads.at(i), devices, [&](const QpEnd& end, const uint32_t qpn) {
          owners.try_emplace(end, i);
          highestQpn = std::max(highestQpn, qpn);
        });
  };
  std::vector<size_t> renumbered;
  for (size_t i = 0; i < workloads.size(); ++i) {
    if (isKept.at(i)) {
      claim(i);
    } else {
      renumbered.emplace_back(i);
    }
  }
  for (const size_t i : renumbered) {
    claim(i);
  }
  for (const size_t i : renumbered) {
    auto& w = workloads.at(i);
    std::map<QpEnd, uint32_t> newQpnByEnd;
    std::map<uint32_t, uint32_t> newQpnByOld;
    forEachQpEnd(w, devices, [&](const QpEnd& end, uint32_t& qpn) {
      if (owners.at(end) != i) {
        const auto newQpn = newQpnByEnd.try_emplace(end, highestQpn + 1);
        highestQpn = std::max(highestQpn, newQpn.first->second);
        newQpnByOld.try_emplace(qpn, newQpn.first->second);
        qpn = newQpn.first->second;
      }
    });
    if (newQpnByEnd.empty()) {
      continue;
    }
    auto& portConfigs = *w.qpnPortConfigs();
    for (const auto& [oldQpn, newQpn] : newQpnByOld) {
      if (const auto it = portConfigs.find(oldQpn); it != portConfigs.end()) {
        auto portConfig = std::move(it->second);
        portConfigs.erase(it);
        portConfigs.emplace(newQpn, std::move(portConfig));
      }
    }
    // A channel workload's nicQpnPairMap is a copy of its qpnPairMap.
    if (w.channelSettings().has_value()) {
      buildNicQPNMapFromLegacy(w);
    }
    XLOGF(
        WARN,
        "Workload {}: {} QPN(s) another workload uses on the same NIC renumbered",
        *w.name(),
        newQpnByEnd.size());
  }
}

} // namespace

// Separate function to fix a single workload function so we can call it
// recursively when fixing batch workloads
std::vector<Workload> fixOneWorkload(Workload& w, Random& random) {
  validateRanksBelowNumEndpoints(w);
  switch (w.config()->getType()) {
    case WorkloadSpecificConfig::Type::permutation:
      fixOnePermutationWorkload(w, random);
      break;
    case WorkloadSpecificConfig::Type::batch:
      fixOneBatchWorkload(w, random);
      break;
    case WorkloadSpecificConfig::Type::dataflow:
      DataflowRank::checkWorkload(w);
      break;
    case WorkloadSpecificConfig::Type::__EMPTY__:
    case WorkloadSpecificConfig::Type::allToAll:
    case WorkloadSpecificConfig::Type::allReduce:
    case WorkloadSpecificConfig::Type::incast:
    case WorkloadSpecificConfig::Type::reduceScatter:
    case WorkloadSpecificConfig::Type::allGather:
    // @oss-disable
    // @oss-disable
    // @oss-disable
    // @oss-disable
    // @oss-disable
    case WorkloadSpecificConfig::Type::compute:
      break;
  }
  return splitWorkloadToRails(w);
}

void validateAndFixWorkloads(
    packsim::thrift::Simulation& simCfg,
    Random& random) {
  auto& workloadNameInfos = *simCfg.newWorkloadSchedule()->workloadNameInfos();
  folly::F14FastSet<std::string> originalWkldNames;
  originalWkldNames.reserve(simCfg.newWorkloadSchedule()->workloads()->size());
  std::vector<Workload> newWorkloads;
  uint32_t workloadId{0};
  for (auto& w : *simCfg.newWorkloadSchedule()->workloads()) {
    if (w.name()->empty()) {
      throw std::runtime_error("Workload name cannot be empty.");
    }
    if (originalWkldNames.contains(*w.name())) {
      throw std::runtime_error(
          fmt::format("Duplicate input workload name: {}", *w.name()));
    }
    originalWkldNames.emplace(*w.name());
    for (auto& newW : fixOneWorkload(w, random)) {
      newW.workloadId() = workloadId++;
      auto& newWkldInfos = workloadNameInfos[*newW.name()];
      newWkldInfos.internalWorkloadId() = *newW.workloadId();
      newWkldInfos.originalWorkloadName() = *w.name();
      newWorkloads.emplace_back(std::move(newW));
    }
  }
  simCfg.newWorkloadSchedule()->workloads() = newWorkloads;
}

uint32_t getNumQPs(const packsim::workload::thrift::Workload& workload) {
  // default 2 (1 for data, 1 for notify)
  uint32_t numQPs = 2;
  if (workload.channelSettings().has_value()) {
    numQPs = workload.channelSettings()->numChannels().value() *
            workload.channelSettings()->numQPsPerChannel().value() +
        1; // + 1 for notify QP
  }
  return numQPs;
}

// Returns map of wkldId -> map of srcRank -> map of dstRank -> vector of
// {srcQP, dstQP} pairs
void buildQPNMap(std::vector<packsim::workload::thrift::Workload>& workloads) {
  folly::F14FastMap<std::vector<uint32_t>, uint32_t> nextQpId;
  for (size_t wkldIdx = 0; wkldIdx < workloads.size(); wkldIdx++) {
    auto& wkld = workloads.at(wkldIdx);
    if (!wkld.qpnPairMap()->empty()) {
      // Don't overwrite existing QPN map
      XLOGF(
          INFO, "qpnPairMap already set for workload {}", wkld.name().value());
      continue;
    }
    if (wkldIdx != *wkld.workloadId()) {
      throw std::runtime_error("WorkloadID mismatch");
    }
    // @oss-disable
            // @oss-disable
            // @oss-disable
        // @oss-disable
            // @oss-disable
            // @oss-disable
      // @oss-disable
      // @oss-disable
    // @oss-disable

    const uint32_t numQPs = getNumQPs(wkld);
    // Other XPUs this XPU connects
    const auto rankPeers = getRankPeers(wkld);
    // A Dataflow workload's operations name their channels: each rank pair
    // gets one data QP for every channel up to the highest either rank uses,
    // plus the notify QP.
    const auto dataflowChannelCounts =
        wkld.config()->getType() == WorkloadSpecificConfig::Type::dataflow
        ? DataflowRank::getChannelCounts(wkld)
        : std::vector<folly::F14FastMap<uint32_t, uint32_t>>{};
    std::unordered_set<std::tuple<uint32_t, uint32_t>> genPairs;
    for (uint32_t rank1 = 0; rank1 < rankPeers.size(); rank1++) {
      for (const auto rank2 : rankPeers[rank1]) {
        // Ordered pair
        const auto pair = rank1 < rank2 ? std::make_tuple(rank1, rank2)
                                        : std::make_tuple(rank2, rank1);
        if (genPairs.contains(pair)) {
          // Don't generate more than 1 set of QPs per pair of ranks for this
          // workload
          continue;
        }
        genPairs.emplace(pair);
        const auto& id1Vals = wkld.rankToId()->at(rank1);
        const auto& id2Vals = wkld.rankToId()->at(rank2);
        const uint32_t numPairQPs = dataflowChannelCounts.empty()
            ? numQPs
            : dataflowChannelCounts[rank1].at(rank2) + 1;
        for (uint32_t _i = 0; _i < numPairQPs; _i++) {
          packsim::workload::thrift::QPNPair pair1, pair2;
          // Prefix increment to start from 1 on first visit to ID
          const uint32_t qpn1 = ++nextQpId[id1Vals];
          const uint32_t qpn2 = ++nextQpId[id2Vals];
          pair1.local() = qpn1;
          pair1.remote() = qpn2;
          pair2.local() = qpn2;
          pair2.remote() = qpn1;
          wkld.qpnPairMap()[rank1][rank2].emplace_back(std::move(pair1));
          wkld.qpnPairMap()[rank2][rank1].emplace_back(std::move(pair2));
        }
      }
    }
  }
}

void buildNicQPNMapFromQpTemplates(
    packsim::workload::thrift::Workload& workload,
    uint32_t& nextQpn) {
  if (workload.qpTemplates()->empty()) {
    return;
  }

  XLOGF(
      DBG,
      "Building nicQpnPairMap from {} qpTemplates for workload {}",
      workload.qpTemplates()->size(),
      workload.name().value());

  // Clear existing maps
  workload.nicQpnPairMap()->clear();
  workload.qpnPortConfigs()->clear();

  for (const auto& qpTemplate : *workload.qpTemplates()) {
    addQpTemplateToNicMaps(workload, qpTemplate, nextQpn);
  }

  logNicQpnMapSummary(workload, nextQpn);
}

void buildNicQPNMapFromLegacy(packsim::workload::thrift::Workload& workload) {
  if (workload.qpnPairMap()->empty()) {
    return;
  }

  // Clear existing nicQpnPairMap
  workload.nicQpnPairMap()->clear();

  // Convert legacy qpnPairMap to nicQpnPairMap, every queue pair on NIC 0
  // for both src and dst. A channel workload's data QPs still run on NIC
  // q % M at both ranks (see Channel); only its notify QP takes its NIC
  // pair, (0, 0), from this map.
  constexpr uint32_t kDefaultNicIdx = 0;

  for (const auto& [srcRank, peerMap] : *workload.qpnPairMap()) {
    for (const auto& [dstRank, qpnPairs] : peerMap) {
      for (const auto& qpnPair : qpnPairs) {
        packsim::workload::thrift::QPNPair newPair;
        newPair.local() = *qpnPair.local();
        newPair.remote() = *qpnPair.remote();

        // {srcRank, dstRank} -> {srcNicIdx, dstNicIdx} -> list<QPNPair>
        packsim::thrift::RankPair rankPair;
        rankPair.srcRank() = srcRank;
        rankPair.dstRank() = dstRank;

        packsim::thrift::NicPair nicPair;
        nicPair.srcNicIdx() = kDefaultNicIdx;
        nicPair.dstNicIdx() = kDefaultNicIdx;

        (*workload.nicQpnPairMap())[rankPair][nicPair].emplace_back(
            std::move(newPair));
      }
    }
  }

  XLOGF(
      INFO,
      "Built nicQpnPairMap from legacy qpnPairMap for workload {}",
      workload.name().value());
}

void buildNicQPNMap(
    std::vector<packsim::workload::thrift::Workload>& workloads,
    uint32_t& nextQpn) {
  for (auto& wkld : workloads) {
    // @oss-disable
    // @oss-disable
      // @oss-disable
    // @oss-disable

    // Skip if nicQpnPairMap is already populated
    if (!wkld.nicQpnPairMap()->empty()) {
      XLOGF(
          INFO,
          "nicQpnPairMap already set for workload {}",
          wkld.name().value());
      continue;
    }

    // Prefer qpTemplates when the workload config supplies them
    if (!wkld.qpTemplates()->empty()) {
      buildNicQPNMapFromQpTemplates(wkld, nextQpn);
      // Clear qpTemplates after building the maps to reduce result size.
      // The templates are no longer needed after nicQpnPairMap and
      // qpnPortConfigs are built.
      wkld.qpTemplates()->clear();
    } else {
      // Fall back to legacy qpnPairMap
      // Legacy data structure qpnPairMap already has QPNs assigned, so
      // we will build the nicQpnPairMap with these already provided QPNs
      buildNicQPNMapFromLegacy(wkld);
    }
  }
}

void fixupSimCfg(packsim::thrift::Simulation& simCfg, Random& random) {
  fixNicCfg(simCfg);
  // @oss-disable
      // @oss-disable
  // @oss-disable
      // @oss-disable
  for (const auto& w : *simCfg.newWorkloadSchedule()->workloads()) {
    rejectBatchChildNicWeightsPct(w);
  }
  validateAndFixWorkloads(simCfg, random);
  validateChannelQpSources(simCfg);
  // @oss-disable
  const auto isKept =
      findKeptWorkloads(*simCfg.newWorkloadSchedule()->workloads());
  buildQPNMap(*simCfg.newWorkloadSchedule()->workloads());
  uint32_t nextQpn = 0;
  // @oss-disable
  // @oss-disable
  // @oss-disable
      // @oss-disable
  buildNicQPNMap(*simCfg.newWorkloadSchedule()->workloads(), nextQpn);
  renumberRepeatedQpns(*simCfg.newWorkloadSchedule()->workloads(), isKept);
  validateNotifyQpsAreSeparate(*simCfg.newWorkloadSchedule()->workloads());
  fixRankToIdList(simCfg);
  fixChannelNics(*simCfg.newWorkloadSchedule()->workloads());
  warnOfWorkloadsOnFirstNicAlone(*simCfg.newWorkloadSchedule()->workloads());
  warnOfChannelRanksWithOneNicAddress(simCfg);
  // @oss-disable
      // @oss-disable
  // @oss-disable
      // @oss-disable
  checkSimCfg(simCfg);
}

} // namespace packsim
