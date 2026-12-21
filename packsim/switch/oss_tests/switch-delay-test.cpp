/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <memory>

#include <gtest/gtest.h>

#include "packsim/topology/flex-topology.h"
#include "packsim/util/builders.h"

namespace packsim {
namespace {

// Workload node / rank index of the source endpoint.
constexpr uint32_t kSrcRank = 0;
constexpr uint32_t kMsgSizeBytes = 1000;

uint64_t getCompletionTime(
    packsim::thrift::Simulation& simCfg,
    const uint32_t dstRank) {
  Scheduler scheduler;
  SimContext simCtx{&scheduler, 0};

  // Declared before the topology, so that its nodes, which hold pointers to
  // these messages, are destroyed first.
  Message sendMsg{};
  Message receiveMsg{};
  auto flexTopo = std::make_unique<packsim::FlexTopology>(
      &scheduler, &simCtx.random, simCfg);

  auto src = flexTopo->getWorkloadNode(kSrcRank);
  auto dst = flexTopo->getWorkloadNode(dstRank);

  auto srcId = src->getFlexId();
  auto dstId = dst->getFlexId();

  sendMsg.sizeBytes = kMsgSizeBytes;
  sendMsg.connectionMessageId = 0;
  sendMsg.srcRank = kSrcRank;
  sendMsg.dstRank = dstRank;
  sendMsg.srcIdx = srcId;
  sendMsg.dstIdx = dstId;
  // Contexts can run at the same time on different threads, so each node
  // gets its own copy of the message.
  receiveMsg = sendMsg;

  // Each node runs on its own context, and only that context may call
  // into the node.
  src->getSimCtx()->scheduleNow(&WorkloadNode::makeSendRequest, src, &sendMsg);
  dst->getSimCtx()->scheduleNow(
      &WorkloadNode::makeReceiveRequest, dst, &receiveMsg);

  scheduler.run();
  uint64_t runtimeNs = simCtx.nowNs();
  return runtimeNs;
}

TEST(SwitchDelayTests, SwitchDelay) {
  constexpr uint32_t numAccel = 128;
  constexpr uint32_t fastDelay = 100;
  constexpr uint32_t slowDelay = fastDelay * 100;
  auto fastCfg = packsim::buildFourZoneClosConfig(numAccel);
  auto slowCfg = packsim::buildFourZoneClosConfig(numAccel);
  fastCfg.switchConfigMap()->at("RTSW").pipelineDelayNs() = fastDelay;
  slowCfg.switchConfigMap()->at("RTSW").pipelineDelayNs() = slowDelay;
  // The first accelerator of the rack's second host: same rack switch as the
  // source, so the message and its acknowledgement each cross it exactly once.
  const uint32_t dstRank = buildFourZoneClosCliConfig(numAccel).numAccelPerHost;

  auto fastRuntime = getCompletionTime(fastCfg, dstRank);
  auto slowRuntime = getCompletionTime(slowCfg, dstRank);
  uint64_t const delta = slowRuntime - fastRuntime;
  uint64_t const expDelta = 2 * (slowDelay - fastDelay);

  EXPECT_EQ(delta, expDelta);
}

} // namespace
} // namespace packsim
