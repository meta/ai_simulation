/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/workloads/parallel_qp/channel.h"

#include <algorithm>
#include <cstddef>
#include <iterator>
#include <memory>
#include <stdexcept>
#include <utility>

#include <fmt/format.h>
#include <folly/ConstexprMath.h>
#include <folly/Conv.h>
#include <folly/container/F14Map.h>
#include <folly/container/HeterogeneousAccess.h>
#include <folly/container/MapUtil.h>
#include <folly/logging/LogStreamProcessor.h>
#include <folly/logging/xlog.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/workload_constants.h"
#include "packsim/if/gen-cpp2/workload_types.h"
#include "packsim/kernel/device-id.h"
#include "packsim/transport/transport.h"
#include "packsim/workloads/parallel_qp/params.h"

namespace packsim {

namespace {

// The NIC weights of a rank pair add up to this many percent.
constexpr uint64_t kTotalNicWeightPct =
    workload::thrift::workload_constants::kTotalNicWeightPct();
// A NIC's share of a step is rounded up to a multiple of this many bytes,
// then capped at what is left of the step, and the last NIC takes the rest,
// as each device's share of a request is in NCCL's net_ib
// (IB_WRITE_CHUNK_ALIGNMENT, transport/net_ib/p2p.cc).
constexpr uint64_t kNicShareAlignmentBytes = 128;

// The bytes of a step of `stepBytes` that a NIC weighing `weightPct` percent
// carries before they are capped at what is left of the step: net_ib's
// DIVUP(DIVUP(size * weight, 100 * qpsPerDev), 128) * 128 with one QP per
// device (transport/net_ib/p2p.cc).
uint64_t getNicShareBytes(const uint64_t stepBytes, const uint32_t weightPct) {
  const uint64_t shareBytes =
      (stepBytes * weightPct + kTotalNicWeightPct - 1) / kTotalNicWeightPct;
  return (shareBytes + kNicShareAlignmentBytes - 1) / kNicShareAlignmentBytes *
      kNicShareAlignmentBytes;
}

} // namespace

Channel::Channel(
    ChannelParams const& params,
    std::vector<packsim::workload::thrift::QPNPair> qpList)
    : messageSizeBytes_(params.messageSizeBytes),
      numQPsPerChannel_(params.numQPsPerChannel),
      qpList_(std::move(qpList)),
      rankToIdList_(params.rankToIdList),
      workloadId_(params.workloadId),
      workload_(params.workload),
      smcb_(params.smcb),
      rmcb_(params.rmcb) {}

void Channel::send(
    const uint32_t fromRank,
    const uint32_t toRank,
    const uint32_t sizeBytes,
    const uint32_t chunkId,
    const uint32_t channelId,
    const uint64_t sendDelayNs,
    const bool writeImm,
    const bool write,
    const uint32_t writeImmData) {
  setSendCompleted(false);

  const auto plan = planTransfer(fromRank, toRank, sizeBytes);
  numSendsExpected_ = folly::to<uint32_t>(plan.pieces.size());
  numChunksSent_ = 0;

  // Nothing is dispatched, so no ack will ever arrive to raise the flag.
  if (numSendsExpected_ == 0) {
    setSendCompleted(true);
    return;
  }

  for (const auto& piece : plan.pieces) {
    const auto& qpnPair = qpList_.at(piece.qpNum);
    qpSendMessageQueue_[std::make_pair(*qpnPair.local(), *qpnPair.remote())]
        .emplace_back(piece.sizeBytes);
  }

  for (auto& i : qpSendMessageQueue_) {
    if (!i.second.empty()) {
      const uint32_t nicIdx = getQpNum(i.first) % plan.numNics;
      auto msg = buildMessage(
          fromRank,
          toRank,
          chunkId,
          channelId,
          /*endpointId=*/nicIdx,
          /*dstEndpointId=*/nicIdx,
          sendDelayNs,
          writeImm,
          write,
          writeImmData,
          /*isSend=*/true,
          i.second.front(),
          i.first.first,
          i.first.second);
      i.second.pop_front();

      sendWithQPN(msg.get());

      const auto qp = std::make_pair(msg->localQPN, msg->remoteQPN);
      sendMsgs_[qp].emplace_back(std::move(msg));
    }
  }
}

Channel::TransferPlan Channel::planTransfer(
    const uint32_t fromRank,
    const uint32_t toRank,
    const uint32_t sizeBytes) const {
  TransferPlan plan{.numNics = getNumNics(fromRank, toRank), .pieces = {}};
  const auto weightsPct = getNicWeightsPct(fromRank, toRank, plan.numNics);
  const uint64_t stepBytes = uint64_t{plan.numNics} * messageSizeBytes_;
  plan.pieces.reserve((sizeBytes + stepBytes - 1) / stepBytes * plan.numNics);
  uint32_t pieceIdx = 0;
  for (uint64_t stepStart = 0; stepStart < sizeBytes; stepStart += stepBytes) {
    const uint64_t thisStepBytes =
        std::min<uint64_t>(stepBytes, sizeBytes - stepStart);
    uint64_t leftBytes = thisStepBytes;
    for (uint32_t nicIdx = 0; nicIdx < plan.numNics; ++nicIdx, ++pieceIdx) {
      const uint64_t shareBytes = nicIdx + 1 == plan.numNics
          ? leftBytes
          : std::min(
                leftBytes,
                getNicShareBytes(thisStepBytes, weightsPct.at(nicIdx)));
      leftBytes -= shareBytes;
      if (shareBytes > 0) {
        plan.pieces.emplace_back(
            pieceIdx % numQPsPerChannel_, folly::to<uint32_t>(shareBytes));
      }
    }
  }
  return plan;
}

uint32_t Channel::getNumNics(const uint32_t fromRank, const uint32_t toRank)
    const {
  if (!rankToIdList_.contains(fromRank)) {
    XLOGF(FATAL, "Rank {} not found in rankToIdList", fromRank);
  } else if (!rankToIdList_.contains(toRank)) {
    XLOGF(FATAL, "Rank {} not found in rankToIdList", toRank);
  }
  const size_t numNics = rankToIdList_.at(fromRank).size();
  const size_t peerNumNics = rankToIdList_.at(toRank).size();
  if (numNics != peerNumNics || numNics == 0) {
    throw std::invalid_argument(
        fmt::format(
            "Workload {}: rank {} has {} NIC addresses in rankToIdList and "
            "rank {} has {}, but a channel needs at least one, the same "
            "number at both ranks",
            workloadId_,
            fromRank,
            numNics,
            toRank,
            peerNumNics));
  }
  return folly::to<uint32_t>(numNics);
}

std::vector<uint32_t> Channel::getNicWeightsPct(
    const uint32_t fromRank,
    const uint32_t toRank,
    const uint32_t numNics) const {
  const auto* const pairWeightsPct = workload_ == nullptr
      ? nullptr
      : folly::get_ptr(*workload_->nicWeightsPctMap(), fromRank, toRank);
  if (pairWeightsPct == nullptr) {
    std::vector<uint32_t> weightsPct(numNics, kTotalNicWeightPct / numNics);
    weightsPct.back() += kTotalNicWeightPct % numNics;
    return weightsPct;
  }
  std::vector<uint32_t> weightsPct;
  weightsPct.reserve(pairWeightsPct->size());
  for (const int16_t weightPct : *pairWeightsPct) {
    weightsPct.emplace_back(folly::to<uint32_t>(weightPct));
  }
  return weightsPct;
}

uint32_t Channel::getQpNum(const std::pair<uint32_t, uint32_t>& qpnPair) const {
  const auto it =
      std::find_if(qpList_.begin(), qpList_.end(), [&](const auto& qp) {
        return *qp.local() == qpnPair.first && *qp.remote() == qpnPair.second;
      });
  return folly::to<uint32_t>(std::distance(qpList_.begin(), it));
}

void Channel::requestAcked(Message* msg) {
  numChunksSent_++;
  if (numChunksSent_ == numSendsExpected_) {
    setSendCompleted(true);
    return;
  }

  auto qp = std::make_pair(msg->localQPN, msg->remoteQPN);
  if (qpSendMessageQueue_[qp].empty()) {
    return;
  }
  auto newMsg = buildMessage(
      msg->srcRank,
      msg->dstRank,
      msg->connectionMessageId,
      msg->channelID,
      msg->endpointId,
      msg->dstEndpointId,
      msg->sendDelayNs,
      msg->isWriteImm,
      msg->isWrite,
      msg->writeImmData,
      /*isSend=*/true,
      qpSendMessageQueue_[qp].front(),
      msg->localQPN,
      msg->remoteQPN);

  qpSendMessageQueue_[qp].pop_front();
  sendWithQPN(newMsg.get());
  sendMsgs_[qp].emplace_back(std::move(newMsg));
}

void Channel::requestAckedCleanup(Message* msg) {
  const auto chunkId = msg->connectionMessageId;
  const auto dstRank = msg->dstRank;
  auto& msgQueue = sendMsgs_.at(std::make_pair(msg->localQPN, msg->remoteQPN));
  if (msgQueue.empty()) {
    throw std::runtime_error(
        fmt::format(
            "Channel received CQE for chunk {} to {}, but no chunk is outstanding",
            chunkId,
            dstRank));
  }
  const auto& expMsg = msgQueue.front();
  if (expMsg->connectionMessageId != chunkId) {
    throw std::runtime_error(
        fmt::format(
            "Channel received CQE for chunk {} to {}, expected {}",
            chunkId,
            dstRank,
            expMsg->connectionMessageId));
  }
  msgQueue.pop_front();
}

void Channel::requestReceived(Message* /* msg */) {
  numChunksReceived_++;

  if (numChunksReceived_ == numReceivesExpected_) {
    numChunksReceived_ = 0;
    setRecvCompleted(true);
  }
}

void Channel::requestReceivedCleanup(Message* msg) {
  const auto chunkId = msg->connectionMessageId;
  const auto srcRank = msg->srcRank;
  auto& msgQueue = recvMsgs_.at(std::make_pair(msg->localQPN, msg->remoteQPN));
  if (msgQueue.empty()) {
    throw std::runtime_error(
        fmt::format(
            "Channel received chunk {} from {}, but no receive is outstanding",
            chunkId,
            srcRank));
  }
  const auto& expMsg = msgQueue.front();
  if (expMsg->connectionMessageId != chunkId) {
    throw std::runtime_error(
        fmt::format(
            "Channel received chunk {} from {}, expected {}",
            chunkId,
            srcRank,
            expMsg->connectionMessageId));
  }
  msgQueue.pop_front();
}

std::unique_ptr<Message> Channel::buildMessage(
    const uint32_t fromRank,
    const uint32_t toRank,
    const uint32_t chunkId,
    const uint32_t channelId,
    const uint32_t endpointId,
    const uint32_t dstEndpointId,
    const uint64_t sendDelayNs,
    const bool writeImm,
    const bool write,
    const uint32_t writeImmData,
    const bool isSend,
    const uint32_t sizeBytes,
    const uint32_t localQPN,
    const uint32_t remoteQPN) const {
  if (!rankToIdList_.contains(fromRank)) {
    XLOGF(FATAL, "Rank {} not found in rankToIdList", fromRank);
  } else if (!rankToIdList_.contains(toRank)) {
    XLOGF(FATAL, "Rank {} not found in rankToIdList", toRank);
  }
  auto msg = std::make_unique<Message>();
  msg->connectionMessageId = chunkId;
  msg->srcRank = fromRank;
  msg->dstRank = toRank;
  msg->srcIdx = FlexDeviceId(rankToIdList_.at(fromRank).at(endpointId));
  msg->dstIdx = FlexDeviceId(rankToIdList_.at(toRank).at(dstEndpointId));
  msg->send = isSend;
  msg->recv = !isSend;
  msg->workloadId = workloadId_;
  msg->iteration = iteration_;
  msg->workload = workload_;
  msg->endpointId = endpointId;
  msg->dstEndpointId = dstEndpointId;
  msg->sendDelayNs = sendDelayNs;
  msg->isWriteImm = writeImm;
  msg->isWrite = write;
  msg->writeImmData = writeImmData;
  // @oss-disable
      // @oss-disable
    // @oss-disable
    // @oss-disable
  // @oss-disable
  // @oss-disable
      // @oss-disable
  msg->channelID = channelId;
  msg->sizeBytes = sizeBytes;
  msg->localQPN = localQPN;
  msg->remoteQPN = remoteQPN;
  return msg;
}

void Channel::sendWithQPN(Message* msg) {
  smcb_(msg);
}

void Channel::recv(
    const uint32_t fromRank,
    const uint32_t toRank,
    const uint32_t sizeBytes,
    const uint32_t chunkId,
    const uint32_t channelId,
    const uint64_t sendDelayNs) {
  setRecvCompleted(false);

  numChunksReceived_ = 0;
  const auto plan = planTransfer(fromRank, toRank, sizeBytes);
  numReceivesExpected_ = folly::to<uint32_t>(plan.pieces.size());

  // Nothing is posted, so no completion will ever arrive to raise the flag.
  if (numReceivesExpected_ == 0) {
    setRecvCompleted(true);
    return;
  }

  for (const auto& piece : plan.pieces) {
    const auto& qpnPair = qpList_.at(piece.qpNum);
    const uint32_t nicIdx = piece.qpNum % plan.numNics;
    auto msg = buildMessage(
        fromRank,
        toRank,
        chunkId,
        channelId,
        /*endpointId=*/nicIdx,
        /*dstEndpointId=*/nicIdx,
        sendDelayNs,
        /*writeImm=*/false,
        /*write=*/false,
        0,
        /*isSend=*/false,
        piece.sizeBytes,
        *qpnPair.local(),
        *qpnPair.remote());

    recvWithQPN(msg.get());

    const auto qp = std::make_pair(*qpnPair.local(), *qpnPair.remote());
    recvMsgs_[qp].emplace_back(std::move(msg));
  }
}

void Channel::recvWithQPN(Message* msg) {
  rmcb_(msg);
}

void Channel::setSendCompleted(const bool isCompleted) {
  isSendCompleted_ = isCompleted;
}

bool Channel::hasSendCompleted() const noexcept {
  return isSendCompleted_;
}

void Channel::setRecvCompleted(const bool isCompleted) {
  isRecvCompleted_ = isCompleted;
}

bool Channel::hasRecvCompleted() const noexcept {
  return isRecvCompleted_;
}

} // namespace packsim
