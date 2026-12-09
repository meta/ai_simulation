/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <deque>
#include <iterator>
#include <list>
#include <map>
#include <memory>
#include <utility>
#include <vector>

#include <folly/container/F14Map.h>
#include <folly/lang/Hint.h>

#include "packsim/if/gen-cpp2/workload_types.h"
#include "packsim/transport/transport.h"
#include "packsim/workloads/parallel_qp/params.h"

namespace packsim {

class Channel {
 private:
  const uint32_t messageSizeBytes_{1024 * 1024};
  const uint32_t numQPsPerChannel_{0};
  bool isSendCompleted_{true};
  bool isRecvCompleted_{true};

  // maintain a list of messages to be sent for each QP
  folly::F14FastMap<
      std::pair<uint32_t /* local QP */, uint32_t /* remote QP */>,
      std::list<uint32_t /* message size bytes */>>
      qpSendMessageQueue_;

  uint32_t numSendsExpected_{0};
  uint32_t numChunksSent_{0};
  uint32_t numChunksReceived_{0};
  uint32_t numReceivesExpected_{0};

  const std::vector<packsim::workload::thrift::QPNPair> qpList_;
  // The workload's rank-to-device list, which must outlive this channel as
  // `workload_` must.
  const std::map<uint32_t, std::vector<std::vector<uint32_t>>>& rankToIdList_;
  const uint32_t workloadId_;
  uint32_t iteration_{1};
  const packsim::workload::thrift::Workload* workload_;
  const ChannelParams::SubmitMessageFn& smcb_;
  const ChannelParams::SubmitMessageFn& rmcb_;

  // A message a transfer is cut into: the index in qpList_ of the QP it takes,
  // whose NIC carries it, and its size.
  struct Piece {
    uint32_t qpNum;
    uint32_t sizeBytes;
  };

  // How a transfer is cut: the number of NICs each rank has, so that QP q
  // uses NIC q % numNics, and the pieces in the order they are queued.
  struct TransferPlan {
    uint32_t numNics;
    std::vector<Piece> pieces;
  };

  void setSendCompleted(bool isCompleted);
  void setRecvCompleted(bool isCompleted);

  /**
   * Cut a transfer between two ranks into pieces, as NCCL's net_ib splits its
   * requests over the devices of a merged NIC. Every numNics pieces form a
   * step of numNics * messageSizeBytes_, the last step taking what is left,
   * and the k-th piece of a step goes on NIC k, its share being set by
   * Workload.nicWeightsPctMap. Piece i takes QP i % numQPsPerChannel_, which
   * is on NIC k when numNics divides numQPsPerChannel_. A piece of 0 bytes is
   * left out.
   *
   * @param fromRank   The rank that sends the data.
   * @param toRank     The rank that receives it.
   * @param sizeBytes  The size of the transfer.
   *
   * @return           The plan, the same at both ranks.
   * @throw            std::invalid_argument as getNumNics does.
   */
  TransferPlan
  planTransfer(uint32_t fromRank, uint32_t toRank, uint32_t sizeBytes) const;

  /**
   * The number of NIC addresses each of two ranks has in rankToIdList.
   *
   * @param fromRank  One rank of a channel.
   * @param toRank    The other.
   *
   * @return          Their common number of NIC addresses.
   * @throw           std::invalid_argument if the ranks have different
   *                  numbers of NIC addresses, or none.
   */
  uint32_t getNumNics(uint32_t fromRank, uint32_t toRank) const;

  /**
   * The share of each NIC in the transfers from one rank to another, in
   * percent: the rank pair's Workload.nicWeightsPctMap entry, or else an even
   * split, 100 / numNics per NIC, the last NIC also taking what that leaves of
   * 100.
   *
   * @param fromRank  The rank that sends the data.
   * @param toRank    The rank that receives it.
   * @param numNics   The number of NICs of each rank.
   *
   * @return          One weight per NIC, by NIC index.
   */
  std::vector<uint32_t>
  getNicWeightsPct(uint32_t fromRank, uint32_t toRank, uint32_t numNics) const;

  /**
   * The index in qpList_ of the QP with these local and remote QPNs.
   *
   * @param qpnPair  The local and remote QPN of a QP of qpList_; every caller
   *                 takes it from qpList_.
   *
   * @return         Its index in qpList_.
   */
  uint32_t getQpNum(const std::pair<uint32_t, uint32_t>& qpnPair) const;

  std::unique_ptr<Message> buildMessage(
      uint32_t fromRank,
      uint32_t toRank,
      uint32_t chunkId,
      uint32_t channelId,
      uint32_t endpointId,
      uint32_t dstEndpointId,
      uint64_t sendDelayNs,
      bool writeImm,
      bool write,
      uint32_t writeImmData,
      bool isSend,
      uint32_t sizeBytes,
      uint32_t localQPN,
      uint32_t remoteQPN) const;

  // Messages in flight to (send) and from (recv) this channel's one peer rank,
  // keyed by QP pair. `ChannelManager` routes every message exchanged with a
  // peer to that peer's channels.
  std::map<
      std::pair<uint32_t /* local QP */, uint32_t /* remote QP */>,
      std::deque<std::unique_ptr<Message>>>
      sendMsgs_;
  std::map<
      std::pair<uint32_t /* local QP */, uint32_t /* remote QP */>,
      std::deque<std::unique_ptr<Message>>>
      recvMsgs_;

 public:
  Channel(
      ChannelParams const& params,
      std::vector<packsim::workload::thrift::QPNPair> qpList);

  // Stamp `iter` on the messages this channel creates from now on.
  void setIteration(uint32_t iter) noexcept {
    iteration_ = iter;
  }

  /**
   * Send a transfer to toRank as the pieces planTransfer cuts it into. Each QP
   * sends its first piece at once and the next one when the previous is
   * acknowledged, on the NIC the QP uses at both ranks.
   *
   * @param fromRank      The rank of this channel.
   * @param toRank        The peer rank.
   * @param sizeBytes     The size of the transfer.
   * @param chunkId       The connection message id of every piece.
   * @param channelId     The index of this channel.
   * @param sendDelayNs   The send delay of every piece.
   * @param writeImm      Whether the pieces are RDMA WRITEs with immediate.
   * @param write         Whether the pieces are RDMA WRITEs.
   * @param writeImmData  The immediate data of every piece.
   *
   * @throw               std::invalid_argument as planTransfer does.
   */
  void send(
      uint32_t fromRank,
      uint32_t toRank,
      uint32_t sizeBytes,
      uint32_t chunkId,
      uint32_t channelId,
      uint64_t sendDelayNs,
      bool writeImm,
      bool write,
      uint32_t writeImmData);

  /**
   * Post a receive for each piece of a transfer from fromRank, cut as the
   * sender cuts it (see planTransfer), all at once.
   *
   * @param fromRank     The peer rank.
   * @param toRank       The rank of this channel.
   * @param sizeBytes    The size of the transfer.
   * @param chunkId      The connection message id of every piece.
   * @param channelId    The index of this channel.
   * @param sendDelayNs  The send delay of every receive.
   *
   * @throw              std::invalid_argument as planTransfer does.
   */
  void recv(
      uint32_t fromRank,
      uint32_t toRank,
      uint32_t sizeBytes,
      uint32_t chunkId,
      uint32_t channelId,
      uint64_t sendDelayNs = 0);

  void sendWithQPN(Message* msg);
  void recvWithQPN(Message* msg);
  void requestAcked(Message* msg);
  void requestAckedCleanup(Message* msg);
  void requestReceived(Message* msg);
  void requestReceivedCleanup(Message* msg);
  bool hasSendCompleted() const noexcept;
  bool hasRecvCompleted() const noexcept;
};

} // namespace packsim
