/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <algorithm>
#include <cstdint>

#include <folly/CppAttributes.h>
#include <folly/container/F14Map.h>
#include <infiniband/verbs.h>

#include "packsim/if/gen-cpp2/workload_types.h"
#include "packsim/kernel/device-id.h"
#include "packsim/packet/ptr/PacketPtr.h"
#include "packsim/transport/lsmr/lsmr-region.h"
#include "packsim/transport/transport.h"

namespace packsim::lsmr {

class LsmrHost;

/**
 * The PackSim socket of one lsmr queue pair. It posts each message the
 * workload hands it as a work request on the queue pair, and reports each
 * completion lsmr returns for it: a completed SEND, RDMA WRITE or RDMA READ as
 * acknowledged, a completed receive as received. A message's bytes count as
 * received data once, when the message completes at the side that posted the
 * SEND, WRITE or READ.
 *
 * Message contents are never simulated, so every work request names the start
 * of a region: a SEND or WRITE reads from the host's send region, and a
 * receive or the data of a READ lands in its receive region. An RDMA WRITE or
 * READ addresses the peer's memory at kWireRemoteAddr with kWireRemoteKey,
 * which the peer's transport replaces with the address and key of its receive
 * region for a WRITE and of its send region for a READ.
 *
 * Example usage:
 *
 *      Socket* qp = transport.findOrMakeSocket(peer, localQpn, remoteQpn);
 *      qp->recv(receiveMessage); // posts a receive, or an RDMA READ
 *      qp->send(sendMessage);    // posts a SEND or an RDMA WRITE
 *
 * NOTE: Not thread-safe. Use a queue pair only from events on its transport's
 * context.
 */
class LsmrQp final : public Socket {
 public:
  // The remote address and key that every RDMA WRITE and READ carries on the
  // wire for the start of the target's region. The target's transport
  // replaces both, so any value but 0 serves: lsmr logs a warning for every
  // frame that carries bytes and names address 0 or key 0.
  static constexpr uint64_t kWireRemoteAddr = 4096;
  static constexpr uint32_t kWireRemoteKey = 1;

  // Everything a queue pair needs at construction.
  struct Params {
    // The transport that owns the socket.
    Transport& transport;
    FlexDeviceId src;
    FlexDeviceId dst;
    // The source port PackSim numbers the socket with. The transport's frames
    // carry the source ports of lsmr's own sockets instead.
    uint16_t srcPort{0};
    // The PackSim queue pair numbers of this side and of the peer.
    uint32_t localQPN{0};
    uint32_t remoteQPN{0};
    // The workload that created the socket, or null for a socket made when a
    // peer's frame arrived first.
    const packsim::workload::thrift::Workload* FOLLY_NULLABLE workload{nullptr};
    // The host whose lsmr instance owns `qp`, and the queue pair, already in
    // RTS and addressed to the peer.
    LsmrHost& host;
    ibv_qp& qp;
    LsmrRegion sendRegion;
    LsmrRegion receiveRegion;
  };

  /**
   * @param params    The queue pair's identity, its lsmr queue pair and the
   *                  regions its work requests name.
   */
  explicit LsmrQp(const Params& params);

  /**
   * Posts `msg` as an RDMA READ if `isRead` is set, an RDMA WRITE if `isWrite`
   * is set, an RDMA WRITE with immediate data if only `isWriteImm` is set, and
   * a SEND otherwise.
   *
   * @param msg    The message, which the workload keeps alive until it is
   *               reported acknowledged.
   *
   * @throw        std::invalid_argument for a null message, a zero-byte RDMA
   *               WRITE, or a message larger than the region it names, and
   *               std::runtime_error if lsmr refuses the work request.
   */
  void send(Message* msg) override;

  /**
   * Posts `msg` as an RDMA READ if `isRead` is set, and as a receive otherwise.
   * A receive completed by an RDMA WRITE with immediate data stores the
   * immediate value in the message's `writeImmData`.
   *
   * @param msg    The message, which the workload keeps alive until it is
   *               reported acknowledged (a READ) or received.
   *
   * @throw        std::invalid_argument for a null message or a message larger
   *               than the receive region, and std::runtime_error if lsmr
   *               refuses the work request.
   */
  void recv(Message* msg) override;

  // The transport handles every frame; a queue pair sees only work requests
  // and their completions.
  void onPacketSent(const PacketPtr& /* pkt */) override {}
  void onPacketRcvd(const PacketPtr& /* pkt */) override {}
  void onPacketWrittenToMemory(const PacketPtr& /* pkt */) override {}

  /**
   * Reports the completion of a work request this queue pair posted.
   *
   * @param completion    The completion lsmr returned.
   *
   * @throw               std::runtime_error for a work request this queue
   *                      pair has no record of, or a completion with an error
   *                      status.
   */
  void onCompletion(const ibv_wc& completion);

  // Get the queue pair number lsmr assigned, with its tag bits.
  [[nodiscard]] uint32_t getLsmrQpNum() const noexcept {
    return qp_.qp_num;
  }

  // Whether a work request posted on the send queue has not completed yet.
  // Posted receives do not count: workloads post receives ahead, and some,
  // such as those on notify queue pairs, are never used.
  [[nodiscard]] bool hasOutstandingSendWork() const noexcept {
    return std::any_of(posted_.begin(), posted_.end(), [](const auto& entry) {
      return !entry.second.isReceive;
    });
  }

 private:
  // A posted work request whose completion has not arrived.
  struct PostedWork {
    Message* FOLLY_NONNULL msg;
    bool isReceive{false};
  };

  void postSendWorkRequest(Message& msg);
  uint64_t remember(Message& msg, bool isReceive);

  LsmrHost& host_;
  ibv_qp& qp_;
  const LsmrRegion sendRegion_;
  const LsmrRegion receiveRegion_;
  // Keyed by work request id. Iterated only to test a property, so its
  // unspecified order never shows.
  folly::F14FastMap<uint64_t, PostedWork> posted_;
  uint64_t nextWorkRequestId_{0};
};

} // namespace packsim::lsmr
