/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/lsmr/lsmr-qp.h"

#include <stdexcept>
#include <string_view>

#include <fmt/format.h>
#include <folly/lang/Bits.h>
#include <libsoftmetaroce/MetaRoceVerbs.h>

#include "packsim/transport/lsmr/runtime/lsmr-host.h"

namespace packsim::lsmr {

namespace {

Message& checkedMessage(Message* FOLLY_NULLABLE msg) {
  if (msg == nullptr) {
    throw std::invalid_argument("the lsmr transport was handed a null message");
  }
  return *msg;
}

// The opcode of the send-queue work request that carries `msg`. As on the
// RoCE transport, a message marked both a write and a write with immediate is
// a plain write, which consumes no receive at the target.
ibv_wr_opcode sendOpcodeOf(const Message& msg) noexcept {
  if (msg.isRead) {
    return IBV_WR_RDMA_READ;
  }
  if (msg.isWrite) {
    return IBV_WR_RDMA_WRITE;
  }
  if (msg.isWriteImm) {
    return IBV_WR_RDMA_WRITE_WITH_IMM;
  }
  return IBV_WR_SEND;
}

// The name of an opcode sendOpcodeOf returns, for diagnostics.
constexpr std::string_view nameOf(ibv_wr_opcode opcode) noexcept {
  if (opcode == IBV_WR_RDMA_READ) {
    return "RDMA READ";
  }
  if (opcode == IBV_WR_RDMA_WRITE) {
    return "RDMA WRITE";
  }
  if (opcode == IBV_WR_RDMA_WRITE_WITH_IMM) {
    return "RDMA WRITE with immediate data";
  }
  return "SEND";
}

// The scatter-gather entry of `msg` in `region`: its first sizeBytes bytes.
ibv_sge sgeFor(const LsmrRegion& region, const Message& msg) {
  if (msg.sizeBytes > region.lengthBytes) {
    throw std::invalid_argument(
        fmt::format(
            "a {}-byte message exceeds the lsmr transport's maxMessageBytes of "
            "{}; message {}",
            msg.sizeBytes,
            region.lengthBytes,
            msg.toString()));
  }
  // Message::sizeBytes is 32 bits wide, as ibv_sge::length is, so the length is
  // never cut short: braced initialization rejects a narrowing conversion.
  return ibv_sge{
      .addr = region.address, .length = msg.sizeBytes, .lkey = region.lkey};
}

} // namespace

LsmrQp::LsmrQp(const Params& params)
    : Socket(
          &params.transport,
          params.src,
          params.dst,
          params.srcPort,
          params.localQPN,
          params.remoteQPN,
          params.workload),
      host_(params.host),
      qp_(params.qp),
      sendRegion_(params.sendRegion),
      receiveRegion_(params.receiveRegion) {}

void LsmrQp::send(Message* msg) {
  postSendWorkRequest(checkedMessage(msg));
}

void LsmrQp::recv(Message* msg) {
  Message& message = checkedMessage(msg);
  if (message.isRead) {
    postSendWorkRequest(message);
    return;
  }
  ibv_sge sge = sgeFor(receiveRegion_, message);
  ibv_recv_wr wr{};
  wr.wr_id = remember(message, /*isReceive=*/true);
  wr.sg_list = &sge;
  wr.num_sge = message.sizeBytes > 0 ? 1 : 0;
  int result = 0;
  host_.runLsmr([&](libsoftmetaroce::MetaRoceVerbs& verbs) {
    ibv_recv_wr* bad = nullptr;
    result = verbs.ibv_post_recv(&qp_, &wr, &bad);
  });
  if (result != 0) {
    posted_.erase(wr.wr_id);
    throw std::runtime_error(
        fmt::format(
            "lsmr refused a receive on queue pair {} with error {}; message {}",
            getLocalQPN(),
            result,
            message.toString()));
  }
}

void LsmrQp::onCompletion(const ibv_wc& completion) {
  const auto it = posted_.find(completion.wr_id);
  if (it == posted_.end()) {
    throw std::runtime_error(
        fmt::format(
            "lsmr completed work request {} on queue pair {}, which never "
            "posted it",
            completion.wr_id,
            getLocalQPN()));
  }
  const PostedWork work = it->second;
  // The workload may delete the message as soon as it hears of the
  // completion, so the record goes first.
  posted_.erase(it);
  if (completion.status != IBV_WC_SUCCESS) {
    throw std::runtime_error(
        fmt::format(
            "lsmr completed a {} on queue pair {} with status {}; message {}",
            work.isReceive ? std::string_view{"receive"}
                           : nameOf(sendOpcodeOf(*work.msg)),
            getLocalQPN(),
            static_cast<int>(completion.status),
            work.msg->toString()));
  }
  if (work.isReceive) {
    if ((completion.wc_flags & IBV_WC_WITH_IMM) != 0) {
      work.msg->writeImmData = folly::Endian::big(completion.imm_data);
    }
    onMessageReceived(work.msg);
    return;
  }
  simCtx_->dataRcvd += work.msg->sizeBytes;
  onMessageAcked(work.msg);
}

void LsmrQp::postSendWorkRequest(Message& msg) {
  const ibv_wr_opcode opcode = sendOpcodeOf(msg);
  // lsmr refuses a plain WRITE with nothing to write.
  if (opcode == IBV_WR_RDMA_WRITE && msg.sizeBytes == 0) {
    throw std::invalid_argument(
        fmt::format(
            "the lsmr transport does not carry a zero-byte RDMA WRITE; "
            "message {}",
            msg.toString()));
  }
  // The message is checked against this NIC's region only: a READ's data lands
  // in the receive region, and every other message is read from the send
  // region. The peer's lsmr checks the peer's own region, which is as large
  // when both NICs set the same maxMessageBytes, and refuses a message that
  // does not fit it; the error completion that follows stops the run.
  ibv_sge sge =
      sgeFor(opcode == IBV_WR_RDMA_READ ? receiveRegion_ : sendRegion_, msg);
  ibv_send_wr wr{};
  wr.wr_id = remember(msg, /*isReceive=*/false);
  wr.sg_list = &sge;
  wr.num_sge = msg.sizeBytes > 0 ? 1 : 0;
  wr.opcode = opcode;
  if (opcode != IBV_WR_SEND) {
    wr.wr.rdma.remote_addr = kWireRemoteAddr;
    wr.wr.rdma.rkey = kWireRemoteKey;
  }
  if (opcode == IBV_WR_RDMA_WRITE_WITH_IMM) {
    // Verbs carries immediate data in network byte order.
    wr.imm_data = folly::Endian::big(msg.writeImmData);
  }
  int result = 0;
  host_.runLsmr([&](libsoftmetaroce::MetaRoceVerbs& verbs) {
    ibv_send_wr* bad = nullptr;
    result = verbs.ibv_post_send(&qp_, &wr, &bad);
  });
  if (result != 0) {
    posted_.erase(wr.wr_id);
    throw std::runtime_error(
        fmt::format(
            "lsmr refused a {} on queue pair {} with error {}; message {}",
            nameOf(opcode),
            getLocalQPN(),
            result,
            msg.toString()));
  }
}

uint64_t LsmrQp::remember(Message& msg, bool isReceive) {
  const uint64_t id = nextWorkRequestId_++;
  posted_.try_emplace(id, &msg, isReceive);
  return id;
}

} // namespace packsim::lsmr
