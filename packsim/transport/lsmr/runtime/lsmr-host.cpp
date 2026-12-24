/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/lsmr/runtime/lsmr-host.h"

#include <algorithm>
#include <chrono>
#include <iterator>
#include <optional>
#include <stdexcept>
#include <utility>

#include <fmt/format.h>
#include <folly/IPAddress.h>
#include <folly/ScopeGuard.h>
#include <folly/logging/xlog.h>
#include <libsoftmetaroce/Constants.h>
#include <libsoftmetaroce/IngressPacket.h>
#include <libsoftmetaroce/Sender.h>
#include <libsoftmetaroce/SourcePortCounter.h>
#include <libsoftmetaroce/WireChannelFactory.h>

#include "packsim/transport/lsmr/runtime/sim-clock-source.h"
#include "packsim/transport/lsmr/runtime/sim-datagram-socket.h"

namespace packsim::lsmr {

namespace {

// lsmr's completion queues hold the most completions lsmr allows. The host
// polls after every call into lsmr, so a queue holds only what one call
// completes.
constexpr int kCompletionQueueEntries =
    static_cast<int>(libsoftmetaroce::kMaxCqEntries);
// The depth of each queue pair's send queue and of its receive queue: half the
// completion queue each, so that a call that completes every work request of a
// queue pair still fits it.
constexpr uint32_t kQueueDepth = libsoftmetaroce::kMaxCqEntries / 2;

std::vector<ibv_gid_entry> makeGidTable(
    const std::vector<folly::IPAddressV6>& addresses) {
  std::vector<ibv_gid_entry> gidTable;
  gidTable.reserve(addresses.size());
  for (const folly::IPAddressV6& address : addresses) {
    gidTable.emplace_back(SimDatagramSocket::makeGidEntry(address));
  }
  return gidTable;
}

} // namespace

LsmrHost::LsmrHost(
    SimContext& ctx,
    std::vector<folly::IPAddressV6> addresses,
    OutputQueueConfig queueConfig,
    SendFrameFn sendFrameFn,
    OnCompletionCallback onCompletion)
    : ctx_(ctx),
      addresses_(std::move(addresses)),
      gidEntries_(makeGidTable(addresses_)),
      sendFrameFn_(std::move(sendFrameFn)),
      onCompletion_(std::move(onCompletion)),
      timer_(ctx, [this](folly::FunctionRef<void()> expiry) {
        runLsmr([&](libsoftmetaroce::MetaRoceVerbs&) { expiry(); });
      }) {
  if (addresses_.empty()) {
    throw std::invalid_argument("an lsmr host needs at least one address");
  }
  if (addresses_.size() > libsoftmetaroce::kMaxPorts) {
    throw std::invalid_argument(
        fmt::format(
            "an lsmr host has at most {} addresses, the most port pairs an "
            "lsmr queue pair holds, not {}",
            libsoftmetaroce::kMaxPorts,
            addresses_.size()));
  }
  if (queueConfig.dataLimit == 0) {
    throw std::invalid_argument(
        "an lsmr host needs an output queue packet limit of at least 1");
  }
  if (queueConfig.ackLimit == 0) {
    throw std::invalid_argument(
        "an lsmr host needs an ACK output queue packet limit of at least 1");
  }
  outputQueues_[kDataOutputQueue].limit = queueConfig.dataLimit;
  outputQueues_[kDataOutputQueue].minInterval = queueConfig.minDataInterval;
  outputQueues_[kAckOutputQueue].limit = queueConfig.ackLimit;
  SimClockSource::install();
  const SimClockSource::Scope scope(ctx_);
  // The caller reports readiness by address order, including when an AV uses
  // only a subset of the host's GIDs.
  std::vector<std::optional<uint8_t>> localApsBitsByGid(gidEntries_.size());
  for (size_t index = 0; index < localApsBitsByGid.size(); ++index) {
    localApsBitsByGid[index] = static_cast<uint8_t>(index);
  }
  verbs_ = std::make_unique<libsoftmetaroce::MetaRoceVerbs>(
      libsoftmetaroce::VerbsRuntime{
          .timer = &timer_,
          .executor = folly::getKeepAliveToken(executor_),
          .watchdogClock =
              [&ctx = ctx_] {
                return std::chrono::steady_clock::time_point(
                    std::chrono::nanoseconds(ctx.now().getNs()));
              },
          .gidTable = gidEntries_,
          .localApsBitsByGid = std::move(localApsBitsByGid),
          .socketMaker =
              [this](folly::EventBase* /* evb */) { return makeLsmrSocket(); },
          .receiveLoops = libsoftmetaroce::ReceiveLoops::OMIT,
          .waitToSend =
              [this] { return waitToSend(outputQueues_[kDataOutputQueue]); },
          .waitToSendAck =
              [this] { return waitToSend(outputQueues_[kAckOutputQueue]); },
      });
  try {
    cq_ = verbs_->ibv_create_cq(
        &deviceContext_, kCompletionQueueEntries, nullptr, nullptr, 0);
    pd_ = verbs_->ibv_alloc_pd(&deviceContext_);
    if (cq_ == nullptr || pd_ == nullptr) {
      throw std::runtime_error(
          "lsmr refused to create a host's completion queue or protection "
          "domain");
    }
    receiveChannels_ = makeReceiveChannels();
    // lsmr's send loops start here and wait for a frame: no queue pair
    // exists yet, so the send-frame function is not called.
    executor_.drain();
  } catch (...) {
    // The destructor does not run for a constructor that throws.
    shutDownLsmr();
    throw;
  }
}

LsmrHost::~LsmrHost() {
  const SimClockSource::Scope scope(ctx_);
  shutDownLsmr();
}

void LsmrHost::shutDownLsmr() {
  // lsmr requires delivery to end before a queue pair or the instance is
  // destroyed.
  receiveChannels_.clear();
  isShuttingDown_ = true;
  for (OutputQueue& queue : outputQueues_) {
    queue.intervalEvent.cancel();
    queue.room.post();
    queue.intervalEnded.post();
  }
  // Waking both waiters above makes pending waitToSend() calls return false
  // so destroying the queue pairs and verbs instance can drain both send
  // loops. No event will drain the executor any more.
  executor_.release();
  for (ibv_qp* qp : qps_) {
    if (verbs_->ibv_destroy_qp(qp) != 0) {
      XLOGF(
          ERR,
          "lsmr failed to destroy a queue pair of host {}",
          addresses_.front().str());
    }
  }
  for (ibv_mr* mr : mrs_) {
    if (verbs_->ibv_dereg_mr(mr) != 0) {
      XLOGF(
          ERR,
          "lsmr failed to deregister a memory region of host {}",
          addresses_.front().str());
    }
  }
  // A host whose constructor failed may lack either object.
  const bool isPdFreed = pd_ == nullptr || verbs_->ibv_dealloc_pd(pd_) == 0;
  const bool isCqFreed = cq_ == nullptr || verbs_->ibv_destroy_cq(cq_) == 0;
  if (!isPdFreed || !isCqFreed) {
    XLOGF(
        ERR,
        "lsmr failed to free the verbs objects of host {}",
        addresses_.front().str());
  }
  // Destroying the instance shuts its arbiters down, which ends any send loop
  // that waits for a frame.
  verbs_.reset();
}

void LsmrHost::runLsmr(
    folly::FunctionRef<void(libsoftmetaroce::MetaRoceVerbs&)> call) {
  XCHECK(!isSendingFrame_)
      << "the send-frame function called back into lsmr host "
      << addresses_.front().str();
  const SimClockSource::Scope scope(ctx_);
  call(*verbs_);
  executor_.drain();
  rethrowSendError();
  pollCompletions();
}

void LsmrHost::deliver(
    std::unique_ptr<libsoftmetaroce::Packet> packet,
    const folly::SocketAddress& source,
    const folly::IPAddressV6& localAddress,
    uint8_t tos) {
  const auto address = std::ranges::find(addresses_, localAddress);
  if (address == addresses_.end()) {
    throw std::invalid_argument(
        fmt::format(
            "{} is not an address of lsmr host {}",
            localAddress.str(),
            addresses_.front().str()));
  }
  libsoftmetaroce::WireChannel& receiveChannel =
      *receiveChannels_[static_cast<size_t>(
          std::distance(addresses_.begin(), address))];
  runLsmr([&](libsoftmetaroce::MetaRoceVerbs&) {
    receiveChannel.deliver(
        std::make_unique<libsoftmetaroce::IngressPacket>(
            std::move(packet), source, tos));
  });
}

void LsmrHost::onFrameLeftOutputQueue(uint8_t outputQueue) {
  // The bounds and count are checked inside the call, after runLsmr's check
  // that the send-frame function does not call back into the host.
  runLsmr([this, outputQueue](libsoftmetaroce::MetaRoceVerbs&) {
    if (outputQueue >= outputQueues_.size()) {
      throw std::out_of_range(
          fmt::format(
              "onFrameLeftOutputQueue() received invalid output queue {} of an "
              "lsmr host (must be less than {})",
              outputQueue,
              outputQueues_.size()));
    }
    OutputQueue& queue = outputQueues_[outputQueue];
    if (queue.queuedFrames == 0) {
      throw std::runtime_error(
          fmt::format(
              "onFrameLeftOutputQueue() was called while output queue {} of an "
              "lsmr host was empty",
              outputQueue));
    }
    --queue.queuedFrames;
    queue.room.post();
  });
}

ibv_qp& LsmrHost::createQp() {
  ibv_qp* qp = nullptr;
  runLsmr([&](libsoftmetaroce::MetaRoceVerbs& verbs) {
    ibv_qp_init_attr attr{};
    attr.send_cq = cq_;
    attr.recv_cq = cq_;
    attr.qp_type = IBV_QPT_RC;
    attr.sq_sig_all = 1;
    attr.cap.max_send_wr = kQueueDepth;
    attr.cap.max_recv_wr = kQueueDepth;
    qp = verbs.ibv_create_qp(pd_, &attr);
    // Recorded before runLsmr() can rethrow, so that the destructor destroys
    // the queue pair even when this call fails.
    if (qp != nullptr) {
      qps_.emplace_back(qp);
    }
  });
  if (qp == nullptr) {
    throw std::runtime_error("lsmr refused to create a queue pair");
  }
  return *qp;
}

ibv_mr& LsmrHost::registerMemory(
    void* FOLLY_NONNULL address,
    size_t length,
    int access) {
  ibv_mr* mr = nullptr;
  runLsmr([&](libsoftmetaroce::MetaRoceVerbs& verbs) {
    mr = verbs.ibv_reg_mr_internal(pd_, address, length, access);
    // Recorded before runLsmr() can rethrow, so that the destructor
    // deregisters the region even when this call fails.
    if (mr != nullptr) {
      mrs_.emplace_back(mr);
    }
  });
  if (mr == nullptr) {
    throw std::runtime_error("lsmr refused to register a memory region");
  }
  return *mr;
}

folly::coro::movable_task<bool> LsmrHost::waitToSend(OutputQueue& queue) {
  // A frame is built when it is claimed, so lsmr claims one only once the
  // output queue has room for it and any pacing interval has ended.
  while (!hasStoppedSending()) {
    if (queue.queuedFrames >= queue.limit) {
      queue.room.reset();
      co_await queue.room;
    } else if (ctx_.now() < queue.nextClaimTime) {
      queue.intervalEnded.reset();
      scheduleIntervalEnd(queue);
      co_await queue.intervalEnded;
    } else {
      co_return true;
    }
  }
  co_return false;
}

bool LsmrHost::hasStoppedSending() const noexcept {
  return isShuttingDown_ || sendError_ != nullptr;
}

void LsmrHost::scheduleIntervalEnd(OutputQueue& queue) {
  queue.intervalEvent =
      ctx_.schedule(queue.nextClaimTime - ctx_.now(), [this, &queue] {
        runLsmr([&queue](libsoftmetaroce::MetaRoceVerbs&) {
          queue.intervalEnded.post();
        });
      });
}

void LsmrHost::putOnWire(LsmrFrame frame) noexcept {
  // The destructor runs the work that a failed call into lsmr left queued,
  // which can hand over a frame after isShuttingDown_ is set.
  if (hasStoppedSending()) {
    return;
  }
  const uint8_t queueIndex = frame.packet->getBaseHeader().getOpcode().isData()
      ? kDataOutputQueue
      : kAckOutputQueue;
  frame.outputQueue = queueIndex;
  OutputQueue& queue = outputQueues_[queueIndex];
  // A paced frame reaches the host as the send loop claims it, so the interval
  // runs from this claim: after an idle period two frames from the same queue
  // are still claimed at least one interval apart.
  if (queue.minInterval > Time{}) {
    queue.nextClaimTime = ctx_.now() + queue.minInterval;
  }
  try {
    sendFrameFn(std::move(frame));
  } catch (...) {
    sendError_ = std::current_exception();
  }
}

void LsmrHost::setActivePortSet(uint16_t activePortSet) {
  runLsmr([activePortSet](libsoftmetaroce::MetaRoceVerbs& verbs) {
    verbs.setActivePortSet(activePortSet);
  });
}

void LsmrHost::onLocalEgressDrops(std::span<const LocalEgressDrop> drops) {
  if (drops.empty()) {
    return;
  }
  runLsmr([drops](libsoftmetaroce::MetaRoceVerbs& verbs) {
    for (const LocalEgressDrop& drop : drops) {
      verbs.onLocalEgressDrop(drop.localQpNum, drop.flowId, drop.fsn);
    }
  });
}

void LsmrHost::rethrowSendError() {
  if (sendError_) {
    std::rethrow_exception(sendError_);
  }
}

void LsmrHost::pollCompletions() {
  if (isPollingCompletions_) {
    return;
  }
  isPollingCompletions_ = true;
  SCOPE_EXIT {
    isPollingCompletions_ = false;
  };
  // One at a time, so that a completion subscriber that calls back into the
  // host still sees completions in queue order.
  ibv_wc completion{};
  while (true) {
    const int polled = verbs_->ibv_poll_cq(cq_, 1, &completion);
    if (polled == 0) {
      return;
    }
    if (polled < 0) {
      throw std::runtime_error("lsmr failed to poll a host's completion queue");
    }
    onCompletion(completion);
  }
}

void LsmrHost::sendFrameFn(LsmrFrame frame) {
  XCHECK(sendFrameFn_) << "no send-frame function registered";
  const uint8_t queueIndex = frame.outputQueue;
  isSendingFrame_ = true;
  SCOPE_EXIT {
    isSendingFrame_ = false;
  };
  sendFrameFn_(std::move(frame));
  // Counted only after the send-frame function returns, so that a frame it
  // throws on is never counted. The function cannot report the frame's
  // departure earlier, because it must not call back into the host.
  ++outputQueues_.at(queueIndex).queuedFrames;
}

void LsmrHost::onCompletion(const ibv_wc& completion) {
  XCHECK(onCompletion_) << "no completion subscriber registered";
  onCompletion_(completion);
}

libsoftmetaroce::DatagramSocketWithModifier LsmrHost::makeLsmrSocket() {
  // lsmr binds each socket to a UDP port that a SourcePortCounter chooses from
  // a random start, so the host gives the socket's frames a UDP source port of
  // its own, which keeps the routes of a run the same between runs.
  return SimDatagramSocket::makeWithFrameTaker(
      [this, sourceUdpPort = std::optional<uint16_t>()](
          SimDatagramSocket::Frame frame) mutable {
        if (!sourceUdpPort.has_value()) {
          sourceUdpPort = assignSourceUdpPort();
        }
        putOnWire(
            LsmrFrame{
                .packet = std::move(frame.packet),
                .sourceUdpPort = *sourceUdpPort,
                .destination = std::move(frame.destination),
                .hopLimit = frame.hopLimit,
            });
      });
}

std::vector<std::unique_ptr<libsoftmetaroce::WireChannel>>
LsmrHost::makeReceiveChannels() {
  std::vector<std::unique_ptr<libsoftmetaroce::WireChannel>> channels;
  channels.reserve(addresses_.size());
  for (size_t index = 0; index < addresses_.size(); ++index) {
    auto& channel = channels.emplace_back(
        libsoftmetaroce::makeWireChannel(
            &eventBase_, gidEntries_[index], [](folly::EventBase* /* evb */) {
              return libsoftmetaroce::DatagramSocketWithModifier{
                  std::make_unique<SimDatagramSocket>(), nullptr};
            }));
    channel->resumeRead(
        [this, index](std::unique_ptr<libsoftmetaroce::IngressPacket> packet) {
          verbs_->receiver().onPacket(
              std::move(packet),
              folly::IPAddress(addresses_[index]),
              gidEntries_[index]);
        });
  }
  return channels;
}

uint16_t LsmrHost::assignSourceUdpPort() {
  // lsmr's sender makes at most kMaxNumSockets socket ids per instance, each
  // with a data socket and an ACK socket, and its control sender makes one
  // socket for each of the host's addresses, of which the constructor allows
  // at most kMaxPorts. Every port assigned here therefore lies in lsmr's
  // range, from kFirstPort to 65535.
  static_assert(
      2U * libsoftmetaroce::Sender::kMaxNumSockets +
          libsoftmetaroce::kMaxPorts <=
      libsoftmetaroce::SourcePortCounter::kPortCount);
  return static_cast<uint16_t>(
      libsoftmetaroce::SourcePortCounter::kFirstPort +
      sourceUdpPortsAssigned_++);
}

} // namespace packsim::lsmr
