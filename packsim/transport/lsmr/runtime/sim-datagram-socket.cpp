/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/lsmr/runtime/sim-datagram-socket.h"

#include <netinet/in.h>
#include <cstring>
#include <optional>
#include <stdexcept>
#include <utility>

#include <folly/logging/xlog.h>
#include <libsoftmetaroce/Constants.h>
#include <libsoftmetaroce/IngressPacket.h>
#include <libsoftmetaroce/modifier/Modifier.h>
#include <libsoftmetaroce/modifier/ModifierConfig.h>

namespace packsim::lsmr {

namespace {

// The IPv6 hop limit of a write whose control messages set none: Linux's
// default, which lsmr's sockets keep.
constexpr uint8_t kDefaultHopLimit = 64;

} // namespace

/**
 * The transmit modifier of a socket made with makeWithFrameTaker(). It hands
 * each frame written to its channel to the take-frame function, with the hop
 * limit that the socket's control messages set when the frame is written.
 */
class SimDatagramSocket::FrameTaker final : public libsoftmetaroce::Modifier {
 public:
  // The frame taker never counts the frames it takes. Type Unknown keeps the
  // base class's destructor from logging, for each socket, that the modifier
  // applied 0 times.
  FrameTaker(std::shared_ptr<GetCmsgsFn> getCmsgsFn, TakeFrameFn takeFrameFn)
      : libsoftmetaroce::Modifier(
            std::make_unique<libsoftmetaroce::ModifierConfig>(
                libsoftmetaroce::ModifierConfig::ModifierType::Unknown,
                libsoftmetaroce::ModifierConfig::ModifierFilter(
                    libsoftmetaroce::ModifierConfig::ModifierFilter::Direction::
                        Tx,
                    libsoftmetaroce::ModifierConfig::ModifierFilter::
                        PacketType::Data,
                    {}),
                std::nullopt)),
        getCmsgsFn_(std::move(getCmsgsFn)),
        takeFrameFn_(std::move(takeFrameFn)) {}

  // Takes every frame. The base class sends a frame that its filter does not
  // select, such as an acknowledgement, to the socket's write(), which aborts.
  ssize_t modifyTxPacketIfMatches(
      libsoftmetaroce::SendPacketFn& sendPacketFn,
      std::unique_ptr<TxPacketWithMetadata> txPacketData) override {
    return modifyTxPacket(sendPacketFn, std::move(txPacketData));
  }

  // Returns the frame's size, as a socket reports a datagram sent whole. lsmr's
  // sender and control sender treat a return of 0 or less as a failed write.
  ssize_t modifyTxPacket(
      libsoftmetaroce::SendPacketFn& /* sendPacketFn */,
      std::unique_ptr<TxPacketWithMetadata> txPacketData) override {
    const auto sizeBytes =
        static_cast<ssize_t>(txPacketData->packet->getSizeBytes());
    takeFrameFn_(
        Frame{
            .packet = std::move(txPacketData->packet),
            .destination = txPacketData->remoteSocketAddr,
            .hopLimit = hopLimit(),
        });
    return sizeBytes;
  }

  void modifyRxPacket(
      libsoftmetaroce::ReceivePacketFn& receivePacketFn,
      std::unique_ptr<libsoftmetaroce::IngressPacket> ingressPacket) override {
    receivePacketFn(std::move(ingressPacket));
  }

  void onPacketSent() override {}

 private:
  uint8_t hopLimit() const {
    if (!*getCmsgsFn_) {
      return kDefaultHopLimit;
    }
    const folly::Optional<folly::SocketCmsgMap> cmsgs = (*getCmsgsFn_)();
    if (!cmsgs.has_value()) {
      return kDefaultHopLimit;
    }
    const auto hopLimitCmsg =
        cmsgs->find(folly::SocketOptionKey{IPPROTO_IPV6, IPV6_HOPLIMIT});
    return hopLimitCmsg == cmsgs->end()
        ? kDefaultHopLimit
        : static_cast<uint8_t>(hopLimitCmsg->second);
  }

  const std::shared_ptr<GetCmsgsFn> getCmsgsFn_;
  TakeFrameFn takeFrameFn_;
};

libsoftmetaroce::DatagramSocketWithModifier
SimDatagramSocket::makeWithFrameTaker(TakeFrameFn takeFrameFn) {
  if (!takeFrameFn) {
    throw std::invalid_argument(
        "a simulated lsmr socket's frame taker needs a function that takes "
        "its frames");
  }
  auto socket = std::make_unique<SimDatagramSocket>();
  auto frameTaker =
      std::make_unique<FrameTaker>(socket->getCmsgsFn_, std::move(takeFrameFn));
  return {std::move(socket), std::move(frameTaker)};
}

ibv_gid_entry SimDatagramSocket::makeGidEntry(
    const folly::IPAddressV6& address) noexcept {
  ibv_gid_entry entry{};
  std::memcpy(entry.gid.raw, address.bytes(), sizeof(entry.gid.raw));
  entry.gid_type = libsoftmetaroce::kGidTypeMetaRoceUdp;
  return entry;
}

SimDatagramSocket::SimDatagramSocket()
    : getCmsgsFn_(std::make_shared<GetCmsgsFn>()) {}

void SimDatagramSocket::resumeRead(ReadHandler* /* handler */) {}

void SimDatagramSocket::pauseRead() {}

ssize_t SimDatagramSocket::write(
    const folly::SocketAddress& /* dest */,
    std::unique_ptr<folly::IOBuf> /* data */) {
  XLOGF(
      FATAL,
      "lsmr wrote a datagram to a simulated socket, which takes frames only "
      "through its transmit modifier");
}

void SimDatagramSocket::bind(const folly::SocketAddress& /* address */) {}

void SimDatagramSocket::close() {}

void SimDatagramSocket::setAdditionalCmsgsFunc(
    folly::Function<folly::Optional<folly::SocketCmsgMap>()>&& getCmsgsFn) {
  *getCmsgsFn_ = std::move(getCmsgsFn);
}

} // namespace packsim::lsmr
