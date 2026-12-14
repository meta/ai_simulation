/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <memory>

#include <folly/Function.h>
#include <folly/IPAddressV6.h>
#include <folly/Optional.h>
#include <folly/SocketAddress.h>
#include <folly/io/IOBuf.h>
#include <folly/io/SocketOptionMap.h>
#include <infiniband/verbs.h>
#include <libsoftmetaroce/DatagramSocket.h>
#include <libsoftmetaroce/WireChannelFactory.h>
#include <libsoftmetaroce/codec/Packet.h>

namespace packsim::lsmr {

/**
 * A socket of a simulated lsmr host. The host's addresses exist only in the
 * simulation, so the socket opens no file descriptor and never reads.
 *
 * lsmr sends a frame by writing it to a socket's channel.
 * makeWithFrameTaker() pairs a socket with a transmit modifier that takes
 * each frame before lsmr's codec encodes it and passes the frame to a
 * function, so no frame reaches the socket's write(). The socket of a receive
 * channel needs no modifier: the channel's owner hands each received packet
 * to the channel directly.
 *
 * Example usage:
 *
 *      libsoftmetaroce::VerbsRuntime runtime{
 *          ...,
 *          .gidTable = {{SimDatagramSocket::makeGidEntry(hostAddress)}},
 *          .socketMaker =
 *              [&](folly::EventBase*) {
 *                return SimDatagramSocket::makeWithFrameTaker(takeFrameFn);
 *              },
 *          ...};
 *
 * NOTE: Not thread-safe. lsmr uses each socket from one thread at a time.
 */
class SimDatagramSocket final : public libsoftmetaroce::DatagramSocket {
 public:
  // One frame that lsmr writes to a socket's channel.
  struct Frame {
    std::unique_ptr<libsoftmetaroce::Packet> packet;
    // The address and port that lsmr sends the frame to.
    folly::SocketAddress destination;
    // The IPv6 hop limit that the socket's control messages give the frame:
    // the one lsmr sets for a fast retransmission, and otherwise 64, Linux's
    // default.
    uint8_t hopLimit{0};
  };
  // Takes each frame that lsmr writes to one socket's channel.
  using TakeFrameFn = folly::Function<void(Frame)>;

  /**
   * @param takeFrameFn  Takes each frame lsmr writes to the channel that the
   *                     socket joins. It must not throw.
   *
   * @return             A socket, and the transmit modifier that hands each
   *                     frame to `takeFrameFn`.
   *
   * @throw              std::invalid_argument if takeFrameFn is empty.
   */
  [[nodiscard]] static libsoftmetaroce::DatagramSocketWithModifier
  makeWithFrameTaker(TakeFrameFn takeFrameFn);

  /**
   * @param address    A simulated host's address, for example fc00:5ee::1.
   *
   * @return           The GID table entry that lsmr binds the host's sockets
   *                   to: `address`, of the GID type lsmr sends over UDP.
   */
  [[nodiscard]] static ibv_gid_entry makeGidEntry(
      const folly::IPAddressV6& address) noexcept;

  SimDatagramSocket();
  SimDatagramSocket(const SimDatagramSocket&) = delete;
  SimDatagramSocket& operator=(const SimDatagramSocket&) = delete;
  SimDatagramSocket(SimDatagramSocket&&) = delete;
  SimDatagramSocket& operator=(SimDatagramSocket&&) = delete;
  ~SimDatagramSocket() override = default;

  // Do nothing, because the socket never reads: the channel's owner delivers
  // what its host receives.
  void resumeRead(ReadHandler* handler) override;
  void pauseRead() override;
  // Aborts the process: a transmit modifier takes every frame of a socket made
  // with one, and lsmr writes nothing to a receive channel.
  ssize_t write(
      const folly::SocketAddress& dest,
      std::unique_ptr<folly::IOBuf> data) override;
  // Records nothing: the owner of a frame taker gives each frame its source
  // port.
  void bind(const folly::SocketAddress& address) override;
  void close() override;
  void setAdditionalCmsgsFunc(
      folly::Function<folly::Optional<folly::SocketCmsgMap>()>&& getCmsgsFn)
      override;

 private:
  using GetCmsgsFn = folly::Function<folly::Optional<folly::SocketCmsgMap>()>;
  class FrameTaker;

  // The function through which lsmr sets the control messages of the socket's
  // next write. A frame taker made with the socket shares it.
  const std::shared_ptr<GetCmsgsFn> getCmsgsFn_;
};

} // namespace packsim::lsmr
