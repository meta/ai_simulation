/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/lsmr/runtime/sim-datagram-socket.h"

#include <netinet/in.h>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>

#include <folly/IPAddress.h>
#include <folly/IPAddressV6.h>
#include <folly/Optional.h>
#include <folly/Range.h>
#include <folly/SocketAddress.h>
#include <folly/io/IOBuf.h>
#include <folly/io/SocketOptionMap.h>
#include <folly/io/async/EventBase.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <libsoftmetaroce/Constants.h>
#include <libsoftmetaroce/ControlSender.h>
#include <libsoftmetaroce/Ecn.h>
#include <libsoftmetaroce/SourcePortCounter.h>
#include <libsoftmetaroce/WireChannel.h>
#include <libsoftmetaroce/WireChannelFactory.h>
#include <libsoftmetaroce/codec/AckHeader.h>
#include <libsoftmetaroce/codec/BaseHeader.h>
#include <libsoftmetaroce/codec/DataHeader.h>
#include <libsoftmetaroce/codec/Packet.h>

namespace packsim::lsmr {

namespace {

// No machine running the tests has this address.
const folly::IPAddressV6 kSimulatedAddress("fc00:5ee::1");
// The peer the send cases write to. Any address and port serve, because no
// datagram leaves the process.
const folly::IPAddressV6 kPeerAddress("fc00:5ee::2");
constexpr uint16_t kPeerPort = 2766;
// Distinguishes the frame a case sends from a default-constructed one.
constexpr uint32_t kDestinationQp = 7;
// Linux's default hop limit, which a frame takes when lsmr sets none.
constexpr uint8_t kDefaultHopLimit = 64;

std::unique_ptr<libsoftmetaroce::Packet> makeFrame() {
  return std::make_unique<libsoftmetaroce::DataPacket>(
      libsoftmetaroce::BaseHeader::BaseHeaderBuilder()
          .setOpcode(
              libsoftmetaroce::BaseHeader::Opcode(
                  libsoftmetaroce::BaseHeader::Opcode::OperationType::SEND))
          .setVersion(1)
          .setFlowId(0)
          .setDstQp(kDestinationQp)
          .setSrcQp(1)
          .build(),
      libsoftmetaroce::DataHeader::DataHeaderBuilder()
          .setFsn(0)
          .setUna(0)
          .setAckRequest(false)
          .setPosn(0)
          .setMsn(0)
          .setCsn(0)
          .setTimestamp(0)
          .build());
}

// An acknowledgement, which a transmit modifier's data filter does not select.
std::unique_ptr<libsoftmetaroce::Packet> makeAcknowledgement() {
  return std::make_unique<libsoftmetaroce::AckPacket>(
      libsoftmetaroce::BaseHeader::BaseHeaderBuilder()
          .setOpcode(
              libsoftmetaroce::BaseHeader::Opcode(
                  libsoftmetaroce::BaseHeader::Opcode::OperationType::SEL_ACK))
          .setVersion(1)
          .setFlowId(0)
          .setDstQp(kDestinationQp)
          .setSrcQp(1)
          .build(),
      libsoftmetaroce::AckHeader::AckHeaderBuilder()
          .setCumulativeFsn(0)
          .setMaxRcvdFsn(0)
          .setAckStatus(libsoftmetaroce::AckStatus::ACK)
          .setTimestamp(0)
          .build());
}

// The control messages that lsmr's sender sets around a fast retransmission.
folly::Optional<folly::SocketCmsgMap> makeFastRetransmissionCmsgs() {
  folly::SocketCmsgMap cmsgs;
  cmsgs[{IPPROTO_IPV6, IPV6_HOPLIMIT}] =
      libsoftmetaroce::kFastRetransmitHopLimit;
  return cmsgs;
}

} // namespace

// Makes channels whose sockets keep the last frame lsmr writes to any of them.
class SimDatagramSocketTest : public ::testing::Test {
 protected:
  // The socket maker that lsmr calls for each channel.
  auto keepingSocketMaker() {
    return [this](folly::EventBase* /* evb */) {
      return SimDatagramSocket::makeWithFrameTaker(
          [this](SimDatagramSocket::Frame frame) {
            taken_ = std::move(frame);
          });
    };
  }

  // A channel bound to the simulated address, as lsmr's sender binds one.
  std::unique_ptr<libsoftmetaroce::WireChannel> makeBoundChannel() {
    auto channel = libsoftmetaroce::makeWireChannel(
        &evb_,
        SimDatagramSocket::makeGidEntry(kSimulatedAddress),
        keepingSocketMaker());
    libsoftmetaroce::SourcePortCounter(
        libsoftmetaroce::SourcePortCounter::kFirstPort)
        .bindNext(*channel, folly::IPAddress(kSimulatedAddress));
    return channel;
  }

  folly::EventBase evb_;
  std::optional<SimDatagramSocket::Frame> taken_;
};

TEST_F(SimDatagramSocketTest, LsmrsSocketSetupSucceedsOnASimulatedAddress) {
  auto channel = libsoftmetaroce::makeWireChannel(
      &evb_,
      SimDatagramSocket::makeGidEntry(kSimulatedAddress),
      keepingSocketMaker());
  ASSERT_NE(channel, nullptr) << "precondition: lsmr wraps the socket";
  // The channel calls that SendChannelPool::createChannelWithLocalAddr makes by
  // default, in its order.
  EXPECT_NO_THROW({
    channel->sizeSndBufBeforeBind();
    libsoftmetaroce::SourcePortCounter(
        libsoftmetaroce::SourcePortCounter::kFirstPort)
        .bindNext(*channel, folly::IPAddress(kSimulatedAddress));
    channel->checkSndBuf();
    channel->setTosOrTrafficClass(
        static_cast<uint8_t>(
            (libsoftmetaroce::kDefaultDataDscp << 2) |
            libsoftmetaroce::kEcnECT0));
  }) << "lsmr binds and configures a socket for an address only the "
        "simulation has";
}

TEST_F(SimDatagramSocketTest, AFrameLsmrWritesReachesTheTakerUnencoded) {
  auto channel = makeBoundChannel();
  auto frame = makeFrame();
  const libsoftmetaroce::Packet* const written = frame.get();
  const folly::SocketAddress destination(kPeerAddress, kPeerPort);

  const ssize_t sent = channel->write(destination, std::move(frame));

  ASSERT_TRUE(taken_.has_value())
      << "the transmit modifier takes each frame lsmr writes to the channel";
  EXPECT_EQ(taken_->packet.get(), written)
      << "the owner receives the frame lsmr built, which lsmr's codec never "
         "encoded";
  EXPECT_EQ(taken_->destination, destination)
      << "the owner routes the frame by the address lsmr wrote it to";
  EXPECT_EQ(taken_->hopLimit, kDefaultHopLimit)
      << "a frame whose control messages set no hop limit takes Linux's "
         "default";
  EXPECT_GT(sent, 0) << "lsmr treats a write that returns 0 or less as failed";
}

TEST_F(SimDatagramSocketTest, AFastRetransmissionTakesTheHopLimitLsmrSets) {
  auto channel = makeBoundChannel();
  channel->setAdditionalCmsgsFunc(makeFastRetransmissionCmsgs);

  channel->write(folly::SocketAddress(kPeerAddress, kPeerPort), makeFrame());

  ASSERT_TRUE(taken_.has_value())
      << "precondition: the transmit modifier takes the frame";
  EXPECT_EQ(taken_->hopLimit, libsoftmetaroce::kFastRetransmitHopLimit)
      << "lsmr marks a fast retransmission by the hop limit it sets in the "
         "socket's control messages";
}

TEST_F(SimDatagramSocketTest, AFrameAfterLsmrClearsTheHopLimitTakesTheDefault) {
  auto channel = makeBoundChannel();
  const folly::SocketAddress destination(kPeerAddress, kPeerPort);
  channel->setAdditionalCmsgsFunc(makeFastRetransmissionCmsgs);
  channel->write(destination, makeFrame());
  ASSERT_TRUE(taken_.has_value())
      << "precondition: the transmit modifier takes the first frame";
  ASSERT_EQ(taken_->hopLimit, libsoftmetaroce::kFastRetransmitHopLimit)
      << "precondition: the first frame takes the hop limit lsmr sets";

  channel->setAdditionalCmsgsFunc(
      [] { return folly::Optional<folly::SocketCmsgMap>(); });
  channel->write(destination, makeFrame());

  EXPECT_EQ(taken_->hopLimit, kDefaultHopLimit)
      << "lsmr clears the hop limit after a fast retransmission, so the next "
         "frame takes Linux's default";
}

TEST_F(SimDatagramSocketTest, AnAcknowledgementLsmrWritesReachesTheTaker) {
  auto channel = makeBoundChannel();

  channel->write(
      folly::SocketAddress(kPeerAddress, kPeerPort), makeAcknowledgement());

  ASSERT_TRUE(taken_.has_value())
      << "the transmit modifier takes a frame its data filter does not "
         "select, which would otherwise reach the socket's write()";
  EXPECT_TRUE(taken_->packet->getBaseHeader().getOpcode().isAnAck())
      << "the owner receives the acknowledgement lsmr wrote";
}

TEST_F(SimDatagramSocketTest, AReplyLsmrSendsReachesTheTaker) {
  libsoftmetaroce::ControlSender controlSender(keepingSocketMaker());
  const folly::SocketAddress destination(kPeerAddress, kPeerPort);

  controlSender.sendReply(
      folly::IPAddress(kSimulatedAddress),
      SimDatagramSocket::makeGidEntry(kSimulatedAddress),
      destination,
      makeFrame());

  ASSERT_TRUE(taken_.has_value())
      << "lsmr's control sender writes each reply to a channel whose socket "
         "the socket maker made";
  EXPECT_EQ(taken_->destination, destination)
      << "the owner sends the reply to the address lsmr chose";
  EXPECT_EQ(taken_->packet->getBaseHeader().getDstQp(), kDestinationQp)
      << "the owner receives the reply frame that lsmr built";
}

TEST_F(SimDatagramSocketTest, AnEmptyTakeFrameFnIsRefused) {
  const auto makeWithoutAFunction = [] {
    (void)SimDatagramSocket::makeWithFrameTaker(
        SimDatagramSocket::TakeFrameFn());
  };

  EXPECT_THAT(
      makeWithoutAFunction,
      ::testing::ThrowsMessage<std::invalid_argument>(
          ::testing::HasSubstr("a function that takes its frames")))
      << "a frame taker without a function would lose every frame lsmr "
         "writes";
}

TEST_F(SimDatagramSocketTest, ADatagramWrittenToTheSocketAbortsTheProcess) {
  SimDatagramSocket socket;
  EXPECT_DEATH(
      (void)socket.write(
          folly::SocketAddress(kPeerAddress, kPeerPort),
          folly::IOBuf::copyBuffer("frame")),
      "takes frames only through its transmit modifier")
      << "lsmr's channels hand every frame to the transmit modifier, so a "
         "datagram that reaches the socket is a bug";
}

TEST_F(SimDatagramSocketTest, TheGidEntryNamesTheAddressAndLsmrsUdpType) {
  const ibv_gid_entry entry =
      SimDatagramSocket::makeGidEntry(kSimulatedAddress);
  EXPECT_EQ(
      folly::IPAddressV6::fromBinary(
          folly::ByteRange(entry.gid.raw, sizeof(entry.gid.raw))),
      kSimulatedAddress)
      << "the GID holds the host's address";
  EXPECT_EQ(entry.gid_type, libsoftmetaroce::kGidTypeMetaRoceUdp)
      << "the GID selects lsmr's UDP encapsulation";
}

} // namespace packsim::lsmr
