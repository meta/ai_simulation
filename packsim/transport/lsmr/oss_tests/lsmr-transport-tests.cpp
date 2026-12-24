/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/lsmr/lsmr-transport.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <folly/Conv.h>
#include <folly/IPAddressV6.h>
#include <folly/Traits.h>
#include <folly/io/IOBuf.h>
#include <gflags/gflags.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <libsoftmetaroce/Constants.h>
#include <libsoftmetaroce/codec/BaseHeader.h>
#include <libsoftmetaroce/codec/ControlHeader.h>
#include <libsoftmetaroce/codec/Packet.h>
#include <libsoftmetaroce/codec/PingHeader.h>
#include <libsoftmetaroce/codec/ReadWriteHeader.h>
#include <thrift/lib/cpp2/FieldRef.h>
#include <thrift/lib/cpp2/op/Get.h>

#include "packsim/if/gen-cpp2/nic_config_types.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/packet/base.h"
#include "packsim/packet/ptr/PacketPtr.h"
#include "packsim/transport/lsmr/if/gen-cpp2/lsmr_config_types.h"
#include "packsim/transport/lsmr/if/gen-cpp2/lsmr_stats_types.h"
#include "packsim/transport/lsmr/lsmr-qp.h"
#include "packsim/transport/lsmr/packet/lsmr-frame-packet.h"
#include "packsim/transport/transport.h"

using ::testing::AllOf;
using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

namespace packsim::lsmr {

namespace {

constexpr uint32_t kMessageBytes = 8192;
// Sixteen frames at the default path MTU.
constexpr uint32_t kLargeMessageBytes = 65536;
// One data frame's payload at the default 4 KiB path MTU.
constexpr uint32_t kOneFrameBytes = 4096;
constexpr uint32_t kSixtyFourFrameBytes = 64 * kOneFrameBytes;
constexpr size_t kA = 0;
constexpr size_t kB = 1;
// Each side's PackSim queue pair number; side A's pair talks to side B's.
constexpr std::array<uint32_t, 2> kQpn = {3, 7};

// The test link: a frame leaves its port after the side's serialization time,
// kSerialization unless a case sets another, and reaches the peer kPropagation
// later.
const Time kSerialization = Time::fromNs(10);
const Time kPropagation = Time::fromUs(1);
// Long enough for every exchange in these cases. lsmr's default first
// retransmission timeout, about 1 s in slow-receiver mode, is far longer, so a
// case that needs a timeout inside the run lowers it through the protocol
// config.
const Time kRunFor = Time::fromMs(5);
// Linux's default hop limit, which a frame takes when lsmr sets none.
constexpr uint8_t kDefaultHopLimit = 64;
// A NIC memory rate of 4 bytes per ns, at which reading or writing one frame's
// payload takes kOneFrameMemoryTime.
constexpr double kFourBytesPerNsGbps = 32;
const Time kOneFrameMemoryTime = Time::fromNs(1024);

// Get the value gflags holds for a flag, or nothing for a flag gflags does not
// know.
std::optional<std::string> flagValue(const char* name) {
  std::string value;
  if (!gflags::GetCommandLineOption(name, &value)) {
    return std::nullopt;
  }
  return value;
}

FlexDeviceId idOf(size_t side) {
  return FlexDeviceId(
      folly::IPAddressV6(side == kA ? "fc00:5ee::1" : "fc00:5ee::2"));
}

// A ping from queue pair `srcQp` to queue pair `dstQp`, which lsmr answers
// with a ping response through its reply sender.
std::unique_ptr<libsoftmetaroce::PingPacket> buildPing(
    uint32_t srcQp,
    uint32_t dstQp) {
  using libsoftmetaroce::BaseHeader;
  return std::make_unique<libsoftmetaroce::PingPacket>(
      BaseHeader::BaseHeaderBuilder()
          .setOpcode(
              BaseHeader::Opcode(
                  BaseHeader::Opcode::OperationType::UNRELIABLE_CONTROL))
          .setVersion(libsoftmetaroce::kMetaRoceProtocolVersion)
          .setFlowId(0)
          .setDstQp(dstQp)
          .setSrcQp(srcQp)
          .build(),
      libsoftmetaroce::ControlHeader::ControlHeaderBuilder()
          .setType(
              static_cast<uint16_t>(libsoftmetaroce::ControlPacketType::PING))
          .build(),
      libsoftmetaroce::PingHeader::PingHeaderBuilder()
          .setTag(0)
          .setSupportedFlowCount(1)
          .build(),
      nullptr,
      0);
}

// A ping from side `sender`'s queue pair to the other side's. The packet
// points at `conn`, which must outlive it.
PacketPtr pingFrom(size_t sender, const IPConnection& conn) {
  PacketPtr ping = createPacket<PacketType::LSMR_FRAME>(0);
  auto* const framePkt = ping.as<LsmrFramePacket>();
  framePkt->frame = buildPing(
      /*srcQp=*/kQpn.at(sender), /*dstQp=*/kQpn.at(1 - sender));
  framePkt->conn = &conn;
  return ping;
}

// A ping from side `sender` to the other side that left the sender's port
// `port` for the receiver's port of the same number. The packet points at
// `conn`, which must outlive it.
PacketPtr
pingThroughPort(size_t sender, uint16_t port, const IPConnection& conn) {
  PacketPtr ping = pingFrom(sender, conn);
  auto* const framePkt = ping.as<LsmrFramePacket>();
  framePkt->egressNicPort = port;
  framePkt->dstNicPort = port;
  return ping;
}

// What a frame carried when it left a NIC: when the NIC handed it to its port,
// its opcode, its queue pair numbers, the read/write header of an RDMA WRITE
// or READ frame, and the NIC ports the packet names.
struct SentFrame {
  Time at;
  libsoftmetaroce::BaseHeader::Opcode opcode;
  uint32_t srcQp;
  uint32_t dstQp;
  std::optional<libsoftmetaroce::ReadWriteHeader> readWriteHeader;
  std::optional<uint16_t> egressNicPort;
  std::optional<uint16_t> dstNicPort;
};

using NicTimingSetter = void (*)(packsim::thrift::LsmrTransportConfig&, double);

// Each NIC timing setting of the config, by name.
constexpr std::array<std::pair<const char*, NicTimingSetter>, 5>
    kNicTimingSettings = {{
        {"minPacketIntervalNs",
         [](packsim::thrift::LsmrTransportConfig& config, double ns) {
           config.adaptor()->minPacketIntervalNs() = ns;
         }},
        {"payloadReadIssueDelayNs",
         [](packsim::thrift::LsmrTransportConfig& config, double ns) {
           config.adaptor()->payloadReadIssueDelayNs() = ns;
         }},
        {"ackGenerationDelayNs",
         [](packsim::thrift::LsmrTransportConfig& config, double ns) {
           config.adaptor()->ackGenerationDelayNs() = ns;
         }},
        {"dataRxProcessingDelayNs",
         [](packsim::thrift::LsmrTransportConfig& config, double ns) {
           config.adaptor()->dataRxProcessingDelayNs() = ns;
         }},
        {"ackRxProcessingDelayNs",
         [](packsim::thrift::LsmrTransportConfig& config, double ns) {
           config.adaptor()->ackRxProcessingDelayNs() = ns;
         }},
    }};

} // namespace

class LsmrTransportTest : public ::testing::Test {
 protected:
  LsmrTransportTest() {
    // lsmr leaves a retransmission timeout armed after the last
    // acknowledgement, so every case steps through idle time to its bound,
    // which a 1 us lookahead makes cheap.
    scheduler_.setLookaheadTimeFs(kPropagation.getFs());
  }

  /**
   * One NIC, what it reported to the workload, and what the test link saw
   * of it.
   */
  struct Side {
    packsim::thrift::NicConfig nicConfig;
    std::unique_ptr<LsmrTransport> transport;
    std::vector<Message*> acked;
    // When each message in `acked` completed.
    std::vector<Time> ackedAt;
    std::vector<Message*> received;
    std::vector<SentFrame> sent;
    // Packets that carried their frame as encoded bytes.
    size_t encodedSent{0};
    // The test link carries the frames of all of a NIC's ports as if through
    // one port, which the fields below describe.
    // How many of the NIC's frames wait at its port now, and the most that
    // ever waited there at once.
    size_t atPort{0};
    size_t mostAtPort{0};
    // How long the port holds each frame before the frame leaves.
    Time serialization{kSerialization};
    // Whether the port drops each frame when it would otherwise send it.
    bool dropsAtPort{false};
    // The port also drops this many of the NIC's next frames.
    size_t framesToDrop{0};
    // The hop limit of each frame that left the port, in the order they left.
    std::vector<uint8_t> hopLimitsSent;

    // Whether the port drops the frame that it would send now. A drop uses up
    // one of framesToDrop, so call it once for each frame.
    bool dropsNextFrame() {
      if (framesToDrop > 0) {
        --framesToDrop;
        return true;
      }
      return dropsAtPort;
    }
  };

  /**
   * Gives both NICs a memory whose reads complete 1 ns apart, the least
   * spacing the NIC's datapath allows, so that frames reach the port back to
   * back. Call it before start().
   */
  void useInstantMemory() {
    for (Side& side : sides_) {
      side.nicConfig.readGbps() = 1'000'000;
      side.nicConfig.readLatencyNs() = 0;
    }
  }

  /**
   * Builds both NICs' transports on the test link.
   *
   * @param config    The transport settings of both NICs.
   */
  void start(const packsim::thrift::LsmrTransportConfig& config) {
    for (const size_t side : {kA, kB}) {
      Side& s = sides_[side];
      s.transport = std::make_unique<LsmrTransport>(
          &ctx_, idOf(side), &s.nicConfig, config);
      s.transport->setSendPacketFn([this, side](const PacketPtr& pkt) {
        carry(side, pkt);
        return true;
      });
      s.transport->setOnMessageAckedCallback([this, side](Message* msg) {
        sides_[side].acked.emplace_back(msg);
        sides_[side].ackedAt.emplace_back(ctx_.now());
      });
      s.transport->setOnMessageReceivedCallback([this, side](Message* msg) {
        sides_[side].received.emplace_back(msg);
      });
    }
  }

  /**
   * @param side     The side whose queue pair the message uses.
   * @param bytes    The message's size.
   *
   * @return         A message the test keeps alive for the whole case.
   */
  Message& makeMessage(size_t side, uint32_t bytes) {
    auto& msg = *messages_.emplace_back(std::make_unique<Message>());
    msg.sizeBytes = bytes;
    msg.srcIdx = idOf(side);
    msg.dstIdx = idOf(1 - side);
    msg.localQPN = kQpn.at(side);
    msg.remoteQPN = kQpn.at(1 - side);
    return msg;
  }

  /**
   * Sets both NICs' memory to the rate kFourBytesPerNsGbps with no fixed read
   * latency, so that every read of one frame's payload, and every write once
   * writes are charged, takes kOneFrameMemoryTime when nothing else uses the
   * memory.
   */
  void useOneFrameMemory() {
    for (Side& side : sides_) {
      side.nicConfig.readGbps() = kFourBytesPerNsGbps;
      side.nicConfig.readLatencyNs() = 0;
    }
  }

  // Get what a side's transport counted.
  packsim::thrift::LsmrTransportStats statsOf(size_t side) const {
    return *sides_[side]
                .transport->getNicStatsSummaryResults()
                .nicStats()
                ->transport()
                ->lsmr();
  }

  /**
   * Tells both transports that the topology is built, as FlexTopology does
   * once it has wired every port. The first call does it; later calls do
   * nothing.
   */
  void finishTopology() {
    if (topologyBuilt_) {
      return;
    }
    topologyBuilt_ = true;
    for (Side& side : sides_) {
      side.transport->onTopologyBuilt();
    }
  }

  // Get the socket of a side's queue pair, creating it if needed, after
  // finishing the topology.
  Socket& socketOf(size_t side) {
    finishTopology();
    return *sides_[side].transport->findOrMakeSocket(
        idOf(1 - side), kQpn.at(side), kQpn.at(1 - side));
  }

  /**
   * The test link's handling of each packet a NIC sends.
   *
   * @param side    The sending side.
   * @param pkt     The packet.
   */
  void carry(size_t side, const PacketPtr& pkt) {
    Side& from = sides_[side];
    auto* const framePkt = pkt.as<LsmrFramePacket>();
    if (framePkt->frame != nullptr) {
      const libsoftmetaroce::Packet& frame = *framePkt->frame;
      const libsoftmetaroce::BaseHeader& base = frame.getBaseHeader();
      const auto* const rdma =
          dynamic_cast<const libsoftmetaroce::ReadWritePacket*>(&frame);
      from.sent.emplace_back(
          ctx_.now(),
          base.getOpcode(),
          base.getSrcQp() & libsoftmetaroce::kQpIdMask,
          base.getDstQp() & libsoftmetaroce::kQpIdMask,
          rdma == nullptr ? std::nullopt
                          : std::make_optional(rdma->getReadWriteHeader()),
          framePkt->egressNicPort,
          framePkt->dstNicPort);
    } else {
      ++from.encodedSent;
      if (corruptNextEncodedFrame_) {
        corruptNextEncodedFrame_ = false;
        folly::IOBuf& bytes = *framePkt->encoded;
        bytes.coalesce();
        bytes.writableData()[bytes.length() / 2] ^= 0xFF;
      }
    }
    from.mostAtPort = std::max(from.mostAtPort, ++from.atPort);
    if (from.dropsNextFrame()) {
      ctx_.schedule(from.serialization, [this, side, pkt] {
        --sides_[side].atPort;
        sides_[side].transport->onPacketDropped(pkt);
      });
      return;
    }
    from.hopLimitsSent.emplace_back(pkt.as<LsmrFramePacket>()->hopLimit);
    ctx_.schedule(from.serialization, [this, side, pkt] {
      --sides_[side].atPort;
      sides_[side].transport->onPacketSent(pkt, nullptr);
    });
    ctx_.schedule(from.serialization + kPropagation, [this, side, pkt] {
      sides_[1 - side].transport->onPacketRcvd(pkt, nullptr);
    });
  }

  // Restores lsmr's flags after each case, which the next case's transports
  // require. Declared first, so that it restores them after the transports
  // are destroyed.
  const gflags::FlagSaver flagSaver_;
  Scheduler scheduler_;
  SimContext ctx_{&scheduler_, 0};
  std::array<Side, 2> sides_;
  // Whether finishTopology() has run.
  bool topologyBuilt_{false};
  std::vector<std::unique_ptr<Message>> messages_;
  // Whether to flip a byte in the middle of the next encoded frame either side
  // sends.
  bool corruptNextEncodedFrame_{false};
};

TEST_F(LsmrTransportTest, ASendCompletesAtBothEnds) {
  start(packsim::thrift::LsmrTransportConfig());
  Message& receive = makeMessage(kB, kMessageBytes);
  Message& send = makeMessage(kA, kMessageBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  scheduler_.runUntil(kRunFor);

  ASSERT_EQ(sides_[kA].acked.size(), 1u)
      << "the receiver's acknowledgement completes the send";
  EXPECT_EQ(sides_[kA].acked[0], &send) << "the completion names the SEND";
  ASSERT_EQ(sides_[kB].received.size(), 1u)
      << "the arriving frames complete the posted receive";
  EXPECT_EQ(sides_[kB].received[0], &receive)
      << "the completion names the receive";
  EXPECT_EQ(ctx_.dataRcvd.load(), kMessageBytes)
      << "the message's bytes count once, when the send completes";
  EXPECT_TRUE(sides_[kA].transport->verifyComplete())
      << "the sender has no work outstanding";
  EXPECT_TRUE(sides_[kB].transport->verifyComplete())
      << "the receiver has no work outstanding";
}

TEST_F(LsmrTransportTest, TheTransportsCountFramesByKindAndCompletions) {
  start(packsim::thrift::LsmrTransportConfig());
  Message& receive = makeMessage(kB, kMessageBytes);
  Message& send = makeMessage(kA, kMessageBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  scheduler_.runUntil(kRunFor);
  const packsim::thrift::LsmrTransportStats sender = statsOf(kA);
  const packsim::thrift::LsmrTransportStats receiver = statsOf(kB);

  EXPECT_EQ(*sender.dataPayloadBytesSent(), kMessageBytes)
      << "the sender sent the message's payload once";
  EXPECT_GT(*sender.dataFramesSent(), 1u)
      << "a message larger than the path MTU takes several frames";
  EXPECT_EQ(*receiver.dataFramesReceived(), *sender.dataFramesSent())
      << "every data frame arrived";
  EXPECT_EQ(*receiver.dataFramesSent(), 0u)
      << "the receiver sent no data frame";
  EXPECT_GT(*receiver.ackFramesSent(), 0u) << "the receiver acknowledged";
  EXPECT_EQ(*sender.ackFramesSent(), 0u)
      << "the sender had nothing to acknowledge";
  EXPECT_EQ(*sender.ackFramesReceived(), *receiver.ackFramesSent())
      << "every acknowledgement arrived";
  EXPECT_EQ(*receiver.rnrCancelFramesSent(), 0u)
      << "the receive was posted before the SEND arrived";
  EXPECT_EQ(
      *sender.fastRetransmissions() + *sender.timeoutRetransmissions(), 0u)
      << "a lossless link needs no retransmission";
  EXPECT_EQ(*sender.completions(), 1u) << "the send completed";
  EXPECT_EQ(*receiver.completions(), 1u) << "the receive completed";
}

TEST_F(LsmrTransportTest, ASendCompletesWithEncodedFrames) {
  packsim::thrift::LsmrTransportConfig config;
  config.adaptor()->packetMode() = packsim::thrift::LsmrPacketMode::BYTES;
  start(config);
  Message& receive = makeMessage(kB, kMessageBytes);
  Message& send = makeMessage(kA, kMessageBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  scheduler_.runUntil(kRunFor);

  EXPECT_GT(sides_[kA].encodedSent, 0u) << "the sender encoded its frames";
  EXPECT_GT(sides_[kB].encodedSent, 0u)
      << "the receiver encoded its acknowledgements";
  EXPECT_TRUE(sides_[kA].sent.empty()) << "no packet carried a frame object";
  EXPECT_TRUE(sides_[kB].sent.empty()) << "no packet carried a frame object";
  EXPECT_EQ(sides_[kA].acked.size(), 1u) << "the decoded frames were acked";
  EXPECT_EQ(sides_[kB].received.size(), 1u)
      << "the decoded frames completed the receive";
  EXPECT_EQ(*statsOf(kB).undecodableFramesReceived(), 0u)
      << "every frame passed its mCRC check";
}

TEST_F(LsmrTransportTest, AnEncodedFrameWithABadCrcIsCountedAndDropped) {
  // The transports turn lsmr's mCRC check on, whatever the command line says.
  gflags::SetCommandLineOption("libsoftmetaroce_validate_crc", "false");
  packsim::thrift::LsmrTransportConfig config;
  config.adaptor()->packetMode() = packsim::thrift::LsmrPacketMode::BYTES;
  config.protocol()->slowReceiver() = false;
  config.protocol()->minRtoUs() = 200;
  start(config);
  Message& receive = makeMessage(kB, kMessageBytes);
  Message& send = makeMessage(kA, kMessageBytes);
  socketOf(kB).recv(&receive);
  corruptNextEncodedFrame_ = true;
  socketOf(kA).send(&send);
  // Long enough for lsmr's first retransmission timeout, which these flags
  // make 4.2 ms.
  scheduler_.runUntil(Time::fromMs(20));

  EXPECT_EQ(*statsOf(kB).undecodableFramesReceived(), 1u)
      << "the receiver dropped the frame whose mCRC no longer matched";
  EXPECT_GT(
      *statsOf(kA).fastRetransmissions() +
          *statsOf(kA).timeoutRetransmissions(),
      0u)
      << "lsmr resent the dropped frame";
  EXPECT_EQ(sides_[kA].acked.size(), 1u) << "the send still completes";
  EXPECT_EQ(sides_[kB].received.size(), 1u) << "and so does the receive";
  // The flag saver restores every flag when the test body ends, so the
  // transports, which hold lsmr's flags, end first.
  sides_[kA].transport.reset();
  sides_[kB].transport.reset();
}

TEST_F(LsmrTransportTest, FramesNameQueuePairsByTheirPackSimNumbers) {
  start(packsim::thrift::LsmrTransportConfig());
  Message& receive = makeMessage(kB, kMessageBytes);
  Message& send = makeMessage(kA, kMessageBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  scheduler_.runUntil(kRunFor);

  for (const size_t side : {kA, kB}) {
    ASSERT_FALSE(sides_[side].sent.empty())
        << "precondition: each side sent frames";
    for (const SentFrame& frame : sides_[side].sent) {
      EXPECT_EQ(frame.srcQp, kQpn.at(side))
          << "a frame names its sender's PackSim queue pair";
      EXPECT_EQ(frame.dstQp, kQpn.at(1 - side))
          << "a frame names its receiver's PackSim queue pair";
    }
  }
}

TEST_F(LsmrTransportTest, AWriteCompletesAtTheWriterOnly) {
  start(packsim::thrift::LsmrTransportConfig());
  Message& write = makeMessage(kA, kMessageBytes);
  write.isWrite = true;
  socketOf(kA).send(&write);
  scheduler_.runUntil(kRunFor);

  ASSERT_EQ(sides_[kA].acked.size(), 1u)
      << "the target's acknowledgement completes the write";
  EXPECT_EQ(sides_[kA].acked[0], &write) << "the completion names the WRITE";
  EXPECT_TRUE(sides_[kB].received.empty())
      << "a write consumes no receive at the target";
  EXPECT_EQ(ctx_.dataRcvd.load(), kMessageBytes)
      << "the message's bytes count once, when the write completes";
  EXPECT_TRUE(sides_[kA].transport->verifyComplete())
      << "the writer has no work outstanding";
  EXPECT_TRUE(sides_[kB].transport->verifyComplete())
      << "the target never had work posted";
}

TEST_F(LsmrTransportTest, AWriteWithImmediateDataConsumesAPostedReceive) {
  constexpr uint32_t kImmediate = 0xC0FFEE;
  start(packsim::thrift::LsmrTransportConfig());
  Message& receive = makeMessage(kB, kMessageBytes);
  Message& write = makeMessage(kA, kMessageBytes);
  write.isWriteImm = true;
  write.writeImmData = kImmediate;
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&write);
  scheduler_.runUntil(kRunFor);

  ASSERT_EQ(sides_[kA].acked.size(), 1u) << "the write completes";
  EXPECT_EQ(sides_[kA].acked[0], &write) << "the completion names the WRITE";
  ASSERT_EQ(sides_[kB].received.size(), 1u)
      << "the immediate data completes the posted receive";
  EXPECT_EQ(sides_[kB].received[0], &receive)
      << "the completion names the receive";
  EXPECT_EQ(receive.writeImmData, kImmediate)
      << "the receive reports the immediate value the writer sent";
  EXPECT_EQ(ctx_.dataRcvd.load(), kMessageBytes)
      << "the message's bytes count once, at the writer";
}

TEST_F(LsmrTransportTest, AMessageMarkedBothWriteKindsIsAPlainWrite) {
  start(packsim::thrift::LsmrTransportConfig());
  Message& write = makeMessage(kA, kMessageBytes);
  write.isWrite = true;
  write.isWriteImm = true;
  socketOf(kA).send(&write);
  scheduler_.runUntil(kRunFor);

  ASSERT_EQ(sides_[kA].acked.size(), 1u)
      << "the write completes with no receive posted at the target, as on "
         "the RoCE transport";
  EXPECT_TRUE(sides_[kB].received.empty())
      << "the write consumes no receive at the target";
}

TEST_F(LsmrTransportTest, AReadCompletesAtTheReaderOnly) {
  start(packsim::thrift::LsmrTransportConfig());
  Message& read = makeMessage(kA, kMessageBytes);
  read.isRead = true;
  socketOf(kA).recv(&read);
  scheduler_.runUntil(kRunFor);

  ASSERT_EQ(sides_[kA].acked.size(), 1u)
      << "the read responses complete the read";
  EXPECT_EQ(sides_[kA].acked[0], &read) << "the completion names the READ";
  EXPECT_TRUE(sides_[kA].received.empty())
      << "a read is reported as acknowledged, not received";
  EXPECT_TRUE(sides_[kB].acked.empty())
      << "the target reports no acknowledgement to its workload";
  EXPECT_TRUE(sides_[kB].received.empty())
      << "the target reports no receive to its workload";
  EXPECT_EQ(ctx_.dataRcvd.load(), kMessageBytes)
      << "the message's bytes count once, when the read completes";
  EXPECT_TRUE(sides_[kA].transport->verifyComplete())
      << "the reader has no work outstanding";
}

TEST_F(LsmrTransportTest, WriteAndReadFramesCarryTheWireAddressAndKey) {
  start(packsim::thrift::LsmrTransportConfig());
  Message& write = makeMessage(kA, kMessageBytes);
  write.isWrite = true;
  Message& read = makeMessage(kA, kMessageBytes);
  read.isRead = true;
  socketOf(kA).send(&write);
  socketOf(kA).recv(&read);
  scheduler_.runUntil(kRunFor);

  ASSERT_EQ(sides_[kA].acked.size(), 2u)
      << "precondition: the target found its own regions for both";
  size_t rdmaFrames = 0;
  for (const SentFrame& frame : sides_[kA].sent) {
    if (!frame.readWriteHeader.has_value()) {
      continue;
    }
    ++rdmaFrames;
    EXPECT_EQ(frame.readWriteHeader->getMessageAddr(), LsmrQp::kWireRemoteAddr)
        << "the initiator cannot know the target's addresses";
    EXPECT_EQ(frame.readWriteHeader->getKey(), LsmrQp::kWireRemoteKey)
        << "the initiator cannot know the target's keys";
  }
  EXPECT_EQ(rdmaFrames, 3u)
      << "the write's two frames and the read's request each carried them";
}

TEST_F(LsmrTransportTest, AReadHandedToSendIsARead) {
  start(packsim::thrift::LsmrTransportConfig());
  Message& read = makeMessage(kA, kMessageBytes);
  read.isRead = true;
  socketOf(kA).send(&read);
  scheduler_.runUntil(kRunFor);

  ASSERT_EQ(sides_[kA].acked.size(), 1u)
      << "the read responses complete the read";
  EXPECT_EQ(sides_[kA].acked[0], &read) << "the completion names the READ";
  EXPECT_TRUE(sides_[kB].received.empty())
      << "a READ, unlike a SEND, consumes no receive at the target";
  EXPECT_EQ(ctx_.dataRcvd.load(), kMessageBytes)
      << "the message's bytes count once, when the read completes";
}

TEST_F(LsmrTransportTest, AQueuePairHoldsMoreWritesAndReadsThanLsmrsDefault) {
  start(packsim::thrift::LsmrTransportConfig());
  // One more than the work requests lsmr gives a queue pair by default.
  constexpr size_t kMessages = libsoftmetaroce::kDefaultQpWorkRequests + 1;
  for (size_t i = 0; i < kMessages; ++i) {
    Message& write = makeMessage(kA, kMessageBytes);
    write.isWrite = true;
    socketOf(kA).send(&write);
    Message& read = makeMessage(kA, kMessageBytes);
    read.isRead = true;
    socketOf(kA).recv(&read);
  }
  scheduler_.runUntil(kRunFor);

  EXPECT_EQ(sides_[kA].acked.size(), 2 * kMessages)
      << "every WRITE and every READ completes";
}

TEST_F(LsmrTransportTest, AZeroByteWriteIsRefused) {
  start(packsim::thrift::LsmrTransportConfig());
  Message& write = makeMessage(kA, /*bytes=*/0);
  write.isWrite = true;
  Socket& socket = socketOf(kA);
  EXPECT_THAT(
      [&] { socket.send(&write); },
      ThrowsMessage<std::invalid_argument>(HasSubstr("zero-byte RDMA WRITE")))
      << "lsmr refuses a plain WRITE with nothing to write";
  EXPECT_TRUE(sides_[kA].transport->verifyComplete())
      << "the refused WRITE leaves no work outstanding";
}

TEST_F(LsmrTransportTest, AFrameForAPairTheReceiverHasNotUsedCreatesIt) {
  start(packsim::thrift::LsmrTransportConfig());
  Message& send = makeMessage(kA, kMessageBytes);
  Message& receive = makeMessage(kB, kMessageBytes);
  socketOf(kA).send(&send);
  // The receive is posted after the first frame has arrived and been refused.
  ctx_.schedule(Time::fromUs(20), [&] { socketOf(kB).recv(&receive); });
  scheduler_.runUntil(Time::fromUs(10));
  ASSERT_EQ(sides_[kB].transport->getSockets().size(), 1u)
      << "the first frame's arrival made the receiver's socket";
  scheduler_.runUntil(kRunFor);

  EXPECT_EQ(sides_[kB].transport->getSockets().size(), 1u)
      << "the later receive used the socket the frame made";
  EXPECT_EQ(*statsOf(kB).socketsMadeOnArrival(), 1u)
      << "the receiver counts the socket a frame made";
  EXPECT_GT(*statsOf(kB).rnrCancelFramesSent(), 0u)
      << "the receiver cancels its refusal once the receive is posted";
  EXPECT_EQ(
      *statsOf(kA).rnrCancelFramesReceived(),
      *statsOf(kB).rnrCancelFramesSent())
      << "every RNR-Cancel arrived";
  ASSERT_EQ(sides_[kB].received.size(), 1u)
      << "the send is delivered once the receive is posted";
  ASSERT_EQ(sides_[kA].acked.size(), 1u) << "the send completes";
}

TEST_F(LsmrTransportTest, AnOutputQueueLimitOfFourLetsFourFramesWaitAtThePort) {
  packsim::thrift::LsmrTransportConfig config;
  config.adaptor()->outputQueuePacketLimit() = 4;
  useInstantMemory();
  start(config);
  Message& receive = makeMessage(kB, kLargeMessageBytes);
  Message& send = makeMessage(kA, kLargeMessageBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  scheduler_.runUntil(kRunFor);

  ASSERT_EQ(sides_[kA].acked.size(), 1u) << "precondition: the send completes";
  EXPECT_EQ(sides_[kA].mostAtPort, 4u)
      << "frames read back to back fill the port up to the output queue limit";
}

TEST_F(LsmrTransportTest, AnOutputQueueLimitOfOneLetsOneFrameWaitAtThePort) {
  packsim::thrift::LsmrTransportConfig config;
  config.adaptor()->outputQueuePacketLimit() = 1;
  useInstantMemory();
  start(config);
  Message& receive = makeMessage(kB, kLargeMessageBytes);
  Message& send = makeMessage(kA, kLargeMessageBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  scheduler_.runUntil(kRunFor);

  ASSERT_EQ(sides_[kA].acked.size(), 1u)
      << "precondition: the send completes one frame at a time";
  EXPECT_EQ(sides_[kA].mostAtPort, 1u)
      << "a limit of one never lets a second frame wait at the port";
}

TEST_F(LsmrTransportTest, AFrameDroppedAtThePortLeavesTheOutputQueue) {
  packsim::thrift::LsmrTransportConfig config;
  config.adaptor()->outputQueuePacketLimit() = 1;
  start(config);
  sides_[kA].dropsAtPort = true;
  Message& receive = makeMessage(kB, kLargeMessageBytes);
  Message& send = makeMessage(kA, kLargeMessageBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  scheduler_.runUntil(kRunFor);

  EXPECT_GT(sides_[kA].sent.size(), 1u)
      << "each drop frees the output queue's one place for the next frame";
}

TEST_F(
    LsmrTransportTest,
    ALostFrameResentWhenItsRtoExpiresCountsAsATimeoutRetransmission) {
  packsim::thrift::LsmrTransportConfig config;
  // With slow-receiver mode off and a round-trip estimate far below the
  // floor, the first RTO (retransmission timeout) is the floor, 1 ms.
  config.protocol()->slowReceiver() = false;
  config.protocol()->initialEstRttUs() = 100;
  config.protocol()->initialMdevRttUs() = 100;
  config.protocol()->minRtoUs() = 1000;
  start(config);
  sides_[kA].framesToDrop = 1;
  Message& receive = makeMessage(kB, kOneFrameBytes);
  Message& send = makeMessage(kA, kOneFrameBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  scheduler_.runUntil(kRunFor);

  ASSERT_EQ(sides_[kA].acked.size(), 1u)
      << "precondition: the send completes once its only frame is resent";
  const packsim::thrift::LsmrTransportStats sender = statsOf(kA);
  EXPECT_EQ(*sender.timeoutRetransmissions(), 1u)
      << "no later frame tells the receiver of the loss, so only the RTO "
         "resends the frame";
  EXPECT_EQ(*sender.fastRetransmissions(), 0u)
      << "the sender resent no frame before the RTO expired";
  EXPECT_EQ(
      std::ranges::count(
          sides_[kA].hopLimitsSent, libsoftmetaroce::kFastRetransmitHopLimit),
      0)
      << "lsmr claims the RTO's resend before any acknowledgement, so the "
         "resend leaves with the default hop limit";
}

TEST_F(
    LsmrTransportTest,
    ALostFrameResentBeforeItsRtoExpiresCountsAsAFastRetransmission) {
  start(packsim::thrift::LsmrTransportConfig());
  sides_[kA].framesToDrop = 1;
  Message& receive = makeMessage(kB, kLargeMessageBytes);
  Message& send = makeMessage(kA, kLargeMessageBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  scheduler_.runUntil(kRunFor);

  ASSERT_EQ(sides_[kA].acked.size(), 1u)
      << "precondition: the send completes within the run, before lsmr's "
         "first RTO";
  const packsim::thrift::LsmrTransportStats sender = statsOf(kA);
  EXPECT_EQ(*sender.fastRetransmissions(), 1u)
      << "the frames after the lost one tell the receiver of the loss, and "
         "its reply makes the sender resend the lost frame once";
  EXPECT_EQ(*sender.timeoutRetransmissions(), 0u) << "no RTO expired";
  const std::vector<uint8_t>& hopLimits = sides_[kA].hopLimitsSent;
  EXPECT_EQ(
      std::ranges::count(hopLimits, libsoftmetaroce::kFastRetransmitHopLimit),
      1)
      << "the resent frame leaves with the hop limit that marks a fast "
         "retransmission";
  EXPECT_EQ(
      std::ranges::count(hopLimits, kDefaultHopLimit),
      static_cast<std::ptrdiff_t>(hopLimits.size()) - 1)
      << "every other frame leaves with Linux's default hop limit";
}

TEST_F(LsmrTransportTest, AQueuePairHoldsMoreWorkRequestsThanLsmrsDefault) {
  start(packsim::thrift::LsmrTransportConfig());
  // One more than the work requests lsmr gives a queue pair by default.
  constexpr size_t kMessages = libsoftmetaroce::kDefaultQpWorkRequests + 1;
  for (size_t i = 0; i < kMessages; ++i) {
    socketOf(kB).recv(&makeMessage(kB, kMessageBytes));
  }
  for (size_t i = 0; i < kMessages; ++i) {
    socketOf(kA).send(&makeMessage(kA, kMessageBytes));
  }
  scheduler_.runUntil(kRunFor);

  EXPECT_EQ(sides_[kB].received.size(), kMessages)
      << "every posted receive completes";
  EXPECT_EQ(sides_[kA].acked.size(), kMessages) << "every send completes";
}

TEST_F(
    LsmrTransportTest,
    AWorkloadMayDeleteAMessageWhenItHearsOfItsCompletion) {
  start(packsim::thrift::LsmrTransportConfig());
  const auto deleteMessage = [this](Message* msg) {
    std::erase_if(messages_, [msg](const std::unique_ptr<Message>& owned) {
      return owned.get() == msg;
    });
  };
  for (const size_t side : {kA, kB}) {
    sides_[side].transport->setOnMessageAckedCallback(deleteMessage);
    sides_[side].transport->setOnMessageReceivedCallback(deleteMessage);
  }
  socketOf(kB).recv(&makeMessage(kB, kMessageBytes));
  socketOf(kA).send(&makeMessage(kA, kMessageBytes));
  scheduler_.runUntil(kRunFor);

  EXPECT_TRUE(messages_.empty())
      << "both work requests completed, and each callback deleted its message";
  EXPECT_EQ(ctx_.dataRcvd.load(), kMessageBytes)
      << "the send's bytes were counted before its message was deleted";
  EXPECT_TRUE(sides_[kA].transport->verifyComplete())
      << "the queue pair forgot the send before reporting it";
}

TEST_F(LsmrTransportTest, AnUnfinishedSendFailsVerifyComplete) {
  start(packsim::thrift::LsmrTransportConfig());
  Message& receive = makeMessage(kB, kMessageBytes);
  Message& send = makeMessage(kA, kMessageBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  // Before the first frame can reach the receiver.
  scheduler_.runUntil(kSerialization);
  EXPECT_FALSE(sides_[kA].transport->verifyComplete())
      << "a send whose acknowledgement has not arrived is outstanding";

  scheduler_.runUntil(kRunFor);
  EXPECT_TRUE(sides_[kA].transport->verifyComplete())
      << "the acknowledged send is complete";
}

TEST_F(LsmrTransportTest, AReceiveNothingUsedDoesNotFailVerifyComplete) {
  start(packsim::thrift::LsmrTransportConfig());
  Message& receive = makeMessage(kB, kMessageBytes);
  socketOf(kB).recv(&receive);
  scheduler_.runUntil(kRunFor);

  EXPECT_TRUE(sides_[kB].received.empty())
      << "precondition: no send matched the receive";
  EXPECT_TRUE(sides_[kB].transport->verifyComplete())
      << "workloads post receives ahead, so an unused one is not unfinished "
         "work";
}

TEST_F(LsmrTransportTest, APacketWithNoFrameIsCountedAndDropped) {
  start(packsim::thrift::LsmrTransportConfig());
  const PacketPtr empty = createPacket<PacketType::LSMR_FRAME>(0);
  EXPECT_TRUE(sides_[kB].transport->onPacketRcvd(empty, nullptr))
      << "the transport takes every LSMR_FRAME packet";
  EXPECT_EQ(*statsOf(kB).emptyPacketsReceived(), 1u)
      << "a packet whose frame is gone is counted";
  EXPECT_TRUE(sides_[kB].transport->getSockets().empty())
      << "a packet whose frame is gone makes no socket";
}

TEST_F(LsmrTransportTest, AQueuePairNumberWiderThanLsmrsFieldIsRefused) {
  start(packsim::thrift::LsmrTransportConfig());
  EXPECT_THAT(
      [&] {
        (void)sides_[kA].transport->findOrMakeSocket(
            idOf(kB), libsoftmetaroce::kQpIdMask + 1, kQpn.at(kB));
      },
      ThrowsMessage<std::invalid_argument>(HasSubstr("24-bit")))
      << "lsmr's frames carry 24-bit queue pair numbers";
}

TEST_F(LsmrTransportTest, AMaxMessageBytesOfZeroIsRefused) {
  packsim::thrift::LsmrTransportConfig config;
  config.adaptor()->maxMessageBytes() = 0;
  const packsim::thrift::NicConfig nicConfig;
  EXPECT_THAT(
      [&] { (void)LsmrTransport(&ctx_, idOf(kA), &nicConfig, config); },
      ThrowsMessage<std::invalid_argument>(HasSubstr("maxMessageBytes")))
      << "each region holds at least one byte";
}

TEST_F(LsmrTransportTest, AMessageLargerThanTheRegionsIsRefused) {
  packsim::thrift::LsmrTransportConfig config;
  config.adaptor()->maxMessageBytes() = 4096;
  start(config);
  Message& send = makeMessage(kA, 8192);
  Socket& socket = socketOf(kA);
  EXPECT_THAT(
      [&] { socket.send(&send); },
      ThrowsMessage<std::invalid_argument>(HasSubstr("maxMessageBytes")))
      << "a message must fit the region its work request names";
}

TEST_F(LsmrTransportTest, AnUnsupportedPathMtuIsRefused) {
  packsim::thrift::LsmrTransportConfig config;
  config.protocol()->pathMtuBytes() = 1500;
  const packsim::thrift::NicConfig nicConfig;
  EXPECT_THAT(
      [&] { (void)LsmrTransport(&ctx_, idOf(kA), &nicConfig, config); },
      ThrowsMessage<std::invalid_argument>(HasSubstr("pathMtuBytes")))
      << "lsmr supports the verbs path MTUs only";
}

TEST_F(LsmrTransportTest, AnUnknownPacketModeIsRefused) {
  packsim::thrift::LsmrTransportConfig config;
  config.adaptor()->packetMode() = packsim::thrift::LsmrPacketMode::UNKNOWN;
  const packsim::thrift::NicConfig nicConfig;
  EXPECT_THAT(
      [&] { (void)LsmrTransport(&ctx_, idOf(kA), &nicConfig, config); },
      ThrowsMessage<std::invalid_argument>(HasSubstr("packetMode")))
      << "a mode that is neither OBJECT nor BYTES would otherwise run as "
         "OBJECT without saying so";
}

TEST_F(LsmrTransportTest, TheTransportsWriteLsmrsFlagsOnceTheTopologyIsBuilt) {
  const std::optional<std::string> minRtoBefore =
      flagValue("libsoftmetaroce_min_rto_us");
  ASSERT_TRUE(minRtoBefore.has_value()) << "precondition: lsmr has the flag";
  packsim::thrift::LsmrTransportConfig config;
  config.protocol()->minRtoUs() = 1000;
  start(config);
  EXPECT_EQ(flagValue("libsoftmetaroce_min_rto_us"), minRtoBefore)
      << "a transport writes the flags once the topology is built, when the "
         "NIC's ports, and so its rate, are known";

  finishTopology();

  EXPECT_EQ(flagValue("libsoftmetaroce_min_rto_us"), "1000")
      << "a flag the config sets reaches lsmr";
  EXPECT_EQ(flagValue("libsoftmetaroce_nic_rate_gbps"), "200")
      << "the transport gives lsmr's rate hints the NIC's default 200 Gbps";
  for (Side& side : sides_) {
    side.transport.reset();
  }
  EXPECT_EQ(flagValue("libsoftmetaroce_min_rto_us"), "1000")
      << "the flags keep their values after the run's last transport";
}

TEST_F(LsmrTransportTest, AFieldLeftUnsetLeavesItsFlagUnset) {
  start(packsim::thrift::LsmrTransportConfig());

  finishTopology();

  EXPECT_TRUE(
      gflags::GetCommandLineFlagInfoOrDie("libsoftmetaroce_max_rto_us")
          .is_default)
      << "lsmr applies its slow-receiver ceiling only to an RTO ceiling that "
         "nothing set";
}

TEST_F(LsmrTransportTest, TheRcnQwndMaxFloorFieldSetsItsFlag) {
  packsim::thrift::LsmrTransportConfig config;
  config.protocol()->rcnQwndMaxFloor() = 4;
  start(config);

  finishTopology();

  EXPECT_EQ(flagValue("libsoftmetaroce_rcn_qwnd_max_floor"), "4")
      << "rcnQwndMaxFloor reaches lsmr as its window-cap floor flag";
}

TEST_F(LsmrTransportTest, AnLsmrFlagSetOutsideTheConfigIsRefused) {
  gflags::SetCommandLineOption("libsoftmetaroce_initialmsn", "5");
  start(packsim::thrift::LsmrTransportConfig());

  EXPECT_THAT(
      [&] { sides_[kA].transport->onTopologyBuilt(); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("libsoftmetaroce_initialmsn is set to '5'")))
      << "the run's config must record every flag lsmr reads, so the command "
         "line may not choose the sequence number lsmr starts from";
}

TEST_F(LsmrTransportTest, NicsOfDifferentRatesAreRefused) {
  sides_[kB].nicConfig.speed() = "400Gbps";
  start(packsim::thrift::LsmrTransportConfig());
  sides_[kA].transport->onTopologyBuilt();

  EXPECT_THAT(
      [&] { sides_[kB].transport->onTopologyBuilt(); },
      ThrowsMessage<std::invalid_argument>(AllOf(
          HasSubstr(fmt::format("NIC {}", idOf(kB).toString())),
          HasSubstr("alike"))))
      << "the NIC's rate is one of the flags that every lsmr transport of a "
         "run must set alike";
}

TEST_F(LsmrTransportTest, ALaterRunCanChangeFlowCounts) {
  {
    const gflags::FlagSaver firstRunFlags;
    start(packsim::thrift::LsmrTransportConfig());
    finishTopology();
    (void)socketOf(kA);
    (void)socketOf(kB);
    for (Side& side : sides_) {
      side.transport.reset();
    }
  }
  packsim::thrift::LsmrTransportConfig fewerFlows;
  fewerFlows.protocol()->txFlows() = 1;
  fewerFlows.protocol()->rxFlows() = 4;
  start(fewerFlows);
  for (Side& side : sides_) {
    side.transport->addAvailableNicPort(0);
    side.transport->addAvailableNicPort(1);
    EXPECT_NO_THROW(side.transport->onTopologyBuilt())
        << "a later run in the same process must accept different flow counts";
  }
  Message& receive = makeMessage(kB, kLargeMessageBytes);
  Message& send = makeMessage(kA, kLargeMessageBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  scheduler_.runUntil(kRunFor);

  ASSERT_EQ(sides_[kA].acked.size(), 1u)
      << "a later run with different flow counts must complete a SEND";
  std::set<uint16_t> dataPorts;
  for (const SentFrame& frame : sides_[kA].sent) {
    if (frame.opcode.isData() && frame.egressNicPort.has_value()) {
      dataPorts.emplace(*frame.egressNicPort);
    }
  }
  EXPECT_EQ(dataPorts.size(), 1u)
      << "the later run's single transmit flow keeps the queue pair on one "
         "port pair, where the first run's 8 flows would use both";
}

TEST_F(LsmrTransportTest, TheTopologyOfANicIsBuiltOnce) {
  start(packsim::thrift::LsmrTransportConfig());
  finishTopology();

  EXPECT_THAT(
      [&] { sides_[kA].transport->onTopologyBuilt(); },
      ThrowsMessage<std::runtime_error>(HasSubstr("twice")));
}

TEST_F(LsmrTransportTest, FramesLeaveAfterTheTransmitDelayOfTheirKind) {
  packsim::thrift::LsmrTransportConfig config;
  // Both round to the nearest picosecond: to 250 ns and to 40.001 ns.
  config.adaptor()->payloadReadIssueDelayNs() = 250.0004;
  config.adaptor()->ackGenerationDelayNs() = 40.0006;
  useOneFrameMemory();
  start(config);
  Message& receive = makeMessage(kB, kOneFrameBytes);
  Message& send = makeMessage(kA, kOneFrameBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  scheduler_.runUntil(kRunFor);

  ASSERT_FALSE(sides_[kA].sent.empty())
      << "precondition: the sender sent its one data frame";
  ASSERT_TRUE(sides_[kA].sent[0].opcode.isData())
      << "precondition: the sender's first frame is its data frame";
  const Time dataLeft = Time::fromNs(250) + kOneFrameMemoryTime;
  EXPECT_EQ(sides_[kA].sent[0].at, dataLeft)
      << "the data frame, claimed at 0, leaves after the 250 ns issue delay "
         "and its 1024 ns payload read";
  ASSERT_FALSE(sides_[kB].sent.empty())
      << "precondition: the receiver acknowledged the data frame";
  ASSERT_TRUE(sides_[kB].sent[0].opcode.isAnAck())
      << "precondition: the receiver's first frame is its acknowledgement";
  EXPECT_EQ(
      sides_[kB].sent[0].at,
      dataLeft + kSerialization + kPropagation + Time::fromPs(40'001))
      << "the acknowledgement, built when the data frame arrives, leaves "
         "40.001 ns later";
  EXPECT_EQ(sides_[kA].acked.size(), 1u) << "the send completes";
}

TEST_F(LsmrTransportTest, FramesReachLsmrAfterTheReceiveDelayOfTheirKind) {
  packsim::thrift::LsmrTransportConfig config;
  config.adaptor()->dataRxProcessingDelayNs() = 300;
  config.adaptor()->ackRxProcessingDelayNs() = 70;
  useOneFrameMemory();
  start(config);
  Message& receive = makeMessage(kB, kOneFrameBytes);
  Message& send = makeMessage(kA, kOneFrameBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  scheduler_.runUntil(kRunFor);

  ASSERT_FALSE(sides_[kA].sent.empty() || sides_[kB].sent.empty())
      << "precondition: the sender sent its data frame and the receiver its "
         "acknowledgement";
  ASSERT_EQ(sides_[kA].sent[0].at, kOneFrameMemoryTime)
      << "precondition: the data frame leaves when its payload read completes";
  const Time dataArrived = kOneFrameMemoryTime + kSerialization + kPropagation;
  const Time ackLeft = dataArrived + Time::fromNs(300);
  EXPECT_EQ(sides_[kB].sent[0].at, ackLeft)
      << "the receiver acknowledges the data frame when lsmr processes it, "
         "300 ns after it arrives";
  ASSERT_EQ(sides_[kA].ackedAt.size(), 1u)
      << "precondition: the send completes";
  EXPECT_EQ(
      sides_[kA].ackedAt[0],
      ackLeft + kSerialization + kPropagation + Time::fromNs(70))
      << "the send completes when lsmr processes the acknowledgement, 70 ns "
         "after it arrives";
}

TEST_F(LsmrTransportTest, APingIsAnsweredAfterTheDataReceiveDelayAlone) {
  packsim::thrift::LsmrTransportConfig config;
  config.adaptor()->payloadReadIssueDelayNs() = 250;
  config.adaptor()->ackGenerationDelayNs() = 40;
  config.adaptor()->dataRxProcessingDelayNs() = 300;
  config.adaptor()->ackRxProcessingDelayNs() = 70;
  useOneFrameMemory();
  // Charge A's payload writes, with no fixed latency.
  sides_[kA].nicConfig.writeLatencyNs() = 0;
  start(config);
  // B's data frame reaches A at dataArrived and holds A's memory for its
  // 1024 ns payload write. A ping from B reaches A 100 ns later, during that
  // write. lsmr answers a ping as it processes it.
  Message& receive = makeMessage(kA, kOneFrameBytes);
  Message& send = makeMessage(kB, kOneFrameBytes);
  socketOf(kA).recv(&receive);
  socketOf(kB).send(&send);
  const Time dataArrived =
      Time::fromNs(250) + kOneFrameMemoryTime + kSerialization + kPropagation;
  const Time pingArrived = dataArrived + Time::fromNs(100);
  const IPConnection fromB{.srcId = idOf(kB), .dstId = idOf(kA)};
  ctx_.schedule(pingArrived, [&] {
    EXPECT_TRUE(
        sides_[kA].transport->onPacketRcvd(pingFrom(kB, fromB), nullptr));
  });
  scheduler_.runUntil(kRunFor);

  const std::vector<SentFrame>& sentByA = sides_[kA].sent;
  const auto ack = std::ranges::find_if(
      sentByA, [](const SentFrame& frame) { return frame.opcode.isAnAck(); });
  ASSERT_NE(ack, sentByA.end())
      << "precondition: A acknowledged the data frame";
  ASSERT_EQ(
      ack->at,
      dataArrived + Time::fromNs(300) + kOneFrameMemoryTime + Time::fromNs(40))
      << "precondition: lsmr processed the data frame after its 1024 ns "
         "payload write, so the write was in progress when the ping arrived";
  const auto response = std::ranges::find_if(
      sentByA, [](const SentFrame& frame) { return frame.opcode.isControl(); });
  ASSERT_NE(response, sentByA.end()) << "precondition: lsmr answered the ping";
  EXPECT_EQ(response->at, pingArrived + Time::fromNs(300))
      << "a control frame reaches lsmr after the 300 ns receive delay of a "
         "data frame, not the 70 ns of an acknowledgement, without waiting for "
         "the payload write in progress, and leaves without the 40 ns delay of "
         "an acknowledgement or the 250 ns delay of a data frame";
}

TEST_F(LsmrTransportTest, AReceivedDataFrameWaitsForItsPayloadWriteToo) {
  packsim::thrift::LsmrTransportConfig config;
  config.adaptor()->dataRxProcessingDelayNs() = 300;
  useOneFrameMemory();
  // Charge the receiver's payload writes, with no fixed latency.
  sides_[kB].nicConfig.writeLatencyNs() = 0;
  start(config);
  Message& receive = makeMessage(kB, kOneFrameBytes);
  Message& send = makeMessage(kA, kOneFrameBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  scheduler_.runUntil(kRunFor);

  ASSERT_FALSE(sides_[kA].sent.empty() || sides_[kB].sent.empty())
      << "precondition: the sender sent its data frame and the receiver its "
         "acknowledgement";
  ASSERT_EQ(sides_[kA].sent[0].at, kOneFrameMemoryTime)
      << "precondition: the data frame leaves when its payload read completes";
  EXPECT_EQ(
      sides_[kB].sent[0].at,
      kOneFrameMemoryTime + kSerialization + kPropagation + Time::fromNs(300) +
          kOneFrameMemoryTime)
      << "lsmr processes the data frame 300 ns plus its 1024 ns payload write "
         "after it arrives";
}

TEST_F(LsmrTransportTest, DataFramesLeaveAtLeastTheMinPacketIntervalApart) {
  packsim::thrift::LsmrTransportConfig config;
  // Rounds to 100 ns.
  config.adaptor()->minPacketIntervalNs() = 100.0004;
  // Memory fast enough that a frame's payload read takes 1 ns, so that the
  // read does not hide the interval.
  for (Side& side : sides_) {
    side.nicConfig.readGbps() = kFourBytesPerNsGbps * 1024;
    side.nicConfig.readLatencyNs() = 0;
  }
  start(config);
  Message& receive = makeMessage(kB, kMessageBytes);
  Message& send = makeMessage(kA, kMessageBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  scheduler_.runUntil(kRunFor);

  ASSERT_GE(sides_[kA].sent.size(), 2u)
      << "precondition: an 8 KiB send at a 4 KiB MTU takes two data frames";
  ASSERT_TRUE(
      sides_[kA].sent[0].opcode.isData() && sides_[kA].sent[1].opcode.isData())
      << "precondition: the sender's first two frames are its data frames";
  EXPECT_EQ(sides_[kA].sent[1].at - sides_[kA].sent[0].at, Time::fromNs(100))
      << "the second data frame is claimed 100 ns after the first, and each "
         "leaves 1 ns after its claim";
  EXPECT_EQ(sides_[kA].acked.size(), 1u) << "the paced send completes";
}

TEST_F(LsmrTransportTest, AnInvalidNicTimingSettingIsRefused) {
  const packsim::thrift::NicConfig nicConfig;
  for (const auto& [name, set] : kNicTimingSettings) {
    // 2e13 ns is more than 2^64 fs, about 1.8e13 ns.
    for (const double ns :
         {-1.0,
          std::numeric_limits<double>::quiet_NaN(),
          std::numeric_limits<double>::infinity(),
          2e13}) {
      packsim::thrift::LsmrTransportConfig config;
      set(config, ns);
      EXPECT_THAT(
          [&] { (void)LsmrTransport(&ctx_, idOf(kA), &nicConfig, config); },
          ThrowsMessage<std::invalid_argument>(HasSubstr(name)))
          << "a Time holds a finite, non-negative duration below 2^64 fs; "
          << name << " was " << ns;
    }
  }
}

TEST_F(
    LsmrTransportTest,
    ANicTimingSettingBelowTwoToTheSixtyFourFemtosecondsIsAccepted) {
  const packsim::thrift::NicConfig nicConfig;
  for (const auto& [name, set] : kNicTimingSettings) {
    packsim::thrift::LsmrTransportConfig config;
    set(config, 1.8e13);
    EXPECT_NO_THROW((void)LsmrTransport(&ctx_, idOf(kA), &nicConfig, config))
        << "1.8e13 ns of " << name << " is below 2^64 fs";
  }
}

TEST_F(LsmrTransportTest, AQueuePairOfTwoPortNicsSendsFromBothPorts) {
  start(packsim::thrift::LsmrTransportConfig());
  for (Side& side : sides_) {
    side.transport->addAvailableNicPort(0);
    side.transport->addAvailableNicPort(1);
  }
  Message& send = makeMessage(kA, kLargeMessageBytes);
  Message& recv = makeMessage(kB, kLargeMessageBytes);
  socketOf(kB).recv(&recv);
  socketOf(kA).send(&send);
  scheduler_.runUntil(kRunFor);

  ASSERT_EQ(sides_[kA].acked.size(), 1u)
      << "precondition: the send completes over two port pairs";
  ASSERT_EQ(sides_[kB].received.size(), 1u)
      << "precondition: the receive completes";
  std::set<uint16_t> dataPorts;
  for (const SentFrame& frame : sides_[kA].sent) {
    ASSERT_TRUE(frame.egressNicPort.has_value())
        << "every frame of a NIC with registered ports names its port";
    EXPECT_EQ(frame.dstNicPort, frame.egressNicPort)
        << "each port is paired with the peer's port of the same number";
    if (frame.opcode.isData()) {
      dataPorts.emplace(*frame.egressNicPort);
    }
  }
  EXPECT_EQ(dataPorts, (std::set<uint16_t>{0, 1}))
      << "lsmr spreads the queue pair's flows over both port pairs";
  for (const SentFrame& frame : sides_[kB].sent) {
    EXPECT_TRUE(frame.egressNicPort.has_value())
        << "the receiver's frames name their port too";
  }
}

TEST_F(LsmrTransportTest, AReplyLeavesFromThePortItsCauseArrivedOn) {
  start(packsim::thrift::LsmrTransportConfig());
  for (Side& side : sides_) {
    side.transport->addAvailableNicPort(0);
    side.transport->addAvailableNicPort(1);
  }
  finishTopology();
  // A ping that left B from port 1. lsmr answers a ping at once, with one of
  // the replies it addresses to the address the packet came from.
  const IPConnection fromB{.srcId = idOf(kB), .dstId = idOf(kA)};
  const PacketPtr ping = pingThroughPort(kB, /*port=*/1, fromB);
  ASSERT_TRUE(sides_[kA].transport->onPacketRcvd(ping, nullptr));
  scheduler_.runUntil(kRunFor);

  ASSERT_EQ(sides_[kA].sent.size(), 1u)
      << "precondition: lsmr answered the ping";
  const SentFrame& reply = sides_[kA].sent[0];
  EXPECT_TRUE(reply.opcode.isControl())
      << "precondition: the frame is lsmr's ping response";
  EXPECT_EQ(reply.egressNicPort, 1)
      << "the transport gives lsmr the address of the port the ping left B "
         "from, so the reply leaves A from the port paired with it";
  EXPECT_EQ(reply.dstNicPort, 1)
      << "the reply lands on the port of B that the ping left from";
}

TEST_F(LsmrTransportTest, AFrameForAPortTheNicDoesNotHaveIsRefused) {
  start(packsim::thrift::LsmrTransportConfig());
  sides_[kA].transport->addAvailableNicPort(0);
  sides_[kA].transport->addAvailableNicPort(1);
  sides_[kB].transport->addAvailableNicPort(0);
  sides_[kB].transport->addAvailableNicPort(2);
  const IPConnection fromA{.srcId = idOf(kA), .dstId = idOf(kB)};
  const PacketPtr ping = pingThroughPort(kA, /*port=*/1, fromA);

  EXPECT_THAT(
      [&] { (void)sides_[kB].transport->onPacketRcvd(ping, nullptr); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("its port 1, which it does not have")))
      << "the NIC's lsmr host takes a frame only at the address of one of its "
         "ports, and B has no port 1";
}

TEST_F(LsmrTransportTest, ANicWithoutRegisteredPortsRefusesAFrameForPortOne) {
  start(packsim::thrift::LsmrTransportConfig());
  sides_[kB].transport->addAvailableNicPort(0);
  sides_[kB].transport->addAvailableNicPort(1);
  const IPConnection fromB{.srcId = idOf(kB), .dstId = idOf(kA)};
  const PacketPtr ping = pingThroughPort(kB, /*port=*/1, fromB);

  EXPECT_THAT(
      [&] { (void)sides_[kA].transport->onPacketRcvd(ping, nullptr); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("its port 1, which it does not have")))
      << "a NIC without registered ports has one address, that of port 0";
}

TEST_F(LsmrTransportTest, FramesOfANicWithoutRegisteredPortsNameNoPort) {
  start(packsim::thrift::LsmrTransportConfig());
  Message& send = makeMessage(kA, kMessageBytes);
  Message& recv = makeMessage(kB, kMessageBytes);
  socketOf(kB).recv(&recv);
  socketOf(kA).send(&send);
  scheduler_.runUntil(kRunFor);

  ASSERT_FALSE(sides_[kA].sent.empty()) << "precondition: the NIC sent frames";
  for (const SentFrame& frame : sides_[kA].sent) {
    EXPECT_FALSE(frame.egressNicPort.has_value())
        << "the endpoint of a NIC that registered no ports routes the packet";
    EXPECT_FALSE(frame.dstNicPort.has_value())
        << "a frame of a NIC that registered no ports names no destination "
           "port";
  }
}

TEST_F(LsmrTransportTest, TheNicRateCoversEveryPort) {
  start(packsim::thrift::LsmrTransportConfig());
  for (Side& side : sides_) {
    side.transport->addAvailableNicPort(0);
    side.transport->addAvailableNicPort(1);
  }
  (void)socketOf(kA);
  EXPECT_EQ(flagValue("libsoftmetaroce_nic_rate_gbps"), "400")
      << "lsmr's rate hints read the rate of both 200 Gbps ports";
}

TEST_F(LsmrTransportTest, TheDefaultOutputQueueLimitCoversTheRateOfEveryPort) {
  packsim::thrift::LsmrTransportConfig config;
  // lsmr's fixed window of 64 frames per flow, so that the window does not
  // stop the sender before the output queue limit does.
  config.protocol()->ccAlgorithm() = "static:64";
  useInstantMemory();
  // Frames reach A's port 1 ns apart and each waits there 1 us, so without a
  // limit all of a 64-frame send would wait at once.
  sides_[kA].serialization = Time::fromUs(1);
  start(config);
  for (Side& side : sides_) {
    side.transport->addAvailableNicPort(0);
    side.transport->addAvailableNicPort(1);
  }
  Message& receive = makeMessage(kB, kSixtyFourFrameBytes);
  Message& send = makeMessage(kA, kSixtyFourFrameBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  scheduler_.runUntil(kRunFor);

  ASSERT_EQ(sides_[kA].acked.size(), 1u) << "precondition: the send completes";
  EXPECT_EQ(sides_[kA].mostAtPort, 32u)
      << "the default limit is the MetaRoCE transport's 64 frames per 800 "
         "Gbps, taken at the 400 Gbps of both 200 Gbps ports";
}

TEST_F(LsmrTransportTest, MorePortsThanAQueuePairHasPortPairsAreRefused) {
  start(packsim::thrift::LsmrTransportConfig());
  for (uint16_t port = 0; port < libsoftmetaroce::kMaxPorts; ++port) {
    sides_[kA].transport->addAvailableNicPort(port);
  }
  EXPECT_NO_THROW(sides_[kA].transport->addAvailableNicPort(0))
      << "registering a port again adds no port";
  EXPECT_THAT(
      [&] {
        sides_[kA].transport->addAvailableNicPort(
            static_cast<uint16_t>(libsoftmetaroce::kMaxPorts));
      },
      ThrowsMessage<std::invalid_argument>(HasSubstr("more than 16 ports")))
      << "an lsmr queue pair holds at most 16 port pairs, one per port";
}

TEST_F(LsmrTransportTest, APortRegisteredAfterTheTopologyIsBuiltIsRefused) {
  start(packsim::thrift::LsmrTransportConfig());
  sides_[kA].transport->addAvailableNicPort(0);
  finishTopology();
  EXPECT_THAT(
      [&] { sides_[kA].transport->addAvailableNicPort(1); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("after the topology was built")))
      << "the transport wrote lsmr's rate flag from the NIC's ports";
}

TEST_F(LsmrTransportTest, AQueuePairMadeBeforeTheTopologyIsBuiltIsRefused) {
  start(packsim::thrift::LsmrTransportConfig());
  EXPECT_THAT(
      [&] {
        (void)sides_[kA].transport->findOrMakeSocket(
            idOf(kB), kQpn.at(kA), kQpn.at(kB));
      },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("before its topology was built")))
      << "lsmr's flags for the run are written only when the topology is "
         "built";
}

TEST_F(LsmrTransportTest, TheTransportDoesNotQueryPortReachability) {
  start(packsim::thrift::LsmrTransportConfig());
  for (Side& side : sides_) {
    side.transport->addAvailableNicPort(0);
    side.transport->addAvailableNicPort(1);
  }
  int queries = 0;
  const auto countQuery = [&queries](uint16_t, const FlexDeviceId&) {
    ++queries;
    return std::set<uint16_t>{};
  };
  sides_[kA].transport->setPortTopology(
      Transport::PortTopology{
          .reachableDstPorts = countQuery, .firstHopDstPorts = countQuery});

  (void)socketOf(kA);

  EXPECT_EQ(queries, 0)
      << "the transport assumes that port p reaches the peer's port p, so "
         "making a queue pair walks no fabric";
}

TEST_F(LsmrTransportTest, SingleOwnerTxIsDisabledOnceTheTopologyIsBuilt) {
  const std::optional<std::string> before =
      flagValue("libsoftmetaroce_single_owner_tx");
  ASSERT_TRUE(before.has_value()) << "precondition: lsmr defines the flag";
  start(packsim::thrift::LsmrTransportConfig());

  finishTopology();

  EXPECT_EQ(flagValue("libsoftmetaroce_single_owner_tx"), "false")
      << "LsmrTransport sets single_owner_tx=false so received ACKs apply "
         "inline on arrival without waiting for a data-arbiter turn";
}

TEST_F(LsmrTransportTest, AnAckOutputQueuePacketLimitOfZeroIsRefused) {
  packsim::thrift::LsmrTransportConfig config;
  config.adaptor()->ackOutputQueuePacketLimit() = 0;
  EXPECT_THAT(
      [&] { start(config); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("ackOutputQueuePacketLimit")))
      << "a zero ACK output queue packet limit cannot send acknowledgements";
}

TEST_F(
    LsmrTransportTest,
    ADroppedAcknowledgementReleasesItsAckQueueSlotInBytesMode) {
  packsim::thrift::LsmrTransportConfig config;
  config.adaptor()->packetMode() = packsim::thrift::LsmrPacketMode::BYTES;
  config.adaptor()->ackOutputQueuePacketLimit() = 1;
  config.protocol()->initialEstRttUs() = 100;
  config.protocol()->initialMdevRttUs() = 100;
  config.protocol()->minRtoUs() = 1000;
  start(config);
  finishTopology();
  sides_[kB].framesToDrop = 1;
  Message& receive = makeMessage(kB, kOneFrameBytes);
  Message& send = makeMessage(kA, kOneFrameBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  scheduler_.runUntil(kRunFor);

  ASSERT_EQ(sides_[kA].acked.size(), 1u)
      << "dropping an ACK in BYTES mode must release its ACK queue slot so "
         "the retransmitted frame can be acknowledged";
  EXPECT_EQ(sides_[kA].acked[0], &send) << "the completion names the SEND";
  EXPECT_GE(sides_[kB].encodedSent, 2u)
      << "the receiver sends the dropped ACK and then a follow-up ACK once "
         "the single ACK slot is released";
}

TEST_F(LsmrTransportTest, ADownLocalPortMovesOutgoingTrafficToALivePort) {
  start(packsim::thrift::LsmrTransportConfig());
  for (Side& side : sides_) {
    side.transport->addAvailableNicPort(0);
    side.transport->addAvailableNicPort(1);
  }
  sides_[kA].transport->setPortTopology(
      Transport::PortTopology{
          .isEgressPortLive = [](uint16_t port) { return port != 0; }});
  finishTopology();
  (void)socketOf(kA);
  (void)socketOf(kB);

  Message& receive = makeMessage(kB, 4 * kOneFrameBytes);
  Message& send = makeMessage(kA, 4 * kOneFrameBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  scheduler_.runUntil(kRunFor);

  ASSERT_EQ(sides_[kA].ackedAt.size(), 1u)
      << "precondition: the send completes across the surviving port";
  size_t dataFrames = 0;
  for (const SentFrame& frame : sides_[kA].sent) {
    if (frame.opcode.isData()) {
      ++dataFrames;
      EXPECT_EQ(frame.egressNicPort, std::optional<uint16_t>{1})
          << "with local port 0 down at host creation, every outgoing data "
             "frame must use live port 1";
    }
  }
  EXPECT_GT(dataFrames, 0u) << "precondition: A transmitted data frames";
}

TEST_F(
    LsmrTransportTest,
    APeersDownPortAdvertisedInAcksSteersSubsequentTrafficToLivePorts) {
  start(packsim::thrift::LsmrTransportConfig());
  for (Side& side : sides_) {
    side.transport->addAvailableNicPort(0);
    side.transport->addAvailableNicPort(1);
  }
  bool peerPort0Live = true;
  sides_[kB].transport->setPortTopology(
      Transport::PortTopology{
          .isEgressPortLive = [&peerPort0Live](uint16_t port) {
            return port != 0 || peerPort0Live;
          }});
  finishTopology();
  (void)socketOf(kA);
  (void)socketOf(kB);

  // Take B's port 0 down; B advertises only port 1 in its acknowledgements.
  peerPort0Live = false;
  sides_[kB].transport->onEgressPortStateChanged(nullptr);

  // First message triggers B's ACK carrying activePortSet = 0x2 (port 1 only).
  Message& firstRecv = makeMessage(kB, kOneFrameBytes);
  Message& firstSend = makeMessage(kA, kOneFrameBytes);
  socketOf(kB).recv(&firstRecv);
  socketOf(kA).send(&firstSend);
  scheduler_.runUntil(Time::fromUs(500));
  ASSERT_EQ(sides_[kA].ackedAt.size(), 1u)
      << "precondition: first message completes and delivers B's active port "
         "set to A";

  const size_t sentBeforeSecond = sides_[kA].sent.size();
  Message& secondRecv = makeMessage(kB, 8 * kOneFrameBytes);
  Message& secondSend = makeMessage(kA, 8 * kOneFrameBytes);
  socketOf(kB).recv(&secondRecv);
  socketOf(kA).send(&secondSend);
  scheduler_.runUntil(kRunFor);

  ASSERT_EQ(sides_[kA].ackedAt.size(), 2u)
      << "precondition: second message completes";
  size_t secondDataFrames = 0;
  for (size_t i = sentBeforeSecond; i < sides_[kA].sent.size(); ++i) {
    const SentFrame& frame = sides_[kA].sent[i];
    if (frame.opcode.isData()) {
      ++secondDataFrames;
      EXPECT_EQ(frame.egressNicPort, std::optional<uint16_t>{1})
          << "after learning B's active port set excludes port 0, A must send "
             "only on live port 1";
    }
  }
  EXPECT_GT(secondDataFrames, 0u)
      << "precondition: A transmitted data frames for the second message";
}

TEST_F(
    LsmrTransportTest,
    AllPortsDownDeliversNoMessagesDuringOutageAndRecoversWhenOnePortReturns) {
  packsim::thrift::LsmrTransportConfig config;
  config.protocol()->minRtoUs() = 100;
  config.protocol()->initialEstRttUs() = 10;
  config.protocol()->initialMdevRttUs() = 10;
  start(config);
  for (Side& side : sides_) {
    side.transport->addAvailableNicPort(0);
    side.transport->addAvailableNicPort(1);
  }
  std::array<bool, 2> portLive{false, false};
  sides_[kA].transport->setPortTopology(
      Transport::PortTopology{.isEgressPortLive = [&portLive](uint16_t port) {
        return port < portLive.size() && portLive[port];
      }});
  // Model EthernetPort::doSend() dropping any frame handed to a down link.
  sides_[kA].transport->setSendPacketFn([this,
                                         &portLive](const PacketPtr& pkt) {
    const uint16_t port = pkt.as<LsmrFramePacket>()->egressNicPort.value_or(0);
    if (port >= portLive.size() || !portLive[port]) {
      sides_[kA].transport->onPacketDropped(pkt);
      return true;
    }
    carry(kA, pkt);
    return true;
  });
  finishTopology();
  (void)socketOf(kA);
  (void)socketOf(kB);

  Message& receive = makeMessage(kB, 4 * kOneFrameBytes);
  Message& send = makeMessage(kA, 4 * kOneFrameBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  scheduler_.runUntil(Time::fromUs(500));

  EXPECT_TRUE(sides_[kB].received.empty())
      << "no message may be delivered while all local ports are down";
  EXPECT_TRUE(sides_[kA].ackedAt.empty())
      << "send must not complete while all local ports are down";

  // Bring port 1 back up and notify the transport; traffic must recover on
  // port 1 and complete.
  const size_t sentBeforeRecovery = sides_[kA].sent.size();
  portLive[1] = true;
  sides_[kA].transport->onEgressPortStateChanged(nullptr);
  scheduler_.runUntil(Time::fromUs(5000));

  ASSERT_EQ(sides_[kA].ackedAt.size(), 1u)
      << "send must complete once port 1 recovers";
  ASSERT_EQ(sides_[kB].received.size(), 1u)
      << "peer must receive the message once port 1 recovers";
  size_t recoveredDataFrames = 0;
  for (size_t i = sentBeforeRecovery; i < sides_[kA].sent.size(); ++i) {
    const SentFrame& frame = sides_[kA].sent[i];
    if (frame.opcode.isData()) {
      ++recoveredDataFrames;
      EXPECT_EQ(frame.egressNicPort, std::optional<uint16_t>{1})
          << "after port 1 recovers while port 0 stays down, outgoing data "
             "frames must use port 1";
    }
  }
  EXPECT_GT(recoveredDataFrames, 0u)
      << "precondition: A transmitted data frames after port 1 recovered";
}

// Every optional field of LsmrProtocolConfig must name a live libsoftmetaroce
// flag; otherwise a config setting it fails at startup after the flag is
// removed or renamed.
TEST_F(LsmrTransportTest, EveryProtocolConfigFieldMapsToALiveFlag) {
  packsim::thrift::LsmrTransportConfig config;
  auto proto = config.protocol();
  proto->ccAlgorithm() = "baseline_rcn";
  proto->rcnPacingMultiplier() = 0;
  proto->fastStartBurst() = 1;
  proto->initialQwndMax() = 4;
  proto->minQwnd() = 1;
  proto->maxQwnd() = 0;
  proto->rcnQwndMaxFloor() = 1;
  proto->maxFwnd() = 64;
  proto->fwndFloor() = 1;
  proto->exponentialFlowActivationThreshold() = false;
  proto->averageWindowLog2() = 2;
  // lsmr keeps the flow counts that an earlier case's queue pairs read, so
  // ask for the counts the flags hold.
  proto->txFlows() = folly::to<int32_t>(
      gflags::GetCommandLineFlagInfoOrDie("libsoftmetaroce_txflows")
          .current_value);
  proto->rxFlows() = folly::to<int32_t>(
      gflags::GetCommandLineFlagInfoOrDie("libsoftmetaroce_rxflows")
          .current_value);
  proto->initialEstRttUs() = 20;
  proto->initialMdevRttUs() = 200;
  proto->minRtoUs() = 100;
  proto->maxRtoUs() = 20'000;
  proto->rtoRhoUs() = 0;
  proto->slowReceiver() = false;
  proto->rtoRetransmissionCount() = 0;
  proto->rtosBeforeRepath() = 1;
  proto->sackRetransmissionMode() = "immediate";
  proto->sackRetransmissionFraction() = 0.5;
  proto->dontSendBrnr() = false;
  proto->minRnrBackoffUs() = 10;
  proto->qpWatchdogIntervalMs() = 5000;
  apache::thrift::op::for_each_field_id<packsim::thrift::LsmrProtocolConfig>(
      [&]<typename Id>(Id) {
        auto field = apache::thrift::op::get<Id>(*proto);
        if constexpr (folly::is_instantiation_of_v<
                          apache::thrift::optional_field_ref,
                          decltype(field)>) {
          EXPECT_TRUE(field.has_value())
              << "the case sets no value for LsmrProtocolConfig."
              << apache::thrift::op::
                     get_field_name<packsim::thrift::LsmrProtocolConfig, Id>();
        }
      });

  start(config);
  EXPECT_NO_THROW(finishTopology())
      << "every LsmrProtocolConfig field must map to an existing "
         "libsoftmetaroce flag";
}

TEST_F(
    LsmrTransportTest,
    ADataFrameDroppedOnADownLocalPortReplaysImmediatelyOnALivePort) {
  packsim::thrift::LsmrTransportConfig config;
  config.protocol()->slowReceiver() = false;
  config.protocol()->initialEstRttUs() = 100;
  config.protocol()->initialMdevRttUs() = 100;
  config.protocol()->minRtoUs() = 10'000;
  start(config);
  for (Side& side : sides_) {
    side.transport->addAvailableNicPort(0);
    side.transport->addAvailableNicPort(1);
  }
  bool port0Live = true;
  sides_[kA].transport->setPortTopology(
      Transport::PortTopology{.isEgressPortLive = [&port0Live](uint16_t port) {
        return port != 0 || port0Live;
      }});
  finishTopology();
  (void)socketOf(kA);
  (void)socketOf(kB);

  // Drop A's first frame, which leaves on port 0, and take port 0 down while
  // that frame is at the port.
  sides_[kA].framesToDrop = 1;
  ctx_.schedule(kSerialization / 2u, [&] {
    port0Live = false;
    sides_[kA].transport->onEgressPortStateChanged(nullptr);
  });

  Message& receive = makeMessage(kB, kOneFrameBytes);
  Message& send = makeMessage(kA, kOneFrameBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  // Far shorter than the 10 ms minRtoUs so only local-drop replay can finish.
  scheduler_.runUntil(Time::fromUs(500));

  ASSERT_FALSE(sides_[kA].sent.empty())
      << "precondition: A sent the frame the port drops";
  ASSERT_EQ(sides_[kA].sent.front().egressNicPort, std::optional<uint16_t>{0})
      << "precondition: the dropped frame left on port 0, the port that goes "
         "down";
  ASSERT_EQ(sides_[kA].ackedAt.size(), 1u)
      << "a data frame dropped on a down local port must replay immediately "
         "on a live port without waiting for the 10 ms RTO";
  EXPECT_EQ(*statsOf(kA).timeoutRetransmissions(), 0u)
      << "the send must complete through local-drop replay before any RTO "
         "expires";
  ASSERT_GE(sides_[kA].sent.size(), 2u)
      << "precondition: A sent the dropped frame and its replay";
  EXPECT_EQ(sides_[kA].sent.back().egressNicPort, std::optional<uint16_t>{1})
      << "the replayed data frame must leave on the surviving port 1";
}

TEST_F(
    LsmrTransportTest,
    ADataFrameDroppedWhenAllLocalPortsAreDownWaitsForLinkRecovery) {
  packsim::thrift::LsmrTransportConfig config;
  config.protocol()->slowReceiver() = false;
  config.protocol()->initialEstRttUs() = 100;
  config.protocol()->initialMdevRttUs() = 100;
  config.protocol()->minRtoUs() = 10'000;
  start(config);
  for (Side& side : sides_) {
    side.transport->addAvailableNicPort(0);
    side.transport->addAvailableNicPort(1);
  }
  bool port0Live = true;
  bool port1Live = true;
  sides_[kA].transport->setPortTopology(
      Transport::PortTopology{
          .isEgressPortLive = [&port0Live, &port1Live](uint16_t port) {
            return port == 0 ? port0Live : port1Live;
          }});
  finishTopology();
  (void)socketOf(kA);
  (void)socketOf(kB);

  // Both ports go down while A's first frame is at the port, and port 1 comes
  // back up at 50 us.
  sides_[kA].framesToDrop = 1;
  ctx_.schedule(kSerialization / 2u, [&] {
    port0Live = false;
    port1Live = false;
    sides_[kA].transport->onEgressPortStateChanged(nullptr);
  });
  ctx_.schedule(Time::fromUs(50), [&] {
    port1Live = true;
    sides_[kA].transport->onEgressPortStateChanged(nullptr);
  });

  Message& receive = makeMessage(kB, kOneFrameBytes);
  Message& send = makeMessage(kA, kOneFrameBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  scheduler_.runUntil(Time::fromUs(500));

  ASSERT_EQ(sides_[kA].ackedAt.size(), 1u)
      << "once a local port comes back up, the held local-drop frame must "
         "replay without waiting for the 10 ms RTO";
  EXPECT_GE(sides_[kA].ackedAt[0], Time::fromUs(50))
      << "replay must wait until a local port is live rather than looping at "
         "0 ns while all ports are down";
  EXPECT_EQ(*statsOf(kA).timeoutRetransmissions(), 0u)
      << "the send must complete through local-drop replay before any RTO "
         "expires";
  ASSERT_GE(sides_[kA].sent.size(), 2u)
      << "precondition: A sent the dropped frame and its replay";
  EXPECT_EQ(sides_[kA].sent.back().egressNicPort, std::optional<uint16_t>{1})
      << "the replayed frame must leave on recovered port 1";
}

TEST_F(
    LsmrTransportTest,
    ABurstOfEncodedDataFramesDroppedOnADownLocalPortReplaysBeforeRto) {
  packsim::thrift::LsmrTransportConfig config;
  config.adaptor()->packetMode() = packsim::thrift::LsmrPacketMode::BYTES;
  config.protocol()->txFlows() = 1;
  config.protocol()->slowReceiver() = false;
  config.protocol()->initialEstRttUs() = 100;
  config.protocol()->initialMdevRttUs() = 100;
  config.protocol()->minRtoUs() = 10'000;
  start(config);
  for (Side& side : sides_) {
    side.transport->addAvailableNicPort(0);
    side.transport->addAvailableNicPort(1);
  }
  bool port0Live = true;
  sides_[kA].transport->setPortTopology(
      Transport::PortTopology{.isEgressPortLive = [&port0Live](uint16_t port) {
        return port != 0 || port0Live;
      }});
  finishTopology();
  (void)socketOf(kA);
  (void)socketOf(kB);

  constexpr size_t kBurstFrames = 4;
  sides_[kA].framesToDrop = kBurstFrames;
  ctx_.schedule(kSerialization / 2u, [&] {
    port0Live = false;
    sides_[kA].transport->onEgressPortStateChanged(nullptr);
  });

  Message& receive = makeMessage(kB, kBurstFrames * kOneFrameBytes);
  Message& send = makeMessage(kA, kBurstFrames * kOneFrameBytes);
  socketOf(kB).recv(&receive);
  socketOf(kA).send(&send);
  scheduler_.runUntil(Time::fromUs(500));

  ASSERT_EQ(sides_[kA].framesToDrop, 0u)
      << "precondition: all " << kBurstFrames
      << " initial encoded frames were dropped at the port";
  EXPECT_GE(sides_[kA].encodedSent, 2 * kBurstFrames)
      << "A must transmit the initial burst and retry every dropped encoded "
         "frame";
  ASSERT_EQ(sides_[kA].ackedAt.size(), 1u)
      << "every dropped BYTES-mode data frame must be retried on port 1 so the "
         "send completes without waiting for the 10 ms RTO";
  EXPECT_EQ(sides_[kA].acked[0], &send) << "the completion names the SEND";
  EXPECT_EQ(*statsOf(kA).timeoutRetransmissions(), 0u)
      << "the send must complete through local-drop replay before any RTO "
         "expires";
}

} // namespace packsim::lsmr
