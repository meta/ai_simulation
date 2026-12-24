/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/lsmr/lsmr-transport.h"

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <folly/CppAttributes.h>
#include <folly/IPAddress.h>
#include <folly/IPAddressV6.h>
#include <folly/SocketAddress.h>
#include <folly/Utility.h>
#include <folly/io/Cursor.h>
#include <folly/io/IOBuf.h>
#include <folly/io/IOBufQueue.h>
#include <folly/logging/xlog.h>
#include <libsoftmetaroce/Constants.h>
#include <libsoftmetaroce/Icrc.h>
#include <libsoftmetaroce/MetaRoceVerbs.h>
#include <libsoftmetaroce/UdpEncapsulation.h>
#include <libsoftmetaroce/codec/BaseHeader.h>
#include <libsoftmetaroce/codec/DataHeader.h>
#include <libsoftmetaroce/codec/MetaRoceCodec.h>
#include <libsoftmetaroce/codec/Packet.h>
#include <libsoftmetaroce/codec/ReadWriteHeader.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/kernel/time.h"
#include "packsim/nic/nic-datapath.h"
#include "packsim/packet/base.h"
#include "packsim/transport/lsmr/packet/lsmr-frame-packet.h"

namespace packsim::lsmr {

namespace {

// The MetaRoCE transport's output queue limit: 64 frames per 800 Gbps of NIC
// rate.
constexpr uint64_t kFramesPerReferenceRate = 64;
constexpr uint64_t kReferenceRateBps = 800'000'000'000;

constexpr uint64_t kBpsPerGbps = 1'000'000'000;

std::string flagTextOf(bool value) {
  return value ? "true" : "false";
}

std::string flagTextOf(int32_t value) {
  return std::to_string(value);
}

std::string flagTextOf(uint32_t value) {
  return std::to_string(value);
}

// The shortest text that parses back to `value`, such as "0.25".
std::string flagTextOf(double value) {
  return fmt::format("{}", value);
}

std::string flagTextOf(const std::string& value) {
  return value;
}

// Returns the lsmr flag of each field that `config` sets, with the field's
// value as gflags parses it. A field left unset leaves its flag out.
LsmrRunFlags::FlagValues protocolFlagValuesOf(
    const packsim::thrift::LsmrProtocolConfig& config) {
  LsmrRunFlags::FlagValues values;
  const auto setIfGiven = [&values](const std::string& flag, auto field) {
    if (const auto* const value = apache::thrift::get_pointer(field)) {
      values.emplace(
          fmt::format("libsoftmetaroce_{}", flag), flagTextOf(*value));
    }
  };
  setIfGiven("cc_algorithm", config.ccAlgorithm());
  setIfGiven("rcn_pacing_multiplier", config.rcnPacingMultiplier());
  setIfGiven("fast_start_burst", config.fastStartBurst());
  setIfGiven("initial_qwnd_max", config.initialQwndMax());
  setIfGiven("min_qwnd", config.minQwnd());
  setIfGiven("max_qwnd", config.maxQwnd());
  setIfGiven("rcn_qwnd_max_floor", config.rcnQwndMaxFloor());
  setIfGiven("max_fwnd", config.maxFwnd());
  setIfGiven("fwnd_floor", config.fwndFloor());
  setIfGiven(
      "exponential_flow_activation_threshold",
      config.exponentialFlowActivationThreshold());
  setIfGiven("average_window_log2", config.averageWindowLog2());
  setIfGiven("txflows", config.txFlows());
  setIfGiven("rxflows", config.rxFlows());
  setIfGiven("initial_est_rtt_us", config.initialEstRttUs());
  setIfGiven("initial_mdev_rtt_us", config.initialMdevRttUs());
  setIfGiven("min_rto_us", config.minRtoUs());
  setIfGiven("max_rto_us", config.maxRtoUs());
  setIfGiven("rto_rho_us", config.rtoRhoUs());
  setIfGiven("slow_receiver", config.slowReceiver());
  setIfGiven("rto_retransmission_count", config.rtoRetransmissionCount());
  setIfGiven("rtos_before_repath", config.rtosBeforeRepath());
  setIfGiven("sack_retransmission_mode", config.sackRetransmissionMode());
  setIfGiven(
      "sack_retransmission_fraction", config.sackRetransmissionFraction());
  setIfGiven("dont_send_brnr", config.dontSendBrnr());
  setIfGiven("min_rnr_backoff_us", config.minRnrBackoffUs());
  setIfGiven("qp_watchdog_interval_ms", config.qpWatchdogIntervalMs());
  return values;
}

// Returns every flag the transport sets: the protocol config's flags, the
// NIC's rate summed over its ports, mCRC checking, and inline ACK application.
// Without mCRC checking, lsmr's UDP framing would accept an encoded frame
// whose mCRC is wrong.
LsmrRunFlags::FlagValues flagValuesFor(
    LsmrRunFlags::FlagValues protocolFlagValues,
    uint64_t nicRateBps) {
  LsmrRunFlags::FlagValues values = std::move(protocolFlagValues);
  // lsmr's flag holds whole Gbps, so the NIC's rate is rounded to the nearest
  // Gbps, and a NIC slower than 1 Gbps reads as 1 Gbps. lsmr reads the flag
  // once, when it builds an instance. Its receive-side rate hint
  // (RcnRateHint) divides that rate among the queue pairs that are receiving
  // when it computes the hint.
  values.emplace(
      "libsoftmetaroce_nic_rate_gbps",
      std::to_string(
          std::max<uint64_t>(1, (nicRateBps + kBpsPerGbps / 2) / kBpsPerGbps)));
  // Every lsmr call for a simulated host runs on that host's SimContext, so
  // applying received ACKs inline avoids waiting for a data-arbiter turn
  // without introducing cross-thread races.
  values.emplace("libsoftmetaroce_single_owner_tx", "false");
  values.emplace("libsoftmetaroce_validate_crc", "true");
  return values;
}

size_t outputQueuePacketLimitFor(
    uint32_t configuredLimit,
    uint64_t nicRateBps) {
  if (configuredLimit > 0) {
    return configuredLimit;
  }
  return std::max<uint64_t>(
      1, kFramesPerReferenceRate * nicRateBps / kReferenceRateBps);
}

uint32_t checkedAckOutputQueuePacketLimit(uint32_t limit) {
  if (limit == 0) {
    throw std::invalid_argument(
        "the lsmr transport's ackOutputQueuePacketLimit must be at least 1");
  }
  return limit;
}

constexpr double kPsPerNs = 1'000.0;
constexpr uint64_t kFsPerPs = 1'000;
// Well above the largest picosecond count a Time holds, about 1.8e16, and well
// below the range of std::llround.
constexpr double kMaxRoundablePs = 2e16;

// The NIC timing setting `fieldName`, of `ns` nanoseconds, rounded to the
// nearest picosecond.
Time nicTimingOf(double ns, const std::string& fieldName) {
  const double ps = ns * kPsPerNs;
  // A NaN fails every comparison, so it is refused too.
  if (ps >= 0 && ps <= kMaxRoundablePs) {
    const auto roundedPs = static_cast<uint64_t>(std::llround(ps));
    if (roundedPs <= std::numeric_limits<uint64_t>::max() / kFsPerPs) {
      return Time::fromPs(roundedPs);
    }
  }
  throw std::invalid_argument(
      fmt::format(
          "the lsmr transport's {} must be finite, not negative and less than "
          "2^64 fs (about 1.8e13 ns), not {}",
          fieldName,
          ns));
}

ibv_mtu ibvMtuOf(uint32_t bytes) {
  switch (bytes) {
    case 256:
      return IBV_MTU_256;
    case 512:
      return IBV_MTU_512;
    case 1024:
      return IBV_MTU_1024;
    case 2048:
      return IBV_MTU_2048;
    case 4096:
      return IBV_MTU_4096;
    default:
      throw std::invalid_argument(
          fmt::format(
              "the lsmr transport's pathMtuBytes must be 256, 512, 1024, 2048 "
              "or 4096, not {}",
              bytes));
  }
}

packsim::thrift::LsmrPacketMode checkedPacketMode(
    packsim::thrift::LsmrPacketMode mode) {
  switch (mode) {
    case packsim::thrift::LsmrPacketMode::OBJECT:
    case packsim::thrift::LsmrPacketMode::BYTES:
      return mode;
    case packsim::thrift::LsmrPacketMode::UNKNOWN:
      break;
  }
  throw std::invalid_argument(
      fmt::format(
          "the lsmr transport's packetMode must be OBJECT or BYTES, not {}",
          folly::to_underlying(mode)));
}

// Untouched pages of a private anonymous mapping read as the shared zero page,
// so a region costs physical memory only where lsmr writes it.
folly::MemoryMapping anonymousMapping(uint64_t bytes) {
  if (bytes == 0) {
    throw std::invalid_argument(
        "the lsmr transport's maxMessageBytes must be at least 1");
  }
  return folly::MemoryMapping(
      folly::MemoryMapping::kAnonymous,
      static_cast<off64_t>(bytes),
      folly::MemoryMapping::Options().setWritable(true).setShared(false));
}

// Bytes 14 and 15 of a port's address hold the port number, XORed into the
// NIC's address.
constexpr size_t kPortByteOffset = 14;

// The address lsmr knows port `port` of `nic` by: the NIC's address with its
// last 16 bits XORed with the port number. Port 0 keeps the NIC's address,
// and the port follows from an address and its NIC alone. For example, port
// 3 of NIC fc00:5ee::100 is fc00:5ee::103.
folly::IPAddressV6 portAddressOf(const FlexDeviceId& nic, uint16_t port) {
  folly::ByteArray16 bytes = nic.serialize();
  bytes[kPortByteOffset] ^= static_cast<uint8_t>(port >> 8);
  bytes[kPortByteOffset + 1] ^= static_cast<uint8_t>(port & 0xFF);
  return folly::IPAddressV6(bytes);
}

// The port of `nic` that `address`, from portAddressOf(), names.
uint16_t nicPortOf(const folly::IPAddress& address, const FlexDeviceId& nic) {
  const folly::ByteArray16 nicBytes = nic.serialize();
  if (!address.isV6() ||
      !std::equal(
          nicBytes.begin(),
          nicBytes.begin() + kPortByteOffset,
          address.asV6().bytes())) {
    throw std::runtime_error(
        fmt::format(
            "lsmr addressed a frame to {}, which is no port of NIC {}",
            address.str(),
            nic.toString()));
  }
  const uint8_t* const bytes = address.asV6().bytes();
  return static_cast<uint16_t>(
      ((bytes[kPortByteOffset] ^ nicBytes[kPortByteOffset]) << 8) |
      (bytes[kPortByteOffset + 1] ^ nicBytes[kPortByteOffset + 1]));
}

// The frame as a data frame, or null for a frame of any other kind.
[[nodiscard]] const libsoftmetaroce::DataPacket* FOLLY_NULLABLE
asDataFrame(const libsoftmetaroce::Packet& frame) noexcept {
  return dynamic_cast<const libsoftmetaroce::DataPacket*>(&frame);
}

// The payload bytes of a data frame, or 0 when `dataFrame` is null.
uint32_t payloadBytesOf(
    const libsoftmetaroce::DataPacket* FOLLY_NULLABLE dataFrame) noexcept {
  return dataFrame == nullptr ? 0 : dataFrame->getPayloadSizeBytes();
}

// Whether a frame of `opType` asks its target to read memory rather than
// write it.
bool asksToRead(
    libsoftmetaroce::BaseHeader::Opcode::OperationType opType) noexcept {
  using OperationType = libsoftmetaroce::BaseHeader::Opcode::OperationType;
  return opType == OperationType::READ || opType == OperationType::READ_IMM_P;
}

// Whether a frame of `opcode` is an acknowledgement or an RNR-Cancel, which
// the NIC's timing settings treat alike.
bool isAckOrRnrCancel(
    const libsoftmetaroce::BaseHeader::Opcode& opcode) noexcept {
  return opcode.isAnAck() || opcode.isRnrCancel();
}

// The counter, among those given, of a frame's kind: an acknowledgement, an
// RNR-Cancel, a control frame, or otherwise a data frame.
[[nodiscard]] uint64_t& counterOf(
    const libsoftmetaroce::BaseHeader::Opcode& opcode,
    uint64_t& acks,
    uint64_t& rnrCancels,
    uint64_t& controls,
    uint64_t& data) noexcept {
  if (opcode.isAnAck()) {
    return acks;
  }
  if (opcode.isRnrCancel()) {
    return rnrCancels;
  }
  if (opcode.isControl()) {
    return controls;
  }
  return data;
}

// The counter of a data frame that lsmr resent, or null when `dataFrame` is
// null or lsmr sends it for the first time. lsmr marks each data frame that it
// resends in the frame's header, and marks whether a retransmission timeout
// caused the resend.
[[nodiscard]] uint64_t* FOLLY_NULLABLE retransmissionCounterOf(
    const libsoftmetaroce::DataPacket* FOLLY_NULLABLE dataFrame,
    uint64_t& fast,
    uint64_t& afterTimeout) noexcept {
  if (dataFrame == nullptr || !dataFrame->getDataHeader().getIsRetransmit()) {
    return nullptr;
  }
  return dataFrame->getDataHeader().getIsTimeout() ? &afterTimeout : &fast;
}

// `qpNum` with its queue pair bits replaced by `qpId` and lsmr's tag bits
// kept.
uint32_t withQpId(uint32_t qpNum, uint32_t qpId) {
  return (qpNum & ~libsoftmetaroce::kQpIdMask) | qpId;
}

void checkFitsQpField(uint32_t qpn, const FlexDeviceId& nic) {
  if (qpn > libsoftmetaroce::kQpIdMask) {
    throw std::invalid_argument(
        fmt::format(
            "queue pair number {} of NIC {} does not fit lsmr's 24-bit queue "
            "pair field",
            qpn,
            nic.toString()));
  }
}

// The frame as lsmr's UDP sockets send it: the bytes lsmr's codec writes, and
// the mCRC that lsmr's UDP framing appends. The frame is freed when the call
// that built it returns, so the bytes take their own copy of any payload the
// codec only referenced.
std::unique_ptr<folly::IOBuf> encode(const libsoftmetaroce::Packet& frame) {
  const libsoftmetaroce::MetaRoceCodec codec;
  folly::IOBufQueue queue(folly::IOBufQueue::cacheChainLength());
  folly::io::QueueAppender appender(
      &queue, codec.getSerializedSize(frame) + libsoftmetaroce::kIcrcSize);
  codec.serialize(frame, appender);
  libsoftmetaroce::UdpEncapsulation().frameOutgoing(
      queue, /*originalIcrc=*/std::nullopt);
  std::unique_ptr<folly::IOBuf> bytes = queue.move();
  bytes->makeManaged();
  return bytes;
}

// The frame that bytes from encode() carry, or null when their mCRC is wrong or
// lsmr's codec cannot parse them. lsmr's UDP framing checks the mCRC only while
// --libsoftmetaroce_validate_crc is on, which flagValuesFor() requires.
std::unique_ptr<libsoftmetaroce::Packet> decode(
    std::unique_ptr<folly::IOBuf> bytes) {
  libsoftmetaroce::UdpEncapsulation encapsulation;
  if (!encapsulation.deframeIncoming(bytes).has_value()) {
    return nullptr;
  }
  folly::io::Cursor cursor(bytes.get());
  return libsoftmetaroce::MetaRoceCodec().parse(cursor, encapsulation);
}

} // namespace

LsmrTransport::LsmrTransport(
    SimContext* FOLLY_NONNULL simCtx,
    const FlexDeviceId& id,
    const packsim::thrift::NicConfig* FOLLY_NONNULL nicConfig,
    const packsim::thrift::LsmrTransportConfig& config)
    : Transport(simCtx, id, nicConfig),
      protocolFlagValues_(protocolFlagValuesOf(*config.protocol())),
      configuredOutputQueuePacketLimit_(
          *config.adaptor()->outputQueuePacketLimit()),
      configuredAckOutputQueuePacketLimit_(checkedAckOutputQueuePacketLimit(
          *config.adaptor()->ackOutputQueuePacketLimit())),
      minPacketInterval_(nicTimingOf(
          *config.adaptor()->minPacketIntervalNs(),
          "minPacketIntervalNs")),
      pathMtu_(ibvMtuOf(*config.protocol()->pathMtuBytes())),
      packetMode_(checkedPacketMode(*config.adaptor()->packetMode())),
      payloadReadIssueDelay_(nicTimingOf(
          *config.adaptor()->payloadReadIssueDelayNs(),
          "payloadReadIssueDelayNs")),
      ackGenerationDelay_(nicTimingOf(
          *config.adaptor()->ackGenerationDelayNs(),
          "ackGenerationDelayNs")),
      dataRxProcessingDelay_(nicTimingOf(
          *config.adaptor()->dataRxProcessingDelayNs(),
          "dataRxProcessingDelayNs")),
      ackRxProcessingDelay_(nicTimingOf(
          *config.adaptor()->ackRxProcessingDelayNs(),
          "ackRxProcessingDelayNs")),
      sendMapping_(anonymousMapping(*config.adaptor()->maxMessageBytes())),
      receiveMapping_(anonymousMapping(*config.adaptor()->maxMessageBytes())) {}

LsmrTransport::~LsmrTransport() {
  localDropReplayEvent_.cancel();
}

void LsmrTransport::onTopologyBuilt() {
  if (runFlags_ != nullptr) {
    throw std::runtime_error(
        fmt::format(
            "the topology of NIC {} was reported built twice", id_.toString()));
  }
  try {
    runFlags_ =
        LsmrRunFlags::apply(flagValuesFor(protocolFlagValues_, nicRateBps()));
  } catch (const std::invalid_argument& e) {
    throw std::invalid_argument(
        fmt::format("NIC {}: {}", id_.toString(), e.what()));
  }
}

LsmrHost& LsmrTransport::getOrBuildHost() {
  if (host_ != nullptr) {
    return *host_;
  }
  if (runFlags_ == nullptr) {
    throw std::runtime_error(
        fmt::format(
            "NIC {} connected a queue pair before its topology was built, so "
            "lsmr's flags for the run are not written yet",
            id_.toString()));
  }
  const std::vector<uint16_t> ports = nicPorts();
  std::vector<folly::IPAddressV6> addresses;
  addresses.reserve(ports.size());
  for (const uint16_t port : ports) {
    addresses.emplace_back(portAddressOf(id_, port));
  }
  // The host and the regions stay local until both regions are registered,
  // so that a refused build leaves the transport unchanged.
  auto host = std::make_unique<LsmrHost>(
      *simCtx_,
      std::move(addresses),
      LsmrHost::OutputQueueConfig{
          .dataLimit = outputQueuePacketLimitFor(
              configuredOutputQueuePacketLimit_, nicRateBps()),
          .ackLimit = configuredAckOutputQueuePacketLimit_,
          .minDataInterval = minPacketInterval_,
      },
      [this](LsmrFrame frame) { sendFrame(std::move(frame)); },
      [this](const ibv_wc& completion) { onCompletion(completion); });
  // A peer's RDMA READ reads the send region, and its RDMA WRITE writes the
  // receive region.
  const LsmrRegion sendRegion =
      registerRegion(*host, sendMapping_, IBV_ACCESS_REMOTE_READ);
  const LsmrRegion receiveRegion = registerRegion(
      *host, receiveMapping_, IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  sendRegion_ = sendRegion;
  receiveRegion_ = receiveRegion;
  host_ = std::move(host);
  updateActivePortSet();
  return *host_;
}

LsmrHost& LsmrTransport::builtHost() const {
  if (host_ == nullptr) {
    throw std::runtime_error(
        fmt::format(
            "NIC {} handled an lsmr frame before its first queue pair built "
            "its lsmr instance",
            id_.toString()));
  }
  return *host_;
}

std::vector<uint16_t> LsmrTransport::nicPorts() const {
  if (availableNicPorts_.empty()) {
    return {0};
  }
  return {availableNicPorts_.begin(), availableNicPorts_.end()};
}

uint64_t LsmrTransport::nicRateBps() const {
  // nicBps_ is the rate of one port.
  return nicBps_ * nicPorts().size();
}

Socket* LsmrTransport::connect(
    const FlexDeviceId& dst,
    uint16_t port,
    uint32_t localQPN,
    uint32_t remoteQPN,
    uint8_t /* priority */,
    const packsim::workload::thrift::Workload* FOLLY_NULLABLE workload) {
  checkFitsQpField(localQPN, id_);
  checkFitsQpField(remoteQPN, dst);
  // As the MetaRoCE transport does: the endpoint learns the workload's port
  // configs before any frame of the pair needs routing.
  if (workload != nullptr && !workload->qpnPortConfigs()->empty()) {
    onWorkloadPortConfigs(workload);
  }
  LsmrHost& lsmrHost = getOrBuildHost();
  ibv_qp& qp = lsmrHost.createQp();
  const std::vector<uint16_t> nicPortList = nicPorts();
  int result = 0;
  lsmrHost.runLsmr([&](libsoftmetaroce::MetaRoceVerbs& verbs) {
    ibv_qp_attr attr{};
    attr.dest_qp_num = withQpId(qp.qp_num, remoteQPN);
    attr.path_mtu = pathMtu_;
    attr.qp_state = IBV_QPS_INIT;
    // Each call with IBV_QP_AV adds one port pair: the NIC's port at GID table
    // index `index`, and the peer's port of the same number. Every pair must
    // exist before RTR, where lsmr assigns the queue pair's flows to them.
    for (size_t index = 0; index < nicPortList.size() && result == 0; ++index) {
      const folly::IPAddressV6 peerPortAddress =
          portAddressOf(dst, nicPortList[index]);
      std::memcpy(
          attr.ah_attr.grh.dgid.raw,
          peerPortAddress.bytes(),
          sizeof(attr.ah_attr.grh.dgid.raw));
      attr.ah_attr.grh.sgid_index = static_cast<uint8_t>(index);
      result = verbs.ibv_modify_qp(
          &qp,
          &attr,
          index == 0
              ? IBV_QP_DEST_QPN | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_STATE
              : IBV_QP_AV);
    }
    for (const ibv_qp_state state : {IBV_QPS_RTR, IBV_QPS_RTS}) {
      if (result != 0) {
        break;
      }
      attr.qp_state = state;
      result = verbs.ibv_modify_qp(&qp, &attr, IBV_QP_STATE);
    }
  });
  if (result != 0) {
    throw std::runtime_error(
        fmt::format(
            "lsmr refused to connect queue pair {} of NIC {} to queue pair {} "
            "of NIC {}: error {}",
            localQPN,
            id_.toString(),
            remoteQPN,
            dst.toString(),
            result));
  }
  auto socket = std::make_unique<LsmrQp>(LsmrQp::Params{
      .transport = *this,
      .src = id_,
      .dst = dst,
      .srcPort = port,
      .localQPN = localQPN,
      .remoteQPN = remoteQPN,
      .workload = workload,
      .host = lsmrHost,
      .qp = qp,
      .sendRegion = sendRegion_,
      .receiveRegion = receiveRegion_,
  });
  socket->setOnMessageAckedCallback(
      [this](Message* msg) { onMessageAcked(msg); });
  socket->setOnMessageReceivedCallback(
      [this](Message* msg) { onMessageReceived(msg); });
  LsmrQp* const raw = socket.get();
  qpByLsmrNumber_.try_emplace(qp.qp_num & libsoftmetaroce::kQpIdMask, raw);
  qpnToSocket_[localQPN] = raw;
  idToSocket_[{dst, localQPN}] = raw;
  sockets_.emplace_back(std::move(socket));
  return raw;
}

bool LsmrTransport::onPacketSent(
    const PacketPtr& pkt,
    EthernetPort* /* ethPort */) {
  if (pkt->pktType == PacketType::LSMR_FRAME) {
    builtHost().onFrameLeftOutputQueue(pkt.as<LsmrFramePacket>()->outputQueue);
  }
  return true;
}

bool LsmrTransport::onPacketRcvd(
    const PacketPtr& pkt,
    EthernetPort* /* ethPort */) {
  auto* const framePkt = pkt.tryAs<LsmrFramePacket>();
  if (framePkt == nullptr) {
    return false;
  }
  std::unique_ptr<libsoftmetaroce::Packet> frame = std::move(framePkt->frame);
  if (frame == nullptr && framePkt->encoded != nullptr) {
    frame = decode(std::move(framePkt->encoded));
    if (frame == nullptr) {
      ++*stats_.undecodableFramesReceived();
      return true;
    }
  }
  if (frame == nullptr) {
    ++*stats_.emptyPacketsReceived();
    return true;
  }
  libsoftmetaroce::BaseHeader& base = frame->getBaseHeader();
  ++counterOf(
      base.getOpcode(),
      *stats_.ackFramesReceived(),
      *stats_.rnrCancelFramesReceived(),
      *stats_.controlFramesReceived(),
      *stats_.dataFramesReceived());
  // A sender with registered ports names the port it addressed, which pairs
  // with its egress port. A frame from a NIC without registered ports names
  // none: it leaves that NIC's one port, port 0, and arrives at port 0.
  const uint16_t localNicPort = framePkt->dstNicPort.value_or(0);
  const bool hasLocalNicPort = availableNicPorts_.empty()
      ? localNicPort == 0
      : availableNicPorts_.contains(localNicPort);
  if (!hasLocalNicPort) {
    throw std::runtime_error(
        fmt::format(
            "NIC {} received a frame for its port {}, which it does not have",
            id_.toString(),
            localNicPort));
  }
  const FlexDeviceId source = framePkt->srcId();
  const LsmrQp& qp = findOrMakeQpForArrival(
      source,
      base.getDstQp() & libsoftmetaroce::kQpIdMask,
      base.getSrcQp() & libsoftmetaroce::kQpIdMask);
  base.setDstQp(withQpId(
      base.getDstQp(), qp.getLsmrQpNum() & libsoftmetaroce::kQpIdMask));
  if (auto* const rdma =
          dynamic_cast<libsoftmetaroce::ReadWritePacket*>(frame.get())) {
    pointAtLocalRegion(*rdma);
  }
  const uint16_t sourceNicPort = framePkt->egressNicPort.value_or(0);
  const uint16_t sourceUdpPort = framePkt->srcPort;
  const auto tos = static_cast<uint8_t>(
      (framePkt->getDscpVal() << 2) | folly::to_underlying(framePkt->ecn));
  // An acknowledgement or RNR-Cancel reaches lsmr ackRxProcessingDelay_ after
  // it arrives. Any other frame reaches lsmr dataRxProcessingDelay_ after it
  // arrives, and a data frame also waits for its payload write, as in the
  // MetaRoCE transport. A data frame without payload, such as a READ request,
  // still waits for the writes reserved before it, so data frames reach lsmr
  // in the order they arrived.
  // Approximation: a NIC processes a frame before it writes the payload, but
  // the write is reserved on arrival. With the default datapath,
  // SimpleNicDatapath, the frame still reaches lsmr at the same time, because
  // that datapath times each write only against other writes and every data
  // frame waits the same processing delay. The only difference is the
  // datapath's rounding of the current time to whole nanoseconds.
  const Time processingDelay = isAckOrRnrCancel(base.getOpcode())
      ? ackRxProcessingDelay_
      : dataRxProcessingDelay_;
  const std::optional<Time> writeDelay = base.getOpcode().isData()
      ? nicDatapath().reserveRx(
            {.payloadWrite =
                 INicDatapath::PayloadAccess{
                     .bytes = payloadBytesOf(asDataFrame(*frame))}})
      : std::nullopt;
  if (!writeDelay.has_value() && processingDelay.isZero()) {
    deliver(
        std::move(frame),
        source,
        sourceNicPort,
        sourceUdpPort,
        localNicPort,
        tos);
    return true;
  }
  simCtx_->schedule(
      processingDelay + writeDelay.value_or(Time{}),
      [this, source, sourceNicPort, sourceUdpPort, localNicPort, tos](
          std::unique_ptr<libsoftmetaroce::Packet> heldFrame) {
        deliver(
            std::move(heldFrame),
            source,
            sourceNicPort,
            sourceUdpPort,
            localNicPort,
            tos);
      },
      std::move(frame));
  return true;
}

void LsmrTransport::onPacketDropped(const PacketPtr& pkt) {
  if (pkt->pktType != PacketType::LSMR_FRAME) {
    return;
  }
  const auto* const framePkt = pkt.as<LsmrFramePacket>();
  builtHost().onFrameLeftOutputQueue(framePkt->outputQueue);
  if (framePkt->dataIdentity.has_value() &&
      framePkt->egressNicPort.has_value() && isEgressPortLiveFn_ &&
      !isEgressPortLiveFn_(*framePkt->egressNicPort)) {
    pendingLocalDrops_.emplace_back(
        framePkt->dataIdentity->lsmrQpNum,
        framePkt->dataIdentity->flowId,
        framePkt->dataIdentity->fsn);
    scheduleLocalDropReplayIfLive();
  }
}

void LsmrTransport::onEgressPortStateChanged(EthernetPort* /* ethPort */) {
  updateActivePortSet();
}

void LsmrTransport::updateActivePortSet() {
  if (host_ == nullptr) {
    return;
  }
  const std::vector<uint16_t> ports = nicPorts();
  uint16_t activePortSet = 0;
  for (size_t index = 0; index < ports.size(); ++index) {
    // An endpoint without a port index sets no liveness function, and neither
    // does a test that drives the transport without an endpoint.
    if (!isEgressPortLiveFn_ || isEgressPortLiveFn_(ports[index])) {
      activePortSet |= static_cast<uint16_t>(1u << index);
    }
  }
  activePortSet_ = activePortSet;
  host_->setActivePortSet(activePortSet_);
  scheduleLocalDropReplayIfLive();
}

void LsmrTransport::scheduleLocalDropReplayIfLive() {
  if (activePortSet_ == 0 || pendingLocalDrops_.empty() ||
      localDropReplayEvent_.isActive()) {
    return;
  }
  // Defer by 0 ns so replay runs after EthernetPort::setChannelState(DOWN)
  // finishes draining the port queue rather than re-entering mid-drain.
  localDropReplayEvent_ =
      simCtx_->schedule(Time::fromNs(0), [this] { replayPendingLocalDrops(); });
}

void LsmrTransport::replayPendingLocalDrops() {
  // Clear the handle before invoking lsmr so any drop recorded during the
  // callback can schedule a follow-up event.
  localDropReplayEvent_ = {};
  // Every local port may have gone down since the replay was scheduled.
  if (activePortSet_ == 0) {
    return;
  }
  std::vector<LsmrHost::LocalEgressDrop> drops;
  drops.swap(pendingLocalDrops_);
  host_->onLocalEgressDrops(drops);
}

void LsmrTransport::addAvailableNicPort(uint16_t egressNicPort) {
  if (runFlags_ != nullptr) {
    throw std::runtime_error(
        fmt::format(
            "port {} of NIC {} was registered after the topology was built, "
            "when the transport had already written lsmr's rate flag from "
            "the NIC's ports",
            egressNicPort,
            id_.toString()));
  }
  if (!availableNicPorts_.contains(egressNicPort) &&
      availableNicPorts_.size() >= libsoftmetaroce::kMaxPorts) {
    throw std::invalid_argument(
        fmt::format(
            "NIC {} has more than {} ports, the most port pairs an lsmr queue "
            "pair holds",
            id_.toString(),
            libsoftmetaroce::kMaxPorts));
  }
  availableNicPorts_.emplace(egressNicPort);
}

void LsmrTransport::setPortTopology(const PortTopology& topology) {
  isEgressPortLiveFn_ = topology.isEgressPortLive;
}

bool LsmrTransport::verifyComplete() {
  for (const auto& socket : sockets_) {
    const auto& qp = static_cast<const LsmrQp&>(*socket);
    if (qp.hasOutstandingSendWork()) {
      XLOGF(
          WARN,
          "lsmr queue pair {} of NIC {} has send-queue work requests "
          "outstanding",
          qp.getLocalQPN(),
          id_.toString());
      return false;
    }
  }
  return true;
}

void LsmrTransport::sendFrame(LsmrFrame frame) {
  libsoftmetaroce::BaseHeader& base = frame.packet->getBaseHeader();
  const uint32_t lsmrQpNum = base.getSrcQp() & libsoftmetaroce::kQpIdMask;
  const LsmrQp& qp = qpOfLsmrNumber(base.getSrcQp());
  base.setSrcQp(withQpId(base.getSrcQp(), qp.getLocalQPN()));
  const libsoftmetaroce::DataPacket* const dataFrame =
      asDataFrame(*frame.packet);
  const uint32_t payloadBytes = payloadBytesOf(dataFrame);
  const bool isData = base.getOpcode().isData();
  const bool isAckKind = isAckOrRnrCancel(base.getOpcode());
  ++counterOf(
      base.getOpcode(),
      *stats_.ackFramesSent(),
      *stats_.rnrCancelFramesSent(),
      *stats_.controlFramesSent(),
      *stats_.dataFramesSent());
  if (isData) {
    *stats_.dataPayloadBytesSent() += payloadBytes;
  }
  if (uint64_t* const retransmissions = retransmissionCounterOf(
          dataFrame,
          *stats_.fastRetransmissions(),
          *stats_.timeoutRetransmissions())) {
    ++*retransmissions;
  }
  PacketPtr pkt = createPacket<PacketType::LSMR_FRAME>(payloadBytes);
  auto* const framePkt = pkt.as<LsmrFramePacket>();
  // lsmr's headers and padding, and the CRC its UDP encapsulation appends.
  framePkt->headerSize += static_cast<uint16_t>(
      frame.packet->getSizeBytes() - payloadBytes + libsoftmetaroce::kIcrcSize);
  framePkt->conn = qp.getConnection();
  framePkt->socketLevelConn = qp.getConnection();
  framePkt->srcPort = frame.sourceUdpPort;
  framePkt->dstPort = frame.destination.getPort();
  // lsmr sends a frame to the peer's port of one of the queue pair's port
  // pairs, or a reply to the port that the frame it answers came from. Either
  // way the local port has the same number, so the destination address names
  // both. Without registered ports the endpoint routes the packet itself.
  if (!availableNicPorts_.empty()) {
    const uint16_t nicPort =
        nicPortOf(frame.destination.getIPAddress(), qp.getDstId());
    if (!availableNicPorts_.contains(nicPort)) {
      throw std::runtime_error(
          fmt::format(
              "lsmr addressed a frame to port {} of NIC {}, which NIC {} has "
              "no port to pair with",
              nicPort,
              qp.getDstId().toString(),
              id_.toString()));
    }
    framePkt->egressNicPort = nicPort;
    framePkt->dstNicPort = nicPort;
  }
  framePkt->ecn = Ipv6Packet::EcnType::ECN_ECT0;
  framePkt->outputQueue = frame.outputQueue;
  framePkt->setDscpFromCos(
      isData ? *nicConfig_->dataCos() : *nicConfig_->ackCos());
  framePkt->hopLimit = frame.hopLimit;
  if (dataFrame != nullptr) {
    framePkt->dataIdentity = LsmrFramePacket::DataFrameIdentity{
        .lsmrQpNum = lsmrQpNum,
        .flowId = base.getFlowId(),
        .fsn = dataFrame->getDataHeader().getFsn(),
    };
  }
  if (packetMode_ == packsim::thrift::LsmrPacketMode::BYTES) {
    framePkt->encoded = encode(*frame.packet);
  } else {
    framePkt->frame = std::move(frame.packet);
  }
  // A data frame leaves payloadReadIssueDelay_ after the send loop claims it,
  // plus the delay of its payload read, which the NIC's datapath charges as
  // it does for the MetaRoCE transport. A data frame without payload, such as
  // a READ request, takes the read's fixed latency. An acknowledgement or
  // RNR-Cancel leaves ackGenerationDelay_ after lsmr builds it, and a control
  // frame leaves without delay. The port sees every frame in a later event,
  // never inside the call into lsmr that built it.
  // Approximation: a NIC reads the payload after the issue delay, but the
  // read is reserved at the claim. With the default datapath,
  // SimpleNicDatapath, and no on-chip fabric hooks (TxNocHooks), the
  // departure time is the same, because it times each read only against
  // other reads and every data frame waits the same issue delay. The only
  // difference is the datapath's rounding of the current time to whole
  // nanoseconds.
  const Time departureDelay = isData
      ? payloadReadIssueDelay_ +
          nicDatapath().reserveTx(
              {.payloadRead =
                   INicDatapath::PayloadAccess{.bytes = payloadBytes}})
      : (isAckKind ? ackGenerationDelay_ : Time{});
  simCtx_->schedule(
      departureDelay, [this, pkt = std::move(pkt)] { sendPacketFn(pkt); });
}

packsim::thrift::NicSummary LsmrTransport::getNicStatsSummaryResults() const {
  packsim::thrift::NicSummary summary;
  summary.name() = name_;
  summary.flexId() = id_.asVec();
  summary.nicStats()->transport()->lsmr() = stats_;
  return summary;
}

void LsmrTransport::onCompletion(const ibv_wc& completion) {
  ++*stats_.completions();
  qpOfLsmrNumber(completion.qp_num).onCompletion(completion);
}

void LsmrTransport::deliver(
    std::unique_ptr<libsoftmetaroce::Packet> frame,
    const FlexDeviceId& source,
    uint16_t sourceNicPort,
    uint16_t sourceUdpPort,
    uint16_t localNicPort,
    uint8_t tos) {
  builtHost().deliver(
      std::move(frame),
      folly::SocketAddress(
          folly::IPAddress(portAddressOf(source, sourceNicPort)),
          sourceUdpPort),
      portAddressOf(id_, localNicPort),
      tos);
}

LsmrQp& LsmrTransport::qpOfLsmrNumber(uint32_t lsmrQpNum) const {
  const auto it = qpByLsmrNumber_.find(lsmrQpNum & libsoftmetaroce::kQpIdMask);
  if (it == qpByLsmrNumber_.end()) {
    throw std::runtime_error(
        fmt::format(
            "lsmr named queue pair {}, which NIC {} never created",
            lsmrQpNum,
            id_.toString()));
  }
  return *it->second;
}

LsmrQp& LsmrTransport::findOrMakeQpForArrival(
    const FlexDeviceId& source,
    uint32_t localQpn,
    uint32_t remoteQpn) {
  if (const auto it = qpnToSocket_.find(localQpn); it != qpnToSocket_.end()) {
    return static_cast<LsmrQp&>(*it->second);
  }
  // The peer sent before the workload here used the pair, so the socket is
  // made now, as the MetaRoCE transport makes it.
  Socket* const socket = findOrMakeSocket(source, localQpn, remoteQpn);
  if (socket == nullptr) {
    throw std::runtime_error(
        fmt::format(
            "NIC {} made no socket for queue pair {} of NIC {}",
            id_.toString(),
            remoteQpn,
            source.toString()));
  }
  ++*stats_.socketsMadeOnArrival();
  return static_cast<LsmrQp&>(*socket);
}

void LsmrTransport::pointAtLocalRegion(
    libsoftmetaroce::ReadWritePacket& frame) const noexcept {
  const LsmrRegion& region =
      asksToRead(frame.getBaseHeader().getOpcode().operationType())
      ? sendRegion_
      : receiveRegion_;
  libsoftmetaroce::ReadWriteHeader& header = frame.getReadWriteHeader();
  // Every frame that gets here comes from an LsmrQp of this simulation, which
  // addresses the peer's region at kWireRemoteAddr or past it, so the
  // subtraction cannot wrap. lsmr checks the rewritten address against the
  // region that the rewritten key names, and refuses an address outside it
  // with an address NAK.
  header.setMessageAddr(
      region.address + (header.getMessageAddr() - LsmrQp::kWireRemoteAddr));
  header.setKey(region.rkey);
}

LsmrRegion LsmrTransport::registerRegion(
    LsmrHost& host,
    const folly::MemoryMapping& mapping,
    int access) {
  const folly::MutableByteRange range = mapping.writableRange();
  const ibv_mr& mr = host.registerMemory(range.data(), range.size(), access);
  return LsmrRegion{
      .address = reinterpret_cast<uint64_t>(range.data()),
      .lkey = mr.lkey,
      .rkey = mr.rkey,
      .lengthBytes = range.size(),
  };
}

} // namespace packsim::lsmr
