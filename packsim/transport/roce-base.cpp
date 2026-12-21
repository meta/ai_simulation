/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/roce-base.h"

#include <algorithm>
#include <array>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <folly/ConstexprMath.h>
#include <folly/CppAttributes.h>
#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <folly/container/HeterogeneousAccess.h>
#include <folly/hash/Hash.h>
#include <folly/logging/xlog.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/results_types.h"
#include "packsim/if/gen-cpp2/roce_v2_config_constants.h"
#include "packsim/if/gen-cpp2/roce_v2_config_types.h"
#include "packsim/if/gen-cpp2/transport_stats_types.h"
#include "packsim/kernel/data-rate.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/duration.h"
#include "packsim/kernel/time.h"
#include "packsim/link-layer/cbfc/nic-rx-credit-bridge.h"
#include "packsim/link-layer/eth-port.h"
#include "packsim/nic/nic-datapath.h"
#include "packsim/nic/nic-rx-buffer.h"
#include "packsim/nic/simple-nic-datapath.h"
#include "packsim/packet/base.h"
#include "packsim/packet/pfc.h"
#include "packsim/packet/ptr/PacketPtr.h"
#include "packsim/packet/roce-rtt-probe.h"
#include "packsim/packet/roce.h"
#include "packsim/packet/type_mapper.h"
#include "packsim/transport/adp-retx-timeout-schedule.h"
#include "packsim/transport/adp-retx.h"
#include "packsim/transport/congestion-control.h"
#include "packsim/transport/error-recovery.h"
#include "packsim/transport/roce-constants.h"
#include "packsim/transport/roce-send-info.h"
#include "packsim/transport/transport.h"
#include "packsim/transport/ztr-rtt-congestion-control.h"
#include "packsim/transport/ztr-rtt-rate.h"

namespace packsim {

namespace {

// What a sender's NicConfig.ackCoalescingFactor needs of the receiver.
constexpr std::string_view kReceiverCoalescingNeeds =
    "A sender's NicConfig.ackCoalescingFactor needs the receiver's "
    "creditFlowControl off and no loss recovery other than adaptive "
    "retransmission";

// The two headers cannot see each other, so the floor each side applies to a
// granted share is checked here.
static_assert(
    NicRxBuffer::kMinNocGain == SimpleNicDatapath::kMinNocGain,
    "the receive and transmit NoC gain floors must agree");

// UDP destination port reserved for RoCEv2 (IANA-assigned).
constexpr uint16_t kRoceV2UdpPort = 4791;

// Size of an ACK/NACK/CNP or RTT probe/echo control packet payload.
constexpr uint32_t kControlPacketBytes = 4;

// IPv6 hop limit. A retransmission goes out with bit 7 set (192 == 0x80 | 64):
// that is the "TTL-marked" flag described beside `kHopLimitTtldBit` in
// `link-layer/eth-port.cpp`, which the per-port `*TtldPkts` counters
// count. Those counters are not retransmission-specific: a frame left at the
// default hop limit of 255 carries the bit too.
constexpr uint8_t kRetransmitHopLimit = 192;
constexpr uint8_t kDefaultHopLimit = 64;

// The send turns a transport without a rate-based congestion control keeps in
// flight while RoceV2TransportConfig.maxInFlightSendTurns is 0.
constexpr uint32_t kDefaultMaxActiveSends = 8;

// A rate-based congestion control (DCQCN, ZTR-RTT) uses a higher
// maxActiveSends to accommodate rate-limited sockets.
constexpr uint32_t kRateLimitedMaxActiveSends = 256;

// Knuth's multiplicative hashing constant, close to 2^32 divided by the golden
// ratio (The Art of Computer Programming, vol. 3, section 6.4). It is odd, so
// multiplying by it modulo 2^32 maps distinct 32-bit values to distinct values.
constexpr uint32_t kScatteredSendOrderMultiplier = 2654435761U;

// How far a RoceV2SendQuota::DEFICIT_ROUND_ROBIN carry may exceed one quantum:
// the part of a packet that cutting a quota to whole packets leaves. A turn
// still sends at most two quanta.
constexpr uint32_t kMaxSubPacketCarryBytes{kMaxRdmaPayload - 1};

// Whether `pkt` is a receiver's echo of an RTT probe.
bool isRttEcho(const RocePacket& pkt) noexcept {
  return packetIs<RoceRttProbePacket>(pkt) &&
      static_cast<const RoceRttProbePacket&>(pkt).isEcho;
}

// Add `socket`'s adaptive retransmission counts to `stats`.
void addAdpRetxStats(
    const RoceSocketBase& socket,
    packsim::thrift::AdpRetxStats& stats) {
  // The transport builds an AdpRetx for every socket of a NIC that runs
  // adaptive retransmission.
  const auto* recovery =
      dynamic_cast<const AdpRetx*>(socket.getErrorRecovery());
  XCHECK(recovery) << socket.getDstId().toString() << ": no AdpRetx";
  *stats.timeouts() += recovery->timeouts();
  *stats.qpsFailed() += recovery->isFailed() ? 1 : 0;
  *stats.rnrDrops() += recovery->rnrDrops();
  *stats.maxUnackedPkts() =
      std::max(*stats.maxUnackedPkts(), recovery->maxUnackedPkts());
}

// Add `socket`'s probes and its ZTR-RTT controller's counts to `stats`.
void addZtrRttStats(
    const RoceSocketBase& socket,
    packsim::thrift::ZtrRttStats& stats) {
  const auto& probes = socket.rttProbeCounts();
  *stats.sendTurns() += probes.sendTurns;
  *stats.probesSent() += probes.probesSent;
  *stats.probeBytes() += probes.probeBytes;
  *stats.echoesSent() += probes.echoesSent;
  // The transport builds a ZtrRttCongestionControl for every socket of a NIC
  // that runs ZTR-RTT.
  const auto* cc = dynamic_cast<const ZtrRttCongestionControl*>(
      socket.getCongestionControl());
  if (cc == nullptr) {
    XLOGF(
        FATAL,
        "The socket to {} of a ZTR-RTT NIC has no ZtrRttCongestionControl",
        socket.getDstId().toString());
  }
  const auto& counters = cc->counters();
  *stats.rttSamples() += cc->rttSamples();
  *stats.probeTimeouts() += counters.probeTimeout;
  *stats.decreases() += counters.dec;
  *stats.hyperDecreases() += counters.hyperDec;
  *stats.txDecreases() += counters.txDec;
  *stats.additiveIncreases() += counters.ai;
  *stats.hyperAdditiveIncreases() += counters.hai;
  *stats.firstCongestions() += counters.firstCongestion;
  *stats.minRate() = std::min(*stats.minRate(), cc->minRate());
  if (cc->minRate() <= ZtrRttRate::kMinRate) {
    ++*stats.qpsReachedMinRate();
  }
}

/**
 * Reject a Go-Back-N RNR (receiver not ready) timer index outside the RNR
 * timer table, which would otherwise throw `std::out_of_range` at the first RNR
 * NACK, possibly long into a run.
 *
 * @param roceCfg  The RoCE transport config to check.
 *
 * @throw std::invalid_argument  If Go-Back-N is selected and `rnrTimeIdx` does
 *                               not index `kGoBackNRnrFieldToTimeUs`.
 */
void validateRnrTimeIdx(const RoceTransportConfig& roceCfg) {
  if (roceCfg.errorRecovery != RoceTransportConfig::ErrorRecovery::GO_BACK_N) {
    return;
  }
  const size_t tableSize =
      packsim::thrift::roce_v2_config_constants::kGoBackNRnrFieldToTimeUs()
          .size();
  if (roceCfg.rnrTimeIdx >= tableSize) {
    throw std::invalid_argument(
        fmt::format(
            "RoCE Go-Back-N config rnrTimeIdx {} is out of range: it indexes "
            "kGoBackNRnrFieldToTimeUs, valid range [0, {}]",
            roceCfg.rnrTimeIdx,
            tableSize - 1));
  }
}

/**
 * Build the adaptive retransmission profile of `adpRetx`.
 *
 * @param adpRetx  The `adpRetx` arm of RoceV2LossRecoveryConfig.
 *
 * @return         The profile, valid by AdpRetxTimeoutSchedule::validate().
 *
 * @throw std::invalid_argument  If the profile or its ACK timeout is invalid.
 */
AdpRetxTimeoutProfile makeAdpRetxProfile(
    const packsim::thrift::AdpRetxLrConfig& adpRetx) {
  // The unit of a queue pair's ACK timeout: 4.096 us, as in InfiniBand.
  constexpr uint64_t kAckTimeoutUnitNs = 4096;
  // InfiniBand's ACK timeout field has 5 bits, and 0 there means no timeout.
  constexpr unsigned kMinAckTimeoutExp = 1;
  constexpr unsigned kMaxAckTimeoutExp = 31;
  const uint8_t ackTimeoutExp = *adpRetx.qpAckTimeoutExp();
  if (ackTimeoutExp < kMinAckTimeoutExp || ackTimeoutExp > kMaxAckTimeoutExp) {
    throw std::invalid_argument(
        fmt::format(
            "AdpRetxLrConfig.qpAckTimeoutExp must be in [{}, {}], got {}",
            kMinAckTimeoutExp,
            kMaxAckTimeoutExp,
            ackTimeoutExp));
  }
  AdpRetxTimeoutProfile profile{
      .timeBase = Duration::fromUs(*adpRetx.timeBaseUs()),
      .initLowBound = *adpRetx.initLowBoundExp(),
      .initRangeSize = *adpRetx.initRangeSize(),
      .startRangeIndex = *adpRetx.startRangeIndex(),
      .maxTimeout = Duration::fromNs(kAckTimeoutUnitNs << ackTimeoutExp),
      .qpTotalTimeout = *adpRetx.qpTotalTimeout(),
      .retryCnt = *adpRetx.qpRetryCnt(),
      .retxTotalTimeoutExp = *adpRetx.retxTotalTimeoutExp(),
  };
  profile.ranges.reserve(adpRetx.timeoutRanges()->size());
  for (const auto& range : *adpRetx.timeoutRanges()) {
    profile.ranges.emplace_back(
        /*lowBound=*/*range.lowBoundExp(),
        /*size=*/*range.sizeExp(),
        /*retryNum=*/*range.retryNum(),
        /*decMode=*/static_cast<AdpRetxDecMode>(*range.decMode()),
        /*prevRangeIndex=*/*range.prevRangeIndex());
  }
  AdpRetxTimeoutSchedule::validate(profile);
  return profile;
}

/**
 * Draw the first timeout's exponent of a queue pair: uniform over the
 * profile's initial window, and a function of the run's seed and the queue
 * pair alone, so drawing it moves no other random stream.
 *
 * @param profile  The NIC's timeout profile.
 * @param socket   The queue pair's socket.
 * @param simCtx   The context that holds the run's seed.
 *
 * @return         An exponent in [initLowBound, initLowBound + initRangeSize).
 *
 * @throw std::invalid_argument  If the profile is invalid.
 */
uint8_t drawAdpRetxInitExponent(
    const AdpRetxTimeoutProfile& profile,
    const RoceSocketBase& socket,
    const SimContext& simCtx) {
  AdpRetxTimeoutSchedule::validate(profile);
  const uint64_t seed = folly::hash::hash_combine(
      simCtx.random.getSeed(),
      socket.getSrcId(),
      socket.getDstId(),
      socket.getLocalQPN(),
      socket.getRemoteQPN());
  return static_cast<uint8_t>(
      profile.initLowBound + seed % profile.initRangeSize);
}

/**
 * Check RoceV2TransportConfig.sendOrder, which a config can set to any
 * integer.
 *
 * @param sendOrder  The field's value.
 *
 * @return           `sendOrder`.
 *
 * @throw std::invalid_argument  If `sendOrder` is not a RoceV2SendOrder value.
 */
packsim::thrift::RoceV2SendOrder checkSendOrder(
    const packsim::thrift::RoceV2SendOrder sendOrder) {
  switch (sendOrder) {
    case packsim::thrift::RoceV2SendOrder::CREATION_ORDER:
    case packsim::thrift::RoceV2SendOrder::SCATTERED:
      return sendOrder;
  }
  throw std::invalid_argument(
      fmt::format(
          "RoceV2TransportConfig.sendOrder is {}, not a RoceV2SendOrder value",
          static_cast<int32_t>(sendOrder)));
}

/**
 * Check RoceV2TransportConfig.sendQuota, which a config can set to any
 * integer.
 *
 * @param sendQuota  The field's value.
 *
 * @return           `sendQuota`.
 *
 * @throw std::invalid_argument  If `sendQuota` is not a RoceV2SendQuota value.
 */
packsim::thrift::RoceV2SendQuota checkSendQuota(
    const packsim::thrift::RoceV2SendQuota sendQuota) {
  switch (sendQuota) {
    case packsim::thrift::RoceV2SendQuota::PER_TURN:
    case packsim::thrift::RoceV2SendQuota::DEFICIT_ROUND_ROBIN:
      return sendQuota;
  }
  throw std::invalid_argument(
      fmt::format(
          "RoceV2TransportConfig.sendQuota is {}, not a RoceV2SendQuota value",
          static_cast<int32_t>(sendQuota)));
}

/**
 * Check RoceV2TransportConfig.maxInFlightSendTurns.
 *
 * @param maxInFlightSendTurns  The field's value.
 *
 * @return                      The value, as a count.
 *
 * @throw std::invalid_argument  If the value is negative.
 */
uint32_t checkMaxInFlightSendTurns(const int32_t maxInFlightSendTurns) {
  if (maxInFlightSendTurns < 0) {
    throw std::invalid_argument(
        fmt::format(
            "RoceV2TransportConfig.maxInFlightSendTurns is {}, below 0: 0 keeps "
            "the transport's default, a positive value replaces it",
            maxInFlightSendTurns));
  }
  return static_cast<uint32_t>(maxInFlightSendTurns);
}

/**
 * The most send turns a transport built with `roceCfg` keeps in flight.
 *
 * @param roceCfg  The transport's config.
 *
 * @return         `roceCfg.maxInFlightSendTurns` when it is positive, else
 *                 kRateLimitedMaxActiveSends with DCQCN or ZTR-RTT and
 *                 kDefaultMaxActiveSends without congestion control.
 */
uint32_t resolveMaxActiveSends(const RoceTransportConfig& roceCfg) noexcept {
  if (roceCfg.maxInFlightSendTurns > 0) {
    return roceCfg.maxInFlightSendTurns;
  }
  const bool isRateLimited = roceCfg.congestionControl ==
          RoceTransportConfig::CongestionControl::DCQCN ||
      roceCfg.congestionControl ==
          RoceTransportConfig::CongestionControl::ZTR_RTT;
  return isRateLimited ? kRateLimitedMaxActiveSends : kDefaultMaxActiveSends;
}

/**
 * The key of a socket in the round robin of its transport
 * (RoceTransportBase::activeRoceSockets_).
 *
 * @param sendOrder    RoceTransportConfig::sendOrder.
 * @param socketIndex  The socket's creation index on its transport.
 *
 * @return             `socketIndex`, or under SCATTERED `socketIndex` times
 *                     kScatteredSendOrderMultiplier modulo 2^32.
 */
uint32_t getRoundRobinKey(
    const packsim::thrift::RoceV2SendOrder sendOrder,
    const uint32_t socketIndex) noexcept {
  return sendOrder == packsim::thrift::RoceV2SendOrder::SCATTERED
      ? socketIndex * kScatteredSendOrderMultiplier
      : socketIndex;
}

uint64_t flexDeviceIdSum(const FlexDeviceId& id) noexcept {
  uint64_t sum = 0;
  for (const uint16_t value : id.values) {
    sum += value;
  }
  return sum;
}

uint64_t devicePairKey(
    const FlexDeviceId& srcId,
    const FlexDeviceId& dstId) noexcept {
  return flexDeviceIdSum(srcId) + flexDeviceIdSum(dstId);
}

/**
 * Read NicConfig.ackCoalescingFactor; std::nullopt for its default.
 *
 * @param nicConfig  The NIC's config.
 * @param roceCfg    The transport's config.
 *
 * @return           The factor, if set.
 *
 * @throw std::invalid_argument  Below 1, or with credit flow control or GBN;
 *                               or above maxUnackedPktsPerQp, which needs it.
 */
std::optional<uint32_t> resolveAckCoalescingFactor(
    const packsim::thrift::NicConfig& nicConfig,
    const RoceTransportConfig& roceCfg) {
  const int32_t factor = *nicConfig.ackCoalescingFactor();
  const uint32_t window = roceCfg.maxUnackedPktsPerQp;
  if (window > 0 && (factor < 1 || static_cast<uint32_t>(factor) > window)) {
    throw std::invalid_argument(
        fmt::format(
            "RoceV2TransportConfig.maxUnackedPktsPerQp {} needs "
            "NicConfig.ackCoalescingFactor set and at most {}, got {}",
            window,
            window,
            factor));
  }
  if (factor == std::numeric_limits<int32_t>::max()) {
    return std::nullopt;
  }
  if (factor < 1) {
    throw std::invalid_argument(
        fmt::format(
            "NicConfig.ackCoalescingFactor must be at least 1, got {}",
            factor));
  }
  if (roceCfg.creditFlowControl ||
      (roceCfg.errorRecovery != RoceTransportConfig::ErrorRecovery::NONE &&
       roceCfg.errorRecovery != RoceTransportConfig::ErrorRecovery::ADP_RETX)) {
    throw std::invalid_argument(
        fmt::format(
            "NicConfig.ackCoalescingFactor {} needs "
            "RoceV2TransportConfig.creditFlowControl off and no loss recovery "
            "other than adaptive retransmission",
            factor));
  }
  return static_cast<uint32_t>(factor);
}

// `socket`'s QP and workload, for an error message, e.g. "node 1:0:1:1:: QPN 7
// to 1:0:1:2:: QPN 8, workload A2A_0". A QP that a packet opened, because no
// workload had one with its QPN, has no workload.
std::string describeQp(const Socket& socket) {
  const auto* const workload = socket.getWorkload();
  return fmt::format(
      "node {} QPN {} to {} QPN {}, workload {}",
      socket.getSrcId().toString(),
      socket.getLocalQPN(),
      socket.getDstId().toString(),
      socket.getRemoteQPN(),
      workload != nullptr ? workload->name()->c_str() : "none");
}

// The connection of the socket that sent a data packet, which port-level
// addressing moves to socketLevelConn (Endpoint::routePacket).
IPConnection const* getSenderConnection(const RocePacket& pkt) noexcept {
  return pkt.socketLevelConn != nullptr ? pkt.socketLevelConn : pkt.conn;
}

} // namespace

RoceTransportConfig RoceTransportConfig::fromThrift(
    const packsim::thrift::TransportConfig& transport) {
  using TransportType = packsim::thrift::TransportConfig::Type;
  using CcType = packsim::thrift::RoceV2CongestionControlConfig::Type;
  using LrType = packsim::thrift::RoceV2LossRecoveryConfig::Type;

  RoceTransportConfig config;
  switch (transport.getType()) {
    case TransportType::roceV2: {
      // Each concern is selected independently by its own sub-union; an unset
      // arm is a config error.
      const auto& roceThriftConfig = transport.roceV2().value();
      switch (roceThriftConfig.congestionControl()->getType()) {
        case CcType::dummy:
          break;
        case CcType::dcqcn:
          config.congestionControl = CongestionControl::DCQCN;
          break;
        case CcType::ztrRtt:
          config.congestionControl = CongestionControl::ZTR_RTT;
          config.ztrRtt =
              roceThriftConfig.congestionControl()->ztrRtt().value();
          break;
        case CcType::__EMPTY__:
          throw std::invalid_argument(
              "unsupported RoCE congestion control config");
      }
      switch (roceThriftConfig.lossRecovery()->getType()) {
        case LrType::dummy:
          break;
        case LrType::goBackN: {
          config.errorRecovery = ErrorRecovery::GO_BACK_N;
          const auto& goBackN =
              roceThriftConfig.lossRecovery()->goBackN().value();
          config.rnrTimeIdx = *goBackN.rnrTimeIdx();
          config.selectiveGapRepair = *goBackN.selectiveGapRepair();
          break;
        }
        case LrType::adpRetx:
          config.errorRecovery = ErrorRecovery::ADP_RETX;
          config.adpRetxProfile = makeAdpRetxProfile(
              roceThriftConfig.lossRecovery()->adpRetx().value());
          break;
        case LrType::__EMPTY__:
          throw std::invalid_argument("unsupported RoCE loss recovery config");
      }
      config.creditFlowControl = *roceThriftConfig.creditFlowControl();
      config.sendOrder = checkSendOrder(*roceThriftConfig.sendOrder());
      config.maxInFlightSendTurns =
          checkMaxInFlightSendTurns(*roceThriftConfig.maxInFlightSendTurns());
      if (*roceThriftConfig.maxUnackedPktsPerQp() < 0) {
        throw std::invalid_argument(
            fmt::format(
                "RoceV2TransportConfig.maxUnackedPktsPerQp must be at least 0, "
                "got {}",
                *roceThriftConfig.maxUnackedPktsPerQp()));
      }
      config.maxUnackedPktsPerQp =
          static_cast<uint32_t>(*roceThriftConfig.maxUnackedPktsPerQp());
      config.sendQuota = checkSendQuota(*roceThriftConfig.sendQuota());
      return config;
    }
    case TransportType::lsmr:
    // @oss-disable
    // @oss-disable
    // @oss-disable
    // @oss-disable
      break;
    case TransportType::__EMPTY__:
      throw std::invalid_argument("transport config is unset");
  }
  // Reached when the config selects a transport other than RoCEv2.
  throw std::invalid_argument("not a RoCE-family transport config");
}

// ---------------------------------------------------------------------------
// RoceSocketBase
// ---------------------------------------------------------------------------

RoceSocketBase::RoceSocketBase(
    RoceTransportBase* FOLLY_NONNULL transport,
    const FlexDeviceId& src,
    const FlexDeviceId& dst,
    const uint16_t srcPort,
    const uint32_t localQPN,
    const uint32_t remoteQPN,
    int32_t /* smtu */,
    const packsim::workload::thrift::Workload* workload,
    const ErrorRecoveryFactory& errorRecoveryFactory,
    const CongestionControlFactory& congestionControlFactory)
    : Socket(transport, src, dst, srcPort, localQPN, remoteQPN, workload),
      egressPortKey_{devicePairKey(src, dst)},
      creditFlowControl_{transport->roceCfg_.creditFlowControl},
      maxUnackedPkts_{transport->roceCfg_.maxUnackedPktsPerQp} {
  dstPort_ = kRoceV2UdpPort;
  dataCos_ = transport->dataCos_;
  ackCos_ = transport->ackCos_;
  cnpCos_ = transport->cnpCos_;
  // Wire OOO support from nicConfig first; the strategy may force-enable it
  // below (e.g. byte-count completion needs OOO regardless of NIC config).
  outOfOrderPktSupport_ = *transport->nicConfig_->outofOrderPktSupport();
  if (errorRecoveryFactory) {
    errorRecovery_ = errorRecoveryFactory(*this, *simCtx_);
    if (errorRecovery_ && errorRecovery_->useByteCountCompletion()) {
      outOfOrderPktSupport_ = true;
    }
  }
  if (congestionControlFactory) {
    congestionControl_ = congestionControlFactory(*this, *simCtx_);
  }
}

RoceTransportBase* RoceSocketBase::transport() const {
  return static_cast<RoceTransportBase*>(transport_);
}

void RoceSocketBase::send(Message* msg) {
  if (workload_ == nullptr) {
    workload_ = msg->workload;
  }

  msg->sequenceNumber = txSequenceNumber_++;
  const auto maxQpDepth = transport()->maxQpDepth_;
  if (maxQpDepth && queuedMsgs_.size() >= *maxQpDepth) {
    throw std::runtime_error(
        fmt::format("Exceeded maximum send queue depth of {}", *maxQpDepth));
  }
  if (msg->isWrite && msg->writeAddr.has_value()) {
    auto& dest = txWriteDests_[msg->sequenceNumber];
    dest.addr = *msg->writeAddr;
    dest.workloadId = msg->workloadId;
    dest.dstRank = msg->dstRank;
  }
  queuedMsgs_.emplace_back(msg);
  transport()->socketReady(this);
}

void RoceSocketBase::recv(Message* msg) {
  // A PULL workload posts each READ as a receive with isRead set; without RDMA
  // READ it would wait for a SEND that never comes.
  if (msg->isRead) {
    throw std::invalid_argument(
        "The RoCEv2 transport does not model RDMA READ, so it cannot take a "
        "PULL workload's READ; use the SENDRCV workload mode, or PUSH if the "
        "receiving NICs leave outofOrderPktSupport off");
  }
  if (workload_ == nullptr) {
    workload_ = msg->workload;
  }

  msg->sequenceNumber = rxSequenceNumber_++;
  const auto maxQpDepth = transport()->maxQpDepth_;
  if (maxQpDepth && expectedMsgs_.size() >= *maxQpDepth) {
    throw std::runtime_error(
        fmt::format("Exceeded maximum recv queue depth of {}", *maxQpDepth));
  }
  expectedMsgs_.emplace_back(msg);
}

std::tuple<bool, uint32_t> RoceSocketBase::sendBytes(uint32_t quota) {
  if (isQpFailed() || getWindowRoomPkts() == 0) {
    return std::make_tuple(false, uint32_t{0});
  }

  // Apply DCQCN token budget if congestion control is active.
  if (congestionControl_) {
    // adjustQuota() never grants more than the uint32_t quota it is given.
    quota = static_cast<uint32_t>(congestionControl_->adjustQuota(quota));
    if (quota == 0) {
      waitForWholePacket();
      return std::make_tuple(false, quota);
    }
  }

  if (queuedMsgs_.empty()) {
    throw std::runtime_error("Tried to send from empty QP");
  }
  if (!canSendChunkWithin(quota)) {
    waitForWholePacket();
    return std::make_tuple(false, uint32_t{0});
  }
  bool moreToSend = quota > 0;
  uint32_t sentBytes = 0;
  while (moreToSend) {
    auto msg = queuedMsgs_.front();
    const CreditGate gate =
        creditFlowControl_ ? takeSendCredit(*msg) : CreditGate::SEND;
    if (gate == CreditGate::HOLD) {
      break;
    }
    const bool startOfMsg = msgBytesSent_ == 0;
    const auto msgBytesRemain = msg->sizeBytes - msgBytesSent_;
    uint32_t remainingQuota = gate == CreditGate::SEND_FIRST_PACKET
        ? std::min(quota - sentBytes, uint32_t{kMaxRdmaPayload})
        : quota - sentBytes;
    // With a window, a chunk of N bytes takes ceil(N / kMaxRdmaPayload) PSNs,
    // at least one, of the room it has.
    const std::optional<uint32_t> roomPkts = getWindowRoomPkts();
    if (roomPkts) {
      remainingQuota = static_cast<uint32_t>(std::min<uint64_t>(
          remainingQuota, uint64_t{*roomPkts} * kMaxRdmaPayload));
    }
    uint32_t sendSize;
    bool endOfMsg;
    if (msgBytesRemain <= remainingQuota) {
      sendSize = msgBytesRemain;
      sentMsgs_.emplace_back(queuedMsgs_.front());
      queuedMsgs_.pop_front();
      msgBytesSent_ = 0;
      endOfMsg = true;
    } else {
      sendSize = isPacedInWholePackets()
          ? remainingQuota / kMaxRdmaPayload * kMaxRdmaPayload
          : remainingQuota;
      endOfMsg = false;
      msgBytesSent_ += sendSize;
    }
    sentBytes += sendSize;
    const uint64_t chunkPkts = std::max<uint64_t>(
        1, (sendSize + kMaxRdmaPayload - 1) / kMaxRdmaPayload);

    // A message that credit-based flow control holds must not follow in this
    // turn: the turn would then end with no packet that calls back once sent.
    moreToSend = sentBytes < quota && !queuedMsgs_.empty() &&
        (!roomPkts || *roomPkts > chunkPkts) &&
        gate != CreditGate::SEND_FIRST_PACKET &&
        !isHeldForCredit(*queuedMsgs_.front()) &&
        canSendChunkWithin(quota - sentBytes);
    XLOGF(
        DBG,
        "Sending {}/{} bytes - ({} bytes remaining)",
        sendSize,
        msg->sizeBytes,
        msgBytesRemain - sendSize);
    fetchDataAndSend(
        *msg,
        sendSize,
        /*startOfMsg=*/startOfMsg,
        /*endOfMsg=*/endOfMsg,
        /*endOfQuotaChunk=*/!moreToSend);
  }

  // Consume DCQCN tokens for the bytes we sent, and send behind them the RTT
  // probe a delay-based strategy asks for.
  if (congestionControl_) {
    congestionControl_->onBytesSent(sentBytes);
    if (sentBytes > 0) {
      ++rttProbeCounts_.sendTurns;
      if (const auto probeId = congestionControl_->takeRttProbeRequest()) {
        scheduleRttProbe(*probeId);
      }
    }
  }

  return std::tuple(true, sentBytes);
}

void RoceSocketBase::fetchDataAndSend(
    const Message& msg,
    const uint32_t bytes,
    const bool startOfMsg,
    const bool endOfMsg,
    const bool endOfQuotaChunk) {
  XLOGF(
      DBG2,
      "Host {}, Sequence {}: send {} bytes to {}",
      transport()->id_.toString(),
      msg.sequenceNumber,
      bytes,
      getDstId().toString());
  uint32_t bytesLeft = bytes;
  bool isFirstPkt = true;
  const auto& factor = transport()->ackCoalescingFactor_;

  while (bytesLeft > 0 || isFirstPkt) {
    const uint32_t pktSize = std::min(bytesLeft, uint32_t{kMaxRdmaPayload});
    const bool isLastPkt = (bytesLeft == pktSize);
    const bool coalescedAckReq = factor.has_value() && txPsn_ % *factor == 0;
    const Time readDelay = transport_->nicDatapath().reserveTx(
        {.payloadRead = INicDatapath::PayloadAccess{.bytes = pktSize}});
    const SendInfo info(
        {.packetSize = pktSize,
         .isFirstPkt = isFirstPkt,
         .isLastPkt = isLastPkt && endOfMsg,
         .isAck = false,
         .isNack = false,
         .isWriteImm = msg.isWriteImm,
         .isWrite = msg.isWrite,
         .psn = txPsn_++,
         .sequenceNum = msg.sequenceNumber,
         .callbackOnSend = isLastPkt && endOfQuotaChunk,
         .carriesWriteDest = isFirstPkt && startOfMsg && msg.isWrite &&
             msg.writeAddr.has_value(),
         .creditAckReq = isFirstPkt && creditFlowControl_,
         .coalescedAckReq = coalescedAckReq,
         .writeImmData = msg.writeImmData,
         .sendOrWriteData = msg.sendOrWriteData});
    scheduleSend(readDelay, info);
    isFirstPkt = false;
    bytesLeft -= pktSize;
  }
  if (bytesLeft != 0) {
    throw std::runtime_error(
        fmt::format(
            "Bytes remaining after sending all packets: {}", bytesLeft));
  }
  if (endOfMsg) {
    sentMsgsEndPsn_ = txPsn_;
  }
}

void RoceSocketBase::scheduleSend(const Time delay, const SendInfo& info) {
  simCtx_->schedule(delay, &RoceSocketBase::createAndSendPkt, this, info);

  // Record sent packet for potential retransmission (error recovery).
  if (errorRecovery_) {
    errorRecovery_->onPacketScheduled(info);
  }
}

void RoceSocketBase::roceEncap(
    const PacketPtr& pkt,
    const SendInfo& info,
    const uint32_t psn) const {
  auto rocePkt = pkt.as<RocePacket>();
  rocePkt->conn = conn_.get();
  rocePkt->payloadSize = info.packetSize;

  if (info.isCnp) {
    rocePkt->opcode = BthOpcode::CNP;
  } else {
    rocePkt->setOpcode(info.isFirstPkt, info.isLastPkt);
  }
  rocePkt->isAck = info.isAck;
  rocePkt->isCoalescedAck = info.isCoalescedAck;
  rocePkt->ackedConn = info.ackedConn;
  rocePkt->coalescesAcks = transport()->ackCoalescingFactor_.has_value();
  rocePkt->isNack = info.isNack;
  rocePkt->isCnp = info.isCnp;
  if ((info.nackTime != UINT8_MAX) && info.isNack) {
    rocePkt->nackTimer = info.nackTime;
  }
  rocePkt->ackReq = !info.isAck && !info.isNack && info.asksForAck();
  rocePkt->psn = psn;
  rocePkt->sequenceNum = info.sequenceNum;
  rocePkt->isWrite = info.isWrite;
  rocePkt->isWriteImm = info.isWriteImm;
  rocePkt->sendOrWriteData = info.sendOrWriteData;
  rocePkt->recvCredit = info.recvCredit;
  // Non-null exactly when this QP was built with a loss-recovery strategy.
  rocePkt->lossRecoveryEnabled = errorRecovery_ != nullptr;
}

void RoceSocketBase::udpEncap(const PacketPtr& pkt) const {
  pkt.as<UdpPacket>()->srcPort = srcPort_;
  pkt.as<UdpPacket>()->dstPort = dstPort_;
}

void RoceSocketBase::ipv6Encap(const PacketPtr& pkt, const SendInfo& info)
    const {
  auto ipPkt = pkt.as<Ipv6Packet>();
  ipPkt->hopLimit = info.isRetransmit ? kRetransmitHopLimit : kDefaultHopLimit;

  if (info.isCnp) {
    ipPkt->setDscpFromCos(cnpCos_);
  } else if (info.isAck) {
    ipPkt->setDscpFromCos(ackCos_);
  } else if (info.isNack) {
    ipPkt->setDscpFromCos(ackCos_);
  } else if (info.isControlPkt) {
    ipPkt->setDscpFromCos(ackCos_);
  } else {
    ipPkt->setDscpFromCos(dataCos_);
  }
}

void RoceSocketBase::writeImmEncap(const PacketPtr& pkt, const SendInfo& info)
    const {
  pkt.as<RocePacket>()->immData = info.writeImmData;
}

void RoceSocketBase::createAndSendPkt(const SendInfo& info) {
  if (isQpFailed()) {
    return;
  }

  // A coalesced ACK keeps its PSN, the next one expected, which the sender
  // reads as every PSN below it.
  const uint32_t psn = info.isAck && !info.isCoalescedAck && errorRecovery_
      ? errorRecovery_->adjustAckPsn(info.psn, expectedPsn_)
      : info.psn;
  // A resend of a WRITE's first packet scheduled before the WRITE's last ACK
  // but built after it finds no destination and goes as a plain RocePacket:
  // the receiver already has its bytes, so it drops the packet as a duplicate
  // before looking for one.
  const auto destIt = info.carriesWriteDest
      ? txWriteDests_.find(info.sequenceNum)
      : txWriteDests_.end();
  PacketPtr pkt;
  if (destIt != txWriteDests_.end()) {
    pkt = createPacket<PacketType::ROCE_WRITE>(info.packetSize);
    pkt.as<RoceWritePacket>()->dest = destIt->second;
  } else {
    pkt = createPacket<PacketType::ROCE>(info.packetSize);
  }
  if (info.isWriteImm) {
    writeImmEncap(pkt, info);
  }
  roceEncap(pkt, info, psn);
  udpEncap(pkt);
  ipv6Encap(pkt, info);
  sendPkt(pkt, info.callbackOnSend, info.isAck, info.isNack, info.isCnp);
}

void RoceSocketBase::sendPkt(
    const PacketPtr& pkt,
    const bool callbackOnSend,
    const bool isAck,
    const bool isNack,
    const bool isCnp) {
  if (isAck) {
    *stats_.sentAckPkts() += 1;
    auto& cosStat = transport()->cosStats_.at(ackCos_);
    *cosStat.sentAckPkts() += 1;
  } else if (isNack) {
    *stats_.sentNackPkts() += 1;
    auto& cosStat = transport()->cosStats_.at(ackCos_);
    *cosStat.sentNackPkts() += 1;
  } else if (isCnp) {
    *stats_.sentCnpPkts() += 1;
    auto& cosStat = transport()->cosStats_.at(cnpCos_);
    *cosStat.sentCnpPkts() += 1;
  } else {
    *stats_.sentDataPkts() += 1;
    *stats_.sentDataBytes() += pkt->getSize();
    auto& cosStat = transport()->cosStats_.at(dataCos_);
    *cosStat.sentDataBytes() += pkt->getSize();
    *cosStat.sentDataPkts() += 1;
  }

  if (callbackOnSend) {
    transport()->sendPacketWithCallback(this, pkt);
  } else {
    transport()->sendPacket(this, pkt);
  }
}

void RoceSocketBase::onPacketSent(const PacketPtr& /* pkt */) {}

void RoceSocketBase::onPacketRcvd(const PacketPtr& pktPtr) {
  // Route every received packet through congestion control (before packet-type
  // dispatch). An ECN-based strategy (DCQCN) emits a CNP toward the sender when
  // the ECN-CE mark is set; others may track per-packet arrival state.
  const bool isCeMarked =
      pktPtr.as<Ipv6Packet>()->ecn == Ipv6Packet::EcnType::ECN_CE;
  if (congestionControl_) {
    // `tag.port` is the NIC port the packet arrived on (Endpoint::onPacketRcvd
    // sets it). DCQCN paces CNPs per arrival port, a modelling choice.
    congestionControl_->onPacketReceived(isCeMarked, pktPtr->tag.port);
  }

  RocePacket* pkt = pktPtr.as<RocePacket>();
  if (isCeMarked) {
    countEcnRcvd(*pkt);
  }

  if (const auto* rttProbePkt = pktPtr.tryAs<RoceRttProbePacket>()) {
    return rttProbePacketRcvd(*rttProbePkt);
  }

  const auto sendSeqNum = pkt->sequenceNum;
  const bool isLastPkt = pkt->isLastPkt();

  // An ACK names the sender of the packet it answers, or of the packet that
  // releases it if deferred (ackedConn). One naming another connection answers
  // or was released by an earlier socket's data. Sockets live for the run.
  if (pkt->isAck && pkt->ackedConn != conn_.get()) {
    return staleAckRcvd();
  }

  if (pkt->isCoalescedAck) {
    // Only adaptive retransmission completes messages on it
    // (RoceSendInfo::isCoalescedAck).
    countAckRcvd();
    if (maxUnackedPkts_ > 0) {
      ackedPsn_ = std::max(ackedPsn_, pkt->psn);
    }
    if (errorRecovery_ && !isQpFailed()) {
      completeCumulatively(errorRecovery_->onCoalescedAck(pkt->psn));
      cancelTimersIfComplete();
    }
    if (maxUnackedPkts_ > 0 || errorRecovery_) {
      transport()->socketReady(this);
    }
    return;
  }

  if (pkt->isAck) {
    return ackRcvd(sendSeqNum, pkt->psn, pkt->recvCredit);
  }

  if (pkt->isNack) {
    return nackRcvd(pkt->psn, pkt->nackTimer);
  }

  if (pkt->isCnp) {
    return cnpRcvd();
  }

  bool ackRequested = pkt->ackReq;
  const auto receiveSeqNum = sendSeqNum - rxWritesReceived_;
  // Already-delivered PSNs are resolved here, before the expected-message
  // lookup below. A duplicate must be ACKed, not answered with an RNR: RNR
  // tells the sender to back off and retransmit data the receiver already
  // has. The lookup would RNR precisely because the message it re-delivers
  // has already completed and left expectedMsgs_.
  if (errorRecovery_ && pkt->psn < expectedPsn_ &&
      !isPsnOk(
          *pkt,
          /*packetTakesRecv=*/!pkt->isWrite && isRecvPosted(receiveSeqNum),
          ackRequested)) {
    return;
  }

  if (!pkt->isWrite && !isRecvPosted(receiveSeqNum)) {
    XLOGF(
        DBG,
        "Packet SQN {} does not match any of the expected SQNs (size: {} bytes): {}",
        receiveSeqNum,
        pkt->getSize(),
        *pkt);
    for (const auto& msg : expectedMsgs_) {
      XLOGF(DBG, "* Expected message: {}", msg->toString());
    }
    return sendRnr(pkt->psn);
  }

  if (!isPsnOk(*pkt, /*packetTakesRecv=*/!pkt->isWrite, ackRequested)) {
    XLOGF(
        DBG,
        "Got out of order packet Seq Num: {}, PSN: {}",
        sendSeqNum,
        pkt->psn);
    return;
  }

  if (pkt->isWrite && outOfOrderPktSupport_) {
    throw std::runtime_error("Write packets not supported with OOO");
  } else if (pkt->isWrite && pkt->isLastPkt()) {
    ++rxWritesReceived_;
  }

  if (!transport()->writePacketToMemory(this, pktPtr)) {
    throw std::runtime_error("NIC memory doesn't have room for packet");
  }

  simCtx_->dataRcvd += pkt->payloadSize;

  const auto encapPktSize = pkt->getSize();
  *stats_.recvdDataPkts() += 1;
  *stats_.recvdDataBytes() += encapPktSize;

  auto& cosStat = transport()->cosStats_.at(dataCos_);
  *cosStat.recvdDataBytes() += encapPktSize;
  *cosStat.recvdDataPkts() += 1;

  trackCoalescedAckRequest(*pkt, ackRequested);
  if (ackRequested) {
    emitAckPacket(
        sendSeqNum,
        pkt->psn,
        getRecvCredit(/*packetTakesRecv=*/!pkt->isWrite),
        getSenderConnection(*pkt));
  }

  if (pkt->isWrite) {
    trackWritePacket(pktPtr);
    return;
  }

  bytesReceivedPerMsg_[receiveSeqNum] += pkt->payloadSize;

  Message* expMsg;

  if (outOfOrderPktSupport_) {
    const auto match = [receiveSeqNum](Message* msg) {
      return msg->sequenceNumber == receiveSeqNum;
    };
    const auto it =
        std::find_if(expectedMsgs_.begin(), expectedMsgs_.end(), match);
    expMsg = *it;
    const auto recvSize = bytesReceivedPerMsg_.at(receiveSeqNum);
    const auto msgSize = expMsg->sizeBytes;
    if (msgSize != recvSize) {
      return;
    }
    expectedMsgs_.erase(it);
  } else {
    if (!isLastPkt) {
      return;
    }
    expMsg = expectedMsgs_.front();
    if (expMsg->sequenceNumber != receiveSeqNum) {
      throw std::runtime_error("Got wrong sequence number");
    }
    expectedMsgs_.pop_front();
  }

  const auto recvSize = bytesReceivedPerMsg_.at(receiveSeqNum);
  const auto msgSize = expMsg->sizeBytes;
  if (msgSize != recvSize && !pkt->isWriteImm) {
    throw std::runtime_error(
        fmt::format(
            "Node {} expected {} bytes for message {}, received {} bytes",
            transport()->id_.toString(),
            msgSize,
            receiveSeqNum,
            recvSize));
  }
  if (pkt->isWriteImm) {
    expMsg->writeImmData = pkt->immData;
  }

  expMsg->sendOrWriteData = pkt->sendOrWriteData;

  bytesReceivedPerMsg_.erase(receiveSeqNum);
  finalPacketToMsg_[pktPtr] = expMsg;
}

void RoceSocketBase::trackWritePacket(const PacketPtr& pktPtr) {
  const RocePacket& pkt = *pktPtr.as<RocePacket>();
  if (rxWrite_.has_value() && pkt.sequenceNum != rxWrite_->seqNum) {
    throw std::runtime_error(
        fmt::format(
            "Node {} received a packet of WRITE {} before the last packet of WRITE {}",
            transport()->id_.toString(),
            pkt.sequenceNum,
            rxWrite_->seqNum));
  }
  if (const auto* writePkt = pktPtr.tryAs<RoceWritePacket>()) {
    rxWrite_ = RxWrite{.dest = writePkt->dest, .seqNum = pkt.sequenceNum};
  }
  if (!rxWrite_.has_value()) {
    return;
  }
  rxWrite_->bytes += pkt.payloadSize;
  if (pkt.isLastPkt()) {
    finalPacketToWrite_[pktPtr] =
        makeDeliveredWrite(*rxWrite_, pkt.sendOrWriteData);
    rxWrite_.reset();
  }
}

std::unique_ptr<Message> RoceSocketBase::makeDeliveredWrite(
    const RxWrite& write,
    const uint32_t sendOrWriteData) {
  auto msg = std::make_unique<Message>();
  msg->isWrite = true;
  msg->writeAddr = write.dest.addr;
  msg->sendOrWriteData = sendOrWriteData;
  msg->sizeBytes = write.bytes;
  msg->workloadId = write.dest.workloadId;
  msg->dstRank = write.dest.dstRank;
  return msg;
}

bool RoceSocketBase::isPsnOk(
    const RocePacket& pkt,
    const bool packetTakesRecv,
    bool& ackRequested) {
  const uint32_t seqNum = pkt.sequenceNum;
  const uint32_t psn = pkt.psn;
  IPConnection const* const sender = getSenderConnection(pkt);
  if (errorRecovery_) {
    const auto result =
        errorRecovery_->checkPsn(expectedPsn_, psn, outOfOrderPktSupport_);
    // Only out-of-order delivery defers an ACK, and it rejects WRITEs, so the
    // packet of a deferred ACK belongs to a message that takes a receive.
    const auto emitReadyDeferredAcks = [&] {
      for (const auto& [ackSeqNum, ackPsn] :
           errorRecovery_->takeReadyDeferredAcks(expectedPsn_)) {
        emitAckPacket(
            ackSeqNum,
            ackPsn,
            getRecvCredit(
                /*packetTakesRecv=*/isRecvPosted(
                    ackSeqNum - rxWritesReceived_)),
            sender);
      }
    };
    switch (result) {
      case PsnAction::ACCEPT:
        emitReadyDeferredAcks();
        return true;
      case PsnAction::BUFFER:
        // BUFFER: strategy buffers the OOO packet for later in-order
        // delivery; the socket still accepts it so byte-count completion
        // can advance.
        return true;
      case PsnAction::ACCEPT_AND_REQUEST_NACK:
        emitReadyDeferredAcks();
        errorRecovery_->onMissingMessage(seqNum, expectedPsn_);
        return true;
      case PsnAction::BUFFER_WITHOUT_ACK:
        if (ackRequested) {
          errorRecovery_->deferAck(seqNum, psn);
        }
        ackRequested = false;
        return true;
      case PsnAction::BUFFER_AND_REQUEST_NACK:
        if (ackRequested) {
          errorRecovery_->deferAck(seqNum, psn);
        }
        ackRequested = false;
        errorRecovery_->onMissingMessage(seqNum, expectedPsn_);
        return true;
      case PsnAction::SEND_NACK:
        errorRecovery_->onMissingMessage(seqNum, expectedPsn_);
        return false;
      case PsnAction::ACK_DUPLICATE:
        if (ackRequested) {
          // Re-ACKs the duplicate's own PSN. A strategy that wants the
          // cumulative watermark instead overrides ErrorRecovery::adjustAckPsn,
          // which createAndSendPkt() applies to every outgoing ACK but a
          // coalesced one; Go-Back-N deliberately keeps per-packet PSNs.
          emitAckPacket(seqNum, psn, getRecvCredit(packetTakesRecv), sender);
        }
        return false;
      case PsnAction::DROP:
        return false;
    }
  }

  // Default: optimistic mode — PSN must match exactly.
  if (outOfOrderPktSupport_) {
    return true;
  }
  if (psn != expectedPsn_) {
    throw std::runtime_error(
        fmt::format(
            "OptimisticRoce: PSN mismatch actual={} != expected={}",
            psn,
            expectedPsn_));
  }
  ++expectedPsn_;
  return true;
}

void RoceSocketBase::emitAckPacket(
    const uint32_t seqNum,
    const uint32_t psn,
    const uint16_t recvCredit,
    IPConnection const* FOLLY_NULLABLE const ackedConn) {
  const SendInfo info({
      .packetSize = kControlPacketBytes,
      .isFirstPkt = true,
      .isLastPkt = true,
      .isAck = true,
      .isNack = false,
      .recvCredit = recvCredit,
      .psn = psn,
      .sequenceNum = seqNum,
      .ackedConn = ackedConn,
  });
  createAndSendPkt(info);
}

void RoceSocketBase::trackCoalescedAckRequest(
    const RocePacket& pkt,
    bool& ackRequested) {
  if (!pkt.coalescesAcks) {
    return;
  }
  const bool canCoalesce = !creditFlowControl_ &&
      (!errorRecovery_ || errorRecovery_->supportsAckCoalescing());
  XCHECK(canCoalesce) << kReceiverCoalescingNeeds;
  if (pkt.psn == rxInOrderPsn_) {
    ++rxInOrderPsn_;
    while (rxEarlyPsns_.erase(rxInOrderPsn_) == 1) {
      ++rxInOrderPsn_;
    }
  } else if (pkt.psn > rxInOrderPsn_) {
    rxEarlyPsns_.insert(pkt.psn);
  }
  if (ackRequested && !pkt.isLastPkt()) {
    rxCoalescedAckReqPsns_.insert(pkt.psn);
    ackRequested = false;
  }
  const auto answered = rxCoalescedAckReqPsns_.lower_bound(rxInOrderPsn_);
  if (answered == rxCoalescedAckReqPsns_.begin()) {
    return;
  }
  rxCoalescedAckReqPsns_.erase(rxCoalescedAckReqPsns_.begin(), answered);
  createAndSendPkt(SendInfo({
      .packetSize = kControlPacketBytes,
      .isFirstPkt = true,
      .isLastPkt = true,
      .isAck = true,
      .psn = rxInOrderPsn_,
      .sequenceNum = pkt.sequenceNum,
      .isCoalescedAck = true,
      .ackedConn = getSenderConnection(pkt),
  }));
}

std::optional<uint32_t> RoceSocketBase::getWindowRoomPkts() const noexcept {
  if (maxUnackedPkts_ == 0) {
    return std::nullopt;
  }
  const uint32_t unackedPkts = txPsn_ - ackedPsn_;
  return unackedPkts >= maxUnackedPkts_ ? 0 : maxUnackedPkts_ - unackedPkts;
}

uint16_t RoceSocketBase::getRecvCredit(
    const bool packetTakesRecv) const noexcept {
  const size_t posted = expectedMsgs_.size();
  const size_t credit = packetTakesRecv && posted > 0 ? posted - 1 : posted;
  return static_cast<uint16_t>(
      std::min<size_t>(credit, std::numeric_limits<uint16_t>::max()));
}

bool RoceSocketBase::isRecvPosted(const uint32_t receiveSeqNum) const noexcept {
  return std::any_of(
      expectedMsgs_.begin(),
      expectedMsgs_.end(),
      [receiveSeqNum](const Message* msg) {
        return msg->sequenceNumber == receiveSeqNum;
      });
}

bool RoceSocketBase::isPacedInWholePackets() const noexcept {
  return congestionControl_ && congestionControl_->isPacedInWholePackets();
}

bool RoceSocketBase::canSendChunkWithin(
    const uint32_t quotaBytes) const noexcept {
  return !isPacedInWholePackets() || quotaBytes >= kMaxRdmaPayload ||
      queuedMsgs_.front()->sizeBytes - msgBytesSent_ <= quotaBytes;
}

void RoceSocketBase::waitForWholePacket() {
  if (isPacedInWholePackets()) {
    congestionControl_->onSendBlocked();
  }
}

RoceSocketBase::CreditGate RoceSocketBase::takeSendCredit(
    const Message& msg) noexcept {
  if (isHeldForCredit(msg)) {
    return CreditGate::HOLD;
  }
  if (msg.isWrite || msgBytesSent_ > 0) {
    return CreditGate::SEND;
  }
  if (recvCredits_ > 0) {
    --recvCredits_;
    return CreditGate::SEND;
  }
  creditStalled_ = true;
  return CreditGate::SEND_FIRST_PACKET;
}

bool RoceSocketBase::ackMayCompleteMessage(
    const uint32_t seqNum) const noexcept {
  if (!creditFlowControl_) {
    return true;
  }
  if (!outOfOrderPktSupport_) {
    return !sentMsgs_.empty() && sentMsgs_.front()->sequenceNumber == seqNum;
  }
  return std::any_of(
      sentMsgs_.begin(), sentMsgs_.end(), [seqNum](const Message* msg) {
        return msg->sequenceNumber == seqNum;
      });
}

void RoceSocketBase::sendRnr(const uint32_t psn) {
  if (errorRecovery_) {
    errorRecovery_->onSendRnrRequested(psn);
    return;
  }
  throw std::runtime_error(
      fmt::format(
          "Send RNR not implemented without error recovery: PSN {} arrived "
          "with no receive posted for it, on {}",
          psn,
          describeQp(*this)));
}

void RoceSocketBase::emitNackPacket(
    const uint32_t seqNum,
    const uint32_t psn,
    const std::optional<uint8_t> rnrBackoffIdx) {
  const SendInfo info(
      {.packetSize = kControlPacketBytes,
       .isFirstPkt = true,
       .isLastPkt = true,
       .isAck = false,
       .isNack = true,
       .nackTime = rnrBackoffIdx.value_or(UINT8_MAX),
       .psn = psn,
       .sequenceNum = seqNum});
  createAndSendPkt(info);
}

void RoceSocketBase::wakeupForSend() {
  transport()->socketReady(this);
}

void RoceSocketBase::emitCongestionNotification() {
  const SendInfo info(
      {.packetSize = kControlPacketBytes,
       .isFirstPkt = true,
       .isLastPkt = true,
       .isAck = false,
       .isCnp = true});
  createAndSendPkt(info);
}

void RoceSocketBase::emitPortPacedCongestionNotification(
    const uint16_t nicPort,
    const Duration minGap) {
  if (transport()->tryReservePortCnp(nicPort, minGap)) {
    emitCongestionNotification();
  }
}

uint64_t RoceSocketBase::executeRetransmit(const uint64_t quota) {
  if (!errorRecovery_) {
    return 0;
  }
  const auto batch = errorRecovery_->getRetransmitBatch(quota);
  uint32_t minPsn = UINT32_MAX;
  uint32_t maxPsn = 0;
  for (const auto& info : batch.packets) {
    minPsn = std::min(info.psn, minPsn);
    maxPsn = std::max(info.psn, maxPsn);
    const Time readDelay = transport_->nicDatapath().reserveTx(
        {.payloadRead = INicDatapath::PayloadAccess{.bytes = info.packetSize}});
    simCtx_->schedule(readDelay, &RoceSocketBase::createAndSendPkt, this, info);
  }
  if (!batch.packets.empty()) {
    XLOGF(
        DBG2,
        "Retransmitted {} bytes ({} packets; psn {} to {})",
        batch.totalBytes,
        batch.packets.size(),
        minPsn,
        maxPsn);
  }
  return batch.totalBytes;
}

void RoceSocketBase::scheduleRttProbe(const uint32_t probeId) {
  // A read of no bytes reads nothing, but waits its turn behind the reads
  // already reserved, the turn's packets included.
  const Time delay = transport_->nicDatapath().reserveTx(
      {.payloadRead = INicDatapath::PayloadAccess{.bytes = 0}});
  simCtx_->schedule(delay, &RoceSocketBase::emitRttProbe, this, probeId);
}

void RoceSocketBase::emitRttProbe(const uint32_t probeId) {
  // A failed queue pair sends nothing more, as its data packets show; the
  // congestion control times the request out.
  if (isQpFailed()) {
    return;
  }
  const PacketPtr pkt = makeRttProbePacket(/*isEcho=*/false);
  pkt.as<RoceRttProbePacket>()->probeId = probeId;
  ++rttProbeCounts_.probesSent;
  rttProbeCounts_.probeBytes += pkt->getSize();
  transport()->sendRttProbePacket(this, pkt);
}

PacketPtr RoceSocketBase::makeRttProbePacket(const bool isEcho) const {
  PacketPtr pkt = createPacket<PacketType::ROCE_RTT_PROBE>(kControlPacketBytes);
  auto* const probe = pkt.as<RoceRttProbePacket>();
  probe->conn = conn_.get();
  probe->setOpcode(/*isFirstPkt=*/true, /*isLastPkt=*/true);
  probe->lossRecoveryEnabled = errorRecovery_ != nullptr;
  probe->isEcho = isEcho;
  udpEncap(pkt);
  // A probe rides with the data whose path it measures, an echo, as a control
  // packet, with the ACKs.
  ipv6Encap(pkt, SendInfo({.isControlPkt = isEcho}));
  return pkt;
}

void RoceSocketBase::onRttProbePacketSent(
    RoceRttProbePacket& pkt,
    const std::optional<uint16_t> nicPort) {
  // Stamped in the packet as its last bit leaves, as a NIC stamps its timestamp
  // into the packet. The link has just scheduled the packet's arrival at the
  // next hop, but an event for another context runs in a later PDES frame,
  // after this event, so no other thread touches the packet while it is
  // stamped. Only the far end reads the stamps.
  const Time now = simCtx_->now();
  if (pkt.isEcho) {
    pkt.echoSentAt = now;
    pkt.echoNicPort = nicPort;
    return;
  }
  pkt.probeSentAt = now;
  pkt.probeNicPort = nicPort;
  if (congestionControl_) {
    congestionControl_->onRttProbeSent(pkt.probeId, now);
  }
}

void RoceSocketBase::rttProbePacketRcvd(const RoceRttProbePacket& pkt) {
  if (isQpFailed()) {
    return;
  }
  const Time now = simCtx_->now();
  if (!pkt.isEcho) {
    const PacketPtr echoPtr = makeRttProbePacket(/*isEcho=*/true);
    auto* const echo = echoPtr.as<RoceRttProbePacket>();
    echo->probeId = pkt.probeId;
    echo->probeSentAt = pkt.probeSentAt;
    echo->probeArrivedAt = now;
    echo->probeNicPort = pkt.probeNicPort;
    ++rttProbeCounts_.echoesSent;
    transport()->sendRttProbePacket(this, echoPtr);
    return;
  }
  if (!congestionControl_) {
    return;
  }
  const Duration timeAtReceiver =
      Duration::between(pkt.probeArrivedAt, pkt.echoSentAt);
  congestionControl_->onRttSample(
      pkt.probeId,
      {.rtt = Duration::between(pkt.probeSentAt, now) - timeAtReceiver,
       .probeNicPort = pkt.probeNicPort,
       .echoNicPort = pkt.echoNicPort});
}

void RoceSocketBase::cancelTimersIfComplete() {
  if (!congestionControl_) {
    return;
  }
  const bool sendsDone =
      queuedMsgs_.empty() && sentMsgs_.empty() && completedSendMsgs_.empty();
  const bool recvsDone = expectedMsgs_.empty() && completedRecvMsgs_.empty();
  if (sendsDone && recvsDone) {
    congestionControl_->cancelTimers();
  }
}

Message* RoceSocketBase::removeSentMessage(const uint32_t seqNum) {
  if (sentMsgs_.empty()) {
    throw std::runtime_error(
        fmt::format(
            "Received ACK with no outstanding sent messages: ACK of sequence "
            "number {} on {}",
            seqNum,
            describeQp(*this)));
  }
  if (!outOfOrderPktSupport_) {
    if (sentMsgs_.front()->sequenceNumber != seqNum) {
      throw std::runtime_error("Sequence number doesn't match ACK");
    }
    Message* const msg = sentMsgs_.front();
    sentMsgs_.pop_front();
    return msg;
  }

  const auto it = std::find_if(
      sentMsgs_.begin(), sentMsgs_.end(), [seqNum](const Message* msg) {
        return msg->sequenceNumber == seqNum;
      });
  if (it == sentMsgs_.end()) {
    throw std::runtime_error("Expected sequence number not found!!");
  }
  Message* const msg = *it;
  sentMsgs_.erase(it);
  return msg;
}

void RoceSocketBase::completeAckedMessages(
    const uint32_t seqNum,
    const AckResult& result) {
  if (!result.nextIncompleteSeqNum.has_value()) {
    Message* const msg = removeSentMessage(seqNum);
    completedSendMsgs_.try_emplace(msg->sequenceNumber, msg);
  } else {
    // In cumulative mode the strategy-provided watermark is authoritative;
    // seqNum only identifies the packet carrying the ACK and need not match an
    // outstanding message.
    const uint32_t nextIncompleteSeqNum = *result.nextIncompleteSeqNum;
    for (auto it = sentMsgs_.begin(); it != sentMsgs_.end();) {
      Message* const msg = *it;
      if (msg->sequenceNumber < nextIncompleteSeqNum) {
        it = sentMsgs_.erase(it);
        completedSendMsgs_.try_emplace(msg->sequenceNumber, msg);
      } else {
        ++it;
      }
    }
  }
  // Before the completions: a subscriber that sends its next message at once
  // must see the window this ACK opens.
  if (maxUnackedPkts_ > 0 && sentMsgs_.empty()) {
    ackedPsn_ = std::max(ackedPsn_, sentMsgsEndPsn_);
  }

  while (!completedSendMsgs_.empty()) {
    const auto it = completedSendMsgs_.find(nextSendCqeSequenceNum_);
    if (it == completedSendMsgs_.end()) {
      break;
    }
    txWriteDests_.erase(it->first);
    onMessageAcked(it->second);
    ++nextSendCqeSequenceNum_;
    completedSendMsgs_.erase(it);
  }
}

void RoceSocketBase::completeCumulatively(const AckResult& result) {
  if (!result.isStale && result.nextIncompleteSeqNum.has_value() &&
      *result.nextIncompleteSeqNum > nextSendCqeSequenceNum_) {
    completeAckedMessages(/*seqNum=*/0, result);
  }
}

void RoceSocketBase::ackRcvd(
    const uint32_t seqNum,
    const uint32_t psn,
    const uint16_t recvCredit) {
  if (isQpFailed()) {
    return;
  }
  if (creditFlowControl_) {
    recvCredits_ = recvCredit;
    creditStalled_ = false;
  }

  const AckResult result =
      errorRecovery_ ? errorRecovery_->onAck(psn) : AckResult{};
  // Before the completions, as in completeAckedMessages().
  if (maxUnackedPkts_ > 0 && result.ackedBelowPsn.has_value()) {
    ackedPsn_ = std::max(ackedPsn_, *result.ackedBelowPsn);
  }
  if (result.nextIncompleteSeqNum.has_value()) {
    completeCumulatively(result);
  } else if (
      !result.isStale && seqNum >= nextSendCqeSequenceNum_ &&
      !completedSendMsgs_.contains(seqNum) && ackMayCompleteMessage(seqNum)) {
    completeAckedMessages(seqNum, result);
  }
  countAckRcvd();

  cancelTimersIfComplete();
  transport()->socketReady(this);
}

void RoceSocketBase::countAckRcvd() {
  *stats_.recvdAckPkts() += 1;
  *transport()->cosStats_.at(ackCos_).recvdAckPkts() += 1;
}

void RoceSocketBase::staleAckRcvd() {
  countAckRcvd();
  ++transport()->staleAckPkts_;
}

void RoceSocketBase::nackRcvd(
    const uint32_t expectedPsn,
    const uint8_t nackTime) {
  if (isQpFailed()) {
    return;
  }

  *stats_.recvdNackPkts() += 1;
  auto& cosStat = transport()->cosStats_.at(ackCos_);
  *cosStat.recvdNackPkts() += 1;

  if (errorRecovery_) {
    const auto myId = getSrcId().toString();
    const auto partnerId = getDstId().toString();
    XLOGF(
        DBG2,
        "{} recvd NACK from {} with expPsn {}; last sent {}",
        myId,
        partnerId,
        expectedPsn,
        txPsn_);
    const std::optional<uint8_t> rnrBackoffIdx =
        nackTime == UINT8_MAX ? std::nullopt : std::optional<uint8_t>{nackTime};
    errorRecovery_->onNack(expectedPsn, rnrBackoffIdx);
  }
}

void RoceSocketBase::countEcnSent() noexcept {
  *stats_.sentEcnPkts() += 1;
}

void RoceSocketBase::countEcnRcvd(const RocePacket& pkt) {
  auto* const transport = this->transport();
  *stats_.recvdEcnPkts() += 1;
  *transport->cosStats_.at(transport->getCosForPacketType(pkt))
       .recvdEcnPkts() += 1;
}

void RoceSocketBase::cnpRcvd() {
  *stats_.recvdCnpPkts() += 1;
  auto& cosStat = transport()->cosStats_.at(cnpCos_);
  *cosStat.recvdCnpPkts() += 1;

  if (congestionControl_) {
    congestionControl_->onCongestionSignal();
  }
}

void RoceSocketBase::onPacketWrittenToMemory(const PacketPtr& pkt) {
  if (const auto writeIt = finalPacketToWrite_.find(pkt);
      writeIt != finalPacketToWrite_.end()) {
    // A delivered WRITE consumed no receive, so it goes up at once, outside
    // the receives' completion order, and lives only for that call.
    const std::unique_ptr<Message> write = std::move(writeIt->second);
    finalPacketToWrite_.erase(writeIt);
    onMessageReceived(write.get());
  } else {
    const auto it = finalPacketToMsg_.find(pkt);
    if (it == finalPacketToMsg_.end()) {
      return;
    }
    if (it->second->sequenceNumber == nextRecvCqeSequenceNum_) {
      onMessageReceived(it->second);
      ++nextRecvCqeSequenceNum_;
    } else {
      completedRecvMsgs_.try_emplace(it->second->sequenceNumber, it->second);
    }
    finalPacketToMsg_.erase(it);
  }

  while (!completedRecvMsgs_.empty()) {
    const auto it = completedRecvMsgs_.find(nextRecvCqeSequenceNum_);
    if (it == completedRecvMsgs_.end()) {
      break;
    }
    onMessageReceived(it->second);
    nextRecvCqeSequenceNum_++;
    completedRecvMsgs_.erase(it);
  }

  cancelTimersIfComplete();
}

// ---------------------------------------------------------------------------
// RoceTransportBase
// ---------------------------------------------------------------------------

RoceTransportBase::RoceTransportBase(
    SimContext* simCtx,
    const FlexDeviceId& id,
    const packsim::thrift::NicConfig* FOLLY_NONNULL nicConfig,
    const RoceTransportConfig& roceCfg)
    : Transport(simCtx, id, nicConfig),
      defaultQueueToMemory_(simCtx, nicConfig),
      maxActiveSends_(resolveMaxActiveSends(roceCfg)),
      // NicConfig::maxQpDepth is signed; a value of zero or less means no
      // limit.
      maxQpDepth_(
          *nicConfig->maxQpDepth() > 0
              ? std::optional<size_t>{static_cast<size_t>(
                    *nicConfig->maxQpDepth())}
              : std::nullopt),
      dataCos_(*nicConfig->dataCos()),
      ackCos_(*nicConfig->ackCos()),
      cnpCos_(*nicConfig->dcqcnCfg()->npCnpPrio()),
      roceCfg_(roceCfg),
      ackCoalescingFactor_(resolveAckCoalescingFactor(*nicConfig, roceCfg)) {
  validateRnrTimeIdx(roceCfg_);
  defaultQueueToMemory_.setOnPacketReleasedCallback(
      [this](const PacketPtr& pkt) { onPacketWrittenToMemory(pkt); });
  // Only a transport driven without an endpoint, as in the transport tests,
  // stores packets here, and it subscribes through
  // setOnPfcStateChangedCallback. An endpoint hands every packet to
  // onPacketRcvd with the port it arrived on, which builds that port's buffer
  // before the socket stores the packet, so an endpoint-wired transport never
  // queues a packet here.
  defaultQueueToMemory_.setOnPfcStateChangedCallback(
      [this](uint8_t cos, PfcState state) { onPfcStateChanged(cos, state); });
  size_t numQs = std::max(1UL, nicConfig_->queueCfg()->size());
  const uint8_t maxCos = std::max({dataCos_, ackCos_, cnpCos_});
  numQs = std::max(numQs, size_t{maxCos} + 1);
  cosStats_.resize(numQs);

  if (roceCfg_.congestionControl ==
      RoceTransportConfig::CongestionControl::DCQCN) {
    DcqcnCongestionControl::validateConfig(
        *nicConfig->dcqcnCfg(), DataRate(*nicConfig->speed()));
  }

  // Compute RoCE packet encapsulation overhead (header sizes + Ethernet
  // framing + preamble). Used by DCQCN and ZTR-RTT for token-budget
  // calculations. createPacket<ROCE>(0) returns a packet with headers
  // only (no payload):
  //   Ethernet(22) + IPv6(40) + UDP(8) + BTH(24) = 94 bytes headerSize.
  // getPhyFrameSize() adds the 8-byte preamble (PHY-layer prefix on the
  // wire); IFG is excluded since the token budget represents data + L2
  // header + preamble, not between-frame idle.
  const auto emptyPkt = createPacket<PacketType::ROCE>(0);
  encapBytes_ = emptyPkt->getPhyFrameSize();

  if (roceCfg_.congestionControl ==
      RoceTransportConfig::CongestionControl::ZTR_RTT) {
    const DataRate nicSpeed(*nicConfig->speed());
    ZtrRttCongestionControl::validateConfig(
        roceCfg_.ztrRtt, nicSpeed, encapBytes_);
    const uint64_t bandwidthBps =
        ZtrRttCongestionControl::resolveBandwidth(roceCfg_.ztrRtt, nicSpeed)
            .getBps();
    XLOGF_FIRST_N(
        INFO, 1, "ZTR-RTT congestion control: BW_G {} bps", bandwidthBps);
    XLOGF(
        DBG1,
        "{}: ZTR-RTT congestion control, BW_G {} bps",
        id_.toString(),
        bandwidthBps);
  }
}

RoceSocketBase* RoceTransportBase::makeSocket(
    const FlexDeviceId& dst,
    const uint32_t localQPN,
    const uint32_t remoteQPN,
    const uint16_t port,
    const packsim::workload::thrift::Workload* workload) {
  // Build a factory so the strategy can take non-null references to the
  // socket and SimContext at construction time.
  RoceSocketBase::ErrorRecoveryFactory errorRecoveryFactory;
  if (roceCfg_.errorRecovery == RoceTransportConfig::ErrorRecovery::GO_BACK_N) {
    errorRecoveryFactory =
        [rnrTimeIdx = roceCfg_.rnrTimeIdx,
         selectiveGapRepair = roceCfg_.selectiveGapRepair](
            RoceSocketBase& socket,
            SimContext& simCtx) -> std::unique_ptr<ErrorRecovery> {
      return std::make_unique<GoBackNRecovery>(
          rnrTimeIdx,
          socket,
          simCtx,
          GoBackNRecovery::Options{
              .selectiveGapRepair = selectiveGapRepair,
              .inOrderDelivery = !socket.outOfOrderPktSupport(),
          });
    };
  } else if (
      roceCfg_.errorRecovery == RoceTransportConfig::ErrorRecovery::ADP_RETX) {
    errorRecoveryFactory = [this](RoceSocketBase& socket, SimContext& simCtx)
        -> std::unique_ptr<ErrorRecovery> {
      return std::make_unique<AdpRetx>(
          roceCfg_.adpRetxProfile,
          socket,
          simCtx,
          drawAdpRetxInitExponent(roceCfg_.adpRetxProfile, socket, simCtx));
    };
  }

  // Build a congestion-control factory so the DCQCN controller is constructed
  // inside the socket ctor (like error recovery), taking references to the
  // owning socket and SimContext. The controller wires its own token-bucket
  // wakeup (routed through the socket) and tracer snapshots in its constructor.
  RoceSocketBase::CongestionControlFactory congestionControlFactory;
  if (roceCfg_.congestionControl ==
      RoceTransportConfig::CongestionControl::DCQCN) {
    congestionControlFactory =
        [dcqcnCfg = *nicConfig_->dcqcnCfg(),
         src = id_,
         dst,
         speed = DataRate(*nicConfig_->speed()),
         mtu = *nicConfig_->mtu(),
         encapBytes = encapBytes_](
            CongestionControlSocket& socket,
            SimContext& simCtx) -> std::unique_ptr<CongestionControl> {
      return std::make_unique<DcqcnCongestionControl>(
          socket, simCtx, dcqcnCfg, src, dst, speed, mtu, encapBytes);
    };
  } else if (
      roceCfg_.congestionControl ==
      RoceTransportConfig::CongestionControl::ZTR_RTT) {
    congestionControlFactory =
        [options =
             ZtrRttCongestionControl::Options{
                 .cfg = roceCfg_.ztrRtt,
                 .src = id_,
                 .dst = dst,
                 .localQpn = localQPN,
                 .nicSpeed = DataRate(*nicConfig_->speed()),
                 .encapBytes = encapBytes_}](
            CongestionControlSocket& socket,
            SimContext& simCtx) -> std::unique_ptr<CongestionControl> {
      return std::make_unique<ZtrRttCongestionControl>(socket, simCtx, options);
    };
  }

  // Create socket with both strategy factories.
  auto socket = std::make_unique<RoceSocketBase>(
      this,
      id_,
      dst,
      port,
      localQPN,
      remoteQPN,
      4200,
      workload,
      errorRecoveryFactory,
      congestionControlFactory);
  auto rawPtr = socket.get();

  socketIndices_.emplace(rawPtr, sockets_.size());
  sockets_.emplace_back(std::move(socket));
  return rawPtr;
}

Socket* RoceTransportBase::connect(
    const FlexDeviceId& dst,
    const uint16_t port,
    const uint32_t localQPN,
    const uint32_t remoteQPN,
    uint8_t /* priority */,
    const packsim::workload::thrift::Workload* workload) {
  const auto it = qpnToSocket_.find(localQPN);
  if (it != qpnToSocket_.end()) {
    return it->second;
  }

  auto socket = makeSocket(dst, localQPN, remoteQPN, port, workload);
  // Interpose rather than hand over a copy of the member: a copy taken here
  // freezes whatever the transport had at connect time, so a subscriber
  // registered afterwards would never reach this socket.
  socket->setOnMessageReceivedCallback(
      [this](Message* msg) { onMessageReceived(msg); });
  socket->setOnMessageAckedCallback(
      [this](Message* msg) { onMessageAcked(msg); });

  idToSocket_[{dst, localQPN}] = socket;
  qpnToSocket_[localQPN] = socket;
  return socket;
}

void RoceTransportBase::socketReady(RoceSocketBase* socket) {
  // Add socket to active set for round-robin scheduling.
  const auto it = socketIndices_.find(socket);
  if (it != socketIndices_.end()) {
    activeRoceSockets_.emplace(
        getRoundRobinKey(roceCfg_.sendOrder, it->second), socket);
  }
  sendNext();
}

bool RoceTransportBase::trySendOnSocket(RoceSocketBase* socket) {
  auto* recovery = socket->getErrorRecovery();

  // Skip sockets blocked by the strategy (e.g. GoBackN RNR back-off).
  if (recovery && recovery->isSendBlocked()) {
    return false;
  }

  // Skip sockets a congestion-control strategy is holding back (e.g. a
  // window/back-off scheme), and tell it about one that has work, so that it
  // wakes the socket later. DCQCN leaves this at the default and throttles via
  // adjustQuota() instead.
  auto* cc = socket->getCongestionControl();
  if (cc && cc->isSendBlocked()) {
    if (socket->hasWork()) {
      cc->onSendBlocked();
    }
    return false;
  }

  // Prioritize retransmission over new sends (error recovery).
  if (recovery && recovery->hasRetransmitPending()) {
    return socket->executeRetransmit(byteQuota_) > 0;
  }

  if (socket->queuedMsgs() > 0) {
    if (roceCfg_.sendQuota ==
        packsim::thrift::RoceV2SendQuota::DEFICIT_ROUND_ROBIN) {
      return sendDeficitRoundRobinTurn(*socket);
    }
    const auto [messageSent, sentBytes] = socket->sendBytes(byteQuota_);
    return sentBytes > 0 && messageSent;
  }

  return false;
}

bool RoceTransportBase::sendDeficitRoundRobinTurn(RoceSocketBase& socket) {
  const uint32_t budgetBytes = byteQuota_ + socket.sendDeficitBytes_;
  // Whole packets, so a message is cut into the packets a 64 KiB turn cuts.
  const auto quotaBytes =
      static_cast<uint32_t>(budgetBytes / kMaxRdmaPayload * kMaxRdmaPayload);
  const uint32_t sentBytes = std::get<1>(socket.sendBytes(quotaBytes));
  if (sentBytes == 0) {
    // Not a turn, so the carry stays as it is.
    return false;
  }
  // The rest of the quota is owed to the socket when its queue ran out first.
  // When tokens, credit flow control or maxUnackedPktsPerQp ended the turn
  // first, the socket could not have sent it, so nothing is owed.
  const bool isCarried = socket.queuedMsgs() == 0 || sentBytes == quotaBytes;
  socket.sendDeficitBytes_ = isCarried
      ? std::min(budgetBytes - sentBytes, byteQuota_ + kMaxSubPacketCarryBytes)
      : 0;
  return true;
}

void RoceTransportBase::sendNext() {
  if (activeSends_ == maxActiveSends_) {
    return;
  }
  if (sockets_.empty()) {
    throw std::runtime_error("No sockets present");
  }

  auto iter = nextSocketIndex_
      ? activeRoceSockets_.lower_bound(*nextSocketIndex_)
      : activeRoceSockets_.begin();

  // Stop when every active socket has been visited without progress.
  size_t socketsWithoutProgress = 0;

  while (activeSends_ < maxActiveSends_ && !activeRoceSockets_.empty() &&
         socketsWithoutProgress < activeRoceSockets_.size()) {
    if (iter == activeRoceSockets_.end()) {
      iter = activeRoceSockets_.begin();
    }

    auto* socket = iter->second;

    const bool sent = trySendOnSocket(socket);
    if (sent) {
      activeSends_++;
      socketsWithoutProgress = 0;
      XLOGF(DBG3, "Active Sends @ node {}: {}", id_.toString(), activeSends_);
    }

    if (socket->hasWork()) {
      if (!sent) {
        socketsWithoutProgress++;
      }
      ++iter;
    } else {
      iter = activeRoceSockets_.erase(iter);
    }
  }

  nextSocketIndex_ = (iter != activeRoceSockets_.end())
      ? std::make_optional(iter->first)
      : std::nullopt;
}

size_t RoceTransportBase::egressPortSlot(
    const FlexDeviceId& srcId,
    const FlexDeviceId& dstId,
    const size_t numPorts) noexcept {
  return egressPortSlot(devicePairKey(srcId, dstId), numPorts);
}

size_t RoceTransportBase::egressPortSlot(
    const uint64_t devicePairKey,
    const size_t numPorts) noexcept {
  XCHECK_GT(numPorts, 0u) << "numPorts must be positive";

  // devicePairKey is computed before Endpoint temporarily stamps port-level
  // addresses. EthernetPort::deliverData restores socketLevelConn before
  // packetRcvd, so a reactively-created receive socket sees those original IDs
  // swapped. Both directions of a QP pair therefore select the same slot. That
  // is required, not cosmetic:
  // routePacketByEgressNicPort rewrites the destination address from
  // dstNicPort, and the port-to-switch wiring is planar, so a packet leaving
  // src port N can only be delivered to dst port N.
  //
  // Keyed on device identity rather than QPNs so the slot is independent of how
  // QPNs are allocated. QPN-derived indices inherit the allocation stride --
  // two per QP pair, times the NIC count, times the QPs per NIC pair -- and any
  // stride sharing a factor with the port count leaves ports unreachable.
  return devicePairKey % numPorts;
}

bool RoceTransportBase::sendPacket(
    RoceSocketBase* socket,
    const PacketPtr& pkt) {
  if (!portSendPacketFns_.empty()) {
    auto portIt = portSendPacketFns_.begin();
    std::advance(
        portIt,
        egressPortSlot(socket->egressPortKey_, portSendPacketFns_.size()));

    // Checked cast: as<RocePacket>() is an unchecked static_cast, and sibling
    // packet types share the UdpPacket base, so an unchecked write would land
    // egressNicPort on a type that does not have one.
    auto* rocePkt = pkt.tryAs<RocePacket>();
    if (rocePkt != nullptr) {
      rocePkt->egressNicPort = portIt->first;
      rocePkt->dstNicPort = portIt->first;
    }
    return portIt->second(pkt);
  }
  return sendPacketFn(pkt);
}

void RoceTransportBase::addPort(
    const uint16_t egressPort,
    EthernetPort* /* ethPort */,
    const SendPacketFn& portSendPacketFn) {
  portSendPacketFns_.insert_or_assign(egressPort, portSendPacketFn);
}

bool RoceTransportBase::sendPacketWithCallback(
    RoceSocketBase* socket,
    const PacketPtr& pkt) {
  packetTxCbSocket_[pkt] = socket;
  return sendPacket(socket, pkt);
}

bool RoceTransportBase::sendRttProbePacket(
    RoceSocketBase* socket,
    const PacketPtr& pkt) {
  rttProbeTxSockets_[pkt] = socket;
  if (sendPacket(socket, pkt)) {
    return true;
  }
  // A packet the send function refuses neither leaves nor is dropped.
  rttProbeTxSockets_.erase(pkt);
  return false;
}

bool RoceTransportBase::stampSentRttProbePacket(
    const PacketPtr& pkt,
    const std::optional<uint16_t> nicPort) {
  auto* const probe = pkt.tryAs<RoceRttProbePacket>();
  if (probe == nullptr) {
    return false;
  }
  const auto it = rttProbeTxSockets_.find(pkt);
  if (it == rttProbeTxSockets_.end()) {
    return false;
  }
  RoceSocketBase* const socket = it->second;
  rttProbeTxSockets_.erase(it);
  socket->onRttProbePacketSent(*probe, nicPort);
  return true;
}

bool RoceTransportBase::writePacketToMemory(
    RoceSocketBase* /* socket */,
    const PacketPtr& pkt) {
  const auto [inQueue, pktEnqueued] = queuePacketToMemory(pkt);
  return pktEnqueued;
}

void RoceTransportBase::onPacketWrittenToMemory(const PacketPtr& pkt) {
  // A socket is unregistered when its workload rank completes, which can
  // happen while this packet waits in the RX buffer; nothing of that socket's
  // waits for the packet then.
  const auto it = qpnToSocket_.find(pkt.as<RocePacket>()->dstQPN());
  if (it == qpnToSocket_.end()) {
    return;
  }
  it->second->onPacketWrittenToMemory(pkt);
}

uint8_t RoceTransportBase::getCosForPacketType(
    const RocePacket& pkt) const noexcept {
  if (pkt.isAck || pkt.isNack || isRttEcho(pkt)) {
    return ackCos_;
  }
  return pkt.isCnp ? cnpCos_ : dataCos_;
}

void RoceTransportBase::countEcnSent(const RocePacket& pkt) {
  *cosStats_.at(getCosForPacketType(pkt)).sentEcnPkts() += 1;
  // Only a marked packet pays for this lookup. The QPN alone does not identify
  // the sender: an iterative workload unregisters its sockets when a rank
  // completes, while their packets can still be queued at the NIC, and a later
  // socket may reuse the QPN. Sockets are never destroyed, so a match on the
  // connection the packet was built with is exact.
  const auto it = qpnToSocket_.find(pkt.srcQPN());
  if (it == qpnToSocket_.end()) {
    return;
  }
  const IPConnection* const socketConn = it->second->getConnection();
  if (pkt.conn == socketConn || pkt.socketLevelConn == socketConn) {
    static_cast<RoceSocketBase*>(it->second)->countEcnSent();
  }
}

bool RoceTransportBase::onPacketSent(
    const PacketPtr& pkt,
    EthernetPort* ethPort) {
  // Every RoCE packet that left the NIC comes back here, with or without a
  // send callback, carrying any ECN-CE mark the NIC's own egress queue set.
  if (const auto* rocePkt = pkt.tryAs<RocePacket>();
      rocePkt != nullptr && rocePkt->ecn == Ipv6Packet::EcnType::ECN_CE) {
    countEcnSent(*rocePkt);
  }
  if (stampSentRttProbePacket(
          pkt,
          ethPort == nullptr
              ? std::nullopt
              : std::optional<uint16_t>{ethPort->getPortNum()})) {
    return true;
  }
  const auto it = packetTxCbSocket_.find(pkt);
  if (it != packetTxCbSocket_.end()) {
    it->second->onPacketSent(pkt);
    packetTxCbSocket_.erase(it);
    if (activeSends_ == 0) {
      throw std::runtime_error("activeSends_ underflow in onPacketSent");
    }
    activeSends_--;
    XLOGF(DBG, "Active Sends @ node {}: {}", id_.toString(), activeSends_);
    sendNext();
  }
  return true;
}

void RoceTransportBase::onPacketDropped(const PacketPtr& pkt) {
  // A probe or echo the NIC drops is only forgotten. Its strategy times the
  // probe out, as it does one lost on its path.
  if (rttProbeTxSockets_.erase(pkt) > 0) {
    return;
  }
  const auto it = packetTxCbSocket_.find(pkt);
  if (it == packetTxCbSocket_.end()) {
    return;
  }
  packetTxCbSocket_.erase(it);
  if (activeSends_ == 0) {
    throw std::runtime_error("activeSends_ underflow in onPacketDropped");
  }
  --activeSends_;
  sendNext();
}

bool RoceTransportBase::onPacketRcvd(
    const PacketPtr& pkt,
    EthernetPort* ethPort) {
  if (queueToMemory(ethPort) == nullptr) {
    throw std::runtime_error("No queue found for port");
  }
  RocePacket* rocePkt = pkt.as<RocePacket>();

  findOrMakeSocket(rocePkt->srcId(), rocePkt->dstQPN(), rocePkt->srcQPN())
      ->onPacketRcvd(pkt);
  return true;
}

packsim::thrift::NicSummary RoceTransportBase::getNicStatsSummaryResults()
    const {
  packsim::thrift::NicSummary summary;
  summary.flexId() = id_.asVec();
  auto& nicCosStats = *summary.nicStats()->perCosStats();
  nicCosStats.resize(cosStats_.size());
  for (size_t i = 0; i < cosStats_.size(); i++) {
    nicCosStats.at(i) = cosStats_.at(i);
  }

  auto& perDestStats = *summary.nicStats()->perDestStats();
  perDestStats.reserve(sockets_.size());
  packsim::thrift::RoceV2TransportStats roceV2Stats;
  const bool isZtrRtt = roceCfg_.congestionControl ==
      RoceTransportConfig::CongestionControl::ZTR_RTT;
  packsim::thrift::ZtrRttStats ztrRttStats;
  const bool isAdpRetx =
      roceCfg_.errorRecovery == RoceTransportConfig::ErrorRecovery::ADP_RETX;
  packsim::thrift::AdpRetxStats adpRetxStats;
  for (const auto& s : sockets_) {
    packsim::thrift::IntfPktStatsEntry entry;
    entry.destId() = s->getDstId().asVec();
    entry.intfPktStats() = s->getStats();
    perDestStats.emplace_back(std::move(entry));

    const auto* roceSocket = static_cast<const RoceSocketBase*>(s.get());
    if (const auto* recovery = roceSocket->getErrorRecovery()) {
      const auto retransmitStats = recovery->getRetransmitStats();
      *roceV2Stats.retxPkts() += retransmitStats.retxPkts;
      *roceV2Stats.retxBytes() += retransmitStats.retxBytes;
      *roceV2Stats.retxByTimer() += retransmitStats.retxByTimer;
      *roceV2Stats.retxByNack() += retransmitStats.retxByNack;
    }
    if (isZtrRtt) {
      addZtrRttStats(*roceSocket, ztrRttStats);
    }
    if (isAdpRetx) {
      addAdpRetxStats(*roceSocket, adpRetxStats);
    }
  }

  if (isZtrRtt) {
    roceV2Stats.ztrRtt() = std::move(ztrRttStats);
  }
  if (staleAckPkts_ > 0) {
    roceV2Stats.staleAckPkts() = staleAckPkts_;
  }
  if (isAdpRetx) {
    roceV2Stats.adpRetx() = std::move(adpRetxStats);
  }
  if (isZtrRtt || staleAckPkts_ > 0 ||
      roceCfg_.errorRecovery != RoceTransportConfig::ErrorRecovery::NONE) {
    summary.nicStats()->transport()->roceV2() = std::move(roceV2Stats);
  }

  return summary;
}

NicRxBuffer* RoceTransportBase::queueToMemory(EthernetPort* ethPort) {
  if (ethPort == nullptr) {
    return &defaultQueueToMemory_;
  }

  const auto it = queueToMemoryPerPort_.find(ethPort->getPortNum());
  if (it != queueToMemoryPerPort_.end()) {
    return it->second.get();
  }

  const auto dataRate = ethPort->getDataRate();
  auto buf = std::make_unique<NicRxBuffer>(
      simCtx_,
      dataRate,
      *nicConfig_->writeEff(),
      *nicConfig_->writeEff(),
      *nicConfig_->perCosBufferSize(),
      *nicConfig_->perCosXoff(),
      *nicConfig_->perCosXon(),
      *nicConfig_->queueFilterCfg(),
      *nicConfig_->queueScheduleCfg());
  // A port's receive buffer pauses that port's peer.
  buf->setOnPfcStateChangedCallback(
      [&port = *ethPort](uint8_t cos, PfcState state) {
        port.setRxPfcState(cos, state);
      });
  // Install even when the bridge is detached: it is inert until `enableCbfc`
  // reattaches it, and nothing re-installs an observer on an already-built
  // buffer. `defaultQueueToMemory_` gets no observer because
  // `RoceTransportBase::onPacketRcvd` builds the per-port buffer before any
  // packet is stored, so the RoCE receive path never reaches it.
  if (auto* creditObserver = ethPort->rxCreditBridge()) {
    buf->setCreditObserver(creditObserver);
  }
  buf->setOnPacketReleasedCallback(
      [this](const PacketPtr& pkt) { onPacketWrittenToMemory(pkt); });
  // Buffers are built on a port's first packet, so a function or subscriber
  // installed earlier has to reach them here.
  applyRxNocGainFn(*buf);
  applyRxBacklogCallback(*buf);
  auto ptr = buf.get();
  queueToMemoryPerPort_[ethPort->getPortNum()] = std::move(buf);
  return ptr;
}

void RoceTransportBase::setGetRxNocGainFn(const GetRxNocGainFn& fn) {
  getRxNocGainFn_ = fn;
  applyRxNocGainFn(defaultQueueToMemory_);
  for (auto& [portNum, buffer] : queueToMemoryPerPort_) {
    applyRxNocGainFn(*buffer);
  }
}

void RoceTransportBase::setOnRxBacklogChangedCallback(
    const OnRxBacklogChangedCallback& cb) {
  onRxBacklogChanged_ = cb;
  applyRxBacklogCallback(defaultQueueToMemory_);
  for (auto& [portNum, buffer] : queueToMemoryPerPort_) {
    applyRxBacklogCallback(*buffer);
  }
  // After the buffers have dropped their own backlogs: a buffer that dropped
  // one mid-drain never sends the closing edge a count left standing would
  // wait for.
  rxBacklogCount_ = 0;
  isRxBacklogged_ = false;
}

void RoceTransportBase::applyRxNocGainFn(NicRxBuffer& buffer) {
  // No function is the default configuration: the buffer then drains at the
  // full rate.
  buffer.setGetNocGainFn(
      getRxNocGainFn_
          ? NicRxBuffer::GetNocGainFn([this] { return getRxNocGainFn(); })
          : nullptr);
}

void RoceTransportBase::applyRxBacklogCallback(NicRxBuffer& buffer) {
  // No subscriber is the default configuration: the buffer then reports no
  // backlog.
  buffer.setOnBacklogChangedCallback(
      onRxBacklogChanged_ ? NicRxBuffer::OnBacklogChangedCallback(
                                [this](const bool backlogged) {
                                  onBufferBacklogChanged(backlogged);
                                })
                          : nullptr);
}

void RoceTransportBase::onBufferBacklogChanged(const bool backlogged) {
  if (!backlogged && rxBacklogCount_ == 0) {
    throw std::runtime_error(
        fmt::format(
            "Transport {}: a receive buffer reported the end of a backlog it "
            "never started",
            name_));
  }
  rxBacklogCount_ = backlogged ? rxBacklogCount_ + 1 : rxBacklogCount_ - 1;
  const bool isBacklogged = rxBacklogCount_ > 0;
  if (isBacklogged == isRxBacklogged_) {
    return;
  }
  isRxBacklogged_ = isBacklogged;
  onRxBacklogChanged(isBacklogged);
}

bool RoceTransportBase::tryReservePortCnp(
    const uint16_t nicPort,
    const Duration minGap) {
  const Time now = simCtx_->now();
  const auto [it, isFirstCnp] = lastPortCnpTimes_.try_emplace(nicPort, now);
  if (!isFirstCnp && Duration::between(it->second, now) < minGap) {
    return false;
  }
  it->second = now;
  return true;
}

NicRxBuffer* RoceTransportBase::queueToMemory(const uint16_t portNum) {
  if (!queueToMemoryPerPort_.empty()) {
    return queueToMemoryPerPort_.at(portNum).get();
  }
  return &defaultQueueToMemory_;
}

std::pair<int, bool> RoceTransportBase::queuePacketToMemory(
    const PacketPtr& pkt) {
  return queueToMemory(pkt.as<EthernetPacket>()->tag.port)->queuePacket(pkt);
}

} // namespace packsim
