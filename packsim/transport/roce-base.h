/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <map>
#include <memory>
#include <optional>
#include <ostream>
#include <set>
#include <tuple>
#include <utility>

#include <folly/CppAttributes.h>
#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <folly/logging/xlog.h>

#include "packsim/if/gen-cpp2/config_types.h"
#include "packsim/if/gen-cpp2/results_types.h"
#include "packsim/if/gen-cpp2/roce_v2_config_types.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/duration.h"
#include "packsim/kernel/time.h"
#include "packsim/nic/nic-rx-buffer.h"
#include "packsim/packet/base.h"
#include "packsim/packet/ptr/PacketPtr.h"
#include "packsim/packet/roce-rtt-probe.h"
#include "packsim/packet/roce.h"
#include "packsim/transport/adp-retx-timeout-schedule.h"
#include "packsim/transport/congestion-control.h"
#include "packsim/transport/error-recovery.h"
#include "packsim/transport/roce-constants.h"
#include "packsim/transport/roce-send-info.h"
#include "packsim/transport/transport.h"

namespace packsim {

class RoceTransportBase;
class EthernetPort;

// Configuration for constructing a RoceTransportBase with the desired
// error recovery and congestion control behavior.
struct RoceTransportConfig {
  enum class ErrorRecovery { NONE, GO_BACK_N, ADP_RETX };
  enum class CongestionControl { NONE, DCQCN, ZTR_RTT };

  ErrorRecovery errorRecovery = ErrorRecovery::NONE;
  CongestionControl congestionControl = CongestionControl::NONE;
  // ZTR-RTT config (only used when congestionControl == ZTR_RTT).
  packsim::thrift::ZtrRttCcConfig ztrRtt;

  // Go-Back-N config (only used when errorRecovery == GO_BACK_N).
  uint8_t rnrTimeIdx = 1;
  bool selectiveGapRepair = false;
  // Adaptive retransmission profile (only used when errorRecovery == ADP_RETX),
  // checked by AdpRetxTimeoutSchedule::validate().
  AdpRetxTimeoutProfile adpRetxProfile;
  // RoceV2TransportConfig.creditFlowControl.
  bool creditFlowControl = false;
  // RoceV2TransportConfig.sendOrder.
  packsim::thrift::RoceV2SendOrder sendOrder =
      packsim::thrift::RoceV2SendOrder::CREATION_ORDER;
  // RoceV2TransportConfig.maxInFlightSendTurns, which cannot be negative: 0
  // keeps the transport's default.
  uint32_t maxInFlightSendTurns = 0;
  // RoceV2TransportConfig.maxUnackedPktsPerQp; 0 for no limit.
  uint32_t maxUnackedPktsPerQp = 0;
  // RoceV2TransportConfig.sendQuota.
  packsim::thrift::RoceV2SendQuota sendQuota =
      packsim::thrift::RoceV2SendQuota::PER_TURN;

  /**
   * Build the config from the `roceV2` thrift transport variant. Single source
   * of the RoCE-family mapping, used by `makeTransport()`
   * (`transport/transport-factory.h`).
   *
   * @param transport  The `roceV2` TransportConfig union arm.
   *
   * @return           The equivalent RoceTransportConfig.
   *
   * @throw std::invalid_argument  If `transport` is unset, is a non-RoCE
   *                               variant, has an unset sub-union arm, a
   *                               `sendOrder` or `sendQuota` outside its enum,
   *                               a negative `maxInFlightSendTurns` or an
   *                               invalid adaptive retransmission profile.
   */
  static RoceTransportConfig fromThrift(
      const packsim::thrift::TransportConfig& transport);
};

class RoceSocketBase : public Socket,
                       public ErrorRecoverySocket,
                       public CongestionControlSocket {
 public:
  // Type alias for backwards compatibility with code that uses SendInfo.
  using SendInfo = RoceSendInfo;

  // Factory invoked inside the constructor with `*this` and `*simCtx_` so
  // strategies can take non-null references to the owning socket and
  // SimContext at construction time (no separate attach step).
  using ErrorRecoveryFactory = std::function<
      std::unique_ptr<ErrorRecovery>(RoceSocketBase&, SimContext&)>;
  using CongestionControlFactory = std::function<std::unique_ptr<
      CongestionControl>(CongestionControlSocket&, SimContext&)>;

  RoceSocketBase(
      RoceTransportBase* FOLLY_NONNULL transport,
      const FlexDeviceId& src,
      const FlexDeviceId& dst,
      uint16_t srcPort,
      uint32_t localQPN,
      uint32_t remoteQPN,
      int32_t smtu = 4200,
      const packsim::workload::thrift::Workload* workload = nullptr,
      const ErrorRecoveryFactory& errorRecoveryFactory = nullptr,
      const CongestionControlFactory& congestionControlFactory = nullptr);
  virtual ~RoceSocketBase() override = default;
  RoceSocketBase(const RoceSocketBase&) = delete;
  RoceSocketBase& operator=(const RoceSocketBase&) = delete;
  RoceSocketBase(RoceSocketBase&&) = delete;
  RoceSocketBase& operator=(RoceSocketBase&&) = delete;

  void send(Message* msg) override;
  /**
   * Post a receive for `msg`.
   *
   * @param msg  The message to receive.
   *
   * @throw std::invalid_argument if `msg->isRead`: RoCEv2 does not model RDMA
   *        READ.
   * @throw std::runtime_error if the receive queue already holds maxQpDepth
   *        messages.
   */
  void recv(Message* msg) override;

  virtual void onPacketSent(const PacketPtr& pkt) override;
  virtual void onPacketRcvd(const PacketPtr& pkt) override;
  void onPacketWrittenToMemory(const PacketPtr& pkt) override;

  void sendPkt(
      const PacketPtr& pkt,
      bool callbackOnSend = false,
      bool isAck = false,
      bool isNack = false,
      bool isCnp = false);
  /**
   * Send @p bytes of @p msg as packets of at most kMaxRdmaPayload bytes, each
   * after reading its payload from memory. Every packet carries the message's
   * sequence number and WRITE fields, and the first packet of a WRITE that has
   * a Message::writeAddr also carries the WRITE's destination.
   *
   * @param msg              The message the bytes belong to.
   * @param bytes            How many of its bytes to send.
   * @param startOfMsg       Whether these are the message's first bytes.
   * @param endOfMsg         Whether these are the message's last bytes.
   * @param endOfQuotaChunk  Whether these end the quota being sent, so the
   *                         last packet calls back once it is sent.
   */
  virtual void fetchDataAndSend(
      const Message& msg,
      uint32_t bytes,
      bool startOfMsg,
      bool endOfMsg,
      bool endOfQuotaChunk);

  virtual std::tuple<bool, uint32_t> sendBytes(uint32_t quota);

  size_t queuedMsgs() const noexcept {
    return queuedMsgs_.size();
  }

  size_t expectedMsgs() const noexcept {
    return expectedMsgs_.size();
  }

  bool hasWork() const {
    return !isQpFailed() &&
        (!queuedMsgs_.empty() ||
         (errorRecovery_ && errorRecovery_->hasRetransmitPending()));
  }

  bool outOfOrderPktSupport() const noexcept {
    return outOfOrderPktSupport_;
  }

  // Access error recovery component (may be null).
  ErrorRecovery* FOLLY_NULLABLE getErrorRecovery() const noexcept {
    return errorRecovery_.get();
  }

  // Access congestion control component (may be null).
  const CongestionControl* FOLLY_NULLABLE
  getCongestionControl() const noexcept {
    return congestionControl_.get();
  }
  CongestionControl* FOLLY_NULLABLE getCongestionControl() noexcept {
    return congestionControl_.get();
  }

  // Helpers exposed for ErrorRecovery strategies to call back into the
  // socket. The strategy owns timer scheduling; the socket only handles
  // packet emission and wakeup signalling.

  /**
   * Emit a NACK packet for the given gap.
   *
   * @param seqNum         Sequence number of the message containing the gap.
   * @param psn            Expected PSN to include in the NACK.
   * @param rnrBackoffIdx  RNR back-off-table index, or nullopt for none.
   */
  void emitNackPacket(
      uint32_t seqNum,
      uint32_t psn,
      std::optional<uint8_t> rnrBackoffIdx) override;

  // Mark this socket as having work to send and notify the transport. This is
  // the single final overrider for both ErrorRecoverySocket::wakeupForSend and
  // CongestionControlSocket::wakeupForSend (same signature).
  void wakeupForSend() override;

  // Emit one CNP toward the sender (CongestionControlSocket interface).
  void emitCongestionNotification() override;
  // CongestionControlSocket interface, paced by the transport.
  void emitPortPacedCongestionNotification(uint16_t nicPort, Duration minGap)
      override;

  // What this socket sent for a delay-based congestion control.
  struct RttProbeCounts {
    // Send turns that sent data: the TX events of the congestion control.
    uint64_t sendTurns{0};
    // RTT probes handed to the NIC.
    uint64_t probesSent{0};
    // Their bytes, headers included, preamble not (Packet::getSize()).
    uint64_t probeBytes{0};
    // Echoes sent in answer to the other end's probes.
    uint64_t echoesSent{0};
  };

  // This socket's counts so far, which the transport sums per NIC.
  const RttProbeCounts& rttProbeCounts() const noexcept {
    return rttProbeCounts_;
  }

 protected:
  // True if the attached recovery strategy reports that the QP is in ERR.
  bool isQpFailed() const noexcept {
    return errorRecovery_ && errorRecovery_->isFailed();
  }

  // Send `info`'s packet `delay` from now and record it for retransmission.
  virtual void scheduleSend(Time delay, const SendInfo& info);
  /**
   * Handle an ACK: complete the messages it acknowledges and resume sending.
   * With credit-based flow control, also take the ACK's credit.
   *
   * @param seqNum      Sequence number of the message the ACK is for.
   * @param psn         PSN the ACK acknowledges.
   * @param recvCredit  The receiver's credit the ACK carries.
   */
  virtual void ackRcvd(uint32_t seqNum, uint32_t psn, uint16_t recvCredit);
  virtual void nackRcvd(uint32_t expectedPsn, uint8_t nackTime);
  virtual void cnpRcvd();
  // Count, in this socket's own stats, a packet it sent that left the NIC
  // carrying the ECN-CE (congestion experienced) mark. The transport counts the
  // per-CoS stat.
  void countEcnSent() noexcept;
  /**
   * Count a received packet carrying the ECN-CE mark, per socket and under
   * the CoS this NIC uses for its packet type.
   *
   * @param pkt  The received, CE-marked packet.
   */
  void countEcnRcvd(const RocePacket& pkt);

  // A WRITE that carries a destination (see Message::writeAddr), while this
  // socket receives its packets.
  struct RxWrite {
    // The destination the WRITE's first packet carried.
    RoceWriteDest dest;
    // The WRITE's RocePacket::sequenceNum; trackWritePacket rejects a packet
    // with another one until the WRITE's last packet.
    uint32_t seqNum{0};
    // The payload of the WRITE's packets so far.
    uint32_t bytes{0};
  };

  /**
   * Follow a received WRITE packet. A WRITE that carries a destination brings
   * it in its first packet only, so the socket keeps it from there, counts the
   * payload of the WRITE's packets, and at the last one makes the message it
   * hands up once that packet is in memory.
   *
   * @param pktPtr  The packet, which isPsnOk accepted.
   *
   * @throw std::runtime_error  The packet belongs to another WRITE than the
   *                            one whose last packet is still to come.
   */
  void trackWritePacket(const PacketPtr& pktPtr);
  /**
   * Make the message this socket hands its workload for a WRITE that carries a
   * destination.
   *
   * @param write            The WRITE, with the payload of all its packets.
   * @param sendOrWriteData  The WRITE's sendOrWriteData, which every one of
   *                         its packets carries.
   *
   * @return                 The message.
   */
  static std::unique_ptr<Message> makeDeliveredWrite(
      const RxWrite& write,
      uint32_t sendOrWriteData);
  /**
   * Check a received PSN and apply the resulting receive-path side effects
   * (deferred-ACK release, duplicate ACK, NACK request).
   *
   * @param pkt              The received packet: its message's sequence
   *                         number and PSN, and the connection its ACKs name.
   * @param packetTakesRecv  Whether the packet's message holds a posted
   *                         receive that still waits for the rest of it,
   *                         which a duplicate's re-ACK leaves out of its
   *                         credit (getRecvCredit()).
   * @param ackRequested     In/out: the packet's ACK request. CLEARED when the
   *                         ACK is deferred instead of sent now, so the caller
   *                         must not assume it survives the call.
   *
   * @return                 True if the caller should keep processing the
   *                         packet.
   */
  virtual bool
  isPsnOk(const RocePacket& pkt, bool packetTakesRecv, bool& ackRequested);
  virtual void sendRnr(uint32_t psn);
  virtual void createAndSendPkt(const SendInfo& info);
  virtual RoceTransportBase* transport() const;
  /**
   * Send an ACK of a data packet.
   *
   * @param seqNum      The sequence number of the packet's message.
   * @param psn         The PSN it acknowledges.
   * @param recvCredit  This side's receive credit (getRecvCredit()).
   * @param ackedConn   The connection the ACK names: the sender of the packet
   *                    it answers, or of the one that releases it if deferred.
   */
  void emitAckPacket(
      uint32_t seqNum,
      uint32_t psn,
      uint16_t recvCredit,
      IPConnection const* FOLLY_NULLABLE ackedConn);
  /**
   * Record a data packet from a sender that coalesces ACKs, and send the
   * coalesced ACK its arrival makes due, if any.
   *
   * @param pkt           The packet, which isPsnOk accepted.
   * @param ackRequested  In/out: CLEARED for a coalesced ACK request.
   */
  void trackCoalescedAckRequest(const RocePacket& pkt, bool& ackRequested);

  /**
   * The credit an ACK reports: the receives posted on this socket beyond any
   * the acknowledged packet's message takes.
   *
   * @param packetTakesRecv  Whether the acknowledged packet belongs to a
   *                         message that takes a posted receive (a SEND or a
   *                         WRITE with immediate), whose receive is still
   *                         posted.
   *
   * @return                 The credit, at most UINT16_MAX.
   */
  uint16_t getRecvCredit(bool packetTakesRecv) const noexcept;

  /**
   * Whether a receive posted on this socket still waits for the message of
   * @p receiveSeqNum: the message takes a receive (a SEND or a WRITE with
   * immediate) and has yet to arrive in full.
   *
   * @param receiveSeqNum  The message's receive sequence number: its send
   *                       sequence number less the WRITEs this socket
   *                       received before it.
   *
   * @return               Whether such a receive is posted.
   */
  bool isRecvPosted(uint32_t receiveSeqNum) const noexcept;

  // What credit-based flow control lets the front queued message do.
  enum class CreditGate {
    // Send as the quota allows.
    SEND,
    // Send the first packet only, then wait for an ACK.
    SEND_FIRST_PACKET,
    // Send nothing until an ACK arrives.
    HOLD,
  };

  /**
   * Decide what credit-based flow control lets @p msg, the front queued
   * message, do, taking a credit or starting the wait for one. A WRITE always
   * goes. A SEND waits while the socket waits for an ACK, goes on once it has
   * started, spends a credit to start, and without one goes as its first
   * packet only.
   *
   * @param msg  The front queued message.
   *
   * @return     What the message may do.
   */
  CreditGate takeSendCredit(const Message& msg) noexcept;

  // Whether the congestion control has the socket send whole packets only.
  bool isPacedInWholePackets() const noexcept;

  // Whether `quotaBytes` pays for a chunk of the front queued message, which
  // must exist: paced in whole packets, a full packet or the rest of it.
  bool canSendChunkWithin(uint32_t quotaBytes) const noexcept;

  // Paced in whole packets, have the bucket wake the socket for the next one.
  void waitForWholePacket();

  // Whether credit-based flow control holds @p msg until the next ACK: a SEND
  // while the socket waits for one.
  bool isHeldForCredit(const Message& msg) const noexcept {
    return creditFlowControl_ && creditStalled_ && !msg.isWrite;
  }

  /**
   * Whether an ACK that completes by sequence number may complete message
   * @p seqNum now. Without credit-based flow control only last packets ask
   * for ACKs, so every ACK may. With it, the first packet of each send chunk
   * asks for one too, and such an ACK completes its message once the
   * message's last chunk has been handed to the NIC, which can be before its
   * last packet has left. It completes nothing while the message is still
   * being sent or, without out-of-order support, while an older sent message
   * is outstanding.
   *
   * @param seqNum  Sequence number of the message the ACK is for.
   *
   * @return        Whether the ACK may complete the message.
   */
  bool ackMayCompleteMessage(uint32_t seqNum) const noexcept;
  void roceEncap(const PacketPtr& pkt, const SendInfo& info, uint32_t psn)
      const;
  void udpEncap(const PacketPtr& pkt) const;
  void ipv6Encap(const PacketPtr& pkt, const SendInfo& info) const;
  void writeImmEncap(const PacketPtr& pkt, const SendInfo& info) const;

  // Execute a retransmit batch from error recovery.
  uint64_t executeRetransmit(uint64_t quota);
  // The data packets maxUnackedPkts_ lets this queue pair send now;
  // std::nullopt without a limit.
  std::optional<uint32_t> getWindowRoomPkts() const noexcept;

  /**
   * Send RTT probe `probeId` of this socket's congestion control once the NIC
   * has read the payloads reserved before it, so that it leaves behind the
   * packets of the send turn that asked for it.
   *
   * @param probeId  The id CongestionControl::takeRttProbeRequest() returned.
   */
  void scheduleRttProbe(uint32_t probeId);
  /**
   * Build RTT probe `probeId` and hand it to the NIC, unless the queue pair
   * has failed.
   *
   * @param probeId  The id CongestionControl::takeRttProbeRequest() returned.
   */
  void emitRttProbe(uint32_t probeId);
  /**
   * Stamp an RTT probe or echo of this socket as its last bit leaves the NIC:
   * a probe with that time and its port, which the congestion control learns
   * too; an echo with that time and its port.
   *
   * @param pkt      The probe or echo.
   * @param nicPort  The NIC port it left on; empty for a transport driven
   *                 without ports.
   */
  void onRttProbePacketSent(
      RoceRttProbePacket& pkt,
      std::optional<uint16_t> nicPort);
  /**
   * Answer an arriving RTT probe with its echo, or hand the congestion control
   * the sample an arriving echo carries.
   *
   * @param pkt  The probe or echo.
   */
  void rttProbePacketRcvd(const RoceRttProbePacket& pkt);
  /**
   * Build an RTT probe or echo of this socket, addressed as its other packets
   * are: a probe on the data class of service, an echo on the ACKs'.
   *
   * @param isEcho  Whether to build the receiver's echo rather than a probe.
   *
   * @return        The packet, encapsulated, with no probe id or stamps yet.
   */
  PacketPtr makeRttProbePacket(bool isEcho) const;

 protected:
  friend class RoceTransportBase;

  uint32_t msgBytesSent_{0};
  // RoceV2SendQuota::DEFICIT_ROUND_ROBIN: what this socket's last turn left of
  // its quota, which its next turn may send too.
  uint32_t sendDeficitBytes_{0};
  uint32_t txPsn_{1};
  uint32_t expectedPsn_{1};
  uint8_t dataCos_{0};
  uint8_t ackCos_{0};
  uint8_t cnpCos_{0};
  bool outOfOrderPktSupport_{false};
  // Symmetric device-pair key cached for the per-packet port lookup.
  const uint64_t egressPortKey_;
  std::list<Message*> expectedMsgs_;
  std::list<Message*> queuedMsgs_;
  std::list<Message*> sentMsgs_;
  // The destination of each WRITE this socket sends that carries one (see
  // Message::writeAddr), by sequence number, from when the WRITE is posted
  // until it completes. The WRITE's first packet, each time it is built in
  // that time, resends included, is a RoceWritePacket carrying it.
  folly::F14FastMap<uint32_t, RoceWriteDest> txWriteDests_;
  uint32_t rxWritesReceived_{0};
  // The WRITE that carries a destination whose packets this socket is
  // receiving, from its first packet to its last. isPsnOk accepts only the
  // next expected PSN, so a WRITE's packets arrive in order, one message at a
  // time.
  std::optional<RxWrite> rxWrite_;
  // The message for each WRITE this socket hands its workload (see
  // Message::writeAddr), by the WRITE's last packet, until that packet is in
  // memory.
  folly::F14FastMap<PacketPtr, std::unique_ptr<Message>> finalPacketToWrite_;
  folly::F14FastMap<PacketPtr, Message*> finalPacketToMsg_;
  uint32_t nextSendCqeSequenceNum_{0};
  uint32_t nextRecvCqeSequenceNum_{0};
  folly::F14FastMap<uint32_t, Message*> completedSendMsgs_;
  folly::F14FastMap<uint32_t, Message*> completedRecvMsgs_;
  folly::F14FastMap<size_t, uint32_t> bytesReceivedPerMsg_;
  // RoceTransportConfig::creditFlowControl of this socket's transport.
  const bool creditFlowControl_;
  // RoceTransportConfig::maxUnackedPktsPerQp of this socket's transport. With
  // a limit, every PSN below ackedPsn_ counts as acknowledged (see the thrift
  // field on reordering), and sentMsgsEndPsn_ follows the last packet of the
  // last message sent whole.
  const uint32_t maxUnackedPkts_;
  uint32_t ackedPsn_{1};
  uint32_t sentMsgsEndPsn_{1};
  // From a sender that coalesces ACKs: every PSN below rxInOrderPsn_ has
  // arrived, rxEarlyPsns_ holds those above it that have, and
  // rxCoalescedAckReqPsns_ the coalesced ACK requests not answered yet.
  uint32_t rxInOrderPsn_{1};
  folly::F14FastSet<uint32_t> rxEarlyPsns_;
  std::set<uint32_t> rxCoalescedAckReqPsns_;
  // Credit-based flow control: the receives the peer last reported posted,
  // less the SENDs started against them since.
  uint16_t recvCredits_{0};
  // Whether a SEND went out as its first packet alone, without credit, and the
  // socket waits for an ACK before it sends the rest of it or another SEND.
  bool creditStalled_{false};

  Message* removeSentMessage(uint32_t seqNum);
  void completeAckedMessages(uint32_t seqNum, const AckResult& result);
  // Complete the messages below a cumulative result's watermark, unless the
  // result is stale or an earlier ACK completed them.
  void completeCumulatively(const AckResult& result);
  // Count a received ACK or coalesced ACK.
  void countAckRcvd();
  // Count, and drop, an ACK or coalesced ACK that names another connection.
  void staleAckRcvd();

  // Cancel congestion control timers when all send and receive work is done.
  void cancelTimersIfComplete();

  // Strategy components (null = disabled).
  std::unique_ptr<ErrorRecovery> errorRecovery_;
  std::unique_ptr<CongestionControl> congestionControl_;
  // The counts rttProbeCounts() returns.
  RttProbeCounts rttProbeCounts_;
};

class RoceTransportBase : public Transport {
 public:
  /**
   * Build a RoCE transport for one device.
   *
   * @param simCtx     The simulation context.
   * @param id         The device this transport belongs to.
   * @param nicConfig  The NIC config.
   * @param roceCfg    The error recovery and congestion control selection.
   *
   * @throw std::invalid_argument  If `roceCfg` selects Go-Back-N with an
   *                               `rnrTimeIdx` outside the RNR timer table.
   * @throw std::invalid_argument or std::runtime_error  If `roceCfg` selects
   *        DCQCN and DcqcnCongestionControl::validateConfig rejects the NIC
   *        config's `dcqcnCfg`.
   */
  explicit RoceTransportBase(
      SimContext* simCtx,
      const FlexDeviceId& id,
      const packsim::thrift::NicConfig* FOLLY_NONNULL nicConfig,
      const RoceTransportConfig& roceCfg = {});
  virtual ~RoceTransportBase() override = default;
  RoceTransportBase(const RoceTransportBase&) = delete;
  RoceTransportBase& operator=(const RoceTransportBase&) = delete;
  RoceTransportBase(RoceTransportBase&&) = delete;
  RoceTransportBase& operator=(RoceTransportBase&&) = delete;

  Socket* connect(
      const FlexDeviceId& dst,
      uint16_t port,
      uint32_t localQPN,
      uint32_t remoteQPN,
      uint8_t priority = 0,
      const packsim::workload::thrift::Workload* workload = nullptr) override;

  /**
   * Register an egress port this transport may send on.
   *
   * `Endpoint::addPort` calls this for every port of an endpoint with a port
   * index (`EndpointConfig.portIdx > 0`), and only for the first port of one
   * without. Owning several ports does not make a single connection faster,
   * though: see `sendPacket` and the multi-port section of
   * `transport/DESIGN.md`.
   *
   * @param egressPort        0-based egress NIC port number.
   * @param ethPort           Unused; the send path goes through
   *                          @p portSendPacketFn.
   * @param portSendPacketFn  Function that transmits a packet on
   *                          @p egressPort.
   */
  void addPort(
      uint16_t egressPort,
      EthernetPort* ethPort,
      const SendPacketFn& portSendPacketFn) override;

  void socketReady(RoceSocketBase* socket);

  /**
   * Transmit a packet, choosing an egress port when more than one is
   * registered.
   *
   * The port slot is keyed on the source and destination device IDs, so every
   * QP between the same device pair is pinned to one port. When both endpoints
   * register the same ordered port set, both directions share that port. That
   * keeps a QP's packets on a single path and makes selection independent of
   * the QPN allocator. Aggregate port use therefore comes from communicating
   * with several device peers, not from opening several QPs to one peer. See
   * the multi-port section of `transport/DESIGN.md`, and
   * `MultiPortRoceV2Test.SingleQpPairDoesNotSpreadAcrossPorts`, which fails if
   * it changes.
   *
   * With no ports registered the packet goes to the single `sendPacketFn_`.
   *
   * @param socket  Socket the packet belongs to; supplies the device IDs.
   * @param pkt     Packet to send. A `RocePacket` is stamped with the chosen
   *                egress and destination NIC port.
   *
   * @return        Whatever the selected send callback returns.
   */
  bool sendPacket(RoceSocketBase* socket, const PacketPtr& pkt);

  /**
   * Pick the egress port slot for a device pair, symmetrically.
   *
   * Both directions of a pair must select the same slot when the endpoints
   * have the same port count: the destination address is rewritten from
   * dstNicPort, and the port-to-switch wiring is planar, so a packet leaving
   * src port N can only be delivered to dst port N.
   *
   * Keyed on device identity rather than queue-pair numbers, whose allocation
   * stride would otherwise leave ports unreachable. The component sum assumes
   * the supported topology IDs enumerate peers densely; it is not a
   * collision-free hash for arbitrary sparse or strided ID sets.
   *
   * @param srcId       Source NIC device ID.
   * @param dstId       Destination NIC device ID.
   * @param numPorts    Number of egress ports available at each endpoint; must
   *                    be non-zero and equal in both directions.
   *
   * @return            Slot index in [0, numPorts).
   */
  static size_t egressPortSlot(
      const FlexDeviceId& srcId,
      const FlexDeviceId& dstId,
      size_t numPorts) noexcept;

  bool sendPacketWithCallback(RoceSocketBase* socket, const PacketPtr& pkt);
  /**
   * Send an RTT probe or echo of `socket`, which
   * RoceSocketBase::onRttProbePacketSent stamps as it leaves the NIC, and
   * forget it if the send function refuses it. Unlike a send with callback, it
   * holds no send slot (`activeSends_`).
   *
   * @param socket  The socket the packet belongs to.
   * @param pkt     The probe or echo.
   *
   * @return        Whatever sendPacket() returns.
   */
  bool sendRttProbePacket(RoceSocketBase* socket, const PacketPtr& pkt);
  bool writePacketToMemory(RoceSocketBase* socket, const PacketPtr& pkt);
  void onPacketWrittenToMemory(const PacketPtr& pkt);

  bool onPacketSent(const PacketPtr& pkt, EthernetPort* ethPort) override;
  void onPacketDropped(const PacketPtr& pkt) override;
  bool onPacketRcvd(const PacketPtr& pkt, EthernetPort* ethPort) override;

  packsim::thrift::NicSummary getNicStatsSummaryResults() const override;

  // Hands the function to every receive buffer, including those built later.
  void setGetRxNocGainFn(const GetRxNocGainFn& fn) override;
  // Reports one edge pair per run of backlogs that overlap across this NIC's
  // receive buffers.
  void setOnRxBacklogChangedCallback(
      const OnRxBacklogChangedCallback& cb) override;

  /**
   * Always reports complete: it does not check its sockets' message lists. A
   * check would have to ignore the notify receives that stay posted after a
   * completed run. An unfinished run is reported by the workload-rank and
   * byte-count checks in PackSimSimulation::verifySimulationMetrics().
   *
   * @return  true.
   */
  bool verifyComplete() override {
    return true;
  }

 protected:
  friend class RoceSocketBase;

  /**
   * The CoS this NIC sends a packet of `pkt`'s type on, as `sendPkt` and
   * `ipv6Encap` choose it.
   *
   * @param pkt  The packet whose type decides the CoS.
   *
   * @return     ackCos_ for an ACK, a NACK or an RTT echo, cnpCos_ for a CNP,
   *             else dataCos_.
   */
  uint8_t getCosForPacketType(const RocePacket& pkt) const noexcept;

  /**
   * Hand an RTT probe or echo this transport sent to its socket to stamp, and
   * forget it, when the NIC reports that it left. The NIC reports a packet
   * once: a link-layer replay is not reported
   * (TxArbiter::onWireDataFrameComplete).
   *
   * @param pkt      A packet that left the NIC.
   * @param nicPort  The NIC port it left on, if any.
   *
   * @return         True if `pkt` was such a probe or echo, still recorded.
   */
  bool stampSentRttProbePacket(
      const PacketPtr& pkt,
      std::optional<uint16_t> nicPort);

  /**
   * Count a RoCE packet that left this NIC carrying the ECN-CE (congestion
   * experienced) mark: always under the per-CoS stat of its type, and in its
   * sending socket's stats only while that socket is still registered under
   * the packet's own connection.
   *
   * @param pkt  The sent, CE-marked packet.
   */
  void countEcnSent(const RocePacket& pkt);

  virtual RoceSocketBase* makeSocket(
      const FlexDeviceId& dst,
      uint32_t localQPN,
      uint32_t remoteQPN,
      uint16_t port,
      const packsim::workload::thrift::Workload* workload = nullptr);

  virtual void sendNext();
  bool trySendOnSocket(RoceSocketBase* socket);
  /**
   * Send a RoceV2SendQuota::DEFICIT_ROUND_ROBIN turn of `socket`'s queued
   * messages, and set its carry for the next turn.
   *
   * @param socket  A socket with queued messages.
   *
   * @return        Whether the turn sent any bytes.
   */
  bool sendDeficitRoundRobinTurn(RoceSocketBase& socket);
  static size_t egressPortSlot(
      uint64_t devicePairKey,
      size_t numPorts) noexcept;

  NicRxBuffer* queueToMemory(EthernetPort* ethPort);
  NicRxBuffer* queueToMemory(uint16_t portNum);
  std::pair<int, bool> queuePacketToMemory(const PacketPtr& pkt);

  folly::F14FastMap<uint16_t, std::unique_ptr<NicRxBuffer>>
      queueToMemoryPerPort_;
  NicRxBuffer defaultQueueToMemory_;

  folly::F14FastMap<PacketPtr, RoceSocketBase*> packetTxCbSocket_;
  // The RTT probes and echoes on their way out of the NIC, with their sockets.
  folly::F14FastMap<PacketPtr, RoceSocketBase*> rttProbeTxSockets_;
  uint32_t nextDst_{0};
  uint32_t activeSends_{0};
  // The most send turns in flight at once, over all sockets: the config's
  // maxInFlightSendTurns when it is positive, else the default the constructor
  // picks for the congestion control.
  uint32_t maxActiveSends_;
  uint32_t byteQuota_{kSendTurnBytes};
  // The send and receive queue limit of each socket. It is empty when the
  // queues are unlimited.
  std::optional<size_t> maxQpDepth_;

  // The CoS values from the NIC config. The constructor checks that each one
  // fits uint8_t.
  const uint8_t dataCos_;
  const uint8_t ackCos_;
  const uint8_t cnpCos_;

  // Configuration for socket creation.
  RoceTransportConfig roceCfg_;
  // NicConfig.ackCoalescingFactor; std::nullopt for its default.
  const std::optional<uint32_t> ackCoalescingFactor_;
  // ACKs this NIC's sockets dropped as another socket's (staleAckRcvd).
  uint64_t staleAckPkts_{0};

  // Encapsulation overhead in bytes (computed in constructor).
  uint32_t encapBytes_{0};

  // Active socket tracking for round-robin scheduling. socketIndices_ holds
  // each socket's creation index, and activeRoceSockets_ the sockets that have
  // work, by the key RoceTransportConfig::sendOrder gives that index (see
  // socketReady()). sendNext() visits them in key order and resumes at the key
  // in nextSocketIndex_.
  folly::F14FastMap<RoceSocketBase*, uint32_t> socketIndices_;
  std::map<uint32_t, RoceSocketBase*> activeRoceSockets_;
  std::optional<uint32_t> nextSocketIndex_;

  // Sorted by physical port number so QP-to-port assignment is deterministic.
  std::map<uint16_t, SendPacketFn> portSendPacketFns_;

  /**
   * Whether NIC port `nicPort`, which sends at most one CNP every `minGap`, may
   * send one now; if so, now becomes its last CNP time.
   *
   * @param nicPort  The NIC port, e.g. 0.
   * @param minGap   The least time between two CNPs of the port.
   * @return         True if the port may send the CNP.
   */
  bool tryReservePortCnp(uint16_t nicPort, Duration minGap);
  // When each NIC port last sent a CNP; a port is added at its first CNP.
  folly::F14FastMap<uint16_t, Time> lastPortCnpTimes_;

 private:
  // Give @p buffer this transport's receive-side gain function, or none.
  void applyRxNocGainFn(NicRxBuffer& buffer);
  // Subscribe to @p buffer's backlog edges, or unsubscribe.
  void applyRxBacklogCallback(NicRxBuffer& buffer);
  // Count one receive buffer's backlog edge, and raise onRxBacklogChanged()
  // when the first buffer starts draining or the last one stops.
  void onBufferBacklogChanged(bool backlogged);

  double getRxNocGainFn() const {
    XCHECK(getRxNocGainFn_) << "no RX NoC gain function registered";
    return getRxNocGainFn_();
  }
  void onRxBacklogChanged(const bool backlogged) {
    XCHECK(onRxBacklogChanged_) << "no RX backlog subscriber registered";
    onRxBacklogChanged_(backlogged);
  }

  GetRxNocGainFn getRxNocGainFn_;
  OnRxBacklogChangedCallback onRxBacklogChanged_;
  // How many receive buffers are draining.
  uint32_t rxBacklogCount_{0};
  // Whether onRxBacklogChanged(true) was raised and its false is still to
  // come.
  bool isRxBacklogged_{false};
};

inline std::ostream& operator<<(std::ostream& os, const RoceSendInfo& info) {
  os << "sendInfo " << "psn: " << info.psn
     << ", sequenceNum: " << info.sequenceNum << ", isAck: " << std::boolalpha
     << info.isAck;
  return os;
}

} // namespace packsim
