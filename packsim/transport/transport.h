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
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <vector>

#include <fmt/format.h>
#include <folly/CppAttributes.h>
#include <folly/container/F14Map.h>
#include <folly/logging/xlog.h>

#include "packsim/if/gen-cpp2/config_types.h"
#include "packsim/if/gen-cpp2/results_types.h"
#include "packsim/if/gen-cpp2/workload_types.h"
#include "packsim/kernel/data-rate.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/nic/nic-datapath.h"
#include "packsim/packet/pfc.h"
#include "packsim/packet/ptr/PacketPtr.h"
// @oss-disable

namespace packsim {

class EthernetPort;

struct Message { // @oss-enable
// @oss-disable
  // How the transport completed a message.
  enum class CompletionStatus : uint8_t {
    // The message completed normally.
    SUCCESS,
    // The message was fully executed, but its queue entered the error state
    // while an earlier message kept it from completing.
    COMPLETE_FLUSHED,
    // The message's queue entered the error state before the message was
    // fully executed, or the message was posted to a queue already in error.
    FLUSHED_IN_ERROR,
    // The receiver refused the message for want of a posted receive, and the
    // transport gave up on it after the last retry it allows, or when its
    // timeout ran out while the message waited for a receive.
    RNR_RETRY_EXCEEDED,
    // The transport made no forward progress on the message's queue pair for
    // as long as its timeout and retry count allow, or the message took longer
    // to execute than the transport allows one message.
    RETRY_EXCEEDED,
    // The responder rejected the message as an invalid request, for example
    // a send longer than the receive posted for it.
    REMOTE_INVALID_REQUEST,
    // The responder rejected the message because the memory it names is
    // invalid or not accessible.
    REMOTE_ACCESS_ERROR,
    // The responder could not carry out the message, for example because its
    // queue is in the error state.
    REMOTE_OPERATION_ERROR,
    // The responder answered the message with a status that the transport
    // does not recognize, which it treats as an error.
    BAD_RESPONSE,
    // The message is a receive, and the message that arrived for it was
    // longer than the receive or had a packet past its own last packet; or
    // the message is a READ, and its response was longer than the READ asked
    // for.
    LOCAL_LENGTH_ERROR,
  };

  uint32_t srcRank{};
  uint32_t dstRank{};
  uint32_t sizeBytes{};
  FlexDeviceId srcIdx{};
  FlexDeviceId dstIdx{};

  // If we have multiple NICs, specify which to use
  uint32_t endpointId{0};
  uint32_t dstEndpointId{0};
  // On this transport and connection, unique within one iteration of the
  // workload, in the order the workload creates its data messages; notify
  // messages all carry kNotifyConnectionMessageId. Assigned at creation,
  // normally by the workload. Used, for example, for chunk IDs.
  uint32_t connectionMessageId{};
  // On RoceSocketBase sockets, the position of this message in its socket's
  // posting order: RoceSocketBase assigns it when the message is posted,
  // counting sends and receives separately (see RoceSocketBase::send and
  // RoceSocketBase::recv), matches incoming data and ACKs to posted messages
  // by it, and completes messages in this order, as a queue pair completes its
  // work requests. connectionMessageId cannot serve: it is fixed before the
  // message is posted, so it need not follow the order the socket takes
  // messages in. Other transports may leave sequenceNumber unset or carry
  // their own sequence numbers in it.
  uint32_t sequenceNumber{0};

  uint32_t channelID{0};

  uint32_t localQPN{UINT32_MAX};
  uint32_t remoteQPN{UINT32_MAX};
  uint32_t workloadId{UINT32_MAX};
  uint32_t iteration{1};

  // Pointer to the full workload configuration
  // Set by WorkloadRank when creating the message
  const packsim::workload::thrift::Workload* workload{nullptr};

  uint64_t sendDelayNs{0};

  bool send{true};
  bool recv{true};
  bool isWrite{false};
  bool isWriteImm{false};
  bool isRead{false};
  // Whether a transport may sample the one-way latency of this message's
  // packets. A workload clears it for a message that carries no data of its
  // own, such as a connection handshake, so that the samples describe data
  // packets only.
  bool samplePacketLatency{true};
  // How the transport completed this message. A transport without error
  // completions leaves it SUCCESS. It sits after the bools to fill their
  // padding, so it adds no size.
  CompletionStatus completionStatus{CompletionStatus::SUCCESS};
  uint32_t writeImmData{0};
  uint64_t dataPtr{0};
  uint32_t sendOrWriteData{0};
  // Where a WRITE's data lands at its destination, e.g. 0x1000. Set only when
  // the destination rank takes WRITEs from the network: a RoCE socket then
  // hands the WRITE to the receiving workload as a message of its own, with
  // isWrite, writeAddr, sendOrWriteData, sizeBytes (the WRITE's size),
  // workloadId and dstRank set, once the WRITE's last packet is in memory. That
  // message lives only for the onMessageReceived call. dataPtr may hold the
  // same address; what writeAddr adds is being set only in that case.
  std::optional<uint64_t> writeAddr;

  // Whether the transport completed this message in error: true for every
  // status but SUCCESS and COMPLETE_FLUSHED, whose message was fully executed.
  [[nodiscard]] bool completedInError() const noexcept {
    return completionStatus != CompletionStatus::SUCCESS &&
        completionStatus != CompletionStatus::COMPLETE_FLUSHED;
  }

  std::string toString() const {
    auto bool2int = [](bool b) { return b ? 1 : 0; };
    return fmt::format(
        "cmi:{}_srcRank:{}_dstRank:{}_msn:{}_send:{}_recv:{}_size:{}b_"
        "delay:{}ns_src:{}_localQPN:{}_dst:{}_remoteQPN:{}_workloadId:{}",
        connectionMessageId,
        srcRank,
        dstRank,
        sequenceNumber,
        bool2int(send),
        bool2int(recv),
        sizeBytes,
        sendDelayNs,
        srcIdx.toString(),
        localQPN,
        dstIdx.toString(),
        remoteQPN,
        workloadId);
  }
};

class Transport;

class Socket {
 public:
  Socket(
      Transport* transport,
      const FlexDeviceId& src,
      const FlexDeviceId& dst,
      uint16_t srcPort,
      uint32_t localQPN,
      uint32_t remoteQPN,
      const packsim::workload::thrift::Workload* workload = nullptr);

  /* Application interface */
  virtual void send(Message* msg) = 0;
  virtual void recv(Message* msg) = 0;
  virtual ~Socket() = default;

  /* Port interface */
  /**
   * Transmit completion of a packet this socket built: the NIC has sent it
   * or, on some transports, dropped it on the send path. A transport may
   * report every packet, only some, or none. The default does nothing.
   *
   * @param pkt  The packet.
   */
  virtual void onPacketSent(const PacketPtr& /*pkt*/) {}
  virtual void onPacketRcvd(const PacketPtr& pkt) = 0;
  /**
   * The payload write of a received packet has completed. Only a transport
   * that passes the packet to onPacketRcvd() before writing its payload calls
   * this. A transport that holds the packet until the write completes passes
   * it to onPacketRcvd() then and never calls this. The default does nothing.
   *
   * @param pkt  The received packet.
   */
  virtual void onPacketWrittenToMemory(const PacketPtr& /*pkt*/) {}

  uint16_t getSrcPort() const noexcept {
    return srcPort_;
  }

  uint16_t getDstPort() const noexcept {
    return dstPort_;
  }

  uint32_t getLocalQPN() const noexcept {
    return conn_->srcQPN;
  }

  uint32_t getRemoteQPN() const noexcept {
    return conn_->dstQPN;
  }

  const FlexDeviceId& getDstId() const noexcept {
    return conn_->dstId;
  }

  const FlexDeviceId& getSrcId() const noexcept {
    return conn_->srcId;
  }

  const packsim::thrift::IntfPktStats& getStats() const noexcept {
    return stats_;
  }

  const packsim::workload::thrift::Workload* getWorkload() const noexcept {
    return workload_;
  }

  const QPConnection* getConnection() const noexcept {
    return conn_.get();
  }

  using OnMessageReceivedCallback = std::function<void(Message*)>;
  using OnMessageAckedCallback = std::function<void(Message*)>;
  void setOnMessageReceivedCallback(const OnMessageReceivedCallback& cb) {
    onMessageReceived_ = cb;
  }

  void setOnMessageAckedCallback(const OnMessageAckedCallback& cb) {
    onMessageAcked_ = cb;
  }

 protected:
  SimContext* const simCtx_;
  Transport* const transport_;

  uint32_t txSequenceNumber_{0};
  uint32_t rxSequenceNumber_{0};

  const uint16_t srcPort_{0};
  uint16_t dstPort_{0};

  const std::unique_ptr<const QPConnection> conn_;

  // Raise a completion event. Nothing invokes the members directly -- these
  // are the only readers, and they assert the subscriber is wired. An
  // unsubscribed socket is a wiring bug, not a case to swallow.
  void onMessageReceived(Message* msg) {
    XCHECK(onMessageReceived_) << "no message-received subscriber registered";
    onMessageReceived_(msg);
  }

  void onMessageAcked(Message* msg) {
    XCHECK(onMessageAcked_) << "no message-acked subscriber registered";
    onMessageAcked_(msg);
  }

  OnMessageReceivedCallback onMessageReceived_;
  OnMessageAckedCallback onMessageAcked_;

  packsim::thrift::IntfPktStats stats_;

  // Workload that created this QP
  // Set at construction (proactive) or captured from first Message (reactive)
  const packsim::workload::thrift::Workload* workload_{nullptr};
};

/**
 * Everything a Transport needs at construction, gathered from the endpoint
 * that will own it.
 *
 * Holds references into the caller and is passed by const reference to
 * makeTransport(), so it must not outlive that call.
 */
struct TransportParams {
  SimContext* simCtx;
  const FlexDeviceId& flexId;
  const packsim::thrift::NicConfig& nicConfig;
  // Owning endpoint's name, for construction-time logging. A reference like
  // the two fields above: it must outlive the makeTransport() call.
  const std::string& endpointName;
};

/**
 * NOTE: Not thread-safe. Use a transport only from events on its context, or
 * while the engine is not running.
 */
class Transport {
 public:
  /**
   * Build a transport that times its packets with a SimpleNicDatapath of the
   * NIC's configuration until its owner installs another datapath.
   *
   * @param simCtx     Simulation context the transport schedules on.
   * @param id         Address of the NIC this transport runs on.
   * @param nicConfig  The NIC's configuration; it must outlive the transport.
   *
   * @throw std::invalid_argument  NicConfig.writeLatencyNs is set and is
   *                               negative or not finite.
   */
  explicit Transport(
      SimContext* simCtx,
      const FlexDeviceId& id,
      const packsim::thrift::NicConfig* nicConfig);
  virtual ~Transport() = default;
  virtual Socket* connect(
      const FlexDeviceId& dst,
      uint16_t port,
      uint32_t localQPN,
      uint32_t remoteQPN,
      uint8_t priority = 0,
      const packsim::workload::thrift::Workload* workload = nullptr) = 0;

  using SendPacketFn = std::function<bool(const PacketPtr&)>;
  virtual void setSendPacketFn(const SendPacketFn& cb) {
    sendPacketFn_ = cb;
  }

  /**
   * Register a physical NIC port for per-port packet routing. Called by
   * Endpoint during topology wiring, before connect(). Transports that
   * need per-port routing override this; the default no-op is correct for
   * transports that use single-port ECMP routing.
   *
   * @param egressPort        0-based port index from the topology.
   * @param ethPort           The EthernetPort for queue-depth queries.
   * @param portSendPacketFn  Function that sends a packet out this port.
   */
  virtual void addPort(
      uint16_t /*egressPort*/,
      EthernetPort* /*ethPort*/,
      const SendPacketFn& /*portSendPacketFn*/) {}

  /**
   * Register a NIC port the topology has numbered, so a transport that selects
   * an egress plane per packet knows which planes exist.
   *
   * Distinct from addPort(), which wires the per-port send function and is also
   * called for a single-port NIC -- one with no plane to choose between. This
   * is called only where the topology numbers the ports.
   *
   * @param egressNicPort  0-based port index from the topology.
   */
  virtual void addAvailableNicPort(uint16_t /*egressNicPort*/) {}

  /**
   * The owning endpoint's view of its own port topology, for a transport that
   * chooses an egress plane per packet.
   */
  struct PortTopology {
    // 0-based destination NIC port numbers at `dst` reachable from local egress
    // port `srcPort`, traced through the fabric's forwarding.
    std::function<std::set<uint16_t>(uint16_t srcPort, const FlexDeviceId& dst)>
        reachableDstPorts;
    // Whether 0-based egress NIC port `port` currently has its link up.
    std::function<bool(uint16_t port)> isEgressPortLive;
    // 0-based destination NIC port numbers at `dst` that hang off the switch
    // local egress port `srcPort` is wired to, so traffic to them never leaves
    // that switch.
    std::function<std::set<uint16_t>(uint16_t srcPort, const FlexDeviceId& dst)>
        firstHopDstPorts;
  };

  /**
   * Hand the transport the endpoint's port topology. Called once per endpoint
   * during topology wiring, before connect().
   *
   * The default is a no-op: a transport that pins each QP pair to one port
   * needs neither function.
   */
  virtual void setPortTopology(const PortTopology& /*topology*/) {}

  /**
   * Called once on each endpoint's transport after the topology is built:
   * every endpoint exists and has registered all of its ports, and no event
   * has run. A transport whose setup needs all of its ports, or settings that
   * every NIC of the run shares, does that setup here. The default does
   * nothing.
   */
  virtual void onTopologyBuilt() {}

  using OnPfcStateChangedCallback = std::function<void(uint8_t, PfcState)>;
  // Set the subscriber to PFC changes of the receive buffer that holds packets
  // no port delivered. Only a transport driven without an endpoint stores
  // packets there; a port's own receive buffer pauses that port's peer.
  virtual void setOnPfcStateChangedCallback(
      const OnPfcStateChangedCallback& cb) {
    onPfcStateChanged_ = cb;
  }

  virtual bool onPacketSent(const PacketPtr& pkt, EthernetPort* ethPort) = 0;
  virtual bool onPacketRcvd(const PacketPtr& pkt, EthernetPort* ethPort) = 0;

  /**
   * Called when a packet is dropped (e.g., due to BER, queue overflow)
   * complete per stage. Default implementation does nothing; transports
   * can override for retransmission logic
   *
   * @param  pkt       Packet to be dropped.
   *
   */
  virtual void onPacketDropped(const PacketPtr& /* pkt */) {
    // Default: no action on packet drop
    // Subclasses can override to handle retransmission
  }

  /**
   * Called when a link transitions from DOWN to UP, signaling that
   * the link is available for traffic again.
   * Transports should override this to resume arbitration/sending
   * on stalled QPs.
   */
  virtual void onLinkUp(EthernetPort* /* ethPort */) {
    // Default: no action
  }

  /**
   * The channel state of one of the NIC's ports changed, to UP or DOWN. A port
   * that goes DOWN reports this before it drops its queued frames. A transport
   * that caches anything derived from port liveness overrides this to drop the
   * cache; the default does nothing.
   *
   * @param ethPort  The port whose state changed.
   */
  virtual void onEgressPortStateChanged(EthernetPort* /* ethPort */) {}

  // A QP that has finished transmitting, with its completion time and a debug
  // hint for re-running it.
  struct CompletedQp {
    FlexDeviceId srcId;
    FlexDeviceId dstId;
    uint32_t srcQPN{};
    uint32_t dstQPN{};
    uint64_t completionTimeNs{};
    // Human-readable QP trace prefix (src-..._dst-..._QP-...).
    std::string qpIdentifier;
    // CLI flag (including the leading --) to re-run with this QP traced. A
    // view onto the producing transport's static flag literal: it is constant
    // per transport, so it is not copied into each per-QP record.
    std::string_view debugFlag;
  };

  /**
   * Get the last QP to complete (the straggler), reported as
   * SimulationStats.lastStraggler. A transport that does not override this
   * leaves that field unset.
   *
   * @return  The last QP to complete, or std::nullopt if none is tracked.
   */
  [[nodiscard]] virtual std::optional<CompletedQp> getLastStraggler() const {
    return std::nullopt;
  }

  virtual packsim::thrift::NicSummary getNicStatsSummaryResults() const {
    return {};
  }

  // End-of-sim stats specific to multi-port NICs (the port-pair heatmap), or
  // nullopt for transports/NICs without multi-port data.
  [[nodiscard]] virtual std::optional<packsim::thrift::MultiPortNicStats>
  getMultiPortNicStats() const {
    return std::nullopt;
  }

  using OnMessageReceivedCallback = std::function<void(Message*)>;
  using OnMessageAckedCallback = std::function<void(Message*)>;
  virtual void setOnMessageReceivedCallback(
      const OnMessageReceivedCallback& cb) {
    onMessageReceived_ = cb;
  }

  virtual void setOnMessageAckedCallback(const OnMessageAckedCallback& cb) {
    onMessageAcked_ = cb;
  }

  // The NIC hardware that times this transport's packets.
  [[nodiscard]] INicDatapath& nicDatapath() noexcept {
    return sharedNicDatapath_ != nullptr ? *sharedNicDatapath_
                                         : *ownedNicDatapath_;
  }

  /**
   * Time every packet reserved from now on with `datapath`, in place of the
   * datapath this transport uses. Packets already reserved keep the delays they
   * got.
   *
   * @param datapath  The NIC's datapath. Must not be null.
   */
  virtual void setNicDatapath(std::unique_ptr<INicDatapath> datapath);

  /**
   * Time this transport's packets with a datapath another transport of the same
   * NIC owns, so that both reserve the same NIC hardware, as the planes of a
   * PerPlaneTransport do.
   *
   * @param datapath  The datapath. It must outlive this transport, unless this
   *                  transport is given another datapath first.
   */
  void shareNicDatapath(INicDatapath& datapath) noexcept {
    sharedNicDatapath_ = &datapath;
  }

  // The share of its drain rate into memory the on-chip fabric grants this
  // NIC's receive buffers now, in (0, 1].
  using GetRxNocGainFn = std::function<double()>;
  // Raised with true when this NIC's receive buffers start draining into
  // memory, and with false once all of them have drained.
  using OnRxBacklogChangedCallback = std::function<void(bool backlogged)>;

  /**
   * Drain received packets into memory at the share this function reports,
   * floored at NicRxBuffer::kMinNocGain, instead of at the full rate.
   *
   * @param fn  This NIC's current share; nullptr drains at the full rate.
   *
   * @throw std::runtime_error  @p fn is set and the transport does not model
   *                            the drain's share; only a RoceTransportBase
   *                            does.
   */
  virtual void setGetRxNocGainFn(const GetRxNocGainFn& fn);

  /**
   * Subscribe to when this NIC's receive buffers are draining into memory.
   * Replacing or clearing the subscriber drops a backlog already reported.
   *
   * @param cb  The subscriber; nullptr for none.
   *
   * @throw std::runtime_error  @p cb is set and the transport does not report
   *                            the backlog; only a RoceTransportBase does.
   */
  virtual void setOnRxBacklogChangedCallback(
      const OnRxBacklogChangedCallback& cb);

  // The configuration of the NIC this transport runs on.
  [[nodiscard]] const packsim::thrift::NicConfig& getNicConfig()
      const noexcept {
    return *nicConfig_;
  }

  Socket* findOrMakeSocket(
      const FlexDeviceId& partnerId,
      uint32_t localQPN,
      uint32_t remoteQPN,
      const packsim::workload::thrift::Workload* workload = nullptr) {
    Socket* socket;
    auto it = idToSocket_.find({partnerId, localQPN});
    if (it == idToSocket_.end()) {
      socket = connect(
          partnerId, ephemeralPortCounter_++, localQPN, remoteQPN, 0, workload);
    } else {
      socket = it->second;
    }
    return socket;
  }

  // For iterative workloads, we need to create fresh new sockets with each
  // iteration. This approach does not delete the sockets but it will make it so
  // that they cannot be found by above function. This will force the system to
  // create new and fresh sockets for each iteration while letting the stats for
  // previous socket iterations remain for inspection.
  void unregisterSocket(const FlexDeviceId& partnerId, uint32_t localQPN) {
    idToSocket_.erase({partnerId, localQPN});
    qpnToSocket_.erase(localQPN);
  }

  std::string name_;

  virtual void sendPendingData(uint32_t /* cos */) {}

  // Subscriber notified to initialize endpoint port configs when a workload is
  // first seen. This is called when a socket is created with a workload that
  // has port configs, allowing the endpoint to proactively initialize all port
  // configs before any packets are routed.
  using OnWorkloadPortConfigsCallback =
      std::function<void(const packsim::workload::thrift::Workload*)>;
  // Virtual so a transport that owns inner transports can forward the
  // subscriber to them: each inner transport raises this event for itself when
  // a socket is created with a workload that carries port configs.
  virtual void setOnWorkloadPortConfigsCallback(
      const OnWorkloadPortConfigsCallback& cb) {
    onWorkloadPortConfigs_ = cb;
  }

  /**
   * Log the QP with the most outstanding work: the per-QP diagnostic that
   * --packsim_detect_stall prints when it stops a stalled run. A transport
   * that does not override this prints nothing.
   */
  virtual void logWorstIncompleteQP() const {}

  // Verify that there are no outstanding messages.
  virtual bool verifyComplete() {
    XLOGF(WARN, "Transport::verifyComplete() not implemented");
    return true;
  }

  SimContext* getSimCtx() const {
    return simCtx_;
  }

  // Read-only access to all sockets, for inspection by tests and debug tools.
  // Call it only from events of this transport's context or while the
  // simulation is paused (engine not running): while the sim runs, events of
  // this context push into sockets_ in connect()/findOrMakeSocket(), and a
  // push can reallocate sockets_, which invalidates iterators and element
  // references taken from the returned vector. Pausing parks all PDES
  // worker threads at the barrier, so sockets_ (and each Socket's state) forms
  // a consistent snapshot.
  const std::vector<std::unique_ptr<Socket>>& getSockets() const {
    return sockets_;
  }

 protected:
  virtual Socket* getSocket(size_t idx) {
    return sockets_.at(idx).get();
  }

  virtual Socket* getSocketByQPN(uint32_t localQPN) {
    return qpnToSocket_.at(localQPN);
  }

 protected:
  SimContext* const simCtx_;
  // Like the rest of the transport's state, the sockets and their maps are
  // touched only by events of simCtx_, and outside a run by one thread at a
  // time (setup, or inspection while paused), so they need no lock.
  std::vector<std::unique_ptr<Socket>> sockets_;
  std::unordered_map<uint32_t, Socket*> qpnToSocket_;
  folly::F14FastMap<std::tuple<FlexDeviceId, uint32_t>, packsim::Socket*>
      idToSocket_;

  FlexDeviceId id_;
  const packsim::thrift::NicConfig* nicConfig_;
  // The datapath this transport owns: a SimpleNicDatapath of nicConfig_ until
  // its owner installs another.
  std::unique_ptr<INicDatapath> ownedNicDatapath_;
  // The datapath of another transport of this NIC, when this transport shares
  // it; ownedNicDatapath_ is then unused.
  INicDatapath* FOLLY_NULLABLE sharedNicDatapath_{nullptr};
  uint64_t nicBps_;

  // Send a packet through the function the owner registered. Nothing else
  // invokes sendPacketFn_, and this asserts the owner wired one -- a transport
  // with no way to reach the wire is a wiring bug.
  bool sendPacketFn(const PacketPtr& pkt) const {
    XCHECK(sendPacketFn_) << "no send-packet function registered";
    return sendPacketFn_(pkt);
  }

  SendPacketFn sendPacketFn_;

  // Raise the PFC event of the receive buffer no port owns. Nothing invokes
  // onPfcStateChanged_ directly; this is its only reader.
  void onPfcStateChanged(uint8_t cos, PfcState state) {
    XCHECK(onPfcStateChanged_) << "no pfc-state-changed subscriber registered";
    onPfcStateChanged_(cos, state);
  }

  OnPfcStateChangedCallback onPfcStateChanged_;

  // Raise a completion event. Nothing invokes the members directly -- these
  // are the only readers, and they assert the subscriber is wired. An
  // unsubscribed transport is a wiring bug, not a case to swallow.
  void onMessageReceived(Message* msg) {
    XCHECK(onMessageReceived_) << "no message-received subscriber registered";
    onMessageReceived_(msg);
  }

  void onMessageAcked(Message* msg) {
    XCHECK(onMessageAcked_) << "no message-acked subscriber registered";
    onMessageAcked_(msg);
  }

  OnMessageReceivedCallback onMessageReceived_;
  OnMessageAckedCallback onMessageAcked_;

  // Raise the workload-port-configs event. Unlike a completion, this one is
  // optional: it primes an endpoint's port configs ahead of the first packet,
  // so a transport driven with no endpoint has nothing to prime and loses
  // nothing by skipping it. Every endpoint subscribes in its constructor.
  void onWorkloadPortConfigs(
      const packsim::workload::thrift::Workload* workload) {
    XCHECK(onWorkloadPortConfigs_)
        << "no workload-port-configs subscriber registered";
    onWorkloadPortConfigs_(workload);
  }

  OnWorkloadPortConfigsCallback onWorkloadPortConfigs_;

  std::vector<packsim::thrift::IntfPktStats> cosStats_;

  uint16_t ephemeralPortCounter_{1024};
};

} // namespace packsim
