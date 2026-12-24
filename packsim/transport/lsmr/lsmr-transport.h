/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <set>
#include <vector>

#include <folly/CppAttributes.h>
#include <folly/container/F14Map.h>
#include <folly/system/MemoryMapping.h>
#include <infiniband/verbs.h>
#include <libsoftmetaroce/codec/Packet.h>

#include "packsim/if/gen-cpp2/nic_config_types.h"
#include "packsim/if/gen-cpp2/workload_types.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/packet/ptr/PacketPtr.h"
#include "packsim/transport/lsmr/if/gen-cpp2/lsmr_config_types.h"
#include "packsim/transport/lsmr/if/gen-cpp2/lsmr_stats_types.h"
#include "packsim/transport/lsmr/lsmr-qp.h"
#include "packsim/transport/lsmr/lsmr-region.h"
#include "packsim/transport/lsmr/lsmr-run-flags.h"
#include "packsim/transport/lsmr/runtime/lsmr-host.h"
#include "packsim/transport/transport.h"

namespace packsim::lsmr {

/**
 * A NIC transport whose protocol engine is libsoftmetaroce (lsmr), the
 * software MetaRoCE implementation, running unchanged on the NIC's LsmrHost.
 * lsmr's own code makes the protocol's decisions, such as congestion control,
 * retransmission, acknowledgement and the port pair of each flow. The
 * transport connects lsmr to PackSim: each PackSim socket is an LsmrQp over
 * one lsmr queue pair, and each frame lsmr sends crosses the fabric as one
 * LSMR_FRAME packet.
 *
 * Queue pair numbers: lsmr numbers its queue pairs itself, in the order the
 * host creates them, so a peer cannot know them. Frames on the wire therefore
 * carry PackSim's queue pair numbers. The transport gives lsmr the peer's
 * PackSim number as each queue pair's remote number. The sending transport
 * replaces the frame's source number with its own PackSim number, and the
 * receiving transport replaces the destination number with lsmr's, first
 * creating the socket if this NIC has none for the queue pair yet. lsmr's
 * tag bits pass through unchanged. Each transport needs only its own
 * numbering, so a queue pair can send as soon as it exists.
 *
 * Packet mode: a packet carries its frame as lsmr's decoded object (OBJECT)
 * or as the bytes lsmr's codec writes, followed by the mCRC (MetaRoCE CRC)
 * that lsmr's UDP framing appends (BYTES). In BYTES mode the receiving
 * transport checks the mCRC and parses the bytes with the same codec.
 *
 * RDMA addresses: an RDMA WRITE or READ names the target's memory by an
 * address and a key that only the target knows. The initiator therefore
 * sends LsmrQp::kWireRemoteAddr and LsmrQp::kWireRemoteKey, and the target's
 * transport replaces them on arrival with the address and key of its receive
 * region for a WRITE, or of its send region for a READ.
 *
 * Ports: on a NIC whose endpoint registers its ports, lsmr chooses the port
 * of every frame. lsmr knows each port by an address of its own: the NIC's
 * address with its last 16 bits XORed with the port number, so port 0 keeps
 * the NIC's address. When a queue pair connects, the transport gives it one
 * port pair per NIC port, each port with the peer's port of the same
 * number, and lsmr assigns the queue pair's flows to those pairs. The
 * sending transport reads each frame's port back from its destination
 * address and sets it on the packet as both the egress port and the peer's
 * port; the endpoint then sends the packet from that port instead of
 * choosing one. The receiving transport gives lsmr the addresses of the port
 * the frame left from and of the port the frame names, which is the port it
 * arrived at when the wiring meets the assumption under Limitations. A NIC
 * whose endpoint registers no ports has the one port 0, and the endpoint
 * routes its packets itself.
 *
 * Flags: lsmr reads its settings from gflags, which are global to the
 * process. Once the topology is built, onTopologyBuilt() writes the flags that
 * the protocol config sets, the NIC's rate summed over its ports, and mCRC
 * checking, through LsmrRunFlags, which holds every lsmr NIC of a run to the
 * same values and refuses lsmr flags set outside the config. lsmr then reads
 * the flags as it does on a real host.
 *
 * Setup: the rate flag and lsmr's table of port addresses depend on the
 * NIC's ports, which the endpoint registers after it constructs the
 * transport. The transport therefore writes the flags in onTopologyBuilt(),
 * when every port is registered, and refuses a port registered later. It
 * builds the NIC's lsmr instance when the NIC connects its first queue pair,
 * so a NIC that connects none builds no instance.
 *
 * Time: calls into lsmr take no simulated time. The NIC's processing time
 * comes only from its datapath, which times payload reads and writes, and
 * from the config's NIC timing settings, which delay frames on their way to
 * the port and on their way into lsmr. lsmr's own waits, such as pacing and
 * retransmission timeouts, run on simulated time through SimTimer.
 *
 * Limitations:
 * - The transport assumes that port p of each NIC reaches port p of every peer
 *   NIC, as planar wiring (port p of every NIC on plane p) and fully meshed
 *   wiring both provide. It pairs each port only with the peer's port of the
 *   same number and does not check the assumption, so a fabric that breaks it
 *   is not refused. On such a fabric, a switch with no route to the peer drops
 *   the frame (PacketDropReason::NO_ROUTE), and a switch whose routes do not
 *   cover the port field delivers it to whichever port of the peer its route
 *   reaches. The receiving transport takes the port from the frame, not from
 *   the port it arrived at, and throws when the NIC has no port of that number.
 *   Other wirings, such as the ones the MetaRoCE transport chooses among, would
 *   need port pairs chosen from the peer ports that each port reaches, and a
 *   way to find a frame's local port other than from its destination address.
 * - A NIC has at most libsoftmetaroce::kMaxPorts (16) ports. The transport
 *   adds one port pair per port to each queue pair through ibv_modify_qp,
 *   and lsmr numbers both ports of each pair added this way by the pair's
 *   position. lsmr keeps one bit per port in a 16-bit mask, so it refuses a
 *   17th pair.
 * - lsmr spreads a queue pair's data over its transmit flows, 8 by default,
 *   so one queue pair uses at most that many port pairs. lsmr reads the flow
 *   counts when it moves the first queue pair of the process to RTR, and
 *   keeps them, so every later run of the process must use the same counts
 *   (LsmrProtocolConfig.txFlows and rxFlows).
 * - lsmr learns the link state of its own NIC's ports from the endpoint, and
 *   of the peer's ports from the peer's acknowledgements. It moves a flow off
 *   a port pair that fails elsewhere in the fabric only after repeated
 *   retransmission timeouts.
 * - lsmr assigns a queue pair's flows to its port pairs in turn, from an
 *   offset that it computes from the queue pair's local and remote numbers.
 *   On a real host each end's remote number is the other end's local
 *   number, so both ends compute the same offset and a flow's
 *   acknowledgements return over the ports of its data. Here each end gives
 *   lsmr its own lsmr number and the peer's PackSim number, so the offsets
 *   can differ, and an acknowledgement then returns over other ports than
 *   the data it acknowledges.
 * - lsmr's data and ACK send loops claim frames only while their respective
 *   NIC-wide output queues hold fewer frames than `outputQueuePacketLimit` and
 *   `ackOutputQueuePacketLimit`. The replies that lsmr writes while it
 *   processes a received frame, such as ping responses, skip both send loops
 *   and are charged to the ACK output queue, so they can take it past
 *   `ackOutputQueuePacketLimit` without consuming data slots.
 * - lsmr rounds each pacing wait up to a whole number of microseconds, so a
 *   300 ns wait lasts 1 us (see SimTimer).
 * - A socket that a workload makes again for the same PackSim queue pair
 *   number, after Transport::unregisterSocket(), gets a new lsmr queue pair,
 *   and frames of the old lsmr queue pair still in flight reach the new one.
 * - Every lsmr NIC of a run must set the same flag fields and have the same
 *   total port rate, because gflags are global to the process.
 * - NICs that exchange messages need the same pathMtuBytes, which the
 *   transport does not check. lsmr's receiver computes each packet's payload
 *   size from its own MTU.
 *
 * Example usage:
 *
 *      LsmrTransport transport(&ctx, id, &nicConfig, lsmrConfig);
 *      transport.setSendPacketFn(sendToPort);
 *      transport.onTopologyBuilt();
 *      transport.findOrMakeSocket(peer, localQpn, remoteQpn)->send(msg);
 *
 * NOTE: Not thread-safe. Use a transport only from events on its context, or
 * while the engine is not running.
 */
class LsmrTransport final : public Transport {
 public:
  /**
   * @param simCtx       The context of the NIC's node, which outlives the
   *                     transport.
   * @param id           The NIC's address, which is also the lsmr GID of its
   *                     port 0.
   * @param nicConfig    The NIC's configuration, which outlives the
   *                     transport.
   * @param config       The transport's own settings.
   *
   * @throw              std::invalid_argument for a path MTU lsmr does not
   *                     support, a maxMessageBytes of 0, an
   *                     ackOutputQueuePacketLimit of 0, a packetMode other
   *                     than OBJECT or BYTES, or a NIC timing setting that is
   *                     negative, not finite or 2^64 fs or more.
   */
  LsmrTransport(
      SimContext* FOLLY_NONNULL simCtx,
      const FlexDeviceId& id,
      const packsim::thrift::NicConfig* FOLLY_NONNULL nicConfig,
      const packsim::thrift::LsmrTransportConfig& config);
  ~LsmrTransport() override;

  LsmrTransport(const LsmrTransport&) = delete;
  LsmrTransport& operator=(const LsmrTransport&) = delete;
  LsmrTransport(LsmrTransport&&) = delete;
  LsmrTransport& operator=(LsmrTransport&&) = delete;

  /**
   * Writes lsmr's flags for the NIC through LsmrRunFlags: those that the
   * protocol config sets, the NIC's rate summed over its ports, and mCRC
   * checking. Call it once, after every port is registered and before the
   * first queue pair.
   *
   * @throw    std::invalid_argument, naming the NIC, for what
   *           LsmrRunFlags::apply() refuses: flag values that differ from
   *           those of another lsmr NIC of the run, a value lsmr rejects, or
   *           an lsmr flag set outside the config. std::runtime_error on a
   *           second call.
   */
  void onTopologyBuilt() override;

  /**
   * Creates the socket of one queue pair: an lsmr queue pair, moved to RTS and
   * addressed to the peer's PackSim queue pair number.
   *
   * @param dst          The peer NIC's address.
   * @param port         The source port PackSim numbers the socket with.
   * @param localQPN     This side's PackSim queue pair number.
   * @param remoteQPN    The peer's PackSim queue pair number.
   * @param priority     Unused; the NIC config's classes of service apply.
   * @param workload     The workload that creates the socket, or null.
   *
   * @return             The socket, which the transport owns.
   *
   * @throw              std::invalid_argument for a queue pair number that
   *                     does not fit lsmr's 24-bit queue pair field.
   *                     std::runtime_error before onTopologyBuilt(), if lsmr
   *                     refuses the queue pair, or on the first queue pair if
   *                     lsmr refuses to set up the NIC's instance or register
   *                     its regions.
   */
  Socket* connect(
      const FlexDeviceId& dst,
      uint16_t port,
      uint32_t localQPN,
      uint32_t remoteQPN,
      uint8_t priority,
      const packsim::workload::thrift::Workload* FOLLY_NULLABLE
          workload) override;

  /**
   * Makes room in the frame's output queue for another frame when an
   * LSMR_FRAME packet has left its port. Other packets are ignored.
   *
   * @return    Always true.
   *
   * @throw     std::runtime_error for an LSMR_FRAME packet before the NIC's
   *            first queue pair.
   */
  bool onPacketSent(const PacketPtr& pkt, EthernetPort* ethPort) override;

  /**
   * Hands lsmr the frame an LSMR_FRAME packet carries. An encoded frame is
   * decoded first, and one whose mCRC is wrong or that lsmr's codec cannot
   * parse is counted and dropped. The frame of an RDMA WRITE or READ is then
   * pointed at this NIC's receive or send region. The frame reaches lsmr after
   * the NIC's receive processing delay for its kind, and a data frame also
   * waits for the payload write that the NIC's datapath charges. A packet
   * with no frame in it is counted and dropped, and other packets are ignored.
   *
   * @return    True for an LSMR_FRAME packet.
   *
   * @throw     std::runtime_error for a frame for a port that this NIC does
   *            not have, or of a queue pair that this NIC makes no socket
   *            for. A frame that is the first of its queue pair here creates
   *            the socket, and so also throws what connect() throws.
   */
  bool onPacketRcvd(const PacketPtr& pkt, EthernetPort* ethPort) override;

  // Makes room in the frame's output queue when a port drops an LSMR_FRAME
  // packet.
  void onPacketDropped(const PacketPtr& pkt) override;

  // Refreshes lsmr's active-port bitmask when a local NIC port changes state.
  void onEgressPortStateChanged(EthernetPort* ethPort) override;

  /**
   * Records a NIC port the topology numbers. A NIC whose endpoint registers no
   * port has the one port 0.
   *
   * @throw    std::invalid_argument for a 17th port, because each queue pair
   *           gets one port pair per port, and lsmr refuses more than
   *           libsoftmetaroce::kMaxPorts pairs added through ibv_modify_qp.
   *           std::runtime_error after onTopologyBuilt(), which computed the
   *           NIC's rate flag from its ports.
   */
  void addAvailableNicPort(uint16_t egressNicPort) override;

  // Keeps PortTopology::isEgressPortLive, which tells whether each port of
  // this NIC has its link up. The transport assumes that port p reaches the
  // peer's port p (see Limitations), so it ignores reachableDstPorts and
  // firstHopDstPorts.
  void setPortTopology(const PortTopology& topology) override;

  /**
   * @return    Whether every work request posted on the send queue of every
   *            queue pair has completed. A posted receive that nothing used
   *            does not count, as in the MetaRoCE transport, because workloads
   *            post receives ahead. Logs the first queue pair with send-queue
   *            work outstanding.
   */
  bool verifyComplete() override;

  /**
   * @return    The NIC's name and address, and what the transport counted, in
   *            the `lsmr` field of the transport stats.
   */
  [[nodiscard]] packsim::thrift::NicSummary getNicStatsSummaryResults()
      const override;

 private:
  using IsEgressPortLiveFn = std::function<bool(uint16_t)>;

  // Get the NIC's lsmr instance, which the first successful call builds and
  // registers the regions with. It throws as connect() documents for the
  // first queue pair.
  LsmrHost& getOrBuildHost();
  // Get the NIC's lsmr instance once it is built.
  // @throw std::runtime_error before the first queue pair.
  LsmrHost& builtHost() const;
  // Get the NIC's ports in ascending order, which is also their order in the
  // lsmr instance's GID table.
  [[nodiscard]] std::vector<uint16_t> nicPorts() const;
  // Get the rate of all the NIC's ports together.
  [[nodiscard]] uint64_t nicRateBps() const;
  // Bit i describes nicPorts()[i], matching the host's GID table.
  void updateActivePortSet();
  // Schedules a 0 ns deferred replay when local drops are queued and at least
  // one local egress port is live.
  void scheduleLocalDropReplayIfLive();
  // Hands queued local egress drops to the lsmr host after port drain unwinds.
  void replayPendingLocalDrops();
  void sendFrame(LsmrFrame frame);
  void onCompletion(const ibv_wc& completion);
  void deliver(
      std::unique_ptr<libsoftmetaroce::Packet> frame,
      const FlexDeviceId& source,
      uint16_t sourceNicPort,
      uint16_t sourceUdpPort,
      uint16_t localNicPort,
      uint8_t tos);
  LsmrQp& qpOfLsmrNumber(uint32_t lsmrQpNum) const;
  LsmrQp& findOrMakeQpForArrival(
      const FlexDeviceId& source,
      uint32_t localQpn,
      uint32_t remoteQpn);
  void pointAtLocalRegion(
      libsoftmetaroce::ReadWritePacket& frame) const noexcept;
  static LsmrRegion registerRegion(
      LsmrHost& host,
      const folly::MemoryMapping& mapping,
      int access);

  // The flags that the protocol config sets. onTopologyBuilt() adds the NIC's
  // rate and mCRC checking.
  const LsmrRunFlags::FlagValues protocolFlagValues_;
  // The run's flag values, which every lsmr transport of the run shares. Null
  // until onTopologyBuilt().
  LsmrRunFlags::Run runFlags_;
  // The config's limit on the data frames in the NIC's data output queue. 0
  // selects the MetaRoCE transport's limit: 64 frames per 800 Gbps of NIC
  // rate, rounded down, and at least 1.
  const uint32_t configuredOutputQueuePacketLimit_;
  // The config's limit on ACK and RNR-Cancel frames in the NIC's ACK output
  // queue; at least 1.
  const uint32_t configuredAckOutputQueuePacketLimit_;
  // The config's packet interval, which the lsmr host applies.
  const Time minPacketInterval_;
  const ibv_mtu pathMtu_;
  const packsim::thrift::LsmrPacketMode packetMode_;
  // The config's NIC timing settings other than the packet interval.
  // sendFrame() and onPacketRcvd() apply them.
  const Time payloadReadIssueDelay_;
  const Time ackGenerationDelay_;
  const Time dataRxProcessingDelay_;
  const Time ackRxProcessingDelay_;
  // The regions outlive the host, which deregisters them.
  folly::MemoryMapping sendMapping_;
  folly::MemoryMapping receiveMapping_;
  LsmrRegion sendRegion_;
  LsmrRegion receiveRegion_;
  // The ports the endpoint registered. Empty when it registered none: the NIC
  // then has the one port 0, and its frames name no port.
  std::set<uint16_t> availableNicPorts_;
  // Whether each local egress NIC port currently has its link up, if supplied.
  IsEgressPortLiveFn isEgressPortLiveFn_;
  // Most recently pushed local active-port bitmask.
  uint16_t activePortSet_{0};
  // Local egress drops queued while draining a down port or waiting for a port
  // to come back up.
  std::vector<LsmrHost::LocalEgressDrop> pendingLocalDrops_;
  // Coalesced 0 ns replay event for pendingLocalDrops_.
  Scheduler::EventHandle localDropReplayEvent_;
  // Keyed by the 24-bit queue pair number lsmr assigned; never iterated.
  folly::F14FastMap<uint32_t, LsmrQp*> qpByLsmrNumber_;
  packsim::thrift::LsmrTransportStats stats_;
  // Declared last so that it is destroyed first: lsmr may still send while it
  // shuts down, and the send path reads every member above. Null until
  // getOrBuildHost() builds it.
  std::unique_ptr<LsmrHost> host_;
};

} // namespace packsim::lsmr
