/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <span>
#include <vector>

#include <folly/CppAttributes.h>
#include <folly/Function.h>
#include <folly/IPAddressV6.h>
#include <folly/SocketAddress.h>
#include <folly/coro/Baton.h>
#include <folly/coro/Task.h>
#include <folly/io/async/EventBase.h>
#include <infiniband/verbs.h>
#include <libsoftmetaroce/MetaRoceVerbs.h>
#include <libsoftmetaroce/WireChannel.h>
#include <libsoftmetaroce/WireChannelFactory.h>
#include <libsoftmetaroce/codec/Packet.h>

#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/transport/lsmr/runtime/sim-executor.h"
#include "packsim/transport/lsmr/runtime/sim-timer.h"

namespace packsim::lsmr {

// One frame that a host puts on the wire.
struct LsmrFrame {
  // The frame as lsmr built it. lsmr's codec has not encoded it.
  std::unique_ptr<libsoftmetaroce::Packet> packet;
  // The UDP source port of the frame. Every frame of one lsmr socket gets the
  // same port, which the host assigns when the socket sends its first frame,
  // and equal-cost multi-path (ECMP) routing hashes it.
  uint16_t sourceUdpPort{0};
  // The address and UDP port that lsmr sends the frame to. A frame carries no
  // local address, so the host's owner finds the local NIC port from this
  // address. A frame that the send loop claims, such as a data frame or an
  // acknowledgement, goes to the peer port of one of its queue pair's port
  // pairs. A reply, such as a ping response, goes to the address that the
  // packet it answers came from. LsmrTransport pairs each port only with the
  // peer's port of the same number, so this address also names the local NIC
  // port.
  folly::SocketAddress destination;
  // The IPv6 hop limit that lsmr's socket gives the frame: the one lsmr sets
  // for a fast retransmission, and otherwise 64, Linux's default.
  uint8_t hopLimit{0};
  // The output queue charged for this frame. Pass it back to
  // LsmrHost::onFrameLeftOutputQueue() when the frame leaves its port or is
  // dropped.
  uint8_t outputQueue{0};
};

/**
 * Runs the lsmr instance of one PackSim endpoint on simulated time. The host
 * builds the instance from a VerbsRuntime whose parts are all simulated: a
 * SimTimer for its timeouts, a SimExecutor for its coroutines, the context's
 * clock for its watchdogs, and a SimDatagramSocket for every socket it opens.
 *
 * Time: each call into lsmr runs at one simulated instant on the host's
 * context and takes no simulated time. Time passes only between the
 * simulation events that call into the host, such as a timeout, a packet's
 * arrival, a frame leaving its port and the end of a packet interval.
 *
 * Sending: lsmr runs separate data and ACK send loops on the host's executor,
 * each backed by a NIC-wide output queue (`kDataOutputQueue` and
 * `kAckOutputQueue`). The data loop asks the host before claiming each data
 * frame and sends only while fewer than `dataLimit` frames occupy the data
 * output queue across all ports and at least `minDataInterval` has passed
 * since the last data claim. The ACK loop asks the host before claiming each
 * acknowledgement or RNR-Cancel and sends while fewer than `ackLimit` non-data
 * frames occupy the ACK output queue, without waiting for data room or the
 * data packet interval. Replies that lsmr writes while it processes a received
 * packet (ping responses, error NAKs and HRNRs) bypass both loops and are
 * charged to the ACK output queue, so they can take its occupancy past
 * `ackLimit` without consuming data slots.
 *
 * Receiving: lsmr runs no receive loop. deliver() hands each packet to lsmr's
 * receiver through the receive channel of the port it arrived on.
 *
 * Ports: the host has one address per NIC port. lsmr knows them as its GID
 * (global identifier) table, and a queue pair names the local port of each
 * of its port pairs by that port's index there.
 *
 * Example usage:
 *
 *      LsmrHost host(
 *          ctx,
 *          {address},
 *          LsmrHost::OutputQueueConfig{
 *              .dataLimit = outputQueuePacketLimit,
 *              .ackLimit = ackOutputQueuePacketLimit,
 *              .minDataInterval = minPacketInterval,
 *          },
 *          sendFrameFn,
 *          onCompletion);
 *      ibv_mr& mr = host.registerMemory(buffer, length, access);
 *      ibv_qp& qp = host.createQp();
 *      host.runLsmr([&](libsoftmetaroce::MetaRoceVerbs& verbs) {
 *        verbs.ibv_post_send(&qp, &wr, &bad);
 *      });
 *      // Later, from link events:
 *      //   host.onFrameLeftOutputQueue(frame.outputQueue);
 *      //   host.deliver(...);
 *
 * NOTE: Not thread-safe. Use a host only from events on its context, or while
 * the engine is not running.
 */
class LsmrHost {
 public:
  using SendFrameFn = folly::Function<void(LsmrFrame)>;
  using OnCompletionCallback = folly::Function<void(const ibv_wc&)>;

  // Output queue class indices (NIC-wide, counted across all ports).
  static constexpr uint8_t kDataOutputQueue = 0;
  static constexpr uint8_t kAckOutputQueue = 1;
  static constexpr size_t kOutputQueueCount = 2;
  // Default admission limit for the ACK output queue, matching
  // LsmrAdaptorConfig::ackOutputQueuePacketLimit.
  static constexpr size_t kDefaultAckOutputQueueLimit = 200;

  // Capacity and pacing settings for a host's NIC-wide output queues.
  struct OutputQueueConfig {
    // Admission limit for the host's data output queue across all ports.
    size_t dataLimit{0};
    // Admission limit for the host's ACK output queue across all ports; direct
    // replies can exceed it.
    size_t ackLimit{kDefaultAckOutputQueueLimit};
    // Interval started by a data-frame claim; subsequent data frames wait for
    // it.
    Time minDataInterval;
  };

  /**
   * @param ctx                     The context of the endpoint's node, which
   *                                outlives the host.
   * @param addresses               The address of each of the host's ports, in
   *                                GID table order, for example {fc00:5ee::1}.
   *                                At most libsoftmetaroce::kMaxPorts, the most
   *                                port pairs that ibv_modify_qp can give an
   *                                lsmr queue pair, so that a queue pair can
   *                                pair every address.
   * @param queueConfig             Capacity limits and data pacing interval for
   *                                the host's NIC-wide output queues.
   * @param sendFrameFn             The function that sends each frame the host
   *                                puts on the wire. It must not call back into
   *                                the host: it runs inside lsmr. Report each
   *                                frame's departure from its port, or its drop
   *                                there, with
   *                                onFrameLeftOutputQueue(frame.outputQueue)
   *                                from a later event. If it throws, the host
   *                                does not count the frame in its output queue
   *                                and sends no more frames, and every later
   *                                runLsmr() call rethrows the exception.
   * @param onCompletion            Told of each work completion, after the call
   *                                into lsmr that produced it.
   *
   * @throw                         std::invalid_argument for no addresses, more
   *                                than libsoftmetaroce::kMaxPorts addresses,
   *                                or a data or ACK output queue limit of 0;
   *                                std::runtime_error if lsmr refuses to create
   *                                the instance's completion queue or
   *                                protection domain.
   */
  LsmrHost(
      SimContext& ctx,
      std::vector<folly::IPAddressV6> addresses,
      OutputQueueConfig queueConfig,
      SendFrameFn sendFrameFn,
      OnCompletionCallback onCompletion);
  ~LsmrHost();

  LsmrHost(const LsmrHost&) = delete;
  LsmrHost& operator=(const LsmrHost&) = delete;
  LsmrHost(LsmrHost&&) = delete;
  LsmrHost& operator=(LsmrHost&&) = delete;

  /**
   * Runs `call` on the host's lsmr instance, then everything the call set in
   * motion at the same instant: the coroutine steps it queued, the frames
   * lsmr's send loops can now send, and the completions it produced. Every call
   * into lsmr runs under a SimClockSource::Scope for the host's context:
   * through here, or directly in the constructor and destructor. Calls may
   * nest, for example from a completion subscriber that posts new work. A
   * nested call leaves the completions to the poll already running, so
   * subscribers see them in queue order and are never re-entered.
   *
   * @param call    The call into lsmr.
   *
   * @throw         std::runtime_error if lsmr fails to poll the completion
   *                queue, the first exception the send-frame function threw,
   *                and any exception `call` or a completion subscriber throws.
   */
  void runLsmr(folly::FunctionRef<void(libsoftmetaroce::MetaRoceVerbs&)> call);

  /**
   * Hands lsmr a packet that arrived for this host.
   *
   * @param packet        The packet, as the sending host's frame carried it.
   * @param source        The address and port the packet came from.
   * @param localAddress  The address of the host's port the packet arrived
   *                      on, which is one of the host's addresses.
   * @param tos           The IP traffic class byte the packet arrived with.
   *
   * @throw               std::invalid_argument if `localAddress` is not one
   *                      of the host's addresses, and otherwise what runLsmr()
   *                      throws, including the first exception the send-frame
   *                      function threw, for a reply to this packet or for an
   *                      earlier frame.
   */
  void deliver(
      std::unique_ptr<libsoftmetaroce::Packet> packet,
      const folly::SocketAddress& source,
      const folly::IPAddressV6& localAddress,
      uint8_t tos);

  /**
   * Reports that one frame charged to `outputQueue` has left its port, or was
   * dropped there, which makes room in that output queue for another frame.
   *
   * @param outputQueue    The `LsmrFrame::outputQueue` class of the departing
   *                       frame.
   *
   * @throw                std::out_of_range if `outputQueue` is not a valid
   *                       output queue index; std::runtime_error if that
   *                       output queue is empty, and otherwise what runLsmr()
   *                       throws, including the first exception the send-frame
   *                       function threw.
   */
  void onFrameLeftOutputQueue(uint8_t outputQueue);

  /**
   * Creates a reliable-connected queue pair whose work completes on the
   * host's completion queue, with every send signaled. The host owns it and
   * destroys it with the instance.
   *
   * @return    The queue pair.
   *
   * @throw     std::runtime_error if lsmr refuses, and otherwise what
   *            runLsmr() throws. The host still destroys a queue pair that a
   *            throwing call created.
   */
  [[nodiscard]] ibv_qp& createQp();

  /**
   * Registers memory with the host's protection domain. The host owns the
   * region and deregisters it with the instance.
   *
   * @param address    The start of the memory, which outlives the host.
   * @param length     The number of bytes to register.
   * @param access     The ibv_access_flags the region allows.
   *
   * @return           The memory region.
   *
   * @throw            std::runtime_error if lsmr refuses, and otherwise what
   *                   runLsmr() throws. The host still deregisters a region
   *                   that a throwing call registered.
   */
  [[nodiscard]] ibv_mr&
  registerMemory(void* FOLLY_NONNULL address, size_t length, int access);

  /**
   * Updates lsmr's local active-port bitmask and runs any lsmr work the update
   * schedules.
   *
   * @param activePortSet    The bitmask, where bit i is GID index i; e.g.
   *                         0x1 marks only the first address's port live.
   *
   * @throw                  What runLsmr() throws.
   */
  void setActivePortSet(uint16_t activePortSet);

  // One data frame dropped by a local egress port.
  struct LocalEgressDrop {
    // The 24-bit lsmr local QP number.
    uint32_t localQpNum{0};
    // The MetaRoCE flow id.
    uint16_t flowId{0};
    // The flow sequence number.
    uint16_t fsn{0};
  };

  // Record locally dropped data frames so lsmr replays still-unacknowledged
  // frames on a live port on the next transmit visit.
  void onLocalEgressDrops(std::span<const LocalEgressDrop> drops);

 private:
  // Tracks NIC-wide occupancy and pacing for one traffic class.
  struct OutputQueue {
    // Admission limit across all ports; direct replies can exceed it.
    size_t limit{0};
    // Pacing interval between consecutive claims from this queue; zero disables
    // pacing.
    Time minInterval;
    // Frames accepted by the send callback whose departure or drop is pending.
    size_t queuedFrames{0};
    // Posted when a frame leaves this queue, and when the host stops.
    folly::coro::Baton room;
    // Earliest simulated time the send loop may claim this queue's next frame.
    Time nextClaimTime;
    // Posted when intervalEvent runs, and when the host stops.
    folly::coro::Baton intervalEnded;
    // Wakes the send loop at nextClaimTime; cancelled by shutDownLsmr().
    Scheduler::EventHandle intervalEvent;
  };

  /**
   * Waits for capacity and pacing eligibility on `queue` without reserving
   * capacity; requires one consuming send loop per queue.
   *
   * @param queue  The output queue gating the calling send loop.
   *
   * @return       True when the send loop may claim a frame, or false once the
   *               host stops sending.
   */
  folly::coro::movable_task<bool> waitToSend(OutputQueue& queue);
  // Returns true once the host shuts down or the send-frame function throws.
  bool hasStoppedSending() const noexcept;
  /**
   * Schedules a wake at `queue.nextClaimTime`; `queue` must remain alive until
   * the event runs or is cancelled.
   *
   * @param queue  The output queue whose pacing timer to arm.
   */
  void scheduleIntervalEnd(OutputQueue& queue);
  // Ends lsmr's send loops, then destroys the instance and what the host made
  // in it, in the order lsmr requires. The caller holds a
  // SimClockSource::Scope for the host's context.
  void shutDownLsmr();
  // lsmr's writers must not throw, so the first exception the send-frame
  // function throws is kept in sendError_ instead.
  void putOnWire(LsmrFrame frame) noexcept;
  void rethrowSendError();
  void pollCompletions();
  void sendFrameFn(LsmrFrame frame);
  void onCompletion(const ibv_wc& completion);
  // Makes each socket of the instance: one whose transmit modifier puts every
  // frame lsmr writes to it on the wire.
  libsoftmetaroce::DatagramSocketWithModifier makeLsmrSocket();
  std::vector<std::unique_ptr<libsoftmetaroce::WireChannel>>
  makeReceiveChannels();
  // Returns the UDP source port of a socket's frames, which the host assigns
  // when the socket sends its first frame: kFirstPort plus the number of
  // sockets that sent a frame before it.
  uint16_t assignSourceUdpPort();

  SimContext& ctx_;
  const std::vector<folly::IPAddressV6> addresses_;
  // The host's addresses as lsmr's GID table holds them, in the same order.
  const std::vector<ibv_gid_entry> gidEntries_;
  SendFrameFn sendFrameFn_;
  OnCompletionCallback onCompletion_;
  // A member below may use the members above it, which therefore outlive it.
  SimExecutor executor_;
  SimTimer timer_;
  // The event base that the receive channels are made on. It never runs: the
  // channels' sockets read nothing.
  folly::EventBase eventBase_;
  // The instance calls back into members declared below it, so
  // shutDownLsmr() destroys it while every member is alive.
  std::unique_ptr<libsoftmetaroce::MetaRoceVerbs> verbs_;
  // One per address, in the same order. Each hands the packets that deliver()
  // takes for its address to lsmr's receiver. The constructor makes them and
  // shutDownLsmr() destroys them, each under the host's clock scope.
  std::vector<std::unique_ptr<libsoftmetaroce::WireChannel>> receiveChannels_;
  // The device context that lsmr's completion queue and protection domain
  // refer to.
  ibv_context deviceContext_{};
  // The constructor sets both, and throws if lsmr refuses either.
  ibv_cq* FOLLY_NULLABLE cq_{nullptr};
  ibv_pd* FOLLY_NULLABLE pd_{nullptr};
  // The queue pairs and memory regions the host destroys with the instance.
  std::vector<ibv_qp*> qps_;
  std::vector<ibv_mr*> mrs_;
  // Per-class NIC-wide output queues, indexed by kDataOutputQueue and
  // kAckOutputQueue.
  std::array<OutputQueue, kOutputQueueCount> outputQueues_;
  // shutDownLsmr() sets it, so that lsmr's send loops end.
  bool isShuttingDown_{false};
  // The first exception the send-frame function threw. The host sends no more
  // frames after it, and runLsmr() rethrows it.
  std::exception_ptr sendError_;
  // It is true while pollCompletions() runs, so that a nested call polls
  // nothing.
  bool isPollingCompletions_{false};
  // It is true while the send-frame function runs, which must not call back
  // into the host.
  bool isSendingFrame_{false};
  // How many lsmr sockets have taken an equal-cost multi-path (ECMP) source
  // port, each when it sent its first frame.
  uint16_t sourceUdpPortsAssigned_{0};
};

} // namespace packsim::lsmr
