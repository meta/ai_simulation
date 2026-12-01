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
#include <optional>

#include <folly/CppAttributes.h>

#include "packsim/if/gen-cpp2/nic_config_types.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/time.h"
#include "packsim/nic/nic-datapath.h"
#include "packsim/nic/simple-memory.h"

namespace packsim {

struct SimContext;

/**
 * A NIC datapath whose only cost is one memory with a flat latency and
 * bandwidth (SimpleMemory), set by the NIC's configuration: NicConfig.readGbps
 * for reads and writes alike, NicConfig.readLatencyNs for reads, and
 * NicConfig.writeLatencyNs, or readLatencyNs when that is unset, for writes.
 * Reads complete in the order they are reserved, and so do writes. A packet
 * that moves no payload passes in no time.
 *
 * Its owner may give it functions that set an access's fixed latency by the
 * address it touches, for a memory whose latency depends on where the payload
 * lives; the bandwidth stays NicConfig.readGbps.
 *
 * Its owner may also give it hooks for a NIC that reaches its memory through an
 * on-chip fabric, or NoC (network on chip), it shares with other traffic: the
 * share of the read bandwidth the fabric grants the NIC's payload reads, and a
 * subscriber told when the memory starts and stops serving them.
 */
class SimpleNicDatapath final : public INicDatapath {
 public:
  // Fixed latency in ns of this NIC reading `sizeBytes` of payload at `addr`
  // in its own memory. `sizeBytes` is never zero.
  using GetPayloadReadLatencyNsFn =
      std::function<uint64_t(uint64_t addr, size_t sizeBytes)>;

  // Fixed latency in ns of this NIC writing `sizeBytes` of received payload at
  // `addr` in its own memory. `sizeBytes` is never zero.
  using GetPayloadWriteLatencyNsFn =
      std::function<uint64_t(uint64_t addr, size_t sizeBytes)>;

  // Fixed latency in ns of this NIC writing `sizeBytes` of received payload at
  // `addr` in its own memory, into the memory region `regionKey` names.
  // `sizeBytes` is never zero.
  using GetRegionWriteLatencyNsFn = std::function<
      uint64_t(uint64_t addr, size_t sizeBytes, uint32_t regionKey)>;

  // The fixed latencies of payload accesses by address. An empty read or
  // write function keeps the flat latency for that kind of access, and an
  // empty region write function leaves every write to the write function.
  struct PayloadLatencyFns {
    // Takes the place of NicConfig.readLatencyNs for a read of at least one
    // byte whose address the transport knows.
    GetPayloadReadLatencyNsFn getPayloadReadLatencyNsFn;
    // Takes the place of the NIC's write latency for a write of at least one
    // byte whose address the transport knows. Given, it also makes the NIC
    // charge every received payload write.
    GetPayloadWriteLatencyNsFn getPayloadWriteLatencyNsFn;
    // Takes the place of getPayloadWriteLatencyNsFn for a write that names a
    // memory region (PayloadAccess::regionKey). Read only when
    // getPayloadWriteLatencyNsFn is given.
    GetRegionWriteLatencyNsFn getRegionWriteLatencyNsFn;
  };

  // The share of its memory read bandwidth the on-chip fabric between this
  // NIC and its memory grants it now, in (0, 1], e.g. 0.5 when it gets half.
  using GetTxNocGainFn = std::function<double()>;
  // Raised with true when the first payload read of a run is reserved, and
  // with false once the run's transfers, each at its granted share, have had
  // their time, counted from that first read. The fixed read latency is left
  // out, so false can come before the last read completes: a 100-byte read
  // at 1 B/ns with a 500 ns latency closes its run at 100 ns and completes at
  // 600 ns. A NIC waiting on the wire or on an acknowledgement leaves its
  // memory idle.
  using OnTxBusyChangedCallback = std::function<void(bool busy)>;

  // The hooks of a NIC whose payload reads share an on-chip fabric with other
  // traffic. Either function may be empty.
  struct TxNocHooks {
    // Times each payload read at the share of the read bandwidth it reports,
    // kept between kMinNocGain and 1.0, instead of at the full rate. The fixed
    // read latency is not scaled. A NaN share makes reserveTx() throw
    // std::invalid_argument, after closing any window that read opened.
    GetTxNocGainFn getTxNocGainFn;
    // Told when a run of this NIC's payload reads starts, and when its
    // transfers have had their time; see OnTxBusyChangedCallback.
    OnTxBusyChangedCallback onTxBusyChanged;
  };

  // Floor on a granted share, so a NIC granted nothing still makes progress.
  static constexpr double kMinNocGain = 0.02;

  /**
   * @param simCtx      The NIC's simulation context; it must outlive the
   *                    datapath.
   * @param nicConfig   The NIC's configuration; read only here.
   * @param latencyFns  The fixed latencies of payload accesses by address. The
   *                    datapath keeps a copy of each function.
   *
   * @throw std::invalid_argument  NicConfig.writeLatencyNs is set and is
   *                               negative or not finite.
   */
  SimpleNicDatapath(
      const SimContext& simCtx,
      const packsim::thrift::NicConfig& nicConfig,
      PayloadLatencyFns latencyFns = {});

  /**
   * A datapath whose payload reads share an on-chip fabric with other traffic.
   *
   * @param simCtx      The NIC's simulation context, which also schedules the
   *                    end of each busy period; it must outlive the datapath.
   * @param nicConfig   The NIC's configuration; read only here.
   * @param latencyFns  The fixed latencies of payload accesses by address.
   * @param txNocHooks  The payload reads' share of the read bandwidth, and the
   *                    subscriber to when the memory serves them. The datapath
   *                    keeps a copy of each function.
   *
   * @throw std::invalid_argument  NicConfig.writeLatencyNs is set and is
   *                               negative or not finite.
   */
  SimpleNicDatapath(
      SimContext& simCtx,
      const packsim::thrift::NicConfig& nicConfig,
      PayloadLatencyFns latencyFns,
      TxNocHooks txNocHooks);

  // Cancels the end of a busy period still to come, so a datapath replaced
  // mid-run reports nothing once it is gone.
  ~SimpleNicDatapath() override;

  SimpleNicDatapath(const SimpleNicDatapath&) = delete;
  SimpleNicDatapath& operator=(const SimpleNicDatapath&) = delete;
  SimpleNicDatapath(SimpleNicDatapath&&) = delete;
  SimpleNicDatapath& operator=(SimpleNicDatapath&&) = delete;

  /**
   * @param packet  The packet.
   *
   * @return        Delay until the packet's payload read completes, after the
   *                reads reserved before it: zero for a packet that reads no
   *                payload. A read of at least one byte at a known address
   *                takes its fixed latency from the read latency function, when
   *                there is one; every other read, one of zero bytes included,
   *                takes NicConfig.readLatencyNs. The transfer runs at the
   *                share the TX NoC gain function reports, when there is one.
   */
  [[nodiscard]] Time reserveTx(const TxPacket& packet) override;

  /**
   * @param packet  The packet.
   *
   * @return        Delay until the packet's payload write completes, after the
   *                writes reserved before it, or std::nullopt for a packet that
   *                writes no payload, or when neither a write latency function
   *                nor NicConfig.writeLatencyNs is set: then nothing is
   *                reserved and the payload counts as written on arrival. A
   *                write of zero bytes takes no fixed latency. A write of at
   *                least one byte at a known address, when there is a write
   *                latency function, takes the region write function's
   *                latency if it names a region and that function is given,
   *                and the write latency function's otherwise. Any other write
   *                of at least one byte takes the NIC's write latency.
   */
  [[nodiscard]] std::optional<Time> reserveRx(const RxPacket& packet) override;

  // True when there is a write latency function, the only reader of a
  // payload write's address.
  [[nodiscard]] bool readsPayloadWriteAddresses() const noexcept override;

  /**
   * The flat memory a NIC's configuration describes, with nothing reserved:
   * the memory this datapath times its packets with, and what a transport
   * sizes its queues by.
   *
   * @param nicConfig  The NIC's configuration.
   *
   * @return           The memory.
   * @throw std::invalid_argument  NicConfig.writeLatencyNs is set and is
   *                               negative or not finite.
   */
  [[nodiscard]] static SimpleMemory makeMemory(
      const packsim::thrift::NicConfig& nicConfig);

 private:
  // Both public constructors delegate here. @p readWindowCtx is @p simCtx when
  // the datapath has TX NoC hooks, and nullptr otherwise.
  SimpleNicDatapath(
      const SimContext& simCtx,
      SimContext* FOLLY_NULLABLE readWindowCtx,
      const packsim::thrift::NicConfig& nicConfig,
      PayloadLatencyFns latencyFns,
      TxNocHooks txNocHooks);

  // Fixed latency of one payload read from the read latency function.
  // reserveTx() is its only caller and calls it only when there is one.
  [[nodiscard]] uint64_t getPayloadReadLatencyNsFn(
      uint64_t addr,
      size_t sizeBytes) const;

  // Fixed latency of one received payload write at a known address: from the
  // region write function when the write names a region and there is one,
  // else from the write latency function. reserveRx() is its only caller and
  // calls it only when there is a write latency function.
  [[nodiscard]] uint64_t getPayloadWriteLatencyNs(
      const PayloadAccess& write) const;

  // Time @p read: its fixed latency from the read latency function, or the
  // flat one, and its transfer at the share getTxNocGain() reports.
  [[nodiscard]] SimpleMemory::ReadTiming timeRead(const PayloadAccess& read);
  // The share the TX NoC gain function reports, kept between kMinNocGain and
  // 1.0; 1.0 when there is no function. Throws std::invalid_argument when the
  // function returns NaN.
  [[nodiscard]] double getTxNocGain() const;
  // Extend the read window over a read's transfer, and schedule its close
  // when this read opened it. The window is the memory's busy interval, which
  // SimpleMemory keeps as an absolute time, built from transfer times only:
  // the fixed latency is a wait, so the window starts one latency early but
  // lasts as long as the transfers do.
  void noteReadWindow(uint64_t transferNs, bool opensReadWindow);
  // Close the read window, or, when reads landed after the close was
  // scheduled, schedule it again for the rest of the window.
  void closeReadWindow();
  void scheduleReadWindowClose(uint64_t delayNs);

  // The share from the TX NoC gain function. getTxNocGain() is its only caller
  // and calls it only when there is one.
  [[nodiscard]] double getTxNocGainFn() const;
  // Tell the busy subscriber. Its callers raise it only when there is one.
  void onTxBusyChanged(bool busy);

  const SimContext& simCtx_;
  // simCtx_, writable, to schedule the close of each read window; nullptr
  // when the datapath has no TX NoC hooks.
  SimContext* const FOLLY_NULLABLE readWindowCtx_;
  // Whether a received payload write is charged: there is a write latency
  // function or NicConfig.writeLatencyNs is set.
  const bool chargesPayloadWrites_;
  const PayloadLatencyFns latencyFns_;
  const TxNocHooks txNocHooks_;
  SimpleMemory memory_;
  // When the open read window closes, in ns of simulated time.
  uint64_t closeReadWindowAtNs_{0};
  // Whether onTxBusyChanged(true) was raised and its false is still to come.
  bool isReadWindowOpen_{false};
  // The event that closes the open read window.
  Scheduler::EventHandle closeReadWindowEvent_;
};

} // namespace packsim
