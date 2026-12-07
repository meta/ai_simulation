/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <memory>
#include <optional>

#include <folly/container/F14Map.h>

#include "packsim/if/gen-cpp2/workload_types.h"
#include "packsim/kernel/profile-device-ranks.h"
#include "packsim/kernel/profile-recorder.h"
#include "packsim/kernel/time.h"

namespace packsim {

struct Message;
struct SimContext;

// Which events a workload rank shows in the profiler trace.
enum class WorkloadProfileView : uint8_t {
  // One kernel for the rank, and a marker at each end of each data message
  // it sends or receives (WorkloadRank::recordSend), which WorkloadProfiler
  // records.
  RANK,
  // The events the rank records itself, if any.
  OWN,
};

/**
 * Records one workload rank in its context's profiler trace
 * (Simulation.profiler), in the layout of a PyTorch profiler trace that
 * Holistic Trace Analysis loads.
 *
 * The rank's accelerator is a process named "PackSim accelerator <device id>",
 * e.g. "PackSim accelerator 1.0.2" for the device id [1, 0, 2, 0], and
 * labeled "GPU <trace rank>", where the trace rank numbers the accelerators
 * of the simulation (ProfileDeviceRanks). The rank is one kernel on the
 * workload's row of that process, from the start to the end its result
 * reports. The kernel is named in the style of NCCL's kernels,
 * "ncclDevKernel_<Type>", e.g. "ncclDevKernel_AllToAll", so that HTA counts
 * it as communication, or "packsim_compute" for a compute workload. At
 * verbosity 1 and up, each data message the rank sends or receives is a
 * zero-length "send" or "arrive" marker on the same row, and an arrow joins
 * the two markers of each message.
 *
 * A row holds one kernel at a time: a kernel that begins while another of its
 * workload is open on the accelerator takes another lane of the row, named
 * "<row> lane <n>".
 *
 * Example usage:
 *
 *      auto profiler = WorkloadProfiler::make(
 *          simCtx, workCfg, workloadId, rank, iteration);
 *      if (profiler != nullptr) {
 *        profiler->beginRank(simCtx.now());
 *        profiler->recordSend(msg, simCtx.now());  // for each send
 *        profiler->endRank(startTimeNs, endTimeNs, simCtx.now());
 *      }
 *
 * NOTE: Not thread-safe. Only the rank's own context calls it.
 */
class WorkloadProfiler {
 public:
  // The pid of the accelerator with trace rank r is kFirstPid + r. Other
  // models that record into the same trace keep their pids below this.
  static constexpr uint32_t kFirstPid = 4'000'000;

  struct Params {
    // The rank's context's recorder; outlives the profiler.
    ProfileRecorder& recorder;
    // The simulation's trace ranks; outlive the profiler.
    const ProfileDeviceRanks& deviceRanks;
    // Outlives the profiler, as a rank's workload configuration does.
    const packsim::workload::thrift::Workload& workCfg;
    uint32_t workloadId;
    // The rank in its workload, e.g. 3.
    uint32_t rank;
    // The trace rank of the rank's accelerator.
    uint32_t traceRank;
    // The DAG iteration of the rank, from 1.
    uint32_t iteration;
  };

  /**
   * A profiler for rank `rank` of a workload, or null when the rank is not
   * recorded: its context has no profiler, the simulation numbers no
   * accelerators, the rank's Workload.rankToId entry names none of them, or
   * ProfilerConfig.ranks leaves out its trace rank.
   *
   * @param simCtx      The rank's context.
   * @param workCfg     The rank's workload; outlives the profiler.
   * @param workloadId  The workload's id.
   * @param rank        The rank in its workload.
   * @param iteration   The rank's DAG iteration, from 1.
   *
   * @return            The profiler, or null.
   */
  [[nodiscard]] static std::unique_ptr<WorkloadProfiler> make(
      SimContext& simCtx,
      const packsim::workload::thrift::Workload& workCfg,
      uint32_t workloadId,
      uint32_t rank,
      uint32_t iteration);

  explicit WorkloadProfiler(const Params& params);

  WorkloadProfiler(const WorkloadProfiler&) = delete;
  WorkloadProfiler& operator=(const WorkloadProfiler&) = delete;
  WorkloadProfiler(WorkloadProfiler&&) = delete;
  WorkloadProfiler& operator=(WorkloadProfiler&&) = delete;
  ~WorkloadProfiler() = default;

  /**
   * Give the rank a lane of its workload's row from `at`, the time the rank
   * starts; call it once. The first lane of a process names the process and
   * the accelerator, and each new lane names its row.
   *
   * @param at  When the rank starts; no later than the start its result
   *            reports.
   */
  void beginRank(Time at);

  /**
   * Record the rank's kernel, from the start to the end its result reports,
   * and free its lane at the end. A reported time outside the time the lane
   * was held stands for a time the rank did not set, so the kernel begins at
   * beginRank's time instead of such a start, and ends at `now` instead of
   * such an end. A data message in the nanosecond the kernel ends in, or a
   * kernel that begins and ends in one nanosecond, keeps the lane busy until
   * the next nanosecond (ProfileLaneEnd::HOLD), so that nothing written in
   * that nanosecond nests in a kernel that begins then.
   *
   * Does nothing unless the rank has begun and not yet ended.
   *
   * @param startTimeNs  The start the rank's result reports.
   * @param endTimeNs    The end the rank's result reports, or none for a rank
   *                     still running when the run stopped, whose kernel then
   *                     ends at `now`.
   * @param now          The time the rank completes, or the time its context
   *                     reached when the run stopped.
   */
  void
  endRank(uint64_t startTimeNs, std::optional<uint64_t> endTimeNs, Time now);

  /**
   * Record that the rank posted the data message `msg` at `at`: a "send"
   * marker on its lane, which starts the arrow to the message's "arrive"
   * marker. Records nothing when the profiler does not record the receiver's
   * rank (ProfilerConfig.ranks), and nothing outside the time between
   * beginRank and endRank.
   *
   * @param msg  A send of this rank.
   * @param at   When the rank posted it.
   */
  void recordSend(const Message& msg, Time at);

  /**
   * Record that the data message `msg` reached the rank at `at`: an "arrive"
   * marker on its lane, which ends the arrow from the message's "send"
   * marker. Records nothing for a receive that the transport completed in
   * error, whose data did not arrive, when the profiler does not record the
   * sender's rank (ProfilerConfig.ranks), and outside the time between
   * beginRank and endRank.
   *
   * @param msg  A receive of this rank that the transport completed.
   * @param at   When it completed.
   */
  void recordArrival(const Message& msg, Time at);

 private:
  // Which end of a message a marker stands for.
  enum class MessageEnd : uint8_t { SEND, ARRIVAL };

  // What a marker needs from its message besides the message's own fields.
  struct Flow {
    // The key that the markers of both ends share (nextFlowKey).
    uint64_t key{0};
    // The trace rank of the accelerator at the message's other end.
    uint32_t peer{0};
  };

  /**
   * Count `msg` at its end, whether or not a marker is recorded for it, and
   * give what its marker needs.
   *
   * @param end  Whether `msg` is a send of this rank or an arrival at it.
   * @param msg  The send, or the receive the send completed.
   *
   * @return     The flow, or nothing below verbosity 1 or when the profiler
   *             does not record the rank at the other end, which then counts
   *             no message either.
   */
  std::optional<Flow> takeFlow(MessageEnd end, const Message& msg);
  /**
   * The key both markers of a message share, from what its sender and its
   * receiver both know: its workload, iteration, ranks, connectionMessageId,
   * the queue pair at each end, and how many messages with all of these this
   * end counted before it. Messages can share all of the others, as the
   * pieces that a parallel queue pair channel sends on one queue pair do, and
   * a queue pair completes its messages in the order they were sent, so the
   * n-th such send pairs with the n-th such arrival. Both ends count every
   * message, including one that gets no marker at its end, such as a receive
   * completed in error: a queue pair that enters the error state can still
   * complete a later receive normally.
   *
   * @param end  Whether `msg` is a send of this rank or an arrival at it.
   * @param msg  The send, or the receive the send completed.
   *
   * @return     The key.
   */
  uint64_t nextFlowKey(MessageEnd end, const Message& msg);
  /**
   * @param rank  A rank of the workload, e.g. 3.
   *
   * @return      The trace rank of the rank's accelerator, or nothing when it
   *              has none or the profiler does not record it; the rank then
   *              has no profiler to record its end of a message.
   */
  std::optional<uint32_t> recordedTraceRankOf(uint32_t rank) const;
  void addProcess();
  void addRow(const ProfileLane& lane);

  ProfileRecorder& recorder_;
  const ProfileDeviceRanks& deviceRanks_;
  const packsim::workload::thrift::Workload& workCfg_;
  const uint32_t workloadId_;
  const uint32_t rank_;
  const uint32_t traceRank_;
  const uint32_t iteration_;
  const uint32_t pid_;
  const ProfileStringId kernelName_;
  const ProfileStringId kernelCategory_;
  const ProfileStringId messageCategory_;
  const ProfileStringId sendName_;
  const ProfileStringId arriveName_;
  const ProfileStringId bytesKey_;
  const ProfileStringId toGpuKey_;
  const ProfileStringId fromGpuKey_;
  // The rank's lane while it runs, from beginRank to endRank.
  std::optional<ProfileLane> lane_;
  // When beginRank gave the rank its lane.
  Time laneBegin_{};
  // When the rank last sent or received a data message, whether or not the
  // profiler records markers, so that the lanes do not depend on verbosity.
  std::optional<Time> lastMessageAt_;
  // The sends and the arrivals this profiler counted (takeFlow), by what their
  // flow key holds besides the count (nextFlowKey).
  folly::F14FastMap<uint64_t, uint32_t> sendsByKey_;
  folly::F14FastMap<uint64_t, uint32_t> arrivalsByKey_;
};

} // namespace packsim
