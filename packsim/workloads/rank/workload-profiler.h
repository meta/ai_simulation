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
#include <vector>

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

// A row of a workload on its accelerator's process: the row of its ranks, or,
// for a rank that shows the operations of its program, the row of one kind of
// operation.
enum class WorkloadProfileRow : uint8_t {
  RANK,
  COMPUTE,
  SEND,
  RECV,
  JOIN,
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
 * A rank that shows the operations of its program, such as a Dataflow rank,
 * records each COMPUTE, SEND and RECV as a kernel instead, from its issue to
 * its completion, on the workload's row for that kind, e.g.
 * "stream 3 moe_layer SEND". At verbosity 1 and up, each JOIN is also an
 * instant, and an arrow joins each SEND's "send" marker, at its issue, to its
 * RECV's "arrive" marker, at the RECV's completion.
 *
 * A row holds one kernel at a time: a kernel that begins while another of its
 * row is open on the accelerator takes another lane of the row, a row of its
 * own named "stream <tid> <workload>[ <kind>] lane <n>", e.g.
 * "stream 5 moe_layer SEND lane 2".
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
 *      // A rank that shows its operations, for each SEND:
 *      const auto span = profiler->beginOp(WorkloadProfileRow::SEND, issue);
 *      profiler->recordOpSend(span, msg, issue);
 *      profiler->endOp(span, op, completion);
 *
 * NOTE: Not thread-safe. Only the rank's own context calls it.
 */
class WorkloadProfiler {
 public:
  // The pid of the accelerator with trace rank r is kFirstPid + r. Other
  // models that record into the same trace keep their pids below this.
  static constexpr uint32_t kFirstPid = 4'000'000;

  // A kernel in progress on a row of the rank's workload: the lane it holds
  // until it ends, and when it began.
  struct Span {
    WorkloadProfileRow row{WorkloadProfileRow::RANK};
    ProfileLane lane{};
    Time begin{};
  };

  // The message of a SEND or a RECV, as its kernel shows it.
  struct OpMessage {
    // The peer's rank in its workload, e.g. 1; endOp names the kernel by the
    // peer's trace rank.
    uint32_t peer{0};
    uint32_t channel{0};
    uint32_t sizeBytes{0};
  };

  // An operation of a rank's program, as its kernel shows it.
  struct Op {
    // The operation's index in the program, e.g. 4.
    uint32_t index{0};
    // The queue that issues it.
    uint32_t queue{0};
    // Set for a SEND or a RECV.
    std::optional<OpMessage> message;
  };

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

  /**
   * Give an operation issued at `at` a lane of its kind's row, naming the
   * process and the rows as beginRank does.
   *
   * @param row  COMPUTE, SEND or RECV.
   * @param at   When the operation is issued.
   *
   * @return     The operation's kernel in progress, for endOp.
   */
  [[nodiscard]] Span beginOp(WorkloadProfileRow row, Time at);

  /**
   * Record the kernel of an operation, from its issue to `end`, its
   * completion, and free its lane at `end`. A SEND to the accelerator with
   * trace rank r is named "ncclSend to GPU r", a RECV from it "ncclRecv from
   * GPU r", and a COMPUTE "packsim_compute"; a SEND or a RECV whose peer runs
   * on no numbered accelerator names the peer's rank p instead, e.g.
   * "ncclSend to rank p". The kernel carries the rank's args and the
   * operation's. A RECV keeps its lane busy at its end, where its message's
   * "arrive" marker is.
   *
   * @param span  The operation's kernel in progress, from beginOp.
   * @param op    The operation.
   * @param end   When the operation completes.
   */
  void endOp(const Span& span, const Op& op, Time end);

  /**
   * Record a JOIN issued at `at`, which completes at once. It takes a lane of
   * the JOIN row at any verbosity, so that the lanes do not depend on
   * verbosity, and at verbosity 1 and up records an instant "join" on it.
   *
   * @param op  The JOIN.
   * @param at  When it is issued.
   */
  void recordJoin(const Op& op, Time at);

  /**
   * Record that the SEND whose kernel is `span` posted `msg` at `at`, as
   * recordSend does for a rank.
   *
   * @param span  The SEND's kernel in progress.
   * @param msg   The message it posted.
   * @param at    When it posted it.
   */
  void recordOpSend(const Span& span, const Message& msg, Time at);

  /**
   * Record that `msg`, the message of the RECV whose kernel is `span`, arrived
   * at `at`, as recordArrival does for a rank, which records nothing for a
   * receive that the transport completed in error.
   *
   * @param span  The RECV's kernel in progress.
   * @param msg   Its receive, which the transport completed.
   * @param at    When it completed.
   */
  void recordOpArrival(const Span& span, const Message& msg, Time at);

 private:
  // Which end of a message a marker stands for.
  enum class MessageEnd : uint8_t { SEND, ARRIVAL };

  // What a marker needs from its message besides the message's own fields.
  struct Flow {
    // Which end of the message the marker stands for.
    MessageEnd end{MessageEnd::SEND};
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
   * @return      The trace rank of the rank's accelerator, or nothing when the
   *              simulation numbered no accelerator for it.
   */
  std::optional<uint32_t> traceRankOf(uint32_t rank) const;
  /**
   * @param rank  A rank of the workload, e.g. 3.
   *
   * @return      As traceRankOf, but nothing also when the profiler does not
   *              record that trace rank; the rank then has no profiler to
   *              record its end of a message.
   */
  std::optional<uint32_t> recordedTraceRankOf(uint32_t rank) const;
  /**
   * Open a lane of `row` for a kernel that begins at `at`, naming the process
   * and the row if the lane is their first.
   *
   * @param row  The kernel's row.
   * @param at   When the kernel begins.
   *
   * @return     The kernel in progress.
   */
  Span openSpan(WorkloadProfileRow row, Time at);
  /**
   * Free the lane of the kernel `span`, which ends at `end`.
   *
   * @param span     The kernel in progress.
   * @param end      When it ends.
   * @param laneEnd  Whether a kernel that begins at `end` may take the lane.
   */
  void closeSpan(const Span& span, Time end, ProfileLaneEnd laneEnd);
  /**
   * @param span         The kernel or instant's row and lane.
   * @param correlation  The "correlation" arg of a kernel; none for an instant.
   *
   * @return             The args every kernel and instant of the rank carries,
   *                     from "device" on.
   */
  std::vector<ProfileArg> rankArgs(
      const Span& span,
      std::optional<uint64_t> correlation) const;
  /**
   * Append the args of an operation's kernel or instant to `args`.
   *
   * @param op    The operation.
   * @param args  The rank's args, from rankArgs.
   */
  void appendOpArgs(const Op& op, std::vector<ProfileArg>& args) const;
  /**
   * Record the marker of one end of `msg` at `at` on the lane of `span`.
   *
   * @param span  The kernel the marker is on.
   * @param msg   The send, or the receive the send completed.
   * @param flow  What takeFlow gave for this end of `msg`.
   * @param at    When the message left or arrived.
   */
  void
  recordMarker(const Span& span, const Message& msg, const Flow& flow, Time at);
  // Name the rank's process and its accelerator, and add the accelerator's
  // deviceProperties entry.
  void addProcess();
  /**
   * Name the row of a lane that `row` took for the first time.
   *
   * @param row   Which of the workload's rows the lane belongs to.
   * @param lane  The new lane.
   */
  void addRow(WorkloadProfileRow row, const ProfileLane& lane);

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
  const ProfileStringId deviceKey_;
  const ProfileStringId streamKey_;
  const ProfileStringId correlationKey_;
  const ProfileStringId opIndexKey_;
  const ProfileStringId queueKey_;
  const ProfileStringId peerKey_;
  const ProfileStringId channelKey_;
  const ProfileStringId joinName_;
  const ProfileStringId joinCategory_;
  // The args of every kernel and instant of the rank after "device", "stream"
  // and "correlation", which do not change while the rank runs.
  const std::vector<ProfileArg> fixedRankArgs_;
  // The rank's kernel while it runs, from beginRank to endRank.
  std::optional<Span> rankSpan_;
  // When the rank last sent or received a data message, whether or not the
  // profiler records markers, so that the lanes do not depend on verbosity.
  std::optional<Time> lastMessageAt_;
  // The sends and the arrivals this profiler counted (takeFlow), by what their
  // flow key holds besides the count (nextFlowKey).
  folly::F14FastMap<uint64_t, uint32_t> sendsByKey_;
  folly::F14FastMap<uint64_t, uint32_t> arrivalsByKey_;
};

} // namespace packsim
