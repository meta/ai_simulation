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
#include <string>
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
// for a rank that shows the operations of its program, the row of its
// COMPUTEs, of its JOINs, of the spans of its phases, or of one of its data
// queue pairs.
enum class WorkloadProfileRow : uint8_t {
  RANK,
  COMPUTE,
  // The SENDs on one data queue pair of the rank, and the messages that arrive
  // on it (beginSend, recordOpArrival).
  QUEUE_PAIR,
  JOIN,
  // The spans of the phases of the rank's program (beginPhase).
  PHASES,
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
 * records each COMPUTE and SEND as a kernel instead, and each JOIN as an
 * instant. A RECV is a receive posted to the NIC, on which the accelerator
 * runs nothing, so it is no kernel. A COMPUTE's kernel runs from its issue to
 * its completion on the workload's COMPUTE row, e.g.
 * "stream 3 moe_layer COMPUTE". Each data queue pair of the rank, a (peer,
 * channel), has a row of its own named after the peer, e.g.
 * "stream 5 moe_layer peer GPU 1", as each pair of ranks has a stream of its
 * own for unbatched NCCL sends and receives. A SEND's kernel runs on its
 * queue pair's row from the time the queue pair starts it, which the caller
 * gives, to its completion. At verbosity 1 and up, each JOIN is also an
 * instant, and an arrow joins the "send" marker of each SEND, on its queue
 * pair's row at the time the SEND is posted, to the "arrive" marker that its
 * message's arrival records on the receiver's row of the same queue pair.
 *
 * A row holds one kernel at a time: a kernel that begins while another of its
 * row is open on the accelerator takes another lane of the row, a row of its
 * own named with its own tid and the row's name followed by " lane <n>", e.g.
 * "stream 9 moe_layer COMPUTE lane 2" beside "stream 3 moe_layer COMPUTE".
 *
 * An operation can belong to a phase of its program (DataflowOp.phase, an
 * index into the workload's Dataflow.phases), e.g. one wave of an MoE kernel.
 * The kernel of a COMPUTE or a SEND of a phase is named after the phase, e.g.
 * "packsim_compute wave 2 experts" or "ncclSend wave 2 dispatch". Each phase
 * is also one span on a phases row (beginPhase): the row the phase names
 * (DataflowPhase.row), e.g. "stream 7 moe_layer phases wave 2", which the
 * other phases that name it share, or else the workload's phases row, e.g.
 * "stream 2 moe_layer phases". The rows of a workload sort by kind (RANK;
 * PHASES, the workload's phases row first, then the named rows in the order
 * the workload first names them; COMPUTE; JOIN; then the rows of its queue
 * pairs, by the peer's trace rank and then the channel), then by lane.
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
 *      // A rank that shows its operations, for a SEND that its queue pair
 *      // starts when it is posted:
 *      const auto span = profiler->beginSend(queuePair, posted);
 *      profiler->recordOpSend(span, msg, posted);
 *      profiler->endOp(span, op, completion);
 *
 * NOTE: Not thread-safe. Only the rank's own context calls it.
 */
class WorkloadProfiler {
 public:
  // The pid of the accelerator with trace rank r is kFirstPid + r. Other
  // models that record into the same trace keep their pids below this.
  static constexpr uint32_t kFirstPid = 4'000'000;

  // A data queue pair of the rank, as DataflowOp names it.
  struct QueuePair {
    // The peer's rank in its workload, e.g. 1.
    uint32_t peer{0};
    // The channel, e.g. 0 for the first queue pair of the rank pair.
    uint32_t channel{0};
  };

  // A kernel, or the span of a phase, in progress on a row of the rank's
  // workload: the lane it holds until it ends, and when it began.
  struct Span {
    WorkloadProfileRow row{WorkloadProfileRow::RANK};
    // On the row of a queue pair, the queue pair's slot, from 1, in the order
    // the rank first needed the queue pairs' rows. On a phases row, 0 for the
    // workload's phases row, and from 1 for a row that phases name, in the
    // order the workload first names the rows. 0 on any other row.
    uint32_t slot{0};
    ProfileLane lane{};
    Time begin{};
  };

  // The message of a SEND, as its kernel shows it.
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
    // Set for a SEND.
    std::optional<OpMessage> message;
    // For an operation of a phase, the phase's index into the workload's
    // Dataflow.phases, e.g. 2.
    std::optional<uint32_t> phase;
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
   * Give a COMPUTE issued at `at` a lane of the workload's COMPUTE row, naming
   * the process and the row as beginRank does.
   *
   * @param at  When the COMPUTE is issued.
   *
   * @return    Its kernel in progress, for endOp.
   */
  [[nodiscard]] Span beginCompute(Time at);

  /**
   * Give a SEND that its queue pair starts at `at` a lane of the queue pair's
   * row, naming the process and the row as beginRank does. The row is named
   * after the peer, "stream <tid> <workload> peer GPU <r>" for a peer whose
   * accelerator has trace rank r, or "... peer rank <p>" for peer rank p on no
   * numbered accelerator, followed by " channel <c>" for a channel other than
   * 0.
   *
   * @param queuePair  The SEND's queue pair.
   * @param at         When the queue pair starts the SEND: its issue, or the
   *                   completion of the SEND before it on the queue pair if
   *                   that is later.
   *
   * @return           Its kernel in progress, for recordOpSend and endOp.
   */
  [[nodiscard]] Span beginSend(const QueuePair& queuePair, Time at);

  /**
   * Record the kernel of a COMPUTE or a SEND, from its begin to `end`, its
   * completion, and free its lane at `end`. A COMPUTE is named
   * "packsim_compute", and a SEND to the accelerator with trace rank r
   * "ncclSend to GPU r", or "ncclSend to rank p" for peer rank p on no
   * numbered accelerator. The kernel of an operation of a phase is named after
   * the phase instead, e.g. "packsim_compute wave 2 experts" or
   * "ncclSend wave 2 dispatch". The kernel carries the rank's args and the
   * operation's, its phase as "PackSim phase".
   *
   * @param span  The operation's kernel in progress, from beginCompute or
   *              beginSend.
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
   * Record that a SEND posted `msg` at `at`: a "send" marker in `span`, the
   * kernel in progress on the SEND's queue pair, under the conditions on
   * which recordSend records one for a rank. That kernel is the SEND's own
   * when its queue pair starts it as it is posted, and otherwise the kernel of
   * an earlier SEND of the queue pair that has not completed.
   *
   * @param span  The kernel in progress on the SEND's queue pair.
   * @param msg   The message the SEND posted.
   * @param at    When it posted the message.
   */
  void recordOpSend(const Span& span, const Message& msg, Time at);

  /**
   * Record that `msg`, the message of a RECV on `queuePair`, arrived at `at`:
   * an "arrive" marker on the queue pair's row, under the conditions on which
   * recordArrival records one for a rank. The row is named, at every
   * verbosity, by the first SEND or arrival that needs it; an arrival that
   * names it holds the row's first lane for the rest of the nanosecond.
   *
   * @param queuePair  The RECV's queue pair.
   * @param msg        Its receive, which the transport completed.
   * @param at         When it completed.
   */
  void recordOpArrival(const QueuePair& queuePair, const Message& msg, Time at);

  /**
   * Give a phase of the rank's program that begins at `at` a lane of its
   * phases row: the row it names (DataflowPhase.row), or else the workload's
   * phases row. Names the process and the row as beginRank does.
   *
   * @param phase  The phase's index into the workload's Dataflow.phases.
   * @param at     When the phase begins.
   *
   * @return       The phase's span in progress, for endPhase.
   */
  [[nodiscard]] Span beginPhase(uint32_t phase, Time at);

  /**
   * Record the span of a phase from its begin to `end`, named after the phase,
   * in the gpu_user_annotation category of a PyTorch profiler trace, and free
   * its lane at `end`. The span carries the rank's args but "stream" and
   * "correlation": HTA counts every event with a "stream" arg as a GPU
   * kernel.
   *
   * @param span   The phase's span in progress, from beginPhase.
   * @param phase  The phase's index into the workload's Dataflow.phases.
   * @param end    When the phase ends.
   */
  void endPhase(const Span& span, uint32_t phase, Time end);

 private:
  // Which end of a message a marker stands for.
  enum class MessageEnd : uint8_t { SEND, ARRIVAL };

  // The interned names of a phase.
  struct PhaseNames {
    // The phase's own name, e.g. "wave 2 experts".
    ProfileStringId phase{};
    // The kernel name of a COMPUTE of the phase, e.g.
    // "packsim_compute wave 2 experts".
    ProfileStringId compute{};
    // The kernel name of a SEND of the phase, e.g. "ncclSend wave 2 experts".
    ProfileStringId send{};
  };

  // The row of a queue pair of the rank.
  struct QueuePairRow {
    QueuePair queuePair;
    // The tid of the row's first lane, once the row has one.
    std::optional<uint32_t> firstLaneTid;
  };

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
   * @param rank  A rank of the workload, e.g. 3.
   *
   * @return      "GPU <r>" for a rank whose accelerator has trace rank r, or
   *              "rank <p>" for rank p on no numbered accelerator.
   */
  std::string peerLabelOf(uint32_t rank) const;
  /**
   * Open a lane of a row for a kernel or a span that begins at `at`, naming
   * the process and the row if the lane is their first.
   *
   * @param row   The row's kind.
   * @param slot  For the row of a queue pair, its slot (queuePairSlotOf); for
   *              a phases row, its slot (phaseRowSlotOf); 0 otherwise.
   * @param at    When the kernel or span begins.
   *
   * @return      The kernel or span in progress.
   */
  Span openSpan(WorkloadProfileRow row, uint32_t slot, Time at);
  /**
   * @param queuePair  A queue pair of the rank.
   *
   * @return           The queue pair's slot, given the first time the rank
   *                   needs its row.
   */
  uint32_t queuePairSlotOf(const QueuePair& queuePair);
  /**
   * @param queuePair  A queue pair of the rank.
   * @param at         The time of an event to record on its row.
   *
   * @return           The tid of the row's first lane, which this call gives
   *                   the row, from `at`, if it has none yet.
   */
  uint32_t queuePairRowTidOf(const QueuePair& queuePair, Time at);
  /**
   * @param queuePair  A queue pair of the rank.
   *
   * @return           Where the queue pair's row sorts among the rank's queue
   *                   pairs: by the trace rank of the peer's accelerator, a
   *                   peer on no numbered accelerator after all others, then
   *                   by channel.
   */
  uint64_t queuePairOrderOf(const QueuePair& queuePair) const;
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
  // The args of the span of a phase: the rank's args but "stream" and
  // "correlation" (endPhase).
  std::vector<ProfileArg> phaseArgs() const;
  /**
   * Append the args of an operation's kernel or instant to `args`.
   *
   * @param op    The operation.
   * @param args  The rank's args, from rankArgs.
   */
  void appendOpArgs(const Op& op, std::vector<ProfileArg>& args);
  /**
   * @param span  The operation's kernel in progress.
   * @param op    The operation.
   *
   * @return      The name of the operation's kernel, as endOp gives it.
   */
  ProfileStringId opKernelNameOf(const Span& span, const Op& op);
  /**
   * @param phase  A phase's index into the workload's Dataflow.phases.
   *
   * @return       The phase's names, interned the first time the rank needs
   *               them.
   */
  const PhaseNames& phaseNamesOf(uint32_t phase);
  // The name of a phase, from the workload's Dataflow.phases.
  const std::string& phaseNameOf(uint32_t phase) const;
  /**
   * @param phase  A phase's index into the workload's Dataflow.phases.
   *
   * @return       The slot of the phase's row: 0 for the workload's phases
   *               row, or from 1 for a row that phases name, numbered the
   *               first time the rank needs a phase's row.
   */
  uint32_t phaseRowSlotOf(uint32_t phase);
  // Number the rows that the workload's phases name, in the order the
  // workload first names them (phaseRowSlotOf).
  void numberPhaseRows();
  /**
   * Record the marker of one end of `msg` at `at` on row `tid`.
   *
   * @param tid   The row of the marker: the lane of the kernel it is on, or
   *              the first lane of a queue pair's row.
   * @param msg   The send, or the receive the send completed.
   * @param flow  What takeFlow gave for this end of `msg`.
   * @param at    When the message left or arrived.
   */
  void
  recordMarker(uint32_t tid, const Message& msg, const Flow& flow, Time at);
  // Name the rank's process and its accelerator, and add the accelerator's
  // deviceProperties entry.
  void addProcess();
  /**
   * Name the row of a lane that a row of the workload took for the first time.
   *
   * @param span  The kernel or span that took the lane: the row's kind, its
   *              slot and the lane.
   */
  void addRow(const Span& span);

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
  const ProfileStringId phaseKey_;
  const ProfileStringId annotationCategory_;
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
  // By phase index, the names of each phase the rank has recorded
  // (phaseNamesOf).
  std::vector<std::optional<PhaseNames>> phaseNames_;
  // Empty until the rank needs a phase's row (numberPhaseRows): by phase
  // index, the slot of each phase's row, and by slot - 1, the first phase
  // that names each named row.
  std::vector<uint32_t> phaseRowSlots_;
  std::vector<uint32_t> phaseRowFirstPhases_;
  // The rows of the rank's queue pairs, by slot - 1, and the slot of each
  // queue pair, by (peer, channel).
  std::vector<QueuePairRow> queuePairRows_;
  folly::F14FastMap<uint64_t, uint32_t> queuePairSlots_;
};

} // namespace packsim
