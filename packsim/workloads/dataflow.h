/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <folly/container/F14Map.h>

#include "packsim/if/gen-cpp2/workload_types.h"
#include "packsim/kernel/time.h"
#include "packsim/workloads/rank/workload-profiler.h"
#include "packsim/workloads/rank/workload-rank.h"

namespace packsim {

/**
 * One rank of a Dataflow workload (see Dataflow in if/workload.thrift). The
 * rank runs its DataflowProgram: each queue issues its operations in program
 * order, an operation is issued once its dependencies, its queue wait and any
 * fence ahead of it allow, and the rank completes when every operation has
 * completed and its start delay has passed. Queues that can issue at the same
 * moment issue in ascending order at the start; after an operation completes,
 * its own queue goes first, then the queues of the operations that depended on
 * it, in program order.
 */
class DataflowRank : public WorkloadRank {
 public:
  /**
   * @throw std::invalid_argument  If the workload is not a Dataflow workload,
   *                               is a Batch child, sets channelSettings, or
   *                               gives this rank no valid program: an
   *                               operation whose kind is UNKNOWN or outside
   *                               its enum, whose queueWait is outside its
   *                               enum, whose queue is not below the
   *                               number of operations, that depends on itself
   *                               or a later operation, names an invalid peer,
   *                               or a channel of 2047 or more or without a
   *                               queue pair that both ranks name, sends or
   *                               receives 0 bytes, shares a (peer,
   *                               channel, direction) with another queue, or
   *                               names a phase that is not below the number
   *                               of phases.
   */
  explicit DataflowRank(const WorkloadRankParams& params);
  ~DataflowRank() override;

  DataflowRank(const DataflowRank&) = delete;
  DataflowRank& operator=(const DataflowRank&) = delete;
  DataflowRank(DataflowRank&&) = delete;
  DataflowRank& operator=(DataflowRank&&) = delete;

  void run() override;
  uint64_t getExpectedBytes() override;
  bool complete() override;
  // The rank records the operations of its program: a kernel for each COMPUTE
  // and SEND, at verbosity 1 and up an instant for each JOIN and a marker for
  // each message that it posts or that arrives (WorkloadProfiler::recordOpSend,
  // WorkloadProfiler::recordOpArrival), and a span for each phase of its
  // program (WorkloadProfiler::beginPhase).
  WorkloadProfileView profileView() const override {
    return WorkloadProfileView::OWN;
  }
  /**
   * Record the kernel of each COMPUTE and SEND still in progress when the run
   * stopped, and the span of each phase still in progress, ending at the time
   * the rank's context reached. A SEND whose queue pair had not started it has
   * no kernel.
   */
  void recordProfile() override;

  /**
   * Count the channels between every pair of ranks of a Dataflow workload.
   *
   * @param w  A Dataflow workload.
   *
   * @return   Per rank, each peer it exchanges messages with, mapped to one
   *           more than the highest channel either rank of the pair uses with
   *           the other, e.g. {1: 2} for rank 0 when the ranks 0 and 1 use
   *           channels 0 and 1 between them.
   * @throw std::invalid_argument  If a rank has no program, or a RECV or SEND
   *                               moves 0 bytes or names an invalid peer or
   *                               channel.
   */
  static std::vector<folly::F14FastMap<uint32_t, uint32_t>> getChannelCounts(
      const packsim::workload::thrift::Workload& w);

  /**
   * Check what the ranks of a Dataflow workload must agree on, before any rank
   * is built: on every channel, the SENDs one rank sends another and the RECVs
   * the other posts for them, each in program order, pair up one for one with
   * equal sizes. Also reject channelSettings.
   *
   * @param w  A Dataflow workload.
   *
   * @throw std::invalid_argument  If a channel's SENDs and RECVs differ in
   *                               number or size, the workload sets
   *                               channelSettings, a rank has no program, or a
   *                               RECV or SEND moves 0 bytes or names an
   *                               invalid peer or channel.
   */
  static void checkWorkload(const packsim::workload::thrift::Workload& w);

 private:
  struct QueueState {
    // The queue's operations, as indices into the program, in program order.
    std::vector<uint32_t> ops;
    // Position in ops of the next operation to issue.
    size_t next{0};
    // Operations issued but not completed, and the RECVs among them.
    uint32_t numInFlight{0};
    uint32_t numRecvsInFlight{0};
    // A fenced operation that has not completed.
    std::optional<uint32_t> fence;
    // Whether the queue waits in pendingQueues_ for tryIssue.
    bool isPending{false};
  };
  // A SEND that has been posted and has not completed, as the profiler tracks
  // it.
  struct ProfiledSend {
    // Its index in the program.
    uint32_t op{0};
    // When the rank posted it.
    Time posted;
  };
  // The profiled SENDs of one queue pair.
  struct ProfiledQueuePair {
    // Its SENDs that have been posted and have not completed, in the order
    // they were posted. The first one's kernel is in progress.
    std::deque<ProfiledSend> sends;
    // When a SEND of the queue pair last completed.
    Time lastCompletion{};
  };

  static const packsim::workload::thrift::DataflowProgram& getProgram(
      const packsim::workload::thrift::Workload& w,
      uint32_t rank);
  /**
   * Check a RECV or SEND of a rank's program and resolve its peer.
   *
   * @param w        The Dataflow workload.
   * @param program  The rank's program.
   * @param rank     The rank.
   * @param opIndex  Index of the RECV or SEND in program.ops.
   *
   * @return         The peer's rank.
   * @throw std::invalid_argument  If the operation moves 0 bytes, names a
   *                               channel of 2047 or more, or names a peer
   *                               that is not another rank of the workload.
   */
  static uint32_t resolveMessagePeer(
      const packsim::workload::thrift::Workload& w,
      const packsim::workload::thrift::DataflowProgram& program,
      uint32_t rank,
      uint32_t opIndex);

  void buildOps();
  void checkOp(uint32_t op) const;
  void addMessageOp(
      uint32_t op,
      folly::F14FastMap<uint64_t, uint32_t>& ownerQueues);
  void checkChannel(uint32_t peer, uint32_t channel) const;
  void buildDependents(const std::vector<uint32_t>& numDependents);
  void tryIssue(uint32_t queue);
  void issue(uint32_t op);
  void post(uint32_t op);
  uint32_t takeNextConnectionMessageId(
      uint32_t peer,
      uint32_t channel,
      packsim::workload::thrift::DataflowOpKind kind);
  void onMessageDone(uint32_t peer, const Message& msg);
  void completeOp(uint32_t op);
  void markPending(uint32_t queue);
  void drainPendingQueues();
  /**
   * Open the profiler's kernel of a COMPUTE as it is issued, or record a JOIN
   * at once. A SEND's kernel begins when its queue pair starts it
   * (queueProfiledSend), and a RECV has none.
   *
   * @param op  The operation's index in the program.
   */
  void beginProfiledOp(uint32_t op);
  /**
   * Queue a SEND that the rank posts now behind the SENDs of its queue pair
   * that have not completed, begin its kernel if there are none, and record
   * its "send" marker on the kernel in progress on the queue pair.
   *
   * @param op  The SEND's index in the program.
   */
  void queueProfiledSend(uint32_t op);
  /**
   * Begin the kernel of a SEND at `at` and open its phase.
   *
   * @param op  The SEND's index in the program.
   * @param at  When its queue pair starts it: its post, or a completion of
   *            another SEND of the queue pair.
   */
  void beginSendKernel(uint32_t op, Time at);
  /**
   * Take a SEND that completes now off its queue pair's queue. A queue pair
   * normally completes its SENDs in the order they were posted, so the first
   * SEND of the queue completes and its kernel is in progress. A SEND that
   * completes before the SENDs posted ahead of it, as a transport that stripes
   * a larger message over several planes can complete a smaller one, gets its
   * kernel now, from the later of its post and the queue pair's last
   * completion; that kernel overlaps theirs.
   *
   * @param op  The completed SEND's index in the program.
   */
  void takeProfiledSend(uint32_t op);
  /**
   * Begin the kernel of the first SEND of a queue pair's queue when it has
   * none, after a SEND of the queue pair completed (takeProfiledSend).
   *
   * @param op  The completed SEND's index in the program.
   */
  void startNextProfiledSend(uint32_t op);
  /**
   * @param op  A SEND's index in the program.
   *
   * @return    The profiled SENDs of its queue pair.
   */
  ProfiledQueuePair& profiledQueuePairOf(uint32_t op);
  /**
   * @param op  The index of a SEND or a RECV in the program.
   *
   * @return    Its queue pair, as the profiler names it.
   */
  WorkloadProfiler::QueuePair queuePairOf(uint32_t op) const;
  /**
   * @param op  An operation's index in the program.
   *
   * @return    The operation as its kernel in the profiler trace shows it.
   */
  WorkloadProfiler::Op profiledOp(uint32_t op) const;
  /**
   * @param op  An operation's index in the program.
   *
   * @return    The index into the workload's phases of the phase the
   *            operation belongs to, if any.
   */
  std::optional<uint32_t> phaseOf(uint32_t op) const;
  // The workload's phases (Dataflow.phases).
  const std::vector<packsim::workload::thrift::DataflowPhase>& phases() const;
  /**
   * Count the operations of each phase of the program, for the profiler's
   * phase spans.
   */
  void countPhaseOps();
  /**
   * Open the profiler's span of a phase at `at` unless it is already open. A
   * phase begins when the kernel of one of its operations begins, a COMPUTE's
   * at its issue and a SEND's when its queue pair starts it, or when one of
   * its operations completes, whichever comes first.
   *
   * @param phase  The phase's index into the workload's phases.
   * @param at     The time.
   */
  void openPhase(uint32_t phase, Time at);
  /**
   * Count a completed operation of a phase, and record the phase's span when
   * it was the phase's last.
   *
   * @param phase  The phase of the completed operation, as phaseOf gives it.
   * @param at     When it completed.
   */
  void completePhaseOp(uint32_t phase, Time at);
  /**
   * Mark the rank complete and report it to its workload.
   *
   * @throw std::runtime_error  If the rank is already complete.
   */
  void finish();
  std::string describeBlockedQueues() const;

  const packsim::workload::thrift::DataflowProgram& program_;
  // Resolved peer of each RECV and SEND.
  std::vector<uint32_t> peers_;
  std::vector<uint32_t> remainingDeps_;
  // The operations that depend on operation i are
  // dependents_[dependentsBegin_[i], dependentsBegin_[i + 1]).
  std::vector<uint32_t> dependentsBegin_;
  std::vector<uint32_t> dependents_;
  // Whether each operation has completed.
  std::vector<bool> isDone_;
  std::vector<QueueState> queues_;
  // Queues to pass to tryIssue, in the order they were marked.
  std::deque<uint32_t> pendingQueues_;
  // Message of each issued RECV and SEND that has not completed.
  std::vector<std::unique_ptr<Message>> messages_;
  // Maps the (peer, connectionMessageId) of each message in messages_ to its
  // operation.
  folly::F14FastMap<uint64_t, uint32_t> opByMessage_;
  // Maps each (peer, channel, direction) to the number of messages posted on
  // it.
  folly::F14FastMap<uint64_t, uint32_t> messageCounts_;
  uint64_t expectedBytes_{0};
  size_t numDone_{0};
  bool startDelayElapsed_{false};
  bool complete_{false};
  // Records the rank's operations in the profiler trace from run() on; null
  // when the profiler does not record the rank.
  std::unique_ptr<WorkloadProfiler> opProfiler_;
  // By operation index, the kernel in progress of each COMPUTE and SEND whose
  // kernel has begun and that has not completed; empty unless opProfiler_
  // records the rank.
  std::vector<std::optional<WorkloadProfiler::Span>> opSpans_;
  // By (peer, channel), the profiled SENDs of each queue pair; empty unless
  // opProfiler_ records the rank.
  folly::F14FastMap<uint64_t, ProfiledQueuePair> profiledQueuePairs_;
  // By phase index, the rank's operations of the phase that have not
  // completed, and the phase's span while it is in progress; empty unless
  // opProfiler_ records the rank.
  std::vector<uint32_t> phaseOpsLeft_;
  std::vector<std::optional<WorkloadProfiler::Span>> phaseSpans_;
};

} // namespace packsim
