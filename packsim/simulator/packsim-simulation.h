/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>
#include <thread>
#include <unordered_set>

#include <folly/portability/GTestProd.h>

#include "packsim/endpoint/runtime/dependency-tracker.h"
#include "packsim/endpoint/runtime/global-dag-coordinator.h"
#include "packsim/endpoint/runtime/workload-node.h"
#include "packsim/if/gen-cpp2/config_types.h"
#include "packsim/if/gen-cpp2/results_types.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/random.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/time.h"
#include "packsim/topology/flex-topology.h"

namespace packsim {

// @oss-disable

// Where PackSimSimulation::writeProfileTrace() writes, and the run it names.
struct ProfileTraceWriteOptions {
  // The trace's directory when ProfilerConfig.tracePath is empty, e.g. the
  // directory of the result file.
  std::string defaultDirectory;
  // The run id the trace's metadata records, e.g.
  // "PACKSIM_RUN_3f2a9c01d4e5b678". When ProfilerConfig.tracePath is empty,
  // the trace's name also carries it: "<stem>.<runId>.pt.trace.json.gz", or
  // "<stem>.pt.trace.json.gz" when it is empty.
  std::string runId;
};

class PackSimSimulation {
 public:
  explicit PackSimSimulation(packsim::thrift::Simulation* simCfg);
  ~PackSimSimulation();

  PackSimSimulation(const PackSimSimulation&) = delete;
  PackSimSimulation& operator=(const PackSimSimulation&) = delete;
  PackSimSimulation(PackSimSimulation&&) = delete;
  PackSimSimulation& operator=(PackSimSimulation&&) = delete;

  void buildWorkloadRanks();

  Scheduler* getScheduler() noexcept {
    return &scheduler_;
  }

  FlexTopology* getFlexTopology() noexcept {
    return &flexTopo_;
  }

  /**
   * Record that every workload rank on node `id` has finished, and stop the
   * engine once no rank is left, unless the DAG coordinator ends the run.
   *
   * @param id           The workload node whose ranks have all finished.
   * @param completedAt  The node's time when its last rank finished.
   */
  void workloadRankComplete(const FlexDeviceId& id, Time completedAt);

  bool isWorkloadComplete() const noexcept;

  void run();

  void verifySimulationMetrics();

  uint64_t totalBytesRcvd() const;
  uint64_t totalBytesRcvdExpected() const;
  WorkloadNode* getEndpoint(const FlexDeviceId& idx);

  packsim::thrift::SimulationResult getThriftResult();

  /**
   * Write the profiler's trace of the events recorded so far, after a run
   * that completed or failed. With ProfilerConfig.outputMode MERGED the trace
   * is one file; with PER_RANK it is a directory with one file per rank. A
   * file that cannot be written only logs a warning: the trace never fails a
   * simulation.
   *
   * @param options  The default directory and the run id.
   *
   * @return         Where the trace went, or nothing when the simulation has
   *                 no profiler or the trace could not be written.
   *
   * @throw std::logic_error if called after getThriftResult(), which moves
   *        out data the trace reads.
   */
  std::optional<packsim::thrift::ProfileTraceResult> writeProfileTrace(
      const ProfileTraceWriteOptions& options);

  bool shouldOutputResults() const noexcept;

  bool finished() const noexcept {
    return complete_;
  }

 private:
  /**
   * Body of the progress thread `run()` starts: logs progress every
   * `--packsim_report_interval_sec`, reports to the event sink every
   * `--packsim_log_progress_sec`, checks for a stall when
   * `--packsim_detect_stall` is set, and stops the run once it passes
   * `--packsim_max_wall_time_sec` or `--packsim_stop_sim_time_ns`.
   *
   * @param stopToken    Requested by `run()` as soon as the event loop
   *                     returns, which wakes the thread from its wait at once.
   */
  void logProgress(const std::stop_token& stopToken);
  // Give every simulation context a ProfileRecorder when the config sets
  // Simulation.profiler, with the trace ranks of the accelerators that the
  // scheduled workloads' ranks run on, numbered in device id order.
  void installProfileRecorders();
  // Have every workload rank record its end-of-run profiler events
  // (WorkloadRank::recordProfile).
  void recordEndOfRunProfile();
  // The trace's base name: "<workload>.<ranks>r", plus ".<bytes>B" for a
  // workload that records its size.
  std::string profileTraceStem() const;
  std::string getTraceEventsJson() const;
  void getWorkloadResults(packsim::thrift::SimulationResult& res) const;
  /**
   * Fail a run that one of verifySimulationMetrics()'s checks rejects, or
   * only log a warning when allowIncompleteWorkloads is set.
   *
   * @param msg  What the check found, e.g. "2 messages completed in error".
   *
   * @throw std::runtime_error with `msg` unless allowIncompleteWorkloads is
   *        set.
   */
  void failUnlessIncompleteWorkloadsAllowed(const std::string& msg) const;
  Random random_;
  packsim::thrift::Simulation* simCfg_;
  Scheduler scheduler_;
  packsim::thrift::RequestStats reqStats_;
  FlexTopology flexTopo_;

  uint64_t desEvents_{0};

  std::mutex workloadRankMutex_;
  std::unordered_set<FlexDeviceId> incompleteWorkloadRanks_;
  Time lastRankComplete_;

  std::chrono::time_point<std::chrono::system_clock> startTime_;
  std::chrono::time_point<std::chrono::system_clock> endTime_;
  std::jthread progressThread_;
  std::atomic_bool complete_{false};

  bool thriftResultConsumed_{false};
  // Whether writeProfileTrace() has had the ranks record their end-of-run
  // events, which it does once however often it is called.
  bool profileEndOfRunRecorded_{false};

  const std::unique_ptr<DependencyInfos> depInfos_;
  std::unique_ptr<GlobalDagCoordinator> globalDagCoordinator_;
  // @oss-disable

  // Stall detection state for logProgress().
  uint32_t stallCount_{0};
  uint64_t prevBytesRcvd_{0};
  // Set by checkForStall() on the progress thread; read on the simulation
  // thread after scheduler_.run() returns to trigger the state dump there.
  std::atomic_bool stalled_{false};

  // Returns true if the simulation was stopped due to a stall.
  bool checkForStall(
      uint64_t bytesRcvd,
      uint64_t bytesRcvdExpected,
      double completionFraction);

  // Set by checkWallTimeLimit() on the progress thread; read on the simulation
  // thread after scheduler_.run() returns to fail the run there.
  std::atomic_bool timedOut_{false};

  // Set by checkSimTimeLimit() on the progress thread; read after
  // scheduler_.run() returns to allow the unfinished workloads.
  std::atomic_bool stoppedAtSimTime_{false};

  /**
   * Stop the simulation once its simulated time reaches
   * `--packsim_stop_sim_time_ns`. A limit of 0 never stops it. A stopped run
   * still writes its results, with its unfinished workloads allowed.
   *
   * @param simTimeNs    Latest simulated time of any simulation context.
   *
   * @return             True if the simulation was stopped.
   */
  bool checkSimTimeLimit(uint64_t simTimeNs);

  /**
   * Stop the simulation once its event loop has run longer than
   * `--packsim_max_wall_time_sec`. A limit of 0 never stops it.
   *
   * @param elapsed               Wall-clock time since the event loop started.
   * @param completionFraction    Share of the expected bytes delivered, e.g.
   *                              0.412, for the log line.
   *
   * @return                      True if the simulation was stopped.
   */
  bool checkWallTimeLimit(
      std::chrono::duration<double> elapsed,
      double completionFraction);
  /**
   * Ask every endpoint's transport to log its worst incomplete QP
   * (Transport::logWorstIncompleteQP()). Must run on the simulation thread
   * after scheduler_.run() returns, never from the progress thread, since it
   * walks live transport state the event loop mutates.
   */
  void dumpIncompleteState();

  // =============== Friend Tests ===============
  FOLLY_GTEST_FRIEND_TEST(
      PackSimSimulationTest,
      TestIncompleteWorkloadsLogWarning);
  FOLLY_GTEST_FRIEND_TEST(
      CheckForStallTest,
      TriggersAfterThreeZeroProgressIntervals);
  FOLLY_GTEST_FRIEND_TEST(CheckForStallTest, CounterResetsOnRenewedProgress);
  FOLLY_GTEST_FRIEND_TEST(CheckForStallTest, IgnoredWhenNoBytesExpected);
  FOLLY_GTEST_FRIEND_TEST(CheckForStallTest, TriggersWhenNoBytesEverDelivered);
  FOLLY_GTEST_FRIEND_TEST(CheckWallTimeLimitTest, NeverStopsWithoutALimit);
  FOLLY_GTEST_FRIEND_TEST(CheckWallTimeLimitTest, DoesNotStopBeforeTheLimit);
  FOLLY_GTEST_FRIEND_TEST(CheckWallTimeLimitTest, StopsOnceTheLimitIsReached);
  FOLLY_GTEST_FRIEND_TEST(CheckSimTimeLimitTest, NeverStopsWithoutALimit);
  FOLLY_GTEST_FRIEND_TEST(CheckSimTimeLimitTest, DoesNotStopBeforeTheLimit);
  FOLLY_GTEST_FRIEND_TEST(CheckSimTimeLimitTest, StopsOnceTheLimitIsReached);
  FOLLY_GTEST_FRIEND_TEST(
      CheckSimTimeLimitTest,
      AllowsUnfinishedWorkloadsOnceStopped);
};

} // namespace packsim
