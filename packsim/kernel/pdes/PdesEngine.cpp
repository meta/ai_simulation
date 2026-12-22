/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/kernel/pdes/PdesEngine.h"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <iostream>
#include <iterator>
#include <limits>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <queue>
#include <stdexcept>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <folly/ExceptionString.h>
#include <folly/Likely.h>
#include <folly/ScopeGuard.h>
#include <folly/logging/xlog.h>
#include <folly/system/HardwareConcurrency.h>
#include <gflags/gflags.h>

#include "packsim/kernel/pdes/EventPool.h"
#include "packsim/kernel/pdes/FrameBarrier.h"
#include "packsim/kernel/stack-trace.h"

DEFINE_double(
    pdes_rebalance_seconds,
    2,
    "How often to rebalance contexts across threads. Contexts are not "
    "rebalanced while --pdes_work_sharing is on.");
DEFINE_double(
    pdes_rebalance_ratio,
    1.05,
    "Rebalance if max/mean ratio greater than this. Has no effect while "
    "--pdes_work_sharing is on.");
DEFINE_bool(
    pdes_integrate_balance,
    false,
    "If set, integrate per-context load across whole sim. Has no effect while "
    "--pdes_work_sharing is on, which never resets per-context load.");
DEFINE_bool(
    pdes_print_cpu_load,
    false,
    "Print CPU load statistics at end of simulation");
DEFINE_bool(
    pdes_work_sharing,
    true,
    "Within a frame, let a worker thread with none of its own contexts left to "
    "start run other workers' contexts that have not started. Results do not "
    "change: a context's events still run on one thread at a time, in the same "
    "order. Contexts are not rebalanced across threads while it is on.");

namespace packsim::pdes {

namespace {
// Source of PdesEngine::engineId_; 0 is reserved for "no engine".
std::atomic_uint64_t nextEngineId{1};

// Time and sort id in the key of an exception that no event threw.
constexpr uint64_t kNoEventKey = std::numeric_limits<uint64_t>::max();

// How long a thread polls a frame barrier before it sleeps. The budget is
// longer than a frame of a large simulation, which takes milliseconds, so the
// main thread, which waits at the end barrier for a whole frame, rarely sleeps
// during a run, and when it is the last to arrive at the start barrier, no
// wake-up from the kernel delays the frame unless a worker lost its CPU while
// it waited.
constexpr std::chrono::milliseconds kBarrierPollBudget{50};

// A polling thread keeps its CPU busy, so the engine's threads poll only when
// each of them, the workers and the thread that drives the engine, can have a
// CPU of its own; otherwise a polling thread would take a CPU from a worker
// that has work. The CPUs counted are those in the affinity mask, capped by
// FOLLY_AVAILABLE_CONCURRENCY_MAX when it is set. A cgroup CPU quota is not
// counted: when frames are short, polling under a quota is much faster than
// sleeping, and a waiter that loses its CPU to the quota stops polling.
std::chrono::nanoseconds chooseBarrierPollBudget(const size_t numWorkers) {
  if (numWorkers + 1 > folly::available_concurrency()) {
    return std::chrono::nanoseconds{0};
  }
  return kBarrierPollBudget;
}
} // namespace

PdesEngine::PdesEngine(const uint64_t lookaheadTimeFs, const size_t numThreads)
    : engineId_(nextEngineId.fetch_add(1, std::memory_order_relaxed)),
      lookaheadTimeFs_(lookaheadTimeFs),
      numThreads_(numThreads > 0 ? numThreads : folly::available_concurrency()),
      useWorkSharing_(FLAGS_pdes_work_sharing && numThreads_ > 1),
      startSyncPointPtr_(
          std::make_unique<detail::FrameBarrier>(
              numThreads_ + 1,
              chooseBarrierPollBudget(numThreads_))),
      endSyncPointPtr_(
          std::make_unique<detail::FrameBarrier>(
              numThreads_ + 1,
              chooseBarrierPollBudget(numThreads_))) {
  if (lookaheadTimeFs == 0) {
    throw std::invalid_argument("Lookahead time must be a positive value.");
  }
  XLOGF(INFO, "Creating PDES engine with {} threads", numThreads_);
  lastRebalanceTime_ = getTime();
  outboxes_.resize(numThreads_ * numThreads_);
  createThreadPool();
}

PdesEngine::~PdesEngine() {
  // The outboxes are freed below, so no worker may still be moving events out
  // of them.
  waitForQueueFill();
  // Signal worker threads to close.
  nextFrameTimeFs_ = kTerminationFs;
  // Release all worker threads to close themselves.
  // NOTE: Wrapping function call in void() to silence nodiscard warning.
  void(startSyncPointPtr_->arrive());
  // Only a worker that failed to fill its queues leaves events here.
  for (const detail::Outbox& outbox : outboxes_) {
    for (RawEvent* const event : outbox.events) {
      delete event;
    }
  }
}

void PdesEngine::printExitStats() const {
  if (!FLAGS_pdes_print_cpu_load) {
    return;
  }
  int64_t avgTotalContextTimeNs = 0;
  std::vector<int64_t> totalContextTimeNsVector;
  totalContextTimeNsVector.reserve(threadPool_.size());
  for (auto const& workerPtr : threadPool_) {
    auto ctxs = workerPtr->contexts.rlock();
    int64_t totalContextTimeNs = 0;
    int64_t minContextTimeNs =
        (ctxs->empty() ? 0 : std::numeric_limits<int64_t>::max());
    int64_t maxContextTimeNs = 0;
    for (auto const ctx : *ctxs) {
      minContextTimeNs = std::min(minContextTimeNs, ctx->cpuTimeSpentNs);
      maxContextTimeNs = std::max(maxContextTimeNs, ctx->cpuTimeSpentNs);
      totalContextTimeNs += ctx->cpuTimeSpentNs;
    }

    // NOTE: Using sync logging to make sure it flushes before exit.
    std::cout
        << fmt::format(
               "CPU Time for thread {} contexts: min = {} ns, max = {} ns, sum = {} ns",
               workerPtr->threadId,
               minContextTimeNs,
               maxContextTimeNs,
               totalContextTimeNs)
        << std::endl;

    avgTotalContextTimeNs += totalContextTimeNs / std::ssize(threadPool_);
    totalContextTimeNsVector.emplace_back(totalContextTimeNs);
  }
  const int64_t minTotalContextTimeNs = *std::min_element(
      totalContextTimeNsVector.begin(), totalContextTimeNsVector.end());
  const int64_t maxTotalContextTimeNs = *std::max_element(
      totalContextTimeNsVector.begin(), totalContextTimeNsVector.end());

  // NOTE: Using sync logging to make sure it flushes before exit.
  if (avgTotalContextTimeNs > 0) {
    std::cout
        << fmt::format(
               "Total CPU Time across threads: avg = {} ns, min/avg = {}, max/avg = {}",
               avgTotalContextTimeNs,
               minTotalContextTimeNs * 1.0 / avgTotalContextTimeNs,
               maxTotalContextTimeNs * 1.0 / avgTotalContextTimeNs)
        << std::endl;
  }
}

void PdesEngine::run(uint64_t const durationFs) {
  // Checked before the engine is marked running, so a rejected run leaves it
  // able to run again.
  if (std::numeric_limits<uint64_t>::max() - durationFs <= nextFrameTimeFs_) {
    throw std::runtime_error(
        "Time overflow, cannot run simulation any further.");
  }
  {
    std::unique_lock startStopLock(startStopMutex_);
    if (isRunning_) {
      return;
    }
    isRunning_ = true;
    isStopping_ = false;
  }
  const uint64_t finishTimeFs = nextFrameTimeFs_ + durationFs;
  // Using scope exit to handle exception situations as well. Exiting the run
  // function resets the running/stopping state and clears any pending pause
  // request so a request never carries over into the next run().
  SCOPE_EXIT {
    // When a frame throws, the workers may still be filling their contexts'
    // queues; nothing below may touch the engine before they finish. An
    // exception from that filling cannot be rethrown while another one
    // unwinds, so it is only logged.
    waitForQueueFill();
    for (const detail::ExceptionTrace& trace : takeQueuedExceptions()) {
      XLOGF(
          ERR,
          "Exception queued after the last frame is not rethrown: {}. "
          "Exception stack trace: \n{}",
          folly::exceptionStr(trace.exceptionPtr),
          trace.stackTrace);
    }
    std::unique_lock startStopLock(startStopMutex_);
    nextFrameTimeFs_ = lastEventTimeFs_;
    for (const auto& thread : threadPool_) {
      const auto ctxs = thread->contexts.rlock();
      for (auto* ctx : *ctxs) {
        ctx->currentTimeFs.store(lastEventTimeFs_, std::memory_order_relaxed);
      }
    }

    pauseRequested_.store(false);
    isRunning_ = false;
    isStopping_ = false;
  };

  prepareFrameOnMainThread();
  uint64_t pendingEvents = getEventCount();
  if (durationFs > 0) {
    // Runs all events across all threads until we reach the requested time.
    // This advances time regardless of whether there are events to run.
    bool wasPaused = false;
    while ((nextFrameTimeFs_ < finishTimeFs) && (pendingEvents > 0)) {
      runFrame(std::min(lookaheadTimeFs_, finishTimeFs - nextFrameTimeFs_));
      pendingEvents = pendingEventsAfterFrame_;
      const PostFrameAction action = handlePostFrame();
      if (action == PostFrameAction::STOPPED) {
        break;
      }
      if (action == PostFrameAction::PAUSED) {
        wasPaused = true;
        break;
      }
    }
    {
      std::unique_lock startStopLock(startStopMutex_);
      if (!isStopping_ && !wasPaused) {
        lastEventTimeFs_ = std::max(lastEventTimeFs_, finishTimeFs);
      }
    }
  } else {
    // Run util there are no events left in the system. If there are no events
    // to begin with, this returns right away without advancing time.
    while (pendingEvents > 0) {
      runFrame(lookaheadTimeFs_);
      pendingEvents = pendingEventsAfterFrame_;
      if (handlePostFrame() != PostFrameAction::CONTINUE) {
        break;
      }
    }
  }
  // The workers move the last frame's events into their contexts' queues after
  // it ends; wait for them, and report an exception from that.
  waitForQueueFill();
  rethrowQueuedExceptions();
}

void PdesEngine::requestPause() {
  pauseRequested_.store(true);
}

void PdesEngine::clearPauseRequest() {
  pauseRequested_.store(false);
}

void PdesEngine::addBreakpointFs(const uint64_t timeFs) {
  breakpointsFs_.emplace(timeFs);
}

void PdesEngine::removeBreakpointFs(const uint64_t timeFs) {
  breakpointsFs_.erase(timeFs);
}

void PdesEngine::clearAllBreakpoints() {
  breakpointsFs_.clear();
}

std::set<uint64_t> PdesEngine::getBreakpointsFs() const {
  return breakpointsFs_;
}

bool PdesEngine::hasBreakpointFs(const uint64_t timeFs) const {
  return breakpointsFs_.contains(timeFs);
}

bool PdesEngine::isNotRunning() const {
  std::shared_lock startStopLock(startStopMutex_);
  return !isRunning_;
}

uint64_t PdesEngine::getLastEventTimeFs() const {
  std::shared_lock startStopLock(startStopMutex_);
  return lastEventTimeFs_;
}

FOLLY_ALWAYS_INLINE bool PdesEngine::consumePauseTrigger() {
  // Atomically consume an explicit pause request: a failed compare_exchange
  // performs no store, so a requestPause() that races in after the compare
  // reads false is not clobbered (it is honored on the next frame, or cleared
  // by run()'s SCOPE_EXIT if the run ends first). Breakpoints are checked only
  // when no explicit pause was pending: an explicit pause deliberately leaves
  // breakpointsFs_ untouched, so a breakpoint at or before the current time
  // survives the paused return and triggers a pause again on the next run()'s
  // first frame (intended: that breakpoint is still set until removed). The
  // caller holds startStopMutex_, so
  // reading lastEventTimeFs_ is safe. breakpointsFs_ itself needs no lock: it
  // is only mutated by the control-plane methods while the engine is stopped,
  // and this read/erase runs on the same run-owning thread between frames, so
  // all access is single-threaded.
  bool expected = true;
  bool shouldPause = pauseRequested_.compare_exchange_strong(expected, false);
  if (!shouldPause) {
    // A single frame can advance lastEventTimeFs_ past several breakpoints at
    // once (large lookahead or closely-packed breakpoints). Consume every
    // breakpoint at or before the current time in one trigger so the caller
    // pauses once here, instead of pausing on later frames at times well past
    // the user's breakpoint values. breakpointsFs_ is sorted, so erase the
    // whole prefix up to the first breakpoint still in the future.
    const auto firstFuture = breakpointsFs_.upper_bound(lastEventTimeFs_);
    if (firstFuture != breakpointsFs_.begin()) {
      breakpointsFs_.erase(breakpointsFs_.begin(), firstFuture);
      shouldPause = true;
    }
  }
  return shouldPause;
}

FOLLY_ALWAYS_INLINE PdesEngine::PostFrameAction PdesEngine::handlePostFrame() {
  std::unique_lock startStopLock(startStopMutex_);
  if (isStopping_) {
    return PostFrameAction::STOPPED;
  }
  return consumePauseTrigger() ? PostFrameAction::PAUSED
                               : PostFrameAction::CONTINUE;
}

bool PdesEngine::stop() {
  std::unique_lock startStopLock(startStopMutex_);
  if (isRunning_) {
    isStopping_ = true;
    return true;
  }
  return false;
}

uint64_t PdesEngine::getLookaheadTimeFs() const {
  return lookaheadTimeFs_;
}

void PdesEngine::throwNotAWorker() {
  throw std::runtime_error(
      "This thread is not part of the PDES thread pool. During a run, only "
      "an event on this engine may schedule events.");
}

void PdesEngine::throwNotTheRunningContext(const SimulationContext& context) {
  throw std::invalid_argument(
      fmt::format(
          "A local scheduling call (scheduleAfter, schedule or scheduleNow) "
          "named context {}, which the calling worker is not running; during a "
          "run it schedules only on the running context, so use scheduleRemote "
          "to schedule on another context",
          context.nameWithPtr()));
}

void PdesEngine::throwDueBeforeTheFrameEnd(
    const SimulationContext& context,
    const uint64_t timeFs) const {
  throw std::runtime_error(
      fmt::format(
          "Cannot schedule a remote event before the end of the current "
          "frame: the event for context {} is due at {} fs, and the frame ends "
          "at {} fs",
          context.nameWithPtr(),
          timeFs,
          nextFrameTimeFs_));
}

void PdesEngine::setLookaheadTimeFs(const uint64_t lookaheadTimeFs) {
  if (lookaheadTimeFs == 0) {
    throw std::invalid_argument("Lookahead time must be a positive value.");
  }
  std::unique_lock startStopLock(startStopMutex_);
  if (isRunning_) {
    throw std::runtime_error(
        "Cannot change lookahead time if simulation is running.");
  }
  lookaheadTimeFs_ = lookaheadTimeFs;
}

uint64_t PdesEngine::getEventCount() const {
  uint64_t events = 0;
  for (const detail::Outbox& outbox : outboxes_) {
    events += outbox.events.size();
  }
  for (const auto& thread : threadPool_) {
    auto ctxs = thread->contexts.rlock();
    for (const auto& ctx : *ctxs) {
      events += ctx->pendingEventCount();
    }
  }
  return events;
}

uint64_t PdesEngine::getEventsExecuted() const {
  uint64_t events = 0;
  for (const auto& thread : threadPool_) {
    events += thread->eventsExecuted;
  }
  return events;
}

void PdesEngine::registerContext(SimulationContext* context) {
  std::unique_lock constructionLock(threadIdConstructMutex_);
  XCHECK_EQ(context->engineId.load(std::memory_order_relaxed), 0u)
      << fmt::format("Context {} is already registered", context->name);
  const size_t threadId = nextContextId_++ % threadPool_.size();
  // Workers run each frame from snapshots of these lists, taken between
  // frames. A context that an event registers runs from the next frame on,
  // after the end barrier has published the writes below.
  threadPool_.at(threadId)->contexts.wlock()->emplace_back(context);
  context->assignedThreadIdx = threadId;
  // A local event counts its delay from its context's clock. The engine sets
  // every registered context's clock after each frame and when a run stops,
  // so a context registered later starts from the engine's time too.
  context->currentTimeFs.store(lastEventTimeFs_, std::memory_order_relaxed);
  context->engineId.store(engineId_, std::memory_order_relaxed);
}

void PdesEngine::runFrame(uint64_t const durationFs) {
  if (durationFs == 0) {
    throw std::invalid_argument("Cannot run durations that are non-positive.");
  }
  if (durationFs > lookaheadTimeFs_) {
    throw std::invalid_argument(
        "Cannot run longer than lookahead time in one shot.");
  }
  if (std::numeric_limits<uint64_t>::max() - durationFs <= nextFrameTimeFs_) {
    throw std::runtime_error(
        "Time overflow, cannot run simulation any further.");
  }
  nextFrameTimeFs_ += durationFs;
  // Run all worker threads for one round.
  // NOTE: Wrapping function call in void() to silence nodiscard warning.
  void(startSyncPointPtr_->arrive());
  // Wait until all threads finish.
  endSyncPointPtr_->arriveAndWait();
  // The workers now move this frame's events into their contexts' queues while
  // this thread carries on. Until the next frame starts, it must not read or
  // change the queues, the outboxes or the snapshots.
  isQueueFillPending_ = true;
  pendingEventsAfterFrame_ = std::transform_reduce(
      threadPool_.begin(),
      threadPool_.end(),
      uint64_t{0},
      std::plus<>(),
      [](const auto& thread) { return thread->pendingEventsAtFrameEnd; });

  // Move `lastEventTimeFs_` to the latest event this frame ran, if that is
  // later, and set every context's clock to it. `nextFrameTimeFs_` does not
  // change: the next frame starts at the end of this one.
  {
    std::unique_lock startStopLock(startStopMutex_);
    uint64_t finishTimeFs = lastEventTimeFs_;
    for (const auto& thread : threadPool_) {
      finishTimeFs = std::max(finishTimeFs, thread->lastEventTimeFs);
    }

    for (const auto& thread : threadPool_) {
      const auto ctxs = thread->contexts.rlock();
      for (auto* ctx : *ctxs) {
        ctx->currentTimeFs.store(finishTimeFs, std::memory_order_relaxed);
      }
    }

    lastEventTimeFs_ = finishTimeFs;
  }

  // Workers catch each context's exception separately and carry on with their
  // other contexts, and contexts do not affect each other within a frame, so
  // every context that throws queues the same first exception whatever the
  // thread count or which thread runs it. An exception from filling the queues
  // after the previous frame is reported with this frame's.
  rethrowQueuedExceptions();

  // With work sharing, idle workers already run busy workers' contexts within
  // every frame, so the CPU time of each worker's own contexts does not set
  // the length of a frame, and moving contexts between workers costs cache
  // locality. Rebalancing moves contexts between workers, so it waits until
  // the workers have filled their queues, and then takes their snapshots
  // again.
  if (!useWorkSharing_ && threadPool_.size() > 1 && shouldRebalance()) {
    waitForQueueFill();
    rebalanceContexts();
    prepareFrameOnMainThread();
  }
}

std::vector<detail::ExceptionTrace> PdesEngine::takeQueuedExceptions() {
  std::vector<detail::ExceptionTrace> traces;
  while (!exceptionBacklog_.empty()) {
    traces.emplace_back(exceptionBacklog_.dequeue());
  }
  std::stable_sort(
      traces.begin(), traces.end(), [](const auto& a, const auto& b) {
        return a.eventKey < b.eventKey;
      });
  return traces;
}

void PdesEngine::rethrowQueuedExceptions() {
  // Every queued exception is taken, so none is left to surface from a later
  // run(), and the one from the earliest event in simulation order is
  // rethrown.
  const std::vector<detail::ExceptionTrace> traces = takeQueuedExceptions();
  if (traces.empty()) {
    return;
  }
  for (size_t i = 1; i < traces.size(); ++i) {
    XLOGF(
        ERR,
        "Last frame's exception {} of {} is not rethrown: {}. Exception "
        "stack trace from running callback: \n{}",
        i + 1,
        traces.size(),
        folly::exceptionStr(traces[i].exceptionPtr),
        traces[i].stackTrace);
  }
  XLOGF(
      ERR,
      "Last frame generated {} exceptions, rethrowing the earliest one: {}. "
      "Exception stack trace from running callback: \n{}",
      traces.size(),
      folly::exceptionStr(traces.front().exceptionPtr),
      traces.front().stackTrace);
  std::rethrow_exception(traces.front().exceptionPtr);
}

void PdesEngine::prepareFrameOnMainThread() {
  // The workers wait at the start barrier, so this thread is the only one
  // touching the outboxes, the queues and the snapshots.
  XDCHECK(!isQueueFillPending_);
  // The outboxes still hold events only if a worker failed to fill its queues.
  for (detail::Outbox& outbox : outboxes_) {
    queueNewEvents(outbox.events);
  }
  for (const auto& thread : threadPool_) {
    thread->frameContexts = *thread->contexts.rlock();
    thread->nextClaim.store(0, std::memory_order_relaxed);
  }
}

void PdesEngine::waitForQueueFill() noexcept {
  if (!isQueueFillPending_) {
    return;
  }
  // In a sync-only frame each worker queues its fill exception, if any, and
  // arrives at the end barrier as soon as it starts the frame, which it does
  // only after filling its queues.
  isSyncOnlyFrame_ = true;
  void(startSyncPointPtr_->arrive());
  endSyncPointPtr_->arriveAndWait();
  isSyncOnlyFrame_ = false;
  isQueueFillPending_ = false;
}

void PdesEngine::queueWorkerException(
    const detail::WorkerThread& worker,
    RawEvent*& event) noexcept {
  exceptionBacklog_.enqueue(
      detail::ExceptionTrace(
          /* stackTrace= */ getCurrentExceptionStackTrace(),
          /* exceptionPtr= */ std::current_exception(),
          /* eventKey= */
          event ? std::tuple{event->timeFs, event->sortId, worker.threadId}
                : std::tuple{kNoEventKey, kNoEventKey, worker.threadId}));
  // Recycle rather than free the event that threw: a handle to it may outlive
  // this frame and still reads its version, so the event must stay allocated.
  if (event) {
    EventPool::get().push(event);
  }
}

void PdesEngine::queueNewEvents(std::vector<RawEvent*>& events) {
  // Events of other workers are rarely in this worker's cache. Loading a few
  // ahead keeps several of those loads in flight instead of one at a time.
  constexpr std::ptrdiff_t kPrefetchDistance = 8;
  // `next` moves past each event before it is queued, and the guard erases
  // every event before `next` on any exit, so an event whose queueing runs out
  // of memory never stays here for a later drain or a destructor to queue or
  // free a second time.
  auto next = events.begin();
  SCOPE_EXIT {
    events.erase(events.begin(), next);
  };
  while (next != events.end()) {
    if (events.end() - next > kPrefetchDistance) {
      RawEvent::prefetch(next[kPrefetchDistance]);
    }
    RawEvent* const event = *next++;
    event->context->eventQ_.push(event);
  }
}

void PdesEngine::drainOutboxesTo(const size_t destination) {
  for (size_t producer = 0; producer < numThreads_; ++producer) {
    queueNewEvents(outboxes_[outboxIndex(producer, destination)].events);
  }
}

void PdesEngine::fillQueuesForNextFrame(detail::WorkerThread& worker) noexcept {
  try {
    drainOutboxesTo(worker.threadId);
    // An event in the next frame may register a new context, so the worker
    // runs from a snapshot of the list. Assigning keeps the capacity, so
    // taking it stops allocating once it fits.
    worker.frameContexts = *worker.contexts.rlock();
  } catch (...) {
    worker.fillFailure.emplace(
        /* stackTrace= */ getCurrentExceptionStackTrace(),
        /* exceptionPtr= */ std::current_exception(),
        /* eventKey= */ std::tuple{kNoEventKey, kNoEventKey, worker.threadId});
    worker.frameContexts.clear();
  }
  worker.nextClaim.store(0, std::memory_order_relaxed);
}

void PdesEngine::runContextFrame(
    detail::WorkerThread& worker,
    SimulationContext* const context,
    const size_t ownerThreadId) noexcept {
  RawEvent* event{nullptr};
  try {
    auto& eventQ = context->eventQ_;
    auto const timerStart = getTime();
    // Safety check that rebalancing worked and that no worker lists a context
    // assigned to another worker: with work sharing, a context listed by two
    // workers would run on two threads at once.
    if (contextToThreadNum(context) != ownerThreadId) {
      throw std::runtime_error(
          fmt::format(
              "Context {} is on the wrong thread: {} != {}",
              context->nameWithPtr(),
              contextToThreadNum(context),
              ownerThreadId));
    }
    context->runningThreadIdx_.store(
        worker.threadId, std::memory_order_relaxed);
    if (UNLIKELY(eventQ.shouldCompact())) {
      eventQ.compact(
          [](RawEvent* cancelled) { EventPool::get().push(cancelled); });
    }
    // Execute all events that fall within time range.
    for (;;) {
      // If no events, we end this frame.
      if (eventQ.empty() || (eventQ.frontTimeFs() >= nextFrameTimeFs_)) {
        break;
      }
      event = eventQ.popFront();
      // The new front event usually runs next, and the callback of the event
      // popped above takes far longer than a load from memory, so the load
      // completes first.
      eventQ.prefetchFront();
      if (event->cancelled) {
        EventPool::get().push(event);
        continue;
      }
      if (event->context != context) {
        // Safety check to ensure rebalancing worked correctly
        throw std::runtime_error(
            fmt::format(
                "Event context {} does not match PQ context {}",
                event->context->nameWithPtr(),
                context->nameWithPtr()));
      }
      if (context->currentTimeFs > event->timeFs) {
        // If this is happening, it is likely because you are scheduling
        // events on other contexts that are supposed to run before lookahead
        // time. Try reducing the lookahead time or make sure you enforce it
        // correctly.
        throw std::runtime_error(
            fmt::format(
                "Causality Paradox: Cannot execute an event at time {} "
                "in the past relative to current time {} for context {}.",
                event->timeFs,
                context->currentTimeFs.load(),
                event->context->nameWithPtr()));
      }

      // Only this thread writes the clock during a frame; other threads
      // sample it, and the frame barriers order everything else, so the store
      // needs no fence.
      context->currentTimeFs.store(event->timeFs, std::memory_order_relaxed);
      worker.lastEventTimeFs = std::max(event->timeFs, worker.lastEventTimeFs);
      event->func();
      worker.eventsExecuted++;
      EventPool::get().push(event);
    }
    auto const timerEnd = getTime();
    auto const timeSpentNs =
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            timerEnd - timerStart)
            .count();
    context->cpuTimeSpentNs += timeSpentNs;
  } catch (...) {
    queueWorkerException(worker, event);
  }
  // After queueWorkerException(), which destroys the callback of the event
  // that threw: a destructor it runs may still cancel this context's events.
  context->runningThreadIdx_.store(
      SimulationContext::kNoThread, std::memory_order_relaxed);
}

void PdesEngine::runOwnContexts(detail::WorkerThread& worker) noexcept {
  // A context's exception ends only that context's frame: the worker still
  // runs its other contexts, so each one that throws is reported.
  for (auto* const context : worker.frameContexts) {
    runContextFrame(worker, context, worker.threadId);
    // Remote events wait in outboxes until the frame ends, so the context's
    // queue does not change again until then.
    worker.pendingEventsAtFrameEnd += context->pendingEventCount();
  }
}

void PdesEngine::runSharedContexts(detail::WorkerThread& worker) noexcept {
  // The start barrier publishes every snapshot, its reset index, and every
  // event the workers moved into their contexts' queues before it. The end
  // barrier keeps the snapshots unchanged until every claim of this frame is
  // done.
  const size_t numWorkers = threadPool_.size();
  for (size_t offset = 0; offset < numWorkers; ++offset) {
    detail::WorkerThread& owner =
        *threadPool_[(worker.threadId + offset) % numWorkers];
    const std::vector<SimulationContext*>& contexts = owner.frameContexts;
    for (size_t index = owner.nextClaim.fetch_add(1, std::memory_order_relaxed);
         index < contexts.size();
         index = owner.nextClaim.fetch_add(1, std::memory_order_relaxed)) {
      SimulationContext* const context = contexts[index];
      runContextFrame(worker, context, owner.threadId);
      worker.pendingEventsAtFrameEnd += context->pendingEventCount();
    }
  }
}

void PdesEngine::createThreadPool() {
  threadPool_.reserve(numThreads_);
  for (size_t i = 0; i < numThreads_; ++i) {
    auto worker = std::make_unique<detail::WorkerThread>();
    worker->threadId = threadPool_.size();
    worker->threadPtr =
        std::make_unique<std::jthread>([workerPtr = worker.get(), this]() {
          CurrentWorker::set(engineId_, workerPtr->threadId);
          for (;;) {
            // Wait for the main thread to signal run.
            startSyncPointPtr_->arriveAndWait();

            // Terminate the execution if signaled by destructor.
            if (nextFrameTimeFs_ == kTerminationFs) {
              break;
            }

            // The main thread takes this frame's exceptions only after its end
            // barrier, so the exception from filling this worker's queues after
            // the previous frame is reported with them, whatever the thread
            // timing.
            if (workerPtr->fillFailure.has_value()) {
              exceptionBacklog_.enqueue(std::move(*workerPtr->fillFailure));
              workerPtr->fillFailure.reset();
            }
            if (isSyncOnlyFrame_) {
              void(endSyncPointPtr_->arrive());
              continue;
            }

            workerPtr->pendingEventsAtFrameEnd = 0;
            if (useWorkSharing_) {
              runSharedContexts(*workerPtr);
            } else {
              runOwnContexts(*workerPtr);
            }

            // Waits until every worker has finished the frame, so no worker
            // still appends to an outbox of this worker's contexts while it
            // drains them.
            endSyncPointPtr_->arriveAndWait();
            fillQueuesForNextFrame(*workerPtr);
          }
        });
    threadPool_.emplace_back(std::move(worker));
  }
}

void PdesEngine::rebalanceContexts() {
  if (!shouldRebalance()) {
    return;
  }
  lastRebalanceTime_ = getTime();

  // Sort contexts by time spent in decreasing order
  std::priority_queue<std::tuple<int64_t /*time (ns)*/, SimulationContext*>>
      ctxTimes;
  std::vector<SimulationContext*> contexts;
  for (const auto& thread : threadPool_) {
    auto ctxs = thread->contexts.wlock();
    for (const auto& ctx : *ctxs) {
      contexts.emplace_back(ctx);
      ctxTimes.emplace(ctx->cpuTimeSpentNs, ctx);
    }
    ctxs->clear();
  }

  // If flag is not set, reset the time spent per context to 0. We've already
  // saved it in the priority queue for sorting, so we don't need it in the
  // SimulationContext anymore
  if (!FLAGS_pdes_integrate_balance) {
    for (auto ctx : contexts) {
      ctx->cpuTimeSpentNs = 0;
    }
  }

  // Keep track of how much time has been assigned to each thread, so far, in
  // decreasing order
  using TT = std::tuple<int64_t, size_t>;
  std::priority_queue<TT, std::vector<TT>, std::greater<TT>> newThreadTimes;
  for (size_t i = 0; i < threadPool_.size(); ++i) {
    // Initialize thread times to 0
    newThreadTimes.emplace(0, i);
  }

  while (!ctxTimes.empty()) {
    // Greedy algorithm: Assign the remaining context with the most time spent
    // to the thread with the least total time spent
    const auto [ctxNs, ctx] = ctxTimes.top();
    ctxTimes.pop();
    auto [threadNs, threadIdx] = newThreadTimes.top();
    newThreadTimes.pop();

    ctx->assignedThreadIdx = threadIdx;

    // Move event queue into new thread
    auto newThread = threadPool_.at(threadIdx).get();
    newThread->contexts.wlock()->emplace_back(ctx);
    threadNs += ctxNs;
    newThreadTimes.emplace(threadNs, threadIdx);
  }

  const double durationSeconds =
      std::chrono::duration<double>(getTime() - lastRebalanceTime_).count();
  XLOGF(DBG0, "Rebalanced contexts in {:0.03f}ms", durationSeconds * 1e3);
}

bool PdesEngine::shouldRebalance() const {
  auto const now = getTime();
  auto const durationSeconds =
      std::chrono::duration<double>(now - lastRebalanceTime_).count();
  if (durationSeconds < FLAGS_pdes_rebalance_seconds) {
    return false;
  }

  double totalNs = 0;
  double maxNs = 0;
  for (const auto& thread : threadPool_) {
    double threadNs = 0;
    auto ctxs = thread->contexts.rlock();
    for (const auto ctx : *ctxs) {
      threadNs += ctx->cpuTimeSpentNs;
    }
    totalNs += threadNs;
    maxNs = std::max(maxNs, threadNs);
  }
  const double avgNs = totalNs / threadPool_.size();

  auto const maxMeanRatio = avgNs > 0 ? maxNs / avgNs : 1;
  if (maxMeanRatio > FLAGS_pdes_rebalance_ratio) {
    XLOGF(DBG0, "Max/Mean Ratio: {:0.02f} -- Rebalancing", maxMeanRatio);
    return true;
  }
  XLOGF(DBG0, "Max/Mean Ratio: {:0.02f} -- Not rebalancing", maxMeanRatio);
  return false;
}

std::vector<double> PdesEngine::getThreadCpuWorkTimes() const {
  std::vector<double> times(threadPool_.size(), 0.0);
  for (size_t t = 0; t < times.size(); ++t) {
    auto ctxs = threadPool_.at(t)->contexts.rlock();
    for (const auto ctx : *ctxs) {
      times[t] += ctx->cpuTimeSpentNs;
    }
  }
  return times;
}

PdesEngine::time_point PdesEngine::getTime() const {
  return std::chrono::steady_clock::now();
}

} // namespace packsim::pdes
