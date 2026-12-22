/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include <folly/Likely.h>
#include <folly/Portability.h>
#include <folly/SharedMutex.h>
#include <folly/Synchronized.h>
#include <folly/concurrency/UnboundedQueue.h>
#include <folly/container/F14Map.h>
#include <folly/lang/Align.h>
#include <folly/logging/xlog.h>
#include <folly/portability/GTestProd.h>
#include <gflags/gflags.h>

#include "packsim/kernel/pdes/CurrentWorker.h"
#include "packsim/kernel/pdes/Event.h"
#include "packsim/kernel/pdes/EventPool.h"
#include "packsim/kernel/pdes/ObjectAllocator.h"
#include "packsim/kernel/pdes/RawEvent.h"
#include "packsim/kernel/pdes/SimulationContext.h"

DECLARE_double(pdes_rebalance_seconds);
DECLARE_double(pdes_rebalance_ratio);
DECLARE_bool(pdes_integrate_balance);
DECLARE_bool(pdes_work_sharing);

namespace packsim::pdes {

namespace detail {

class FrameBarrier;

struct ExceptionTrace {
  std::string stackTrace;
  std::exception_ptr exceptionPtr;
  // Simulation-order key of the exception: the time and sort id of the event
  // that threw (the maximum of both when no event was executing), then the
  // index of the worker thread that caught it.
  std::tuple<uint64_t, uint64_t, size_t> eventKey;

  explicit ExceptionTrace(
      std::string stackTrace,
      std::exception_ptr exceptionPtr,
      std::tuple<uint64_t, uint64_t, size_t> eventKey)
      : stackTrace(std::move(stackTrace)),
        exceptionPtr(std::move(exceptionPtr)),
        eventKey(eventKey) {}
};

// The remote events that one worker sends during a frame to the contexts of
// one receiving worker. The receiving worker may be the sender itself.
// Each outbox has cache lines of its own: during a frame a worker appends to
// the outboxes of its row, and after the frame each worker empties the
// outboxes of its column, so the outboxes next to one belong to other threads.
struct alignas(folly::hardware_destructive_interference_size) Outbox {
  std::vector<RawEvent*> events;
};

struct WorkerThread {
  WorkerThread() = default;

  WorkerThread(const WorkerThread&) = delete;
  WorkerThread(WorkerThread&&) = delete;
  WorkerThread& operator=(const WorkerThread&) = delete;
  WorkerThread& operator=(WorkerThread&&) = delete;

  ~WorkerThread() = default;

  // Thread that will back up this worker.
  std::unique_ptr<std::jthread> threadPtr;

  // Contexts assigned to this worker. The worker moves the remote events sent
  // to them into their queues. Each frame's `frameContexts` is a copy of this
  // list.
  folly::Synchronized<std::vector<SimulationContext*>> contexts;

  // This frame's snapshot of `contexts`, taken before the frame's events
  // start: by this worker after the previous frame ends, or by the main thread
  // before a run's first frame and after a rebalance, while the workers wait.
  // With work sharing, every worker claims entries from it.
  std::vector<SimulationContext*> frameContexts;

  // Index of the current thread in the pool.
  size_t threadId{};

  uint64_t lastEventTimeFs{0};

  uint64_t eventsExecuted{0};

  // The number of events this worker left pending at the end of the frame:
  // the remote events sent by the contexts it ran, which wait in outboxes,
  // plus the events left in those contexts' queues. The main thread adds up
  // these counts. It does not read the queues, because the workers refill
  // them after the frame.
  uint64_t pendingEventsAtFrameEnd{0};

  // The exception thrown while this worker filled its contexts' queues after
  // the previous frame. Only this worker touches it: it moves the exception
  // into the engine's exception queue when the next frame starts, so the main
  // thread reports it with that frame's exceptions, or at the end of the run,
  // whatever the thread timing.
  std::optional<ExceptionTrace> fillFailure;

  // With work sharing, index of the next unclaimed entry of `frameContexts`.
  // Every worker claims from every worker's list, so it is on a cache line of
  // its own, apart from the fields this worker updates for each event.
  alignas(folly::hardware_destructive_interference_size)
      std::atomic<size_t> nextClaim{0};
};
} // namespace detail

/// PDES engine is a general purpose parallel DES engine for all purposes.
/// This PDES engine can schedule events to run on multiple threads by
/// referencing all events based on the context they are associated with.  The
/// user can decide how they associate events to various in memory objects
/// (i.e., contexts) based on their design. For example, whether events are
/// pulled together per node, per pod, per region or per building for a network
/// simulation is user's call. Register each context before scheduling on it.
///
/// There are two ways to schedule an event:
/// - `scheduleAfter` schedules a local event. During a run it accepts only the
///   running context: the context whose events the calling worker is running.
///   The event goes straight into that context's queue, and the call returns
///   a handle that can cancel it.
/// - `scheduleRemote` schedules a remote event on any context, and returns no
///   handle. The caller names the sender, whose clock times the event: during
///   a run, the running context. During a run, the event waits in the calling
///   worker's outbox until the frame ends, so it must be due in a later frame;
///   a delay of at least one lookahead always is.
/// Between runs, both calls put the event straight into its context's queue.
/// Scheduling takes no lock. The run/stop state has its own mutex, taken at
/// frame boundaries and by `stop()` and `getLastEventTimeFs()`.
///
/// Each context is assigned to one worker thread, which receives the remote
/// events scheduled on it. Time advances in frames no longer than the
/// lookahead, so contexts do not affect each other within a frame. With
/// `--pdes_work_sharing`, a worker with none of its own contexts left to start
/// in a frame runs other workers' contexts that have not started. A context's
/// events still run on one thread at a time and in the same order, so results
/// do not depend on which thread runs them.
///
/// NOTE: While `run()` executes, only an event of this engine may schedule, as
/// described above, and it reads the time from its context's clock. The engine
/// throws for a call from a thread outside its pool, for a local call on a
/// context that the calling worker is not running, and for a remote event due
/// before the end of the current frame. Debug builds also abort, during a run
/// or between runs, when the context that would run the event is not
/// registered with this engine. Between runs, use one thread at a time.
/// `stop()`, `requestPause()` and `getLastEventTimeFs()` may be called from
/// any thread.
///
/// Example usage:
///
///   auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
///
///   // Split a network into two cutsets
///   Cutset cutset1; // represents network cutset 1
///   Cutset cutset2; // represents network cutset 2
///
///   pdes.registerContext(&cutset1);
///   pdes.registerContext(&cutset2);
///   pdes.scheduleAfter(&cutset1, /* delayFs= */ 0, [] {});
///   pdes.scheduleAfter(&cutset2, /* delayFs= */ 5, [] {});
///
///   pdes.run(); // Run the chain of events starting from above until finish
///
/// The run function above will block until all events in the system are flushed
/// out. If you want to only run for a specific duration, you can supply that as
/// an argument.
///
/// NOTE: Cutset must derive from SimulationContext to be used as a context.
///
/// NOTE: We assume time to progress in the units of femtoseconds (1e-15 secs).
///
/// NOTE: When scheduling events on any context, make sure the function
/// scheduled on a context only manipulates data/state related to that context.
/// Undefined behavior and hard to debug issues can arise otherwise.
class PdesEngine {
 public:
  /**
   * Create a Parallel DES (PDES) engine to run with cross context latency of at
   * least lookahead time between all contexts.
   *
   * @param  lookaheadTimeFs  Minimum cross context delay; must be positive.
   * @param  numThreads       Number of parallel threads. Use 0 to use all CPUs
   *                          available on this machine.
   */
  explicit PdesEngine(uint64_t lookaheadTimeFs, size_t numThreads = 0);

  PdesEngine(PdesEngine const&) = delete;
  PdesEngine& operator=(PdesEngine const&) = delete;
  PdesEngine(PdesEngine&&) = delete;
  PdesEngine& operator=(PdesEngine&&) = delete;

  virtual ~PdesEngine();

  // Both public scheduling calls take a delay, never an event time, and name
  // the destination. The delay counts from a context's clock: the destination's
  // for a local event, the sender's for a remote one. During a run that clock
  // reads the calling event's time, and between runs every registered
  // context's clock reads the time where the last run stopped, so no event
  // lands before its sender's time. Both check the call before they take
  // `func` and `args`, so a call that throws leaves them with the caller. In
  // debug builds, both abort when the context that runs the event is not
  // registered with this engine.
  /**
   * Schedule a local event on `context`, `delayFs` after `context`'s time.
   * During a run, `context` must be the running context: the one whose events
   * the calling worker is running. To schedule on another context, call
   * scheduleRemote(). Between runs, `context` may be any registered context,
   * and the delay counts from the time the last run stopped.
   *
   * `SimContext` registers itself at construction. Call `registerContext()`
   * explicitly for a bare `SimulationContext` before scheduling on it.
   *
   * @param context  Context that runs the event: during a run, the running
   *                 context.
   * @param delayFs  Delay in femtoseconds.
   * @param func     Function to run for this event.
   * @param args     Arguments passed to the function as rvalues: the event
   *                 runs once, so `func` takes each by value or by `const&`,
   *                 never by non-const reference.
   *
   * @return Handle that can cancel the event until it starts running.
   * @throw std::invalid_argument if called during a run for a context that the
   *        calling worker is not running.
   * @throw std::runtime_error if the event time overflows, or if called during
   *        a run from outside this engine's worker pool.
   */
  template <typename TFunc, typename... TArgs>
  Event scheduleAfter(
      SimulationContext* context,
      const uint64_t delayFs,
      TFunc&& func,
      TArgs&&... args) {
    debugCheckIsRegistered(*context);
    const uint64_t timeFs = eventTimeFs(/* clock= */ *context, delayFs);
    // isRunning_ is read without startStopMutex_, as in scheduleRemote().
    if (LIKELY(isRunning_)) {
      checkIsRunningContext(*context);
    }
    RawEvent& event = makeEvent(
        timeFs,
        *context,
        std::forward<TFunc>(func),
        std::forward<TArgs>(args)...);
    enqueueLocal(event);
    return Event(&event);
  }

  /**
   * Schedule a remote event on any registered context, `delayFs` after
   * `sender`'s time: during a run, the calling event's time; between runs, the
   * time where the last run stopped.
   *
   * During a run, the event waits in the calling worker's outbox until the
   * frame ends, even when `context` is `sender`. So it must be due in a later
   * frame; a delay of at least one lookahead always is. Between runs, it goes
   * straight into `context`'s queue.
   *
   * The engine does not check `sender`. Its clock times the event, and its
   * counter orders the event among those due at the same time, so during a
   * run pass the running context: a sender that another worker is running
   * races with that worker.
   *
   * It returns no handle, so the event cannot be cancelled. A handle may only
   * be used on its event's own context, and the caller usually runs on another
   * one.
   *
   * @param sender   Context whose clock and counter time and order the event:
   *                 during a run, the running context; between runs, any
   *                 registered context.
   * @param context  Context that runs the event.
   * @param delayFs  Delay in femtoseconds.
   * @param func     Function to run for this event.
   * @param args     Arguments passed to the function as rvalues (see
   *                 scheduleAfter()).
   *
   * @throw std::runtime_error if the event time overflows, or if called during
   *        a run from outside this engine's worker pool or for an event due
   *        before the end of the current frame.
   */
  template <typename TFunc, typename... TArgs>
  void scheduleRemote(
      SimulationContext* sender,
      SimulationContext* context,
      const uint64_t delayFs,
      TFunc&& func,
      TArgs&&... args) {
    debugCheckIsRegistered(*context);
    const uint64_t timeFs = eventTimeFs(/* clock= */ *sender, delayFs);
    // isRunning_ is read without startStopMutex_. Only run() changes it,
    // before the first frame and after the workers finish the last one: the
    // frame barriers order those writes with the events that read it, and
    // between runs the caller is the only thread using the engine.
    detail::WorkerThread* producer = nullptr;
    if (LIKELY(isRunning_)) {
      producer = getCurrentThread();
      // The event reaches its context's queue only when the frame ends, and
      // another worker may be advancing that context's clock meanwhile. So
      // compare the event time with the end of the frame, not with that clock.
      if (UNLIKELY(timeFs < nextFrameTimeFs_)) {
        throwDueBeforeTheFrameEnd(*context, timeFs);
      }
    }
    RawEvent& event = makeEvent(
        timeFs,
        *context,
        std::forward<TFunc>(func),
        std::forward<TArgs>(args)...);
    if (LIKELY(producer != nullptr)) {
      enqueueRemote(event, *producer, *sender);
    } else {
      enqueueLocal(event);
    }
  }

  /**
   * Run the engine for the provided duration. If duration is 0 this will run
   * the engine until stop() is called or all events are finished.
   *
   * @param  durationFs  Duration to run in femtoseconds. Default is run until
   *                     all events are done.
   *
   * NOTE: If the duration is 0, this runs until no events left. While if
   * duration is > 0, this runs to reach the requested time regardless of
   * whether there are events or not.
   *
   * NOTE: Calling run when the engine is running has no effect and returns
   * immediately without blocking.
   */
  virtual void run(uint64_t const durationFs = 0);

  /**
   * Stop the engine. Engine will stop after it finishes the current frame. This
   * function is thread-safe and can be called from any context or main thread.
   *
   * NOTE: This puts in a request for engine to stop at the end of current
   * frame. Stopping it NOT immediate.
   *
   * @return True if the engine was running and it was stopped.
   */
  virtual bool stop();

  /**
   * Returns the lookahead time.
   *
   * @return  Lookahead time in femtoseconds.
   */
  virtual uint64_t getLookaheadTimeFs() const;

  /**
   * Set the lookahead time. This is only allowed before the engine is started.
   *
   * @param  lookaheadTimeFs  Minimum cross context delay; must be positive.
   *
   * @throw  std::invalid_argument if `lookaheadTimeFs` is 0.
   * @throw  std::runtime_error if the engine is running.
   */
  virtual void setLookaheadTimeFs(uint64_t lookaheadTimeFs);

  /**
   * Returns the total pending events currently in the system. Call it between
   * runs: during a run, the workers change the queues it counts.
   *
   * @return  Number of pending events.
   */
  virtual uint64_t getEventCount() const;

  /**
   * Assign `context` to a worker, and set its clock to getLastEventTimeFs():
   * where the last run stopped or, during a run, the latest event time of the
   * frames already finished. Call it before scheduling on the context; an
   * event may also call it during a run. The engine advances the clock of
   * every registered context, even an idle one. Register exactly once: a
   * second registration aborts, even on this engine.
   *
   * @param context  Context to assign to one of this engine's workers.
   */
  void registerContext(SimulationContext* context);

  /**
   * For statistics tracking: Returns the total # of events executed by the
   * simulator across all threads up until this point. Not thread safe, in the
   * sense that it's reading non-atomic data from each thread, but calling it
   * while the simulator is running won't result in a crash, just potentially
   * TSAN complaining.
   */
  uint64_t getEventsExecuted() const;

  /**
   * Request the engine to pause at the next frame boundary. The engine will
   * stop after finishing the current frame.
   *
   * NOTE: the request is best-effort, not queued. run() clears it on every
   * exit, so a request that races the tail of an already-exiting run() may be
   * dropped. Do not rely on this to "arm" a pause for a future run(); set the
   * request while the engine is not running, or use a breakpoint.
   */
  void requestPause();

  /**
   * Clear a previously set pause request without resuming the engine.
   */
  void clearPauseRequest();

  /**
   * Add a time-based breakpoint. The engine will pause when simulation time
   * reaches or exceeds this value.
   *
   * NOTE: the breakpoint methods (addBreakpointFs / removeBreakpointFs /
   * clearAllBreakpoints / getBreakpointsFs) are not thread-safe. Unlike
   * requestPause(), they read and mutate breakpointsFs_ (a non-atomic std::set)
   * directly, and the run loop also erases reached breakpoints between frames.
   * Call them only while the engine is not running (see isNotRunning());
   * concurrent access during run() is a data race.
   *
   * @param timeFs  Breakpoint time in femtoseconds.
   */
  void addBreakpointFs(uint64_t timeFs);

  /**
   * Remove a specific breakpoint.
   *
   * @param timeFs  Breakpoint time to remove.
   */
  void removeBreakpointFs(uint64_t timeFs);

  /**
   * Remove all breakpoints.
   */
  void clearAllBreakpoints();

  /**
   * Get all currently set breakpoints.
   *
   * @return  Sorted set of breakpoint times in femtoseconds.
   */
  std::set<uint64_t> getBreakpointsFs() const;

  /**
   * Check whether a breakpoint is set at the given time, without copying the
   * breakpoint set (unlike getBreakpointsFs()). Same not-thread-safe caveat as
   * the other breakpoint methods above.
   *
   * @param timeFs  Breakpoint time in femtoseconds.
   *
   * @return  True if a breakpoint is set at timeFs.
   */
  bool hasBreakpointFs(uint64_t timeFs) const;

  /**
   * Check whether run() is currently executing on the engine. Returns true
   * before run() is first called and after run() returns (whether it completed,
   * was stopped, or returned at a pause/breakpoint); false while run() is on
   * the stack.
   *
   * This deliberately tracks only "is run() executing", not a distinct "paused"
   * state. A controller that pauses the engine queries it only after run()
   * returns, which is exactly when it wants this signal.
   *
   * @return True when run() is not currently executing.
   */
  bool isNotRunning() const;

  /**
   * Returns the time the engine has reached: between runs, where the last run
   * stopped, which is 0 before the first run; during a run, the latest event
   * time of the frames already finished. It reads under startStopMutex_
   * (shared), so any thread may call it, even while the engine runs. An event
   * reads its own time from its context's clock instead.
   *
   * @return Time in femtoseconds.
   */
  uint64_t getLastEventTimeFs() const;

  /**
   * Print, for each worker thread, the minimum, maximum and sum of its
   * contexts' CPU times, then a cross-thread summary, to stdout when
   * `--pdes_print_cpu_load` is set. It reads every registered context, so call
   * it while they are all alive and the engine is not running. The destructor
   * does not call it, because owners often destroy their contexts before the
   * engine.
   */
  void printExitStats() const;

 private:
  /**
   * Returns the time of an event scheduled `delayFs` after `clock`'s time.
   *
   * @param clock    Context whose time the delay counts from.
   * @param delayFs  Delay in femtoseconds.
   *
   * @return The event time in femtoseconds.
   * @throw std::runtime_error if the event time overflows.
   */
  static uint64_t eventTimeFs(
      const SimulationContext& clock,
      const uint64_t delayFs) {
    const uint64_t nowFs = clock.nowFs();
    const uint64_t timeFs = nowFs + delayFs;
    if (timeFs < nowFs) {
      throw std::runtime_error("Time overflow, cannot schedule the event.");
    }
    return timeFs;
  }

  /**
   * Take an event from the pool and set it up to run `func` with `args` on
   * `context` at `timeFs`.
   *
   * @param timeFs   Event time in femtoseconds.
   * @param context  Context that runs the event.
   * @param func     Function to run for this event.
   * @param args     Arguments passed to the function.
   *
   * @return The event, not yet queued.
   */
  template <typename TFunc, typename... TArgs>
  static RawEvent& makeEvent(
      const uint64_t timeFs,
      SimulationContext& context,
      TFunc&& func,
      TArgs&&... args) {
    RawEvent& event = *EventPool::get().pop();
    event.timeFs = timeFs;
    event.context = &context;
    setEventFunc(
        event, std::forward<TFunc>(func), std::forward<TArgs>(args)...);
    return event;
  }

  /**
   * Returns the index of the calling thread in this engine's pool.
   *
   * @return The index.
   * @throw std::runtime_error if the calling thread is not one of this
   *        engine's workers.
   */
  size_t currentThreadIdx() const {
    if (UNLIKELY(CurrentWorker::engineId() != engineId_)) {
      throwNotAWorker();
    }
    return CurrentWorker::threadIdx();
  }

  /**
   * In debug builds, abort unless `context` is registered with this engine.
   * The engine never runs a context registered with no engine, and the queue
   * and outbox column of another engine's context belong to that engine's
   * workers. Other builds do not check.
   *
   * @param context  The context that would run the event.
   */
  void debugCheckIsRegistered(const SimulationContext& context) const {
    XDCHECK_EQ(context.engineId.load(std::memory_order_relaxed), engineId_)
        << "Context " << context.name << " is not registered with this engine";
  }

  /**
   * Check that the calling thread is the worker running `context`, as a local
   * scheduling call during a run requires.
   *
   * @param context  The context the call names.
   *
   * @throw std::runtime_error if the calling thread is not one of this
   *        engine's workers.
   * @throw std::invalid_argument if the calling worker is not running
   *        `context`.
   */
  void checkIsRunningContext(const SimulationContext& context) const {
    const size_t threadIdx = currentThreadIdx();
    if (UNLIKELY(
            context.runningThreadIdx_.load(std::memory_order_relaxed) !=
            threadIdx)) {
      throwNotTheRunningContext(context);
    }
  }

  /**
   * Throw the error for a scheduling call made during a run from a thread
   * outside this engine's worker pool.
   *
   * @throw std::runtime_error always.
   */
  [[noreturn]] static void throwNotAWorker();

  /**
   * Throw the error for a local scheduling call (scheduleAfter()) made during
   * a run for a context that the calling worker is not running.
   *
   * @param context  The context the call named.
   *
   * @throw std::invalid_argument always.
   */
  [[noreturn]] static void throwNotTheRunningContext(
      const SimulationContext& context);

  /**
   * Throw the error for a remote event, sent during a run, that would be due
   * before the end of the current frame.
   *
   * @param context  The context the event was for.
   * @param timeFs   The event's time in femtoseconds.
   *
   * @throw std::runtime_error always.
   */
  [[noreturn]] void throwDueBeforeTheFrameEnd(
      const SimulationContext& context,
      uint64_t timeFs) const;

  /**
   * Queue `event` directly on its context, ordered among that context's own
   * events. During a frame only the running context writes its own queue;
   * between runs the workers wait at the start barrier, so the caller may
   * write any context's queue.
   *
   * @param event  Event to queue, with its time, context and function set.
   */
  static void enqueueLocal(RawEvent& event) {
    SimulationContext& context = *event.context;
    event.setSortId(context.ctxIdx, context.nextEventId++);
    context.eventQ_.push(&event);
  }

  /**
   * Send `event` through the outbox from `producer` to the worker the event's
   * context is assigned to. Every remote event sent during a run takes this
   * path, even when the two workers are the same or the event's context is
   * `sender`.
   *
   * @param event     Event to send, with its time, context and function set.
   * @param producer  The calling worker, which alone appends to its outboxes.
   * @param sender    Context whose counter orders the event.
   */
  void enqueueRemote(
      RawEvent& event,
      detail::WorkerThread& producer,
      SimulationContext& sender) {
    event.setSortId(sender.ctxIdx, sender.nextEventId++);
    outboxes_[outboxIndex(producer.threadId, contextToThreadNum(event.context))]
        .events.emplace_back(&event);
    ++producer.pendingEventsAtFrameEnd;
  }

 protected:
  /**
   * Return the worker that `context` is assigned to. Scheduling never assigns
   * a worker: `registerContext()` does, and `rebalanceContexts()` may move the
   * context to another worker between frames.
   *
   * @param context  Context registered with this engine.
   *
   * @return Index of the worker that receives the context's incoming events.
   */
  static size_t contextToThreadNum(const SimulationContext* context) {
    return context->assignedThreadIdx;
  }

  /**
   * Get the worker that the calling thread is.
   *
   * @return  That worker; never null.
   *
   * @throw std::runtime_error if the calling thread is not one of this
   *        engine's workers.
   */
  detail::WorkerThread* getCurrentThread() const {
    return threadPool_[currentThreadIdx()].get();
  }

  /**
   * Run the simulation for one frame. Afterwards `pendingEventsAfterFrame_`
   * holds the number of events still pending, and the workers may still be
   * moving the frame's events into their contexts' queues: call
   * waitForQueueFill() before reading the queues.
   *
   * @param  durationFs  Duration (in Femtoseconds) to run for which must
   *                     be <= lookahead time.
   */
  virtual void runFrame(uint64_t const durationFs);

  /**
   * Take every exception the workers queued, earliest in simulation order
   * first. An exception from filling the queues sorts after every event
   * exception. Call it only while no worker runs a frame.
   *
   * @return  The exceptions; empty if there are none.
   */
  [[nodiscard]] std::vector<detail::ExceptionTrace> takeQueuedExceptions();

  /**
   * Take the exceptions as takeQueuedExceptions() does, log all but the
   * earliest, and rethrow the earliest. Does nothing if there are none.
   *
   * @throw  The earliest queued exception, if any.
   */
  void rethrowQueuedExceptions();

  /**
   * Prepare every worker's part of the next frame on this thread while the
   * workers wait: recover any events left in the outboxes, take every
   * worker's snapshot and reset its claim index. Call it before a run's
   * first frame and after a rebalance.
   */
  void prepareFrameOnMainThread();

  /**
   * Wait until every worker has moved the last frame's events into its
   * contexts' queues and queued any exception from doing so. Does nothing if
   * no frame ran since the last wait.
   */
  void waitForQueueFill() noexcept;

  /**
   * Creates a pool of threads ready to go at a signal from main thread. These
   * threads execute a subset of events each based on the context each event is
   * associated with. A context's events in one frame all run on one thread,
   * and the frame barriers order the frames, so a context's events never run
   * concurrently, which makes things thread-safe by construction.
   *
   * NOTE: Please make sure functions scheduled to run in any context manipulate
   * data only in that context. Otherwise, undefined behavior or race conditions
   * might appear.
   */
  virtual void createThreadPool();

  /**
   * Rebalance contexts among threads. Uses a greedy algorithm. Call it only
   * while the workers wait at the start barrier. runFrame() calls it only
   * without work sharing.
   */
  void rebalanceContexts();

  /**
   * Queue the exception being handled for run() to rethrow, keyed by the event
   * that threw, and recycle that event. Call it only from a catch block on a
   * worker thread. A failure while recording the exception (out of memory) has
   * nowhere to be reported, so it terminates the process.
   *
   * @param worker  The worker thread that caught the exception.
   * @param event   The event that was executing, or nullptr when none was;
   *                cleared once the event is back in the pool.
   */
  void queueWorkerException(
      const detail::WorkerThread& worker,
      RawEvent*& event) noexcept;

  /**
   * Helper function to determine whether we _should_ rebalance among threads
   */
  bool shouldRebalance() const;

  /**
   * Sums, for each worker, the `cpuTimeSpentNs` of the contexts assigned to
   * it, whichever worker ran them.
   *
   * @return  The sum for each worker, in nanoseconds, indexed by worker.
   */
  std::vector<double> getThreadCpuWorkTimes() const;

  using time_point = std::chrono::steady_clock::time_point;
  virtual time_point getTime() const;

 private:
  /**
   * Store in `event` the call of `func` with `args`. A `func` of the event's
   * own function type, moved in without arguments, is stored as it is: a
   * wrapper around it would not fit the function's inline storage and would
   * take a heap allocation.
   *
   * Otherwise the call is a C++20 pack init-capture, not std::bind. The one
   * behavioural difference is that bind unwraps a std::reference_wrapper
   * before the call while this passes it through; every callee takes a
   * concrete reference, which the wrapper converts to implicitly. An event
   * runs at most once -- a worker pops it, runs `func` and recycles it -- so
   * the stored arguments are passed on as rvalues: a callee that takes one by
   * value, such as a `PacketPtr` sink, takes it over instead of copying it.
   *
   * @param  event  Event whose function this sets.
   * @param  func   Callable the event runs.
   * @param  args   Arguments the event passes to `func`.
   */
  template <typename TFunc, typename... TArgs>
  static void setEventFunc(RawEvent& event, TFunc&& func, TArgs&&... args) {
    if constexpr (
        sizeof...(TArgs) == 0 &&
        std::is_same_v<TFunc, decltype(RawEvent::func)>) {
      event.func = std::forward<TFunc>(func);
    } else {
      event.func = [f = std::forward<TFunc>(func),
                    ... a = std::forward<TArgs>(args)]() mutable {
        std::invoke(f, std::move(a)...);
      };
    }
  }

  /**
   * Move the outbox's events into their contexts' queues. If queueing one
   * throws, `events` keeps only the events after it.
   *
   * @param events  Events to move; none is in a context's queue.
   */
  static void queueNewEvents(std::vector<RawEvent*>& events);

  /**
   * Move the events every worker sent to the contexts of worker `destination`
   * in the last frame into their queues. Call it on worker `destination` after
   * every worker has reached the frame's end barrier.
   *
   * @param destination  Index of the worker whose contexts the events are for.
   */
  void drainOutboxesTo(size_t destination);

  /**
   * After a frame, on `worker`: move the events sent to its contexts into their
   * queues, take its snapshot for the next frame and reset its claim index. An
   * exception is kept in `worker.fillFailure` for run() to rethrow, and leaves
   * the snapshot empty. A failure while recording the exception (out of
   * memory) has nowhere to be reported, so it terminates the process.
   *
   * @param worker  Worker whose contexts to prepare; no thread runs them until
   *                the next frame.
   */
  void fillQueuesForNextFrame(detail::WorkerThread& worker) noexcept;

  /**
   * Run `context`'s events of the current frame on `worker`. An exception from
   * an event ends this context's frame only: it is queued for `run()` to
   * rethrow.
   *
   * @param worker         Worker that runs the context.
   * @param context        Context to run; no other worker runs it in this
   *                       frame.
   * @param ownerThreadId  Index of the worker whose frame snapshot listed
   *                       `context`, which the context must be assigned to.
   */
  void runContextFrame(
      detail::WorkerThread& worker,
      SimulationContext* context,
      size_t ownerThreadId) noexcept;

  /**
   * Run the current frame of every context in `worker.frameContexts`.
   * `worker.pendingEventsAtFrameEnd` counts the events left in their queues.
   *
   * @param worker  Worker whose frame snapshot to run.
   */
  void runOwnContexts(detail::WorkerThread& worker) noexcept;

  /**
   * Claim and run unstarted contexts of the current frame with work sharing,
   * from `worker`'s snapshot first and then from the other workers', until
   * none is left. Every queue already holds all of its events for the frame.
   * `worker.pendingEventsAtFrameEnd` counts the events left in the queues of
   * the contexts it runs.
   *
   * @param worker  Worker that runs the contexts it claims.
   */
  void runSharedContexts(detail::WorkerThread& worker) noexcept;

  // Index in `outboxes_` of the events worker `producer` sends to the contexts
  // of worker `destination`.
  size_t outboxIndex(size_t producer, size_t destination) const {
    return producer * numThreads_ + destination;
  }

  // Returns true if the engine should pause between frames (an explicit pause
  // request or a reached breakpoint) and consumes that trigger. The caller must
  // hold startStopMutex_ (this reads lastEventTimeFs_); it does not touch the
  // lock itself, so the caller manages it via RAII.
  FOLLY_ALWAYS_INLINE bool consumePauseTrigger();

  // Result of the per-frame pause/stop check shared by both run() loops.
  enum class PostFrameAction { CONTINUE, PAUSED, STOPPED };

  // Shared post-frame bookkeeping: under startStopMutex_, checks for a stop
  // request and then consumePauseTrigger(). Returns what the run loop should do
  // next. It may run while the workers still fill their queues after
  // runFrame(), so it reads only the stop and pause state.
  FOLLY_ALWAYS_INLINE PostFrameAction handlePostFrame();

  // Frame time the destructor sets to release the worker threads. `runFrame`
  // refuses to advance frame time this far, so no real frame reaches it.
  static constexpr uint64_t kTerminationFs = UINT64_MAX;

  // Identifies this engine in `SimulationContext::engineId`; unique for the
  // life of the process.
  const uint64_t engineId_;

  uint64_t lookaheadTimeFs_;
  const size_t numThreads_;

  // Whether idle workers run other workers' unstarted contexts within a frame:
  // `--pdes_work_sharing`, read when the engine is built, with more than one
  // worker thread.
  const bool useWorkSharing_;

  // Every thread waits at the end barrier, and the workers then move the
  // frame's events into their contexts' queues before arriving at the next
  // start barrier. Every queue is therefore complete when the next frame
  // starts, before any worker claims a context.
  const std::unique_ptr<detail::FrameBarrier> startSyncPointPtr_;
  const std::unique_ptr<detail::FrameBarrier> endSyncPointPtr_;

  // Set by the main thread for a frame that runs nothing: each worker only
  // queues its fill exception, if any, and arrives at the end barrier, which
  // tells the main thread that it has filled its queues. See
  // waitForQueueFill().
  bool isSyncOnlyFrame_ = false;

  // Whether the workers may still be filling their queues after the last
  // frame. Only the main thread reads and writes it.
  bool isQueueFillPending_ = false;

  // Events pending after the last frame, which runFrame() sets for the run
  // loop.
  uint64_t pendingEventsAfterFrame_ = 0;

  // Serializes registerContext().
  std::mutex threadIdConstructMutex_;
  size_t nextContextId_ = 0;

  std::vector<std::unique_ptr<detail::WorkerThread>> threadPool_;

  // The remote events that workers send during a frame. There is one outbox
  // for each pair of sending and receiving worker, including a worker paired
  // with itself (see outboxIndex()). During a frame, a worker appends only to
  // the outboxes it sends through. After every worker reaches the end barrier,
  // each worker moves the events sent to its contexts into their queues,
  // before the next frame starts. No thread appends to an outbox while another
  // empties it, so one set of outboxes is enough.
  std::vector<detail::Outbox> outboxes_;

  // Start of the next frame. `runFrame()` advances it to the end of the frame
  // it starts, and `run()` sets it to `lastEventTimeFs_` when it returns, so
  // the next run's first frame starts at the time the engine has reached. Only
  // the thread that drives the engine writes it, and never during a frame.
  uint64_t nextFrameTimeFs_ = 0;

  // Variables for tracking calls to start/stop methods.
  mutable folly::SharedMutex startStopMutex_;
  bool isRunning_ = false;
  bool isStopping_ = false;
  uint64_t lastEventTimeFs_ = 0;

  // Atomic queue to hold exceptions thrown by worker threads until
  // we sync with main thread.
  // NOTE: This helps avoid crashing the process since uncaptured exceptions
  // in worker threads leads to std::terminate() being called on all threads
  // causing all kinds of undefined behavior such as null deref etc.
  folly::UnboundedQueue<
      detail::ExceptionTrace,
      /* SingleProducer= */ false,
      /* SingleConsumer= */ true,
      /* MayBlock= */ false>
      exceptionBacklog_;

  std::chrono::steady_clock::time_point lastRebalanceTime_;

  // Pause/breakpoint support, for stepping a run. breakpointsFs_ is not
  // mutex-guarded: it is mutated only by the control-plane methods while the
  // engine is stopped, and read by the run loop on the same thread between
  // frames, so all access is single-threaded. pauseRequested_ is atomic because
  // requestPause() may be called asynchronously while run() executes, from
  // another thread or from a signal handler on the same thread.
  std::atomic<bool> pauseRequested_{false};
  std::set<uint64_t> breakpointsFs_;

  // ========= Friend tests =========
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, PdesEngineRingTransmissionModel);
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, PdesEngineNumThreads);
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, PdesEngineAlreadyRunning);
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, PdesEngineRunFrameInvalidDurationZero);
  FOLLY_GTEST_FRIEND_TEST(
      PdesEngine,
      PdesEngineRunFrameInvalidDurationGreaterThanLookahead);
  FOLLY_GTEST_FRIEND_TEST(
      PdesEngine,
      PdesEngineRunFrameInvalidDurationOverflow);
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, PdesEngineRunInvalidDurationOverflow);
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, PdesEngineCausalityParadox);
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, RebalanceEvents);
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, PdesEnginePauseAndResume);
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, PdesEngineBreakpointPause);
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, PdesEngineRemoveBreakpoint);
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, PdesEngineClearPauseRequest);
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, PdesEngineGetBreakpoints);
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, PdesEngineMultiThreadedPause);
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, PdesEngineMultipleSequentialBreakpoints);
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, PdesEnginePauseAndBreakpointInteraction);
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, PdesEnginePauseWithBoundedDuration);
  FOLLY_GTEST_FRIEND_TEST(
      PdesEngine,
      AFailureToFillTheQueuesIsRethrownAfterTheNextFrame);
  FOLLY_GTEST_FRIEND_TEST(
      PdesEngineOutboxTest,
      RemoteEventsWaitInTheProducersOutbox);
  FOLLY_GTEST_FRIEND_TEST(
      PdesEngineOutboxTest,
      RemoteEventsForTheRunningContextWaitThereToo);
  FOLLY_GTEST_FRIEND_TEST(
      PdesEngineOutboxTest,
      ASenderThatIsNotRunningSendsThroughTheCallersOutbox);
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, ARunQueuesEventsLeftInAnOutbox);
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, DestructorFreesEventsLeftInAnOutbox);
};

} // namespace packsim::pdes
