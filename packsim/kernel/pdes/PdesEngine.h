/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <atomic>
#include <barrier>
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
#include <folly/portability/GTestProd.h>
#include <gflags/gflags.h>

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

// The events one worker sends to the contexts of another worker in a frame.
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

  ~WorkerThread() {
    for (RawEvent* const event : eventBacklog) {
      delete event;
    }
  }

  // Thread that will back up this worker.
  std::unique_ptr<std::jthread> threadPtr;

  // Contexts assigned to this worker. It moves the events other contexts
  // schedule on them into their queues and lists them for each frame.
  folly::Synchronized<std::vector<SimulationContext*>> contexts;

  // This frame's snapshot of `contexts`, taken before the frame's events
  // start: by this worker after the previous frame ends, or by the main thread
  // before a run's first frame and after a rebalance, while the workers wait.
  // With work sharing, every worker claims entries from it.
  std::vector<SimulationContext*> frameContexts;

  // Context from currently executing event.
  SimulationContext* currentContext{};

  // Index of the current thread in the pool.
  size_t threadId{};

  uint64_t lastEventTimeFs{0};

  uint64_t eventsExecuted{0};

  // Events scheduled on this worker's contexts while the engine is not
  // running. The main thread moves them into their contexts' queues before the
  // next run's first frame. Between runs the engine is called from one thread
  // at a time, so it needs no synchronization.
  std::vector<RawEvent*> eventBacklog;

  // The number of events this worker left pending at the end of the frame:
  // those its running contexts scheduled on other contexts, and those left in
  // the queues of the contexts it ran. The main thread adds them up instead of
  // reading the queues, which the workers refill after the frame.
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
/// simulation is user's call. Scheduling takes no lock except the first time
/// the engine sees a context; during a run, an event for another context waits
/// in an outbox until the frame ends. The run/stop state has its own mutex,
/// taken at frame boundaries and by `stop()` and `getLastEventTimeFs()`.
///
/// Each context is assigned to one worker thread, which receives the events
/// other contexts schedule on it. Time advances in frames no longer than the
/// lookahead, so contexts do not affect each other within a frame. With
/// `--pdes_work_sharing`, a worker with none of its own contexts left to start
/// in a frame runs other workers' contexts that have not started. A context's
/// events still run on one thread at a time and in the same order, so results
/// do not depend on which thread runs them.
///
/// NOTE: `schedule(delayFs, ...)` and `scheduleNow` act on the calling thread's
/// current context, so call them only from an event on a PDES worker thread.
/// While `run()` executes, `scheduleAt` and `nowFs()` must also be called from
/// such an event; between runs, call the engine from one thread at a time.
/// `stop()`, `requestPause()` and `getLastEventTimeFs()` may be called from any
/// thread.
///
/// Example usage:
///
///   auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
///
///   // Split a network into two cutsets
///   Cutset cutset1; // represents network cutset 1
///   Cutset cutset2; // represents network cutset 2
///
///   pdes.scheduleAt(&cutset1, /* timeFs= */ 0, []() { /* in cutset 1 */ });
///   pdes.scheduleAt(&cutset2, /* timeFs= */ 0, []() { /* in cutset 2 */ });
///
///   pdes.run(); // Run the chain of events starting from above until finish
///
/// The run function above will block until all events in the system are flushed
/// out. If you want to only run for a specific duration, you can supply that as
/// an argument.
///
/// NOTE: Cutset must derive from SimulationContext to be used as a context.
///
/// NOTE: This engine will throw if causality is violated at any point. That
/// could happen if you schedule events without paying attention to cross
/// context delay. An event scheduled on another context must be in a later
/// frame than the current one, so `scheduleAt` throws if it is before the start
/// of the next frame. No frame is longer than the lookahead, so an event at
/// least the lookahead after the event that schedules it is always accepted.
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

  /**
   * Schedule an event to run at a given time on the given context.
   *
   * @param  context   Target context that will run this event.
   * @param  timeFs    Absolute simulation time, in femtoseconds, for the event
   *                   on target context.
   * @param  func      Function to run for this event.
   * @param  args      Arguments to pass to function, as rvalues: the event
   *                   runs once, so `func` takes each by value or by `const&`,
   *                   never by non-const reference.
   *
   * @return  Handle that can cancel the event before it runs.
   *
   * @throw std::runtime_error if `context` is the running context and
   *        `timeFs` is before its current time; for any other context, if
   *        `timeFs` is before the start of the next frame; or if called while
   *        the engine runs from a thread outside the PDES pool.
   */
  template <typename TFunc, typename... TArgs>
  Event scheduleAt(
      SimulationContext* context,
      uint64_t timeFs,
      TFunc&& func,
      TArgs&&... args) {
    // An event on the running context goes straight into its queue, because
    // it may be due in the current frame: events for other contexts reach
    // their queues only after the frame ends.
    if (isRunning_ && context == getCurrentThread()->currentContext) {
      const uint64_t nowFs = context->currentTimeFs;
      if (timeFs < nowFs) {
        throw std::runtime_error("Cannot schedule an event in the past");
      }
      return schedule(
          timeFs - nowFs,
          std::forward<TFunc>(func),
          std::forward<TArgs>(args)...);
    }
    auto const threadId = contextToThreadNum(context);
    return schedule(
        context,
        threadId,
        timeFs,
        std::forward<TFunc>(func),
        std::forward<TArgs>(args)...);
  }

  /**
   * Schedule an event on the current context, `delayFs` after that context's
   * current time.
   *
   * @param  delayFs   Delay relative to the current context's simulation time.
   * @param  func      Function to run for this event.
   * @param  args      Arguments to pass to function, as rvalues: the event
   *                   runs once, so `func` takes each by value or by `const&`,
   *                   never by non-const reference.
   *
   * @return  Handle that can cancel the event before it runs.
   *
   * @throw std::runtime_error if called from a thread outside the PDES pool,
   *        or if the event time overflows.
   */
  template <typename TFunc, typename... TArgs>
  Event schedule(uint64_t delayFs, TFunc&& func, TArgs&&... args) {
    auto* const currentThread = getCurrentThread();
    auto const context = currentThread->currentContext;
    const uint64_t nowFs = context->currentTimeFs;
    const uint64_t timeFs = nowFs + delayFs;
    // A delay above UINT64_MAX - nowFs overflows the sum.
    if (timeFs < nowFs) {
      throw std::runtime_error("Time overflow, cannot schedule the event.");
    }
    auto eventPtr = EventPool::get().pop();
    eventPtr->timeFs = timeFs;
    setEventFunc(
        *eventPtr, std::forward<TFunc>(func), std::forward<TArgs>(args)...);
    eventPtr->context = context;
    eventPtr->setSortId(context->ctxIdx, context->nextEventId++);
    context->eventQ.push(eventPtr);
    return Event(eventPtr);
  }

  /**
   * Schedule an event to run now on the current context. You might use this to
   * prevent stack overflow for chained local events.
   *
   * @param  func      Function to run for this event.
   * @param  args      Arguments to pass to function, as rvalues: the event
   *                   runs once, so `func` takes each by value or by `const&`,
   *                   never by non-const reference.
   *
   * @return  Handle that can cancel the event before it runs.
   *
   * @throw std::runtime_error if called from a thread outside the PDES pool.
   */
  template <typename TFunc, typename... TArgs>
  Event scheduleNow(TFunc&& func, TArgs&&... args) {
    return schedule(
        /*delayFs=*/0, std::forward<TFunc>(func), std::forward<TArgs>(args)...);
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
   * Returns the current time for the context.
   *
   * @param  context  Context for which to check time.
   *
   * @return  Context time in femtoseconds.
   */
  virtual uint64_t nowFs(SimulationContext* context) const;

  /**
   * Returns the current time for the current context.
   *
   * @return  Context time in femtoseconds; while the engine is not running,
   *          the time where the last `run()` stopped (0 before the first run).
   *
   * @throw std::runtime_error if called while the engine runs from a thread
   *        outside the PDES pool.
   */
  virtual uint64_t nowFs() const;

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
   * Returns the total pending events currently in the system.
   *
   * @return  Number of pending events.
   */
  virtual uint64_t getEventCount() const;

  /**
   * Ensure that a context has been assigned to a thread so that, even if no
   * events are scheduled on that context, the time on the context will be
   * advanced. This is primarily of importance in unit testing, where we may
   * advance the simulation time and then check for the state of an object at
   * that time, outside of a simulation event.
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
   * Returns the time of the last executed event in femtoseconds, read under
   * startStopMutex_ (shared) so it is safe to call from any thread, including
   * while the sim is running (in which case it reflects the last completed
   * frame boundary).
   *
   * @return Last event time in femtoseconds.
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

 protected:
  /**
   * Schedule an event at a given time, in the next frame or a later one, on a
   * context other than the running one, or on any context between runs.
   *
   * @param  context   Context that will run this event.
   * @param  threadId  Index of the worker `context` is assigned to. During a
   *                   run, that worker moves the event into the context's
   *                   queue when the frame ends; between runs, the main thread
   *                   does so before the next run's first frame.
   * @param  timeFs    Absolute simulation time, in femtoseconds; at or after
   *                   the start of the next frame, `nextFrameTimeFs_`.
   * @param  func      Function to run for this event.
   * @param  args      Arguments to pass to function, as rvalues: the event
   *                   runs once, so `func` takes each by value or by `const&`,
   *                   never by non-const reference.
   *
   * @return  Handle that can cancel the event before it runs.
   *
   * @throw std::runtime_error if `timeFs` is before the start of the next
   *        frame.
   */
  template <typename TFunc, typename... TArgs>
  Event schedule(
      SimulationContext* context,
      size_t threadId,
      uint64_t timeFs,
      TFunc&& func,
      TArgs&&... args) {
    // `context` may be running on another worker, so the check must not read
    // its clock: the answer would depend on how far that worker has got. It
    // throws, as the causality check does, so `run()` reports the error to its
    // caller instead of the process aborting.
    if (timeFs < nextFrameTimeFs_) {
      throw std::runtime_error(
          "Cannot schedule an event on another context smaller than lookahead "
          "time");
    }
    auto eventPtr = EventPool::get().pop();

    // While the engine runs, only events on its worker threads schedule (see
    // the class NOTE), and getCurrentThread() enforces it.
    detail::WorkerThread* const producer =
        LIKELY(isRunning_) ? getCurrentThread() : nullptr;
    if (producer != nullptr) {
      SimulationContext* srcCtx = producer->currentContext;
      eventPtr->setSortId(srcCtx->ctxIdx, srcCtx->nextEventId++);
    } else {
      eventPtr->setSortId(kDefaultCtxIdx, defaultEventCtr_++);
    }

    // Create a new event.
    eventPtr->timeFs = timeFs;
    setEventFunc(
        *eventPtr, std::forward<TFunc>(func), std::forward<TArgs>(args)...);
    eventPtr->context = context;

    // During a run the event waits in the outbox from this worker to the
    // context's worker, which moves it into the context's queue when the frame
    // ends, and this worker counts it as pending at the frame's end. Between
    // runs it waits in the backlog of the context's worker.
    if (producer != nullptr) {
      outboxes_[outboxIndex(producer->threadId, threadId)].events.emplace_back(
          eventPtr);
      ++producer->pendingEventsAtFrameEnd;
    } else {
      threadPool_.at(threadId)->eventBacklog.emplace_back(eventPtr);
    }

    return Event(eventPtr);
  }

  /**
   * Tell the worker thread a given context is assigned to. That worker receives
   * the events other contexts schedule on it and lists it in each frame;
   * without work sharing it also runs all of the context's events. This
   * round-robins all contexts across various threads with the assumption that
   * all contexts are relatively similar in load. The assignment is cached in
   * the context, so only the first lookup by this engine takes a lock.
   *
   * NOTE: A context belongs to one engine at a time: a lookup by another engine
   * assigns it to that engine's threads. Once another engine has taken a
   * context, the engine it left must not run again, because that engine still
   * lists the context on the thread it had: destroy the old engine first, as
   * `Scheduler::buildNewEngine()` does.
   *
   * @param  context  Context to assign to a thread ID.
   *
   * @return  Thread ID for the context which is between 0 and numThreads_
   */
  size_t contextToThreadNum(SimulationContext* context) const;

  /**
   * Get the current worker thread.
   *
   * @return  Pointer for current worker thread.
   *
   * @throws  If called from any thread outside of PDES's internal pool.
   */
  detail::WorkerThread* getCurrentThread() const;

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
   * workers wait: move the backlogs, and any events left in the outboxes, into
   * their contexts' queues, take every worker's snapshot and reset its claim
   * index. Call it before a run's first frame and after a rebalance.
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
   * Move `worker`'s backlog of new events into their contexts' queues,
   * recycling those cancelled while they waited. Call it on the main thread
   * while the workers wait.
   *
   * @param worker  Worker whose backlog to drain.
   */
  static void drainEventBacklog(detail::WorkerThread& worker);

  /**
   * Move the new events in `events` into their contexts' queues, recycling
   * those cancelled while they waited in a backlog or an outbox, and remove
   * them from `events`. If queueing one throws, `events` keeps only the events
   * after it.
   *
   * @param events  Events to move; none is in a context's queue.
   */
  static void queueNewEvents(std::vector<RawEvent*>& events);

  /**
   * Move the events every worker sent to the contexts of worker `destination`
   * in the last frame into their queues, recycling those cancelled while they
   * waited. Call it on worker `destination` after every worker has reached
   * the frame's end barrier.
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
  const std::unique_ptr<std::barrier<>> startSyncPointPtr_;
  const std::unique_ptr<std::barrier<>> endSyncPointPtr_;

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

  // Serializes assigning a context this engine has not seen to a thread.
  mutable folly::SharedMutex threadIdConstructMutex_;
  mutable size_t nextContextId_ = 0;

  std::vector<std::unique_ptr<detail::WorkerThread>> threadPool_;

  // Events the workers send to other workers' contexts during a frame, one
  // outbox per pair of sending and receiving worker (see outboxIndex()). While
  // the frame runs, a worker appends only to the outboxes it sends through.
  // After every worker has reached the end barrier, each worker moves the
  // events sent to its contexts into their queues, before the next frame
  // starts. No thread appends to an outbox while another drains it, so one set
  // is enough.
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

  static constexpr uint64_t kDefaultCtxIdx = UINT64_MAX;
  uint64_t defaultEventCtr_{0};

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
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, PdesEngineContextlessValidateContext);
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
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, ARunQueuesEventsLeftInAnOutbox);
  FOLLY_GTEST_FRIEND_TEST(PdesEngine, DestructorFreesEventsLeftInAnOutbox);
};

} // namespace packsim::pdes
