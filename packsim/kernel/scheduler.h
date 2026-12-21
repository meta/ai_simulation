/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <set>
#include <utility>

#include "packsim/kernel/duration.h"
#include "packsim/kernel/pdes/PdesEngine.h"
#include "packsim/kernel/pdes/SimulationContext.h"
#include "packsim/kernel/time.h"

namespace packsim {

class Scheduler {
 public:
  /**
   * Create a scheduler that owns one PDES engine for its lifetime. The engine
   * takes its worker count from `--pdes_threads` as set when this constructor
   * runs; a later change to the flag does not affect this scheduler.
   */
  Scheduler();

  using EventHandle = packsim::pdes::Event;
  using SimulationContext = ::packsim::pdes::SimulationContext;

  // Do not expose absolute-time event scheduling. Even the Time overload
  // takes a relative delay; the engine alone computes the event timestamp.
  /**
   * Schedule `std::invoke(func, std::move(args)...)` on `ctx`, `delay` after
   * the running event's time while the engine runs, or otherwise after the
   * time where the last `run()` stopped (0 before the first run). `func` and
   * `args` are decay-copied into the event, which runs once and passes the
   * stored arguments to `func` as rvalues: a callee takes each by value
   * (taking it over) or by `const&`, never by non-const reference. While the
   * engine runs, `ctx` must be the context whose event is running. To
   * schedule on another context, use `scheduleRemote`.
   *
   * @param ctx    Context that runs the event: while the engine runs, the
   *               running context.
   * @param delay  Offset from the running event's time, or between runs from
   *               the stop time.
   * @param func   Callable, function pointer or member-function pointer.
   * @param args   Arguments stored in the event and passed to `func` as
   *               rvalues.
   *
   * @return  Handle that can cancel the event until it starts running.
   *
   * @throw std::invalid_argument if `ctx` is not registered here, or if
   *        called while the engine runs for a context other than the running
   *        one.
   * @throw std::runtime_error if the event time overflows, or if called
   *        during a run from outside the PDES pool.
   */
  template <typename TFunc, typename... TArgs>
  EventHandle scheduleAfter(
      SimulationContext* ctx,
      const Duration delay,
      TFunc&& func,
      TArgs&&... args) {
    return engine_.scheduleAfter(
        ctx,
        delay.getFs(),
        std::forward<TFunc>(func),
        std::forward<TArgs>(args)...);
  }

  /**
   * `scheduleAfter` with the delay held in a `Time`.
   *
   * @param ctx    Context that runs the event.
   * @param delay  Offset, as for `Duration`.
   * @param func   Callable, function pointer or member-function pointer.
   * @param args   Arguments stored in the event and passed to `func`.
   *
   * @return  Handle that can cancel the event until it starts running.
   *
   * @throw std::invalid_argument or std::runtime_error as for `Duration`.
   */
  template <typename TFunc, typename... TArgs>
  EventHandle scheduleAfter(
      SimulationContext* ctx,
      Time const delay,
      TFunc&& func,
      TArgs&&... args) {
    return scheduleAfter(
        ctx,
        Duration(delay.getFs()),
        std::forward<TFunc>(func),
        std::forward<TArgs>(args)...);
  }

  /**
   * Schedule `std::invoke(func, std::move(args)...)` from `sender` on `ctx`,
   * which may be any registered context, `delay` after the running event's
   * time while the engine runs, or otherwise after the time where the last
   * `run()` stopped. While the engine runs, the event waits in an outbox until
   * the frame ends, even when `ctx` is the running context. So it must be due
   * in a later frame; a delay of at least the lookahead always is.
   *
   * It returns no handle, so the event cannot be cancelled. A handle may only
   * be used on its event's own context, and the caller usually runs on another
   * one.
   *
   * @param sender  Context that sends the event: while the engine runs, the
   *                running context; between runs, any context.
   * @param ctx     Context that runs the event.
   * @param delay   Offset from the running event's time, or between runs from
   *                the stop time.
   * @param func    Callable, function pointer or member-function pointer.
   * @param args    Arguments stored in the event and passed to `func` as
   *                rvalues (see `scheduleAfter`).
   *
   * @throw std::invalid_argument if `sender` is null or, while the engine
   *        runs, is not the running context, or if `ctx` is not registered
   *        here.
   * @throw std::runtime_error if the event time overflows, if while the
   *        engine runs the event would be due before the end of the current
   *        frame, or if called during a run from outside the PDES pool.
   */
  template <typename TFunc, typename... TArgs>
  void scheduleRemote(
      SimulationContext* sender,
      SimulationContext* ctx,
      const Duration delay,
      TFunc&& func,
      TArgs&&... args) {
    engine_.scheduleRemote(
        sender,
        ctx,
        delay.getFs(),
        std::forward<TFunc>(func),
        std::forward<TArgs>(args)...);
  }

  /**
   * `scheduleRemote` with the delay held in a `Time`.
   *
   * @param sender  Context that sends the event.
   * @param ctx     Context that runs the event.
   * @param delay   Offset, as for `Duration`.
   * @param func    Callable, function pointer or member-function pointer.
   * @param args    Arguments stored in the event and passed to `func`.
   *
   * @throw std::invalid_argument or std::runtime_error as for `Duration`.
   */
  template <typename TFunc, typename... TArgs>
  void scheduleRemote(
      SimulationContext* sender,
      SimulationContext* ctx,
      Time const delay,
      TFunc&& func,
      TArgs&&... args) {
    scheduleRemote(
        sender,
        ctx,
        Duration(delay.getFs()),
        std::forward<TFunc>(func),
        std::forward<TArgs>(args)...);
  }

  uint64_t getTotalEvents();

  /**
   * Return the time where the last `run()` stopped: 0 before the first run.
   * While the engine runs, read the time from a context (`SimContext::now()`).
   *
   * @return  The stop time.
   *
   * @throw std::logic_error if called while the engine runs.
   */
  Time timeNow();

  void run();

  /**
   * Run for `time`, a span from `timeNow()` held in a `Time`, not up to `time`
   * as a point. Zero runs until no events are left, like `run()`. To stop at
   * a point, use `runUntil`.
   *
   * @param time  Span to run for.
   *
   * @throw std::runtime_error if the end reaches 2^64 - 1 fs, or the first
   *        exception an event threw.
   */
  void run(const Time time);

  /**
   * Run every event timed before `end`, then leave `timeNow()` at `end`
   * whether or not events remain. An event timed exactly at `end` stays
   * pending for the next run, and `end == timeNow()` runs nothing, unlike
   * `run(Time(0))`.
   *
   * NOTE: A pause request, a breakpoint or `stop()` ends the run early and can
   * leave `timeNow()` short of `end`. Has no effect while the engine is
   * running.
   *
   * @param end  Absolute simulated time to stop at.
   *
   * @throw std::invalid_argument if `end` is before `timeNow()`.
   * @throw std::runtime_error if `end` reaches 2^64 - 1 fs, or the first
   *        exception an event threw.
   */
  void runUntil(Time end);

  bool stop();

  void setLookaheadTimeFs(uint64_t lookaheadTimeFs);

  // Register a bare SimulationContext exactly once, before scheduling on it.
  // SimContext does this in its constructor.
  void registerContext(SimulationContext* ctx);

  Time getLookaheadTime() const;

  // Request the engine to pause at the next frame boundary.
  void requestPause();

  // Clear a previously set pause request.
  void clearPauseRequest();

  // Not thread-safe: the four breakpoint methods read/mutate the engine's
  // breakpoint set directly (no lock), and the run loop erases reached
  // breakpoints between frames. Call them only while the engine is not running
  // (see isNotRunning()); concurrent access during run() is a data race.
  //
  // Add a time-based breakpoint (femtoseconds).
  void addBreakpointFs(uint64_t timeFs);

  // Remove a specific breakpoint (femtoseconds).
  void removeBreakpointFs(uint64_t timeFs);

  // Remove all breakpoints.
  void clearAllBreakpoints();

  // Get all currently set breakpoints (femtoseconds).
  std::set<uint64_t> getBreakpointsFs() const;

  // Whether a breakpoint is set at timeFs (femtoseconds), without copying the
  // breakpoint set. Same not-thread-safe caveat as the methods above.
  bool hasBreakpointFs(uint64_t timeFs) const;

  // Whether the engine is currently not running.
  bool isNotRunning() const;

  // Time of the last executed event in femtoseconds. Reads the engine's
  // lastEventTimeFs_ under startStopMutex_ (shared), so it is safe to call from
  // any thread (including a controller thread outside the engine) without
  // racing run().
  uint64_t getLastEventTimeFs() const;

  // Prints each PDES worker thread's CPU time across its contexts to stdout
  // when --pdes_print_cpu_load is set. Reads every registered context, so call
  // it while they are all alive and the engine is not running.
  void printExitStats() const;

 private:
  pdes::PdesEngine engine_;
};

} // namespace packsim
