/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <utility>

#include <folly/CppAttributes.h>

#include "packsim/kernel/duration.h"
#include "packsim/kernel/pdes/SimulationContext.h"
#include "packsim/kernel/profile-recorder.h"
#include "packsim/kernel/random.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/time.h"
#include "packsim/kernel/trace.h"

namespace packsim {

struct SimContext : public ::packsim::pdes::SimulationContext {
  using Parent = ::packsim::pdes::SimulationContext;
  explicit SimContext(
      Scheduler* FOLLY_NONNULL scheduler,
      const std::string& name,
      uint64_t seed,
      Tracer::ConditionalMap* conditionalMap)
      : Parent(name),
        random(seed),
        tracer(this, conditionalMap),
        scheduler_(scheduler) {
    scheduler_->registerContext(this);
  }

  explicit SimContext(Scheduler* FOLLY_NONNULL scheduler, uint64_t seed)
      : Parent(), random(seed), tracer(this, nullptr), scheduler_(scheduler) {
    scheduler_->registerContext(this);
  }

  explicit SimContext(
      Scheduler* FOLLY_NONNULL scheduler,
      const std::string& name)
      : SimContext(scheduler, name, 0, nullptr) {}

  Time now() const {
    return Time(nowFs());
  }

  // Public event scheduling is relative only. Do not add an absolute-time
  // API here; pass a delay through to the scheduler.
  /**
   * Schedule `std::invoke(func, std::move(args)...)` on this context, `delay`
   * after the running event's time while the engine runs, or otherwise after
   * the time where the last run stopped (see `Scheduler::scheduleAfter`).
   * While the engine runs, call it only from an event of this context. To
   * schedule on another context, use `scheduleRemote` or `scheduleNextFrame`.
   *
   * @param delay  Offset from the running event's time, or between runs from
   *               the stop time.
   * @param func   Callable, function pointer or member-function pointer.
   * @param args   Arguments stored in the event and passed to `func` as
   *               rvalues, so `func` takes each by value or by `const&`, never
   *               by non-const reference (see `Scheduler::scheduleAfter`).
   *
   * @return  Handle that can cancel the event until it starts running.
   *
   * @throw std::invalid_argument if called from another context during a run.
   * @throw std::runtime_error if the event time overflows, or if called during
   *        a run from outside the PDES pool.
   */
  template <typename TFunc, typename... TArgs>
  Scheduler::EventHandle
  schedule(const Duration delay, TFunc&& func, TArgs&&... args) {
    return scheduler_->scheduleAfter(
        this, delay, std::forward<TFunc>(func), std::forward<TArgs>(args)...);
  }

  /**
   * `schedule` with the delay held in a `Time`.
   *
   * @param delay  Offset, as for `Duration`.
   * @param func   Callable, function pointer or member-function pointer.
   * @param args   Arguments stored in the event and passed to `func`.
   *
   * @return  Handle that can cancel the event until it starts running.
   *
   * @throw std::invalid_argument or std::runtime_error as the `Duration`
   *        overload does.
   */
  template <typename TFunc, typename... TArgs>
  Scheduler::EventHandle
  schedule(Time const& delay, TFunc&& func, TArgs&&... args) {
    return schedule(
        Duration(delay.getFs()),
        std::forward<TFunc>(func),
        std::forward<TArgs>(args)...);
  }

  /**
   * Schedule `std::invoke(func, std::move(args)...)` on this context at the
   * running event's time while the engine runs, or otherwise at the time where
   * the last run stopped. While the engine runs, call it only from an event of
   * this context. To schedule on another context, use `scheduleRemote` or
   * `scheduleNextFrame`.
   *
   * @param func  Callable, function pointer or member-function pointer.
   * @param args  Arguments stored in the event and passed to `func` as
   *              rvalues, so `func` takes each by value or by `const&`, never
   *              by non-const reference (see `Scheduler::scheduleAfter`).
   *
   * @return  Handle that can cancel the event until it starts running.
   *
   * @throw std::invalid_argument if called from another context during a run.
   * @throw std::runtime_error if called from outside the PDES worker pool
   *        during a run.
   */
  template <typename TFunc, typename... TArgs>
  Scheduler::EventHandle scheduleNow(TFunc&& func, TArgs&&... args) {
    return scheduler_->scheduleAfter(
        this, Time(0), std::forward<TFunc>(func), std::forward<TArgs>(args)...);
  }

  /**
   * Schedule `std::invoke(func, std::move(args)...)` from this context on
   * `destination`, one lookahead after the running event's time, or between
   * runs after the stop time. Call it on the sending context: while the
   * engine runs, the context whose event is running. `destination` may be
   * this context.
   *
   * Frames are one lookahead long, so during a run the event runs in the frame
   * after the caller's. That is the earliest frame in which a context may
   * receive an event from another context. Until the current frame ends, the
   * event waits in the caller's outbox (see `Scheduler::scheduleRemote`).
   *
   * This coordinates events across all ranks of a collective without causality
   * paradoxes: one rank (rank 0, for example) acts as leader and the others
   * send their events to it; once the leader has them all, it triggers the
   * next iteration by sending events back. No mutexes or other global
   * synchronization are needed, because the global scheduler orders the
   * workload-level events across ranks.
   *
   * It returns no handle, so the event cannot be cancelled. A handle may only
   * be used on its event's own context, and the caller usually runs on another
   * one.
   *
   * @param destination  Context that runs the event.
   * @param func         Callable, function pointer or member-function pointer.
   * @param args         Arguments stored in the event and passed to `func` as
   *                     rvalues, so `func` takes each by value or by `const&`,
   *                     never by non-const reference (see
   *                     `Scheduler::scheduleAfter`).
   *
   * @throw std::invalid_argument or std::runtime_error as `scheduleRemote`
   *        does.
   */
  template <typename TFunc, typename... TArgs>
  void
  scheduleNextFrame(SimContext& destination, TFunc&& func, TArgs&&... args) {
    scheduleRemote(
        destination,
        getLookaheadTime(),
        std::forward<TFunc>(func),
        std::forward<TArgs>(args)...);
  }

  /**
   * Schedule `std::invoke(func, std::move(args)...)` from this context on
   * `destination`, `delay` after this context's time: the running event's
   * time while the engine runs, or otherwise the time where the last run
   * stopped. Call it on the sending context: while the engine runs, the
   * context whose event is running. The call reads the scheduler pointer of
   * this context only. Every context shares the same scheduler, and another
   * worker may be writing the cache lines of `destination`.
   *
   * While the engine runs, the event waits in an outbox until the frame ends,
   * even when `destination` is this context. So it must be due in a later
   * frame; a delay of at least one lookahead always is. Between runs, it goes
   * straight into `destination`'s queue.
   *
   * It returns no handle, so the event cannot be cancelled.
   *
   * @param destination  Context that runs the event.
   * @param delay        Offset from the running event's time, or between runs
   *                     from the stop time.
   * @param func         Callable, function pointer or member-function pointer.
   * @param args         Arguments stored in the event and passed to `func` as
   *                     rvalues (see `Scheduler::scheduleAfter`).
   *
   * @throw std::invalid_argument if, while the engine runs, this context is
   *        not the running one, or if `destination` is not registered with
   *        this context's scheduler.
   * @throw std::runtime_error if the event time overflows, if while the
   *        engine runs the event would be due before the end of the current
   *        frame, or if called during a run from outside the PDES pool.
   */
  template <typename TFunc, typename... TArgs>
  void scheduleRemote(
      SimContext& destination,
      const Duration delay,
      TFunc&& func,
      TArgs&&... args) {
    scheduler_->scheduleRemote(
        this,
        &destination,
        delay,
        std::forward<TFunc>(func),
        std::forward<TArgs>(args)...);
  }

  /**
   * `scheduleRemote` with the delay held in a `Time`.
   *
   * @param destination  Context that runs the event.
   * @param delay        Offset, as for `Duration`.
   * @param func         Callable, function pointer or member-function pointer.
   * @param args         Arguments stored in the event and passed to `func`.
   *
   * @throw std::invalid_argument or std::runtime_error as the `Duration`
   *        overload does.
   */
  template <typename TFunc, typename... TArgs>
  void scheduleRemote(
      SimContext& destination,
      Time const& delay,
      TFunc&& func,
      TArgs&&... args) {
    scheduleRemote(
        destination,
        Duration(delay.getFs()),
        std::forward<TFunc>(func),
        std::forward<TArgs>(args)...);
  }

  Time getLookaheadTime() const {
    return scheduler_->getLookaheadTime();
  }

  Random random;
  std::atomic_uint_fast64_t dataRcvd{0};
  std::atomic_uint_fast64_t dataRcvdExpected{0};
  // The messages that a transport completed in error, as
  // Message::completedInError() reports, counted by this context's workload
  // nodes for every completion a transport hands them. Only events of this
  // context write it, and it is read after the run, so it is not atomic.
  uint64_t messagesCompletedInError{0};
  Tracer tracer;
  // The profiler's event buffer for this context; null when the simulation
  // has no profiler (Simulation.profiler). Only this context's events record
  // into it.
  std::unique_ptr<ProfileRecorder> profiler;

 private:
  Scheduler* const scheduler_;
};

} // namespace packsim
