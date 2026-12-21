/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <functional>
#include <set>
#include <string>
#include <utility>

#include <folly/memory/not_null.h>

#include "packsim/if/gen-cpp2/switches_types.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/duration.h"
#include "packsim/kernel/pdes/PdesEngine.h"
#include "packsim/kernel/pdes/SimulationContext.h"
#include "packsim/kernel/time.h"

namespace packsim {

class PacketPtr;

// A single packet-drop event emitted by the simulation core (switch and
// endpoint drop sites) to a packet-dropped subscriber, e.g. a debugger's drop
// breakpoint. `pkt` is a borrowed pointer, valid only for the duration of the
// onPacketDropped() call (never null at any drop site).
// NOLINTNEXTLINE(cppcoreguidelines-pro-type-member-init)
struct DropEvent {
  // Name of the device that dropped the packet. A borrowed reference (like
  // `pkt`), valid only during onPacketDropped(); avoids a per-drop string copy
  // on the hot path when no subscriber consumes it.
  const std::string& deviceName;
  // FlexId of that device.
  FlexDeviceId deviceId;
  // Port the packet was dropped on.
  uint32_t port{};
  // Why the packet was dropped.
  packsim::switches::thrift::PacketDropReason reason{};
  // Borrowed pointer to the dropped packet, valid only during
  // onPacketDropped(). No default initializer: folly::not_null deletes its
  // default constructor, so `pkt{}` does not compile. Every DropEvent site sets
  // this explicitly.
  folly::not_null<const PacketPtr*> pkt;
  // Total queue occupancy of the dropping device at drop time, in bytes.
  uint32_t queueDepthBytes{};
  // Simulation time of the drop, in femtoseconds.
  uint64_t simTimeFs{};
};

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
   * Schedule `std::invoke(func, std::move(args)...)` on `ctx` at `timeNow()`
   * plus `delay`. `timeNow()` is the calling context's current time while the
   * engine runs; otherwise it is where the last `run()` stopped (0 before the
   * first run). `func` and `args` are decay-copied into the event, which runs
   * once and passes the stored arguments to `func` as rvalues: a callee takes
   * each by value (taking it over) or by `const&`, never by non-const
   * reference. While the engine runs, `ctx` must be the context whose event
   * is running. To schedule on another context, use `scheduleRemote`.
   *
   * @param ctx    Context that runs the event: while the engine runs, the
   *               running context.
   * @param delay  Offset from `timeNow()`.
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
   * @param delay  Offset from `timeNow()`.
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
   * Schedule `std::invoke(func, std::move(args)...)` on `ctx`, which may be
   * any registered context, at `timeNow()` plus `delay`, as `scheduleAfter`
   * does. While the engine runs, the event waits in an outbox until the frame
   * ends, even when `ctx` is the running context. So it must be due in a
   * later frame; a delay of at least the lookahead always is.
   *
   * It returns no handle, so the event cannot be cancelled. A handle may only
   * be used on its event's own context, and the caller usually runs on another
   * one.
   *
   * @param ctx    Context that runs the event.
   * @param delay  Offset from `timeNow()`.
   * @param func   Callable, function pointer or member-function pointer.
   * @param args   Arguments stored in the event and passed to `func` as
   *               rvalues (see `scheduleAfter`).
   *
   * @throw std::invalid_argument if `ctx` is not registered here.
   * @throw std::runtime_error if the event time overflows, if while the
   *        engine runs the event would be due before the end of the current
   *        frame, or if called during a run from outside the PDES pool.
   */
  template <typename TFunc, typename... TArgs>
  void scheduleRemote(
      SimulationContext* ctx,
      const Duration delay,
      TFunc&& func,
      TArgs&&... args) {
    engine_.scheduleRemote(
        ctx,
        delay.getFs(),
        std::forward<TFunc>(func),
        std::forward<TArgs>(args)...);
  }

  /**
   * `scheduleRemote` with the delay held in a `Time`.
   *
   * @param ctx    Context that runs the event.
   * @param delay  Offset from `timeNow()`.
   * @param func   Callable, function pointer or member-function pointer.
   * @param args   Arguments stored in the event and passed to `func`.
   *
   * @throw std::invalid_argument or std::runtime_error as for `Duration`.
   */
  template <typename TFunc, typename... TArgs>
  void scheduleRemote(
      SimulationContext* ctx,
      Time const delay,
      TFunc&& func,
      TArgs&&... args) {
    scheduleRemote(
        ctx,
        Duration(delay.getFs()),
        std::forward<TFunc>(func),
        std::forward<TArgs>(args)...);
  }

  uint64_t getTotalEvents();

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

  // Packet-dropped event. A subscriber is installed and cleared only while the
  // engine is stopped (see isNotRunning()); the switch and endpoint drop sites
  // raise it during run() through onPacketDropped(). Held here because the
  // Scheduler is the one simulation-wide object every node can reach
  // (SimContext is per node), which keeps the switch and endpoint layers
  // independent of whatever subscribes.
  using OnPacketDroppedCallback = std::function<void(const DropEvent&)>;
  void setOnPacketDroppedCallback(const OnPacketDroppedCallback& cb);
  void onPacketDropped(const DropEvent& event);

 private:
  pdes::PdesEngine engine_;
  OnPacketDroppedCallback onPacketDropped_;
};

} // namespace packsim
