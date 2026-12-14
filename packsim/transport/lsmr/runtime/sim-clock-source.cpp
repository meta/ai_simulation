/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/lsmr/runtime/sim-clock-source.h"

#include <chrono>
#include <memory>
#include <stdexcept>

#include <libsoftmetaroce/ClockSource.h>

namespace packsim::lsmr {

namespace {

// Added to every simulated reading, so that a timestamp lsmr initializes to
// zero lies far outside its protocol windows instead of at the start of a
// run.
constexpr std::chrono::nanoseconds kEpoch = std::chrono::seconds(1);

thread_local const SimContext* FOLLY_NULLABLE tlsScopedContext = nullptr;

std::chrono::nanoseconds readSimulatedNow() {
  const SimContext* FOLLY_NULLABLE const ctx = tlsScopedContext;
  if (ctx == nullptr) {
    throw std::runtime_error(
        "lsmr read its clock on a thread with no SimClockSource::Scope open");
  }
  return kEpoch +
      std::chrono::nanoseconds(
             static_cast<std::chrono::nanoseconds::rep>(ctx->now().getNs()));
}

class SimProtocolClock final : public libsoftmetaroce::ClockSource {
 public:
  time_point now() override {
    return time_point(duration(readSimulatedNow().count()));
  }
};

} // namespace

void SimClockSource::install() {
  [[maybe_unused]] static const bool kInstalled = [] {
    libsoftmetaroce::setClockSourceFactory(
        [] { return std::make_unique<SimProtocolClock>(); });
    return true;
  }();
}

SimClockSource::Scope::Scope(const SimContext& ctx) noexcept
    : replaced_(tlsScopedContext) {
  tlsScopedContext = &ctx;
}

SimClockSource::Scope::~Scope() {
  tlsScopedContext = replaced_;
}

} // namespace packsim::lsmr
