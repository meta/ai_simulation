/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>

namespace packsim {

constexpr uint64_t kMaxRdmaPayload = 4096;
// The most payload bytes a socket sends of its queue in one send turn.
constexpr uint32_t kSendTurnBytes = 64 * 1024;

} // namespace packsim
