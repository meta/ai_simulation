/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/kernel/profile-device-ranks.h"

#include <algorithm>
#include <cstdint>
#include <optional>
#include <span>
#include <utility>
#include <vector>

namespace packsim {

namespace {
// The id without its trailing zeros, e.g. [1, 0, 2] for [1, 0, 2, 0].
std::span<const uint32_t> withoutTrailingZeros(
    std::span<const uint32_t> id) noexcept {
  while (!id.empty() && id.back() == 0) {
    id = id.first(id.size() - 1);
  }
  return id;
}

// The ids without their trailing zeros, sorted and without repeats.
std::vector<std::vector<uint32_t>> sortedUniqueIds(
    std::vector<std::vector<uint32_t>> ids) {
  for (auto& id : ids) {
    id.resize(withoutTrailingZeros(id).size());
  }
  std::ranges::sort(ids);
  const auto [end, _] = std::ranges::unique(ids);
  ids.erase(end, ids.end());
  return ids;
}
} // namespace

ProfileDeviceRanks::ProfileDeviceRanks(
    std::vector<std::vector<uint32_t>> deviceIds)
    : ids_{sortedUniqueIds(std::move(deviceIds))} {}

std::optional<uint32_t> ProfileDeviceRanks::rankOf(
    const std::vector<uint32_t>& deviceId) const noexcept {
  const auto id = withoutTrailingZeros(deviceId);
  const auto it =
      std::ranges::lower_bound(ids_, id, [](const auto& lhs, const auto& rhs) {
        return std::ranges::lexicographical_compare(lhs, rhs);
      });
  if (it == ids_.end() || !std::ranges::equal(*it, id)) {
    return std::nullopt;
  }
  return static_cast<uint32_t>(it - ids_.begin());
}

uint32_t ProfileDeviceRanks::size() const noexcept {
  return static_cast<uint32_t>(ids_.size());
}

} // namespace packsim
