/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <optional>
#include <vector>

namespace packsim {

/**
 * The trace rank of each accelerator: the accelerators a simulation runs
 * workload ranks on, numbered 0, 1, ... in the order of their device ids, so
 * that a workload trace can name each accelerator by one number, the same in
 * every context, and a per-rank trace can write one file per number. Ids
 * compare field by field from the first, with trailing zeros ignored, as
 * FlexDeviceId pads an id to eight fields with zeros: [1, 0, 2] and
 * [1, 0, 2, 0] name one accelerator, and [0, 5] comes before [1, 2].
 *
 * Example usage:
 *
 *      const ProfileDeviceRanks ranks({{1, 2}, {0, 5}, {1, 2, 0}});
 *      ranks.rankOf({1, 2});  // 1
 *      ranks.size();          // 2
 */
class ProfileDeviceRanks {
 public:
  /**
   * @param deviceIds  The device id of each accelerator to number, in any
   *                   order and with repeats, e.g. one per workload rank.
   */
  explicit ProfileDeviceRanks(std::vector<std::vector<uint32_t>> deviceIds);

  /**
   * @param deviceId  A device id, e.g. a Workload.rankToId value.
   *
   * @return          Its trace rank, or nothing when it names no accelerator
   *                  that was numbered.
   */
  [[nodiscard]] std::optional<uint32_t> rankOf(
      const std::vector<uint32_t>& deviceId) const noexcept;

  // The number of accelerators numbered.
  uint32_t size() const noexcept;

 private:
  // The ids without their trailing zeros, sorted and unique; the id at index
  // i has trace rank i.
  std::vector<std::vector<uint32_t>> ids_;
};

} // namespace packsim
