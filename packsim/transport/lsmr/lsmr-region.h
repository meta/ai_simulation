/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>

namespace packsim::lsmr {

// A memory region registered with a host's lsmr instance.
struct LsmrRegion {
  // The first byte of the region, as work requests address it.
  uint64_t address{0};
  // The key that local work requests name the region by.
  uint32_t lkey{0};
  // The key that a peer's RDMA WRITE or READ names the region by.
  uint32_t rkey{0};
  // The number of bytes registered from `address`. A message larger than this
  // is refused when it is posted.
  uint64_t lengthBytes{0};
};

} // namespace packsim::lsmr
