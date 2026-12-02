/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <stdexcept>

#include <folly/Math.h>

namespace packsim {

/**
 * Divide, rounding up, where the quotient must fit in 32 bits, e.g.
 * `ceilDivide32(10, 3)` is 4 and `ceilDivide32(9, 3)` is 3.
 *
 * @param a  Dividend.
 * @param b  Divisor. Must not be zero: dividing by zero is undefined behavior.
 *
 * @return   `a / b`, rounded up.
 *
 * @throw std::runtime_error if the quotient exceeds `UINT32_MAX`.
 */
// Not FOLLY_ALWAYS_INLINE: force-inlining the throwing overflow check would
// bloat every caller.
inline uint32_t ceilDivide32(uint64_t a, uint64_t b) {
  const uint64_t result = folly::divCeil(a, b);
  if (result > UINT32_MAX) {
    throw std::runtime_error("ceilDivide32 overflowed");
  }
  return static_cast<uint32_t>(result);
}

} // namespace packsim
