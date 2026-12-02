/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <type_traits>

#include <folly/CPortability.h>

namespace packsim {

// Wrap-around comparisons of sequence numbers that count modulo 2^N, N being
// the width of the operands in bits (RFC 1982 serial number arithmetic). Each
// number sees the half of the number space ahead of it as later and the half
// behind it as earlier, so the order survives a wrap: with 16 bits,
// `before(uint16_t{65535}, uint16_t{1})` is true, because 1 is two steps past
// 65535. Both operands must be unsigned and of the same width.
//
// Two numbers exactly 2^(N-1) apart have no order, as in RFC 1982: `before`
// and `after` are then both true, and `beforeOrEqual` and `afterOrEqual` both
// false, whichever operand comes first.

/**
 * Whether `a` is `b` or comes before it: `b` is 0 to 2^(N-1) - 1 steps ahead
 * of `a`.
 *
 * @param a  The sequence number being placed.
 * @param b  The sequence number it is compared with.
 *
 * @return   True if `a` precedes or equals `b`.
 */
template <typename T1, typename T2>
FOLLY_ALWAYS_INLINE bool beforeOrEqual(T1 a, T2 b) noexcept {
  static_assert(sizeof(T1) == sizeof(T2), "Types must have same width");
  static_assert(std::is_unsigned_v<T1>, "T1 must be unsigned");
  static_assert(std::is_unsigned_v<T2>, "T2 must be unsigned");
  // Storing the difference in T1 wraps it at T1's width even when a and b are
  // promoted to int.
  const T1 diff = a - b - 1;
  return diff >> (sizeof(T1) * 8 - 1);
}

/**
 * Whether `a` comes before `b`: `b` is 1 to 2^(N-1) steps ahead of `a`.
 *
 * @param a  The sequence number being placed.
 * @param b  The sequence number it is compared with.
 *
 * @return   True if `a` precedes `b`.
 */
template <typename T1, typename T2>
FOLLY_ALWAYS_INLINE bool before(T1 a, T2 b) noexcept {
  static_assert(sizeof(T1) == sizeof(T2), "Types must have same width");
  static_assert(std::is_unsigned_v<T1>, "T1 must be unsigned");
  static_assert(std::is_unsigned_v<T2>, "T2 must be unsigned");
  // Storing the difference in T1 wraps it at T1's width even when a and b are
  // promoted to int.
  const T1 diff = a - b;
  return diff >> (sizeof(T1) * 8 - 1);
}

/**
 * Whether `a` comes after `b`: `a` is 1 to 2^(N-1) steps ahead of `b`.
 *
 * @param a  The sequence number being placed.
 * @param b  The sequence number it is compared with.
 *
 * @return   True if `a` follows `b`.
 */
template <typename T1, typename T2>
FOLLY_ALWAYS_INLINE bool after(T1 a, T2 b) noexcept {
  return !beforeOrEqual(a, b);
}

/**
 * Whether `a` is `b` or comes after it: `a` is 0 to 2^(N-1) - 1 steps ahead
 * of `b`.
 *
 * @param a  The sequence number being placed.
 * @param b  The sequence number it is compared with.
 *
 * @return   True if `a` follows or equals `b`.
 */
template <typename T1, typename T2>
FOLLY_ALWAYS_INLINE bool afterOrEqual(T1 a, T2 b) noexcept {
  return !before(a, b);
}

} // namespace packsim
