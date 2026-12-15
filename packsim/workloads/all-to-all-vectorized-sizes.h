/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <vector>

#include "packsim/if/gen-cpp2/workload_types.h"

namespace packsim {

/**
 * One rank's share of a vectorized AllToAll (AllToAll.vectorizedSizesBytes,
 * whose entry [i][j] is the bytes rank i sends rank j): the bytes it sends
 * each peer and receives from each, split over the workload's chunks. Every
 * chunk but the last carries size / numChunks bytes and the last carries the
 * rest, e.g. 1,001 bytes in 2 chunks are 500 and 501.
 *
 * Example usage:
 *
 *      const AllToAllVectorizedSizes sizes(workCfg, rank);
 *      const uint32_t firstChunkBytes = sizes.getSendSize(peer, 0);
 */
class AllToAllVectorizedSizes {
 public:
  /**
   * Take a rank's row and column of the workload's vectorizedSizesBytes.
   *
   * @param workCfg      An AllToAll workload whose numChunks is positive, as
   *                     AllToAllRank checks.
   * @param rank         The rank, below the workload's numEndpoints.
   *
   * @throw std::runtime_error     If vectorizedSizesBytes is not a
   *                               numEndpoints x numEndpoints matrix.
   * @throw std::invalid_argument  If an entry of its diagonal is not 0: a
   *                               rank sends nothing to itself.
   */
  AllToAllVectorizedSizes(
      const workload::thrift::Workload& workCfg,
      uint32_t rank);

  // Bytes of chunk `chunk` the rank sends `dstRank`.
  uint32_t getSendSize(uint32_t dstRank, uint32_t chunk) const;

  // Bytes of chunk `chunk` the rank receives from `srcRank`.
  uint32_t getRecvSize(uint32_t srcRank, uint32_t chunk) const;

  // Bytes the rank sends `dstRank`, over all chunks.
  uint32_t getTotalSendSize(uint32_t dstRank) const;

  // Bytes the rank receives from `srcRank`, over all chunks.
  uint32_t getTotalRecvSize(uint32_t srcRank) const;

 private:
  /**
   * Check the shape of the workload's vectorizedSizesBytes.
   *
   * @param workCfg      An AllToAll workload.
   *
   * @throw std::runtime_error     If vectorizedSizesBytes is not a
   *                               numEndpoints x numEndpoints matrix.
   * @throw std::invalid_argument  If an entry of its diagonal is not 0.
   */
  static void validateSizes(const workload::thrift::Workload& workCfg);

  /**
   * Split a pair's bytes over the chunks.
   *
   * @param totalSize    The pair's bytes over all chunks.
   * @param chunk        The chunk, below numChunks_.
   *
   * @return             totalSize / numChunks_, or for the last chunk the
   *                     rest of totalSize.
   */
  uint32_t getChunkSize(uint32_t totalSize, uint32_t chunk) const;

  // Bytes the rank sends each peer, by peer rank.
  std::vector<uint32_t> sendSizes_;
  // Bytes the rank receives from each peer, by peer rank.
  std::vector<uint32_t> recvSizes_;
  // Chunks each pair's bytes are split over.
  uint32_t numChunks_{1};
};

} // namespace packsim
