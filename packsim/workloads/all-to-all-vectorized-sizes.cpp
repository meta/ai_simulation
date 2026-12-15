/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/workloads/all-to-all-vectorized-sizes.h"

#include <stdexcept>

#include <fmt/format.h>

namespace packsim {

AllToAllVectorizedSizes::AllToAllVectorizedSizes(
    const workload::thrift::Workload& workCfg,
    const uint32_t rank) {
  validateSizes(workCfg);
  const auto& allToAllCfg = *workCfg.config()->allToAll();
  const auto& sizes = *allToAllCfg.vectorizedSizesBytes();
  const uint32_t numRanks = *workCfg.numEndpoints();
  numChunks_ = *allToAllCfg.numChunks();

  sendSizes_.reserve(numRanks);
  recvSizes_.reserve(numRanks);
  for (uint32_t peer = 0; peer < numRanks; peer++) {
    sendSizes_.emplace_back(sizes[rank][peer]);
    recvSizes_.emplace_back(sizes[peer][rank]);
  }
}

uint32_t AllToAllVectorizedSizes::getSendSize(
    const uint32_t dstRank,
    const uint32_t chunk) const {
  return getChunkSize(sendSizes_.at(dstRank), chunk);
}

uint32_t AllToAllVectorizedSizes::getRecvSize(
    const uint32_t srcRank,
    const uint32_t chunk) const {
  return getChunkSize(recvSizes_.at(srcRank), chunk);
}

uint32_t AllToAllVectorizedSizes::getTotalSendSize(
    const uint32_t dstRank) const {
  return sendSizes_.at(dstRank);
}

uint32_t AllToAllVectorizedSizes::getTotalRecvSize(
    const uint32_t srcRank) const {
  return recvSizes_.at(srcRank);
}

void AllToAllVectorizedSizes::validateSizes(
    const workload::thrift::Workload& workCfg) {
  const auto& sizes = *(*workCfg.config()->allToAll()).vectorizedSizesBytes();
  const uint32_t numRanks = *workCfg.numEndpoints();

  // A rank reads its send row sizes[rank][*] and its recv column
  // sizes[*][rank], so a matrix that is not square would index out of bounds.
  if (sizes.size() != numRanks) {
    throw std::runtime_error(
        fmt::format(
            "vectorizedSizesBytes has {} rows but the workload has {} ranks; expected a numRanks x numRanks matrix",
            sizes.size(),
            numRanks));
  }
  for (uint32_t i = 0; i < numRanks; i++) {
    if (sizes[i].size() != numRanks) {
      throw std::runtime_error(
          fmt::format(
              "vectorizedSizesBytes row {} has {} columns but the workload has {} ranks; expected a numRanks x numRanks matrix",
              i,
              sizes[i].size(),
              numRanks));
    }
  }
  for (uint32_t i = 0; i < numRanks; i++) {
    if (sizes[i][i] != 0) {
      throw std::invalid_argument(
          fmt::format(
              "Workload {}: vectorizedSizesBytes[{}][{}] is {}, but a rank "
              "sends nothing to itself, so the diagonal must be 0",
              *workCfg.name(),
              i,
              i,
              sizes[i][i]));
    }
  }
}

uint32_t AllToAllVectorizedSizes::getChunkSize(
    const uint32_t totalSize,
    const uint32_t chunk) const {
  const uint32_t chunkSize = totalSize / numChunks_;
  return chunk < numChunks_ - 1 ? chunkSize
                                : totalSize - (numChunks_ - 1) * chunkSize;
}

} // namespace packsim
