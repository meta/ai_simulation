/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/queues/queue-filter.h"

#include <cstdint>
#include <stdexcept>
#include <string>
#include <utility>

#include <fmt/format.h>
#include <folly/container/F14Map.h>
#include <folly/container/detail/F14Policy.h>
#include <thrift/lib/cpp2/FieldRef.h>

namespace packsim {

DscpQueueFilter::DscpQueueFilter(
    const packsim::thrift::QueueFilterConfig& filterCfg) {
  queueByDscp_.fill(kDefaultQueueIndex);
  for (const auto& [dscp, queue] : *filterCfg.fieldToQueue()) {
    requireDscpKey("fieldToQueue", dscp);
    queueByDscp_[dscp] = queue;
  }
  colorByDscp_.fill(kDefaultColor);
  for (const auto& [dscp, color] : *filterCfg.fieldToColor()) {
    requireDscpKey("fieldToColor", dscp);
    colorByDscp_[dscp] = color;
  }
}

void DscpQueueFilter::requireDscpKey(
    const std::string& mapName,
    const uint32_t dscp) {
  if (dscp >= kNumDscpValues) {
    throw std::invalid_argument(
        fmt::format(
            "QueueFilterConfig.{} has DSCP key {}, but DSCP is a 6-bit value "
            "below {}.",
            mapName,
            dscp,
            kNumDscpValues));
  }
}

} // namespace packsim
