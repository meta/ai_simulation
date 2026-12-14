/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/transport-factory.h"

#include <memory>
#include <string>

#include <gtest/gtest.h>

#include "packsim/if/gen-cpp2/nic_config_types.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/transport/lsmr/if/gen-cpp2/lsmr_config_types.h"
#include "packsim/transport/lsmr/lsmr-transport.h"
#include "packsim/transport/transport.h"

namespace packsim {

class LsmrTransportFactoryTest : public ::testing::Test {
 protected:
  Scheduler scheduler_;
  SimContext simCtx_{&scheduler_, "LsmrTransportFactoryTest"};
  FlexDeviceId flexId_{{1, 0, 0, 0, 1}};
  std::string endpointName_{"Accel_0"};
  thrift::NicConfig nicConfig_;
};

TEST_F(LsmrTransportFactoryTest, LsmrConfigBuildsAnLsmrTransport) {
  // Arrange.
  nicConfig_.transport()->lsmr() = thrift::LsmrTransportConfig{};

  // Act.
  const std::unique_ptr<Transport> transport = makeTransport(
      {.simCtx = &simCtx_,
       .flexId = flexId_,
       .nicConfig = nicConfig_,
       .endpointName = endpointName_});

  // Assert.
  EXPECT_NE(dynamic_cast<lsmr::LsmrTransport*>(transport.get()), nullptr);
}

} // namespace packsim
