/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <optional>
#include <string>
#include <tuple>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/nic/nic-datapath.h"

namespace packsim {

namespace {

using ::testing::ElementsAre;

constexpr uint64_t kTxDelayNs = 5;
constexpr uint64_t kRxDelayNs = 7;

// A datapath whose synchronous forms give fixed delays and record every packet
// they reserve, so that a test sees what the callback forms ask of them.
class FixedDelayDatapath final : public INicDatapath {
 public:
  FixedDelayDatapath(const Time txDelay, const std::optional<Time> rxDelay)
      : txDelay_(txDelay), rxDelay_(rxDelay) {}

  Time reserveTx(const TxPacket& packet) override {
    txPackets.emplace_back(packet);
    return txDelay_;
  }

  std::optional<Time> reserveRx(const RxPacket& packet) override {
    rxPackets.emplace_back(packet);
    return rxDelay_;
  }

  // The delay of the packets reserveTx() reserves from now on.
  void setTxDelay(const Time txDelay) {
    txDelay_ = txDelay;
  }

  // The packets the synchronous forms reserved, in the order they did.
  std::vector<TxPacket> txPackets;
  std::vector<RxPacket> rxPackets;

 private:
  Time txDelay_;
  std::optional<Time> rxDelay_;
};

// The fields of a payload access, to compare one with another.
std::tuple<uint64_t, std::optional<uint64_t>, std::optional<uint32_t>>
getFields(const INicDatapath::PayloadAccess& access) {
  return {access.bytes, access.addr, access.regionKey};
}

} // namespace

class NicDatapathTest : public ::testing::Test {
 protected:
  Scheduler scheduler_;
  SimContext simCtx_{&scheduler_, "NicDatapathTest"};
};

TEST_F(NicDatapathTest, TxCallbackRunsFromAnEventAtTheSynchronousDelay) {
  // Arrange
  FixedDelayDatapath datapath(Time::fromNs(kTxDelayNs), std::nullopt);
  std::optional<Time> readyTime;

  // Act
  datapath.reserveTxWithCallback(
      simCtx_, {}, [&] { readyTime = simCtx_.now(); });
  const bool ranInsideTheCall = readyTime.has_value();
  scheduler_.run();

  // Assert
  EXPECT_FALSE(ranInsideTheCall);
  EXPECT_EQ(readyTime, Time::fromNs(kTxDelayNs));
}

TEST_F(NicDatapathTest, TxCallbackTakesTheEventOrderOfAScheduleAtTheCall) {
  // Arrange: two events at the packet's delay, scheduled just before and just
  // after it is reserved. Events at the same time run in the order they were
  // scheduled, so the callback runs between them only if the reservation
  // schedules it as the synchronous form's caller would.
  FixedDelayDatapath datapath(Time::fromNs(kTxDelayNs), std::nullopt);
  std::vector<std::string> order;
  simCtx_.schedule(
      Time::fromNs(kTxDelayNs), [&] { order.emplace_back("before"); });
  datapath.reserveTxWithCallback(
      simCtx_, {}, [&] { order.emplace_back("packet"); });
  simCtx_.schedule(
      Time::fromNs(kTxDelayNs), [&] { order.emplace_back("after"); });

  // Act
  scheduler_.run();

  // Assert
  EXPECT_THAT(order, ElementsAre("before", "packet", "after"));
}

TEST_F(
    NicDatapathTest,
    RxCallbackRunsInsideTheCallWhenTheNicHandsThePacketOverAsItArrives) {
  // Arrange
  FixedDelayDatapath datapath(Time{}, /*rxDelay=*/std::nullopt);
  int calls = 0;

  // Act
  datapath.reserveRxWithCallback(simCtx_, {}, [&] { ++calls; });
  const int callsInsideTheCall = calls;
  scheduler_.run();

  // Assert: it ran once, before the call returned.
  EXPECT_EQ(callsInsideTheCall, 1);
  EXPECT_EQ(calls, 1);
}

TEST_F(NicDatapathTest, RxCallbackRunsFromAnEventAtTheSynchronousDelay) {
  // Arrange
  FixedDelayDatapath datapath(Time{}, Time::fromNs(kRxDelayNs));
  std::optional<Time> readyTime;

  // Act
  datapath.reserveRxWithCallback(
      simCtx_, {}, [&] { readyTime = simCtx_.now(); });
  const bool ranInsideTheCall = readyTime.has_value();
  scheduler_.run();

  // Assert
  EXPECT_FALSE(ranInsideTheCall);
  EXPECT_EQ(readyTime, Time::fromNs(kRxDelayNs));
}

TEST_F(NicDatapathTest, TxCallbackFormReservesThePacketOnceAsGiven) {
  // Arrange
  FixedDelayDatapath datapath(Time::fromNs(kTxDelayNs), std::nullopt);
  const INicDatapath::PayloadAccess read{
      .bytes = 4096, .addr = 0x2000000, .regionKey = std::nullopt};

  // Act
  datapath.reserveTxWithCallback(
      simCtx_, {.payloadRead = read, .portSlot = 3}, [] {});

  // Assert
  ASSERT_EQ(datapath.txPackets.size(), 1U);
  ASSERT_TRUE(datapath.txPackets[0].payloadRead.has_value());
  EXPECT_EQ(getFields(*datapath.txPackets[0].payloadRead), getFields(read));
  EXPECT_EQ(datapath.txPackets[0].portSlot, 3);
}

TEST_F(NicDatapathTest, RxCallbackFormReservesThePacketOnceAsGiven) {
  // Arrange
  FixedDelayDatapath datapath(Time{}, Time::fromNs(kRxDelayNs));
  const INicDatapath::PayloadAccess write{
      .bytes = 1024, .addr = 0x3000000, .regionKey = 9};

  // Act
  datapath.reserveRxWithCallback(
      simCtx_, {.payloadWrite = write, .portSlot = 2}, [] {});

  // Assert
  ASSERT_EQ(datapath.rxPackets.size(), 1U);
  ASSERT_TRUE(datapath.rxPackets[0].payloadWrite.has_value());
  EXPECT_EQ(getFields(*datapath.rxPackets[0].payloadWrite), getFields(write));
  EXPECT_EQ(datapath.rxPackets[0].portSlot, 2);
}

TEST_F(NicDatapathTest, TxCallbacksRunInTheOrderOfTheSynchronousDelays) {
  // Arrange: two packets with the same delay, then a third, reserved last,
  // with a shorter one. The callback form keeps the synchronous form's order:
  // equal delays in the order of reservation, and a shorter delay first, as a
  // packet without a payload read may leave before a data packet reserved
  // ahead of it.
  FixedDelayDatapath datapath(Time::fromNs(kTxDelayNs), std::nullopt);
  std::vector<std::string> order;
  datapath.reserveTxWithCallback(
      simCtx_, {}, [&] { order.emplace_back("first"); });
  datapath.reserveTxWithCallback(
      simCtx_, {}, [&] { order.emplace_back("second"); });
  datapath.setTxDelay(Time::fromNs(kTxDelayNs - 3));
  datapath.reserveTxWithCallback(
      simCtx_, {}, [&] { order.emplace_back("third"); });

  // Act
  scheduler_.run();

  // Assert
  EXPECT_THAT(order, ElementsAre("third", "first", "second"));
}

TEST_F(NicDatapathTest, TxCallbackFormAbortsOnAnEmptyCallback) {
  FixedDelayDatapath datapath(Time::fromNs(kTxDelayNs), std::nullopt);

  EXPECT_DEATH(
      datapath.reserveTxWithCallback(simCtx_, {}, nullptr),
      "a packet reserved for transmit has no ready callback");
}

TEST_F(NicDatapathTest, RxCallbackFormAbortsOnAnEmptyCallback) {
  FixedDelayDatapath datapath(Time::fromNs(kTxDelayNs), std::nullopt);

  EXPECT_DEATH(
      datapath.reserveRxWithCallback(simCtx_, {}, nullptr),
      "a packet reserved for receive has no ready callback");
}

} // namespace packsim
