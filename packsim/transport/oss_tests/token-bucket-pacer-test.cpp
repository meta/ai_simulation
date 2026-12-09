/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/token-bucket-pacer.h"

#include <cstdint>
#include <optional>

#include <gtest/gtest.h>

#include "packsim/kernel/data-rate.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/transport/roce-constants.h"

namespace packsim {

class TokenBucketPacerTest : public ::testing::Test {
 protected:
  // The payload of a full-size RoCE packet, and the headers each packet costs.
  static constexpr uint32_t kPayloadBytes = kMaxRdmaPayload;
  static constexpr uint32_t kEncapBytes = 102;
  static constexpr uint32_t kPacketTokens = kPayloadBytes + kEncapBytes;

  // A pacer whose bucket holds at most `bucketSizeBytes` and wakes the socket
  // at `wakeupBytes`; it starts empty.
  void makePacer(
      const uint32_t bucketSizeBytes,
      const uint32_t wakeupBytes = kPacketTokens) {
    pacer_.emplace(
        simCtx_,
        FlexDeviceId{{1, 0, 0, 2}},
        TokenBucketPacer::Options{
            .bucketSizeBytes = bucketSizeBytes,
            .refreshPeriodNs = 100,
            .rate = DataRate("400Gbps"),
            .wakeupBytes = wakeupBytes,
            .encapBytes = kEncapBytes},
        [this] { ++wakeups_; });
  }

  // A pacer whose bucket holds at most `bucketSizeBytes`, filled up.
  void makeFullPacer(const uint32_t bucketSizeBytes) {
    makePacer(bucketSizeBytes);
    // 400 Gbps fills either bucket below in well under 10 us.
    scheduler_.runUntil(Time::fromUs(10));
  }

  Scheduler scheduler_;
  SimContext simCtx_{&scheduler_, 0};
  std::optional<TokenBucketPacer> pacer_;
  // How often the pacer woke the socket.
  int wakeups_{0};
};

TEST_F(TokenBucketPacerTest, TheBucketStartsEmpty) {
  makePacer(2 * kPacketTokens);

  EXPECT_EQ(0u, pacer_->adjustQuota(1 << 20));
}

TEST_F(
    TokenBucketPacerTest,
    ItWakesTheSocketOnceTheBucketReachesItsWakeupLevel) {
  // At 400 Gbps a refresh every 100 ns adds 5000 bytes, so three packets'
  // tokens take three refreshes.
  makePacer(4 * kPacketTokens, /*wakeupBytes=*/3 * kPacketTokens);

  scheduler_.runUntil(Time::fromNs(250));
  EXPECT_EQ(0, wakeups_);
  scheduler_.runUntil(Time::fromUs(10));
  EXPECT_EQ(1, wakeups_);
}

TEST_F(TokenBucketPacerTest, ACancelledRefreshWakesNoOne) {
  makePacer(2 * kPacketTokens);

  pacer_->cancelRefresh();
  scheduler_.runUntil(Time::fromUs(10));

  EXPECT_EQ(0, wakeups_);
}

TEST_F(TokenBucketPacerTest, TokensThatOnlyPayTheHeadersBuyNoShorterPacket) {
  makeFullPacer(kPacketTokens + kEncapBytes);

  EXPECT_EQ(kPayloadBytes, pacer_->adjustQuota(1 << 20));
}

TEST_F(TokenBucketPacerTest, TheQuotaPaysForEachPacketsHeaders) {
  makeFullPacer(2 * kPacketTokens);

  EXPECT_EQ(2 * kPayloadBytes, pacer_->adjustQuota(1 << 20));
}

TEST_F(TokenBucketPacerTest, TokensLeftOverPayForAShorterLastPacket) {
  makeFullPacer(2 * kPacketTokens + 200);

  EXPECT_EQ(
      2 * kPayloadBytes + 200 - kEncapBytes, pacer_->adjustQuota(1 << 20));
}

TEST_F(TokenBucketPacerTest, AShortSendTakesItsShareOfAPacketsHeaders) {
  makeFullPacer(2 * kPacketTokens);
  // A socket asks for its quota before every send.
  ASSERT_EQ(2 * kPayloadBytes, pacer_->adjustQuota(1 << 20));

  // 1000 payload bytes are 1000 / 4096 of a packet, so they take that share
  // of its 102 header bytes, truncated: 1000 + 24 tokens, not 1000 + 102.
  pacer_->onBytesSent(1000);

  // What is left pays for a full packet and a shorter one, each with headers.
  EXPECT_EQ(
      2 * kPacketTokens - 1024 - 2 * kEncapBytes, pacer_->adjustQuota(1 << 20));
}

TEST_F(TokenBucketPacerTest, TheQuotaIsAtMostTheRequest) {
  makeFullPacer(2 * kPacketTokens);

  EXPECT_EQ(100u, pacer_->adjustQuota(100));
}

TEST_F(TokenBucketPacerTest, ASendTakesItsPayloadAndItsHeaders) {
  makeFullPacer(2 * kPacketTokens);
  // A socket asks for its quota before every send.
  ASSERT_EQ(2 * kPayloadBytes, pacer_->adjustQuota(1 << 20));

  pacer_->onBytesSent(kPayloadBytes);

  EXPECT_EQ(kPayloadBytes, pacer_->adjustQuota(1 << 20));
}

TEST_F(TokenBucketPacerTest, SetRateChangesTheRate) {
  makeFullPacer(kPacketTokens);

  pacer_->setRate(DataRate("100Gbps"));

  EXPECT_EQ(DataRate("100Gbps"), pacer_->rate());
}

} // namespace packsim
