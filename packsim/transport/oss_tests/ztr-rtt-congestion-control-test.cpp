/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/ztr-rtt-congestion-control.h"

#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/roce_v2_config_types.h"
#include "packsim/kernel/data-rate.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/duration.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/transport/congestion-control.h"
#include "packsim/transport/oss_tests/ztr-rtt-rate-test-params.h"
#include "packsim/transport/ztr-rtt-rate.h"

namespace packsim {

using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

namespace {

using Defaults = ZtrRttRateTestParams;

constexpr uint32_t kEncapBytes = 102;
const FlexDeviceId kSrc{{1, 0, 0, 1}};
const FlexDeviceId kDst{{1, 0, 0, 2}};

// Counts the CNPs and wakeups the controller asks its socket for.
class RecordingSocket final : public CongestionControlSocket {
 public:
  void emitCongestionNotification() override {
    ++cnps;
  }
  void wakeupForSend() override {
    ++wakeups;
  }

  int cnps{0};
  int wakeups{0};
};

} // namespace

class ZtrRttCongestionControlTest : public ::testing::Test {
 protected:
  void makeController(const packsim::thrift::ZtrRttCcConfig& cfg = {}) {
    cc_ = std::make_unique<ZtrRttCongestionControl>(
        socket_,
        simCtx_,
        ZtrRttCongestionControl::Options{
            .cfg = cfg,
            .src = kSrc,
            .dst = kDst,
            .localQpn = 7,
            .nicSpeed = DataRate("800Gbps"),
            .encapBytes = kEncapBytes});
  }

  // Run `fn` when the clock reaches `when`, then stop there.
  template <typename TFunc>
  void runAt(const Time when, TFunc fn) {
    simCtx_.schedule(Duration::between(simCtx_.now(), when), std::move(fn));
    scheduler_.runUntil(when + Duration(1));
  }

  // Run every event before `when`.
  void runUntil(const Time when) {
    scheduler_.runUntil(when);
  }

  // At `when`, ask for a probe and put it on the wire.
  uint32_t sendProbe(const Time when) {
    uint32_t probeId = 0;
    runAt(when, [&] {
      const auto request = cc_->takeRttProbeRequest();
      ASSERT_TRUE(request.has_value());
      probeId = *request;
      cc_->onRttProbeSent(probeId, simCtx_.now());
    });
    return probeId;
  }

  // At `when`, deliver the echo of `probeId` with a sample of `rtt`.
  void
  receiveEcho(const Time when, const uint32_t probeId, const Duration rtt) {
    runAt(when, [&] { cc_->onRttSample(probeId, RttSample{.rtt = rtt}); });
  }

  Scheduler scheduler_;
  SimContext simCtx_{&scheduler_, 0};
  RecordingSocket socket_;
  std::unique_ptr<ZtrRttCongestionControl> cc_;
};

TEST(ZtrRttCcConfigTest, TheDefaultsAreThePublicIntegerEncodings) {
  const packsim::thrift::ZtrRttCcConfig cfg;

  EXPECT_EQ(6553u, *cfg.alphaFxp16());
  EXPECT_EQ(63570u, *cfg.maxDecFxp16());
  EXPECT_EQ(69468u, *cfg.maxIncFxp16());
  EXPECT_EQ(9u, *cfg.aiBytesPer100Gbps());
  EXPECT_EQ(300u, *cfg.haiBytesPer100Gbps());
  EXPECT_EQ(7'000'000u, *cfg.haiPeriodNs());
  EXPECT_EQ(15'000u, *cfg.congestionDelayThresholdNs());
  EXPECT_EQ(250'000u, *cfg.maxDelayNs());
  EXPECT_EQ(65536u, *cfg.rateOnFirstCongestionFxp20());
  EXPECT_TRUE(*cfg.txDecEnabled());
  EXPECT_EQ(0u, *cfg.bandwidthGbps());
  EXPECT_EQ(1'000'000u, *cfg.probeTimeoutNs());
}

TEST(ZtrRttCcConfigTest, ThePacerHoldsOneSendTurnAndRefreshesEveryNanosecond) {
  const packsim::thrift::ZtrRttCcConfig cfg;

  // 16 packets of 4096 bytes, each with kEncapBytes of headers.
  EXPECT_EQ(16 * (4096 + kEncapBytes), *cfg.rateLimiterBucketSizeBytes());
  EXPECT_EQ(1u, *cfg.rateLimiterRefreshPeriodNs());
}

TEST(ZtrRttCcConfigTest, TheDefaultsDecodeToThePublicValuesAtTheLineRate) {
  const ZtrRttRate::Params expected = Defaults::defaults();

  const ZtrRttRate::Params params = ZtrRttCongestionControl::decodeParams(
      packsim::thrift::ZtrRttCcConfig{}, DataRate("800Gbps"));

  EXPECT_EQ(expected.alpha, params.alpha);
  EXPECT_EQ(expected.maxDec, params.maxDec);
  EXPECT_EQ(expected.maxInc, params.maxInc);
  EXPECT_EQ(expected.aiBytes, params.aiBytes);
  EXPECT_EQ(expected.haiBytes, params.haiBytes);
  EXPECT_EQ(expected.haiPeriod, params.haiPeriod);
  EXPECT_EQ(expected.congestionDelayThreshold, params.congestionDelayThreshold);
  EXPECT_EQ(expected.maxDelay, params.maxDelay);
  EXPECT_EQ(expected.rateOnFirstCongestion, params.rateOnFirstCongestion);
  EXPECT_EQ(expected.isTxDecEnabled, params.isTxDecEnabled);
  EXPECT_EQ(expected.probeTimeout, params.probeTimeout);
  EXPECT_EQ(expected.bandwidthBytesPerFs, params.bandwidthBytesPerFs);
}

TEST(ZtrRttCcConfigTest, AiAndHaiScaleWithBandwidth) {
  const ZtrRttRate::Params params = ZtrRttCongestionControl::decodeParams(
      packsim::thrift::ZtrRttCcConfig{}, DataRate("400Gbps"));

  // 9 and 300 bytes per 100 Gbps.
  EXPECT_EQ(36.0, params.aiBytes);
  EXPECT_EQ(1200.0, params.haiBytes);
}

TEST(ZtrRttCcConfigTest, BandwidthIsTheLineRateWhenUnset) {
  const packsim::thrift::ZtrRttCcConfig cfg;

  EXPECT_EQ(
      DataRate("800Gbps"),
      ZtrRttCongestionControl::resolveBandwidth(cfg, DataRate("800Gbps")));
}

TEST(ZtrRttCcConfigTest, BandwidthIsTheConfiguredRateWhenSet) {
  packsim::thrift::ZtrRttCcConfig cfg;
  cfg.bandwidthGbps() = 400;

  EXPECT_EQ(
      DataRate("400Gbps"),
      ZtrRttCongestionControl::resolveBandwidth(cfg, DataRate("800Gbps")));
}

TEST(ZtrRttCcConfigTest, ALineRateBelowThePublicRangeIsRejectedWhenUnset) {
  EXPECT_THAT(
      [&] {
        ZtrRttCongestionControl::validateConfig(
            packsim::thrift::ZtrRttCcConfig{}, DataRate("50Gbps"), kEncapBytes);
      },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "BW_G is the NIC speed, 50 Gbps, outside [100, 800]: set "
          "bandwidthGbps")));
}

TEST(
    ZtrRttCcConfigTest,
    ALineRateAFractionOfAGbpsAboveThePublicRangeIsRejectedWhenUnset) {
  EXPECT_THAT(
      [&] {
        ZtrRttCongestionControl::validateConfig(
            packsim::thrift::ZtrRttCcConfig{},
            DataRate("800.5Gbps"),
            kEncapBytes);
      },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "BW_G is the NIC speed, 800.5 Gbps, outside [100, 800]: set "
          "bandwidthGbps")));
}

TEST(ZtrRttCcConfigTest, TheDefaultsAreValid) {
  EXPECT_NO_THROW(
      ZtrRttCongestionControl::validateConfig(
          packsim::thrift::ZtrRttCcConfig{}, DataRate("800Gbps"), kEncapBytes));
}

TEST(ZtrRttCcConfigTest, AFieldOutsideItsRangeIsNamed) {
  packsim::thrift::ZtrRttCcConfig cfg;
  cfg.maxDecFxp16() = 0;

  EXPECT_THAT(
      [&] {
        ZtrRttCongestionControl::validateConfig(
            cfg, DataRate("800Gbps"), kEncapBytes);
      },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("ZtrRttCcConfig.maxDecFxp16 is 0, outside [1, 65536]")));
}

TEST(ZtrRttCcConfigTest, ABandwidthAboveTheLineRateIsRejected) {
  packsim::thrift::ZtrRttCcConfig cfg;
  cfg.bandwidthGbps() = 800;

  EXPECT_THAT(
      [&] {
        ZtrRttCongestionControl::validateConfig(
            cfg, DataRate("400Gbps"), kEncapBytes);
      },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "ZtrRttCcConfig.bandwidthGbps is 800, outside [100, 400]")));
}

TEST(ZtrRttCcConfigTest, ABucketThatCannotHoldAFullTurnIsRejected) {
  packsim::thrift::ZtrRttCcConfig cfg;
  // One byte short of 16 packets of 4096 bytes, each with its headers.
  cfg.rateLimiterBucketSizeBytes() = 16 * (4096 + kEncapBytes) - 1;

  EXPECT_THAT(
      [&] {
        ZtrRttCongestionControl::validateConfig(
            cfg, DataRate("800Gbps"), kEncapBytes);
      },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "ZtrRttCcConfig.rateLimiterBucketSizeBytes is 67167, below the "
          "67168 bytes of a full send turn")));
}

TEST_F(
    ZtrRttCongestionControlTest,
    TheConstructorRejectsAFieldOutsideItsRange) {
  packsim::thrift::ZtrRttCcConfig cfg;
  cfg.maxDecFxp16() = 0;

  EXPECT_THAT(
      [&] { makeController(cfg); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("ZtrRttCcConfig.maxDecFxp16 is 0, outside [1, 65536]")));
}

TEST_F(ZtrRttCongestionControlTest, ASocketWaitsForAFullTurnOfTokens) {
  makeController();
  EXPECT_TRUE(cc_->isSendBlocked());

  // 800 Gbps fills the 67168-byte bucket in 672 ns.
  runUntil(Time::fromNs(672));
  EXPECT_TRUE(cc_->isSendBlocked());
  runUntil(Time::fromNs(673));
  ASSERT_FALSE(cc_->isSendBlocked());

  runAt(Time::fromNs(700), [&] {
    ASSERT_EQ(65536u, cc_->adjustQuota(65536));
    cc_->onBytesSent(65536);
  });
  EXPECT_TRUE(cc_->isSendBlocked());
}

TEST_F(
    ZtrRttCongestionControlTest,
    TheSocketIsWokenOnceTheBucketHoldsAFullTurn) {
  makeController();

  runUntil(Time::fromNs(672));
  EXPECT_EQ(0, socket_.wakeups);
  runUntil(Time::fromNs(700));
  EXPECT_EQ(1, socket_.wakeups);
}

TEST_F(ZtrRttCongestionControlTest, ALargerBucketLetsTheSocketSendAtAFullTurn) {
  packsim::thrift::ZtrRttCcConfig cfg;
  cfg.rateLimiterBucketSizeBytes() = 2 * 16 * (4096 + kEncapBytes);
  makeController(cfg);

  // Half the bucket, a full turn, at 672 ns at 800 Gbps.
  runUntil(Time::fromNs(700));

  EXPECT_FALSE(cc_->isSendBlocked());
  EXPECT_EQ(1, socket_.wakeups);
}

TEST_F(
    ZtrRttCongestionControlTest,
    ASocketHeldBackAfterItsQueuePairDrainedIsWokenOnceItsTurnRefills) {
  makeController();
  // A turn at 1 us empties the bucket, which holds a turn again 672 ns later.
  runAt(Time::fromUs(1), [&] {
    ASSERT_EQ(65536u, cc_->adjustQuota(65536));
    cc_->onBytesSent(65536);
  });
  const int wakeupsBefore = socket_.wakeups;
  // The queue pair drains, then has work again before the bucket refills.
  runAt(Time::fromNs(1100), [&] { cc_->cancelTimers(); });
  runAt(Time::fromNs(1200), [&] {
    ASSERT_TRUE(cc_->isSendBlocked());
    cc_->onSendBlocked();
  });

  runUntil(Time::fromUs(3));

  EXPECT_EQ(wakeupsBefore + 1, socket_.wakeups);
}

TEST_F(
    ZtrRttCongestionControlTest,
    HoldingBackASocketWhileItsWakeupIsPendingAddsNone) {
  makeController();
  runAt(Time::fromUs(1), [&] {
    ASSERT_EQ(65536u, cc_->adjustQuota(65536));
    cc_->onBytesSent(65536);
  });
  const int wakeupsBefore = socket_.wakeups;
  runAt(Time::fromNs(1200), [&] {
    ASSERT_TRUE(cc_->isSendBlocked());
    cc_->onSendBlocked();
    cc_->onSendBlocked();
  });

  runUntil(Time::fromUs(3));

  EXPECT_EQ(wakeupsBefore + 1, socket_.wakeups);
}

TEST_F(ZtrRttCongestionControlTest, OnlyOneProbeIsAskedForAtATime) {
  makeController();

  runAt(Time::fromUs(1), [&] {
    EXPECT_EQ(std::optional<uint32_t>{1}, cc_->takeRttProbeRequest());
    EXPECT_EQ(std::nullopt, cc_->takeRttProbeRequest());
  });
}

TEST_F(ZtrRttCongestionControlTest, ATurnThatSentNothingIsNoTxEvent) {
  makeController();
  sendProbe(Time::fromUs(1));

  // 40 us after the probe left, past the target of 15 us.
  runAt(Time::fromUs(41), [&] { cc_->onBytesSent(0); });
  EXPECT_EQ(1.0, cc_->rate());

  // A socket asks for its quota before every send.
  runAt(Time::fromUs(42), [&] {
    ASSERT_EQ(4096u, cc_->adjustQuota(4096));
    cc_->onBytesSent(4096);
  });
  EXPECT_DOUBLE_EQ(Defaults::kMaxDec, cc_->rate());
  EXPECT_EQ(1u, cc_->counters().txDec);
}

TEST_F(ZtrRttCongestionControlTest, ARequestedProbeThatNeverLeavesTimesOut) {
  makeController();
  runAt(Time::fromUs(1), [&] { (void)cc_->takeRttProbeRequest(); });

  runUntil(Time::fromUs(1) + Duration::fromMs(1) + Duration(1));

  EXPECT_EQ(1u, cc_->counters().probeTimeout);
  runAt(Time::fromMs(2), [&] {
    EXPECT_EQ(std::optional<uint32_t>{2}, cc_->takeRttProbeRequest());
  });
}

TEST_F(
    ZtrRttCongestionControlTest,
    AProbeThatLeavesAfterItsRequestTimedOutArmsNoTimeout) {
  makeController();
  runAt(Time::fromUs(1), [&] { (void)cc_->takeRttProbeRequest(); });
  runUntil(Time::fromUs(1) + Duration::fromMs(1) + Duration(1));
  ASSERT_EQ(1u, cc_->counters().probeTimeout);

  runAt(Time::fromUs(1500), [&] { cc_->onRttProbeSent(1, simCtx_.now()); });
  runUntil(Time::fromMs(4));

  EXPECT_EQ(1u, cc_->counters().probeTimeout);
}

TEST_F(ZtrRttCongestionControlTest, AProbeTimesOutOneTimeoutAfterItLeft) {
  makeController();
  uint32_t probeId = 0;
  runAt(Time::fromUs(1), [&] { probeId = *cc_->takeRttProbeRequest(); });
  runAt(
      Time::fromUs(500), [&] { cc_->onRttProbeSent(probeId, simCtx_.now()); });

  // Past one timeout from the request, short of one from the departure.
  runUntil(Time::fromUs(1400));
  EXPECT_EQ(0u, cc_->counters().probeTimeout);

  runUntil(Time::fromUs(1501));
  EXPECT_EQ(1u, cc_->counters().probeTimeout);
}

TEST_F(ZtrRttCongestionControlTest, AnEchoCancelsTheProbeTimeout) {
  makeController();
  const uint32_t probeId = sendProbe(Time::fromUs(1));
  receiveEcho(Time::fromUs(6), probeId, Duration::fromUs(5));

  runUntil(Time::fromMs(5));

  EXPECT_EQ(0u, cc_->counters().probeTimeout);
  EXPECT_EQ(1u, cc_->rttSamples());
}

TEST_F(ZtrRttCongestionControlTest, AProbeOutWhenTimersAreCancelledTimesOut) {
  makeController();
  sendProbe(Time::fromUs(1));
  runAt(Time::fromUs(2), [&] { cc_->cancelTimers(); });

  runUntil(Time::fromMs(2));

  EXPECT_EQ(1u, cc_->counters().probeTimeout);
}

TEST_F(ZtrRttCongestionControlTest, AnEchoArrivingAfterALaterProbeIsIgnored) {
  makeController();
  const uint32_t first = sendProbe(Time::fromUs(1));
  runUntil(Time::fromMs(2));
  const uint32_t second = sendProbe(Time::fromMs(2));

  receiveEcho(
      Time::fromMs(2) + Duration::fromUs(5), second, Duration::fromUs(5));
  receiveEcho(
      Time::fromMs(2) + Duration::fromUs(6), first, Duration::fromUs(400));

  EXPECT_EQ(1u, cc_->rttSamples());
  EXPECT_EQ(1.0, cc_->rate());
}

TEST_F(ZtrRttCongestionControlTest, ASampleReprogramsTheBucketAtTheNewRate) {
  makeController();
  const uint32_t probeId = sendProbe(Time::fromUs(1));

  receiveEcho(Time::fromUs(21), probeId, Duration::fromUs(20));

  ASSERT_DOUBLE_EQ(Defaults::kMaxDec, cc_->rate());
  EXPECT_EQ(
      DataRate(static_cast<uint64_t>(Defaults::kMaxDec * 800e9)),
      cc_->pacingRate());
}

TEST_F(ZtrRttCongestionControlTest, ASendTurnDecreaseReprogramsTheBucket) {
  makeController();
  sendProbe(Time::fromUs(1));

  // 41 us after the probe left, past the target of 15 us.
  runAt(Time::fromUs(42), [&] {
    ASSERT_EQ(4096u, cc_->adjustQuota(4096));
    cc_->onBytesSent(4096);
  });

  ASSERT_DOUBLE_EQ(Defaults::kMaxDec, cc_->rate());
  EXPECT_EQ(
      DataRate(static_cast<uint64_t>(Defaults::kMaxDec * 800e9)),
      cc_->pacingRate());
  EXPECT_DOUBLE_EQ(Defaults::kMaxDec, cc_->minRate());
}

TEST_F(ZtrRttCongestionControlTest, FirstCongestionPacesAtItsRateOfTheLine) {
  makeController();
  const uint32_t probeId = sendProbe(Time::fromUs(1));

  receiveEcho(Time::fromUs(301), probeId, Duration::fromUs(300));

  EXPECT_EQ(Defaults::kRateOnFirstCongestion, cc_->rate());
  EXPECT_EQ(DataRate("50Gbps"), cc_->pacingRate());
  EXPECT_EQ(Defaults::kRateOnFirstCongestion, cc_->minRate());
}

TEST_F(ZtrRttCongestionControlTest, ACnpLeavesTheRateAsItIs) {
  makeController();

  cc_->onCongestionSignal();

  EXPECT_EQ(1.0, cc_->rate());
  EXPECT_EQ(DataRate("800Gbps"), cc_->pacingRate());
}

TEST_F(ZtrRttCongestionControlTest, AnUnmarkedPacketGetsNoCnp) {
  makeController();

  cc_->onPacketReceived(/*ecnCe=*/false);

  EXPECT_EQ(0, socket_.cnps);
}

TEST_F(ZtrRttCongestionControlTest, ACeMarkedPacketIsAnsweredWithACnp) {
  makeController();

  cc_->onPacketReceived(/*ecnCe=*/true);

  EXPECT_EQ(1, socket_.cnps);
}

} // namespace packsim
