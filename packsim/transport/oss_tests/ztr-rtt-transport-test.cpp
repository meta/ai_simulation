/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <fmt/format.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/FieldRef.h>

#include "packsim/if/gen-cpp2/nic_config_types.h"
#include "packsim/if/gen-cpp2/results_types.h"
#include "packsim/if/gen-cpp2/roce_v2_config_types.h"
#include "packsim/if/gen-cpp2/transport_stats_types.h"
#include "packsim/kernel/data-rate.h"
#include "packsim/kernel/device-id.h"
#include "packsim/kernel/duration.h"
#include "packsim/kernel/scheduler.h"
#include "packsim/kernel/sim-context.h"
#include "packsim/kernel/time.h"
#include "packsim/packet/pfc.h"
#include "packsim/packet/ptr/PacketPtr.h"
#include "packsim/packet/roce-rtt-probe.h"
#include "packsim/transport/congestion-control.h"
#include "packsim/transport/oss_tests/roce-transport-sim-fixture.h"
#include "packsim/transport/oss_tests/ztr-rtt-rate-test-params.h"
#include "packsim/transport/roce-base.h"
#include "packsim/transport/roce-constants.h"
#include "packsim/transport/transport.h"
#include "packsim/transport/ztr-rtt-congestion-control.h"

namespace packsim {

namespace {

using Defaults = ZtrRttRateTestParams;

// One send turn.
constexpr uint32_t kTurnBytes = kSendTurnBytes;
// RoceTransportSimTest's NIC speed, BW_G here.
constexpr double kNicGbps = 400;
// BW_G in bytes per femtosecond: 1e9 bits per Gbps, 8 bits per byte, 1e15 fs
// per second.
constexpr double kBandwidthBytesPerFs = kNicGbps * 1e9 / 8 / 1e15;
// HAI adds 300 bytes per 100 Gbps of BW_G: 1200 at 400 Gbps.
constexpr double kHaiBytes = 300 * kNicGbps / 100;
constexpr double kFirstCongestionRate = Defaults::kRateOnFirstCongestion;

// A RoCEv2 transport to which a test can add what connect() never builds on a
// ZTR-RTT NIC: a socket without congestion control.
class SocketAddingRoceTransport final : public RoceTransportBase {
 public:
  using RoceTransportBase::RoceTransportBase;

  // Add a socket to `dst` without congestion control.
  void addSocketWithoutCongestionControl(const FlexDeviceId& dst) {
    sockets_.emplace_back(
        std::make_unique<RoceSocketBase>(
            this, id_, dst, /*port=*/1234, /*localQPN=*/0, /*remoteQPN=*/0));
  }
};

} // namespace

// A ZTR-RTT queue pair between two RoCEv2 transports over a loopback wire on
// which each test sets how long every probe and echo takes, or loses one.
class ZtrRttTransportTest : public RoceTransportSimTest {
 protected:
  void SetUp() override {
    RoceTransportSimTest::SetUp();
    roceCfg_.congestionControl =
        RoceTransportConfig::CongestionControl::ZTR_RTT;
  }

  // Build the transports and connect a queue pair between them.
  void connect() {
    src_ = std::make_unique<RoceTransportBase>(
        &simCtx_, srcId_, &nicCfg_, roceCfg_);
    dst_ = std::make_unique<RoceTransportBase>(
        &simCtx_, dstId_, &nicCfg_, roceCfg_);
    src_->setSendPacketFn(
        [this](const PacketPtr& pkt) { return carry(*src_, *dst_, pkt); });
    dst_->setSendPacketFn(
        [this](const PacketPtr& pkt) { return carry(*dst_, *src_, pkt); });
    src_->setOnPfcStateChangedCallback([](uint8_t, PfcState) {});
    dst_->setOnPfcStateChangedCallback([](uint8_t, PfcState) {});
    src_->setOnMessageAckedCallback(
        [this](Message*) { ackedAt_.emplace_back(simCtx_.now()); });
    dst_->setOnMessageReceivedCallback([](Message*) {});
    srcSocket_ =
        static_cast<RoceSocketBase*>(src_->connect(dstId_, 1234, 0, 0));
    ASSERT_NE(nullptr, dst_->connect(srcId_, 2345, 0, 0));
  }

  // Post a WRITE of `bytes` when the clock reaches `when`.
  void writeAt(const Time when, const uint32_t bytes = kTurnBytes) {
    Message& write = writes_.emplace_back();
    write.sizeBytes = bytes;
    write.srcIdx = srcId_;
    write.dstIdx = dstId_;
    write.isWrite = true;
    simCtx_.schedule(Duration::between(simCtx_.now(), when), [this, &write] {
      srcSocket_->send(&write);
    });
  }

  // How long probe `probeId`, or its echo, takes from leaving to arriving;
  // nothing loses it.
  std::function<std::optional<Duration>(uint32_t probeId, bool isEcho)>
      getProbeDelayFn_ = [](uint32_t, bool) {
        return std::optional{Duration::fromNs(kWireDelayNs)};
      };

  // The echo of probe `probeId` takes `rtt` less the probe's wire delay, so
  // that its RTT sample is `rtt`.
  void setRtt(const uint32_t probeId, const Duration rtt) {
    getProbeDelayFn_ = [previous = getProbeDelayFn_, probeId, rtt](
                           const uint32_t id, const bool isEcho) {
      if (id == probeId && isEcho) {
        return std::optional{rtt - Duration::fromNs(kWireDelayNs)};
      }
      return previous(id, isEcho);
    };
  }

  // The echo of probe `probeId` is lost.
  void loseEcho(const uint32_t probeId) {
    getProbeDelayFn_ = [previous = getProbeDelayFn_, probeId](
                           const uint32_t id, const bool isEcho) {
      if (id == probeId && isEcho) {
        return std::optional<Duration>{};
      }
      return previous(id, isEcho);
    };
  }

  const ZtrRttCongestionControl& senderCc() const {
    return dynamic_cast<const ZtrRttCongestionControl&>(
        *srcSocket_->getCongestionControl());
  }

  // The ZTR-RTT totals a transport reports.
  static packsim::thrift::ZtrRttStats ztrRttStats(
      const RoceTransportBase& transport) {
    return transport.getNicStatsSummaryResults()
        .nicStats()
        ->transport()
        ->roceV2()
        ->ztrRtt()
        .value();
  }

  RoceTransportConfig roceCfg_;
  std::unique_ptr<RoceTransportBase> src_;
  std::unique_ptr<RoceTransportBase> dst_;
  RoceSocketBase* srcSocket_{nullptr};
  // Stable, as the sockets hold pointers to the messages.
  std::deque<Message> writes_;
  std::vector<Time> ackedAt_;

 private:
  bool carry(RoceTransportBase& from, Transport& to, const PacketPtr& pkt) {
    const auto* probe = pkt.tryAs<RoceRttProbePacket>();
    if (probe == nullptr) {
      return deliver(from, to, pkt);
    }
    const std::optional<Duration> delay =
        getProbeDelayFn_(probe->probeId, probe->isEcho);
    from.onPacketSent(pkt, nullptr);
    if (delay) {
      simCtx_.schedule(*delay, &Transport::onPacketRcvd, &to, pkt, nullptr);
    }
    return true;
  }
};

TEST_F(ZtrRttTransportTest, APathBelowTheThresholdKeepsFullRate) {
  connect();
  writeAt(Time::fromUs(2), 16 * kTurnBytes);

  scheduler_.run();

  EXPECT_EQ(1.0, senderCc().rate());
  EXPECT_EQ(DataRate("400Gbps"), senderCc().pacingRate());
  EXPECT_GT(senderCc().counters().ai, 0u);
  EXPECT_EQ(0u, senderCc().counters().dec + senderCc().counters().txDec);
}

TEST_F(ZtrRttTransportTest, AFirstSevereSamplePacesAtRateOnFirstCongestion) {
  connect();
  writeAt(Time::fromUs(2));
  setRtt(/*probeId=*/1, Duration::fromUs(300));

  scheduler_.run();

  EXPECT_EQ(kFirstCongestionRate, senderCc().rate());
  // 0.0625 of 400 Gbps.
  EXPECT_EQ(DataRate("25Gbps"), senderCc().pacingRate());
  EXPECT_EQ(1u, senderCc().counters().firstCongestion);
}

TEST_F(ZtrRttTransportTest, ALaterSevereSampleDecreasesWithoutTheMaxDecFloor) {
  connect();
  writeAt(Time::fromUs(2));
  setRtt(/*probeId=*/1, Duration::fromUs(300));
  writeAt(Time::fromUs(400));
  setRtt(/*probeId=*/2, Duration::fromUs(600));

  scheduler_.run();

  // maxDec * W / (d * BW_G), with W = r * 300 us * BW_G.
  EXPECT_DOUBLE_EQ(
      Defaults::kMaxDec * kFirstCongestionRate * 300 / 600, senderCc().rate());
  EXPECT_EQ(1u, senderCc().counters().hyperDec);
}

TEST_F(ZtrRttTransportTest, AfterTheHaiPeriodEachSampleAdds1200BytesAt400G) {
  connect();
  writeAt(Time::fromUs(2));
  setRtt(/*probeId=*/1, Duration::fromUs(300));
  // Over 7 ms after the last decrease, two samples below the threshold.
  writeAt(Time::fromUs(7500));
  setRtt(/*probeId=*/2, Duration::fromUs(10));
  writeAt(Time::fromUs(7600));
  setRtt(/*probeId=*/3, Duration::fromUs(10));

  scheduler_.run();

  // The first increase is held to maxInc * r: its window still spans the
  // 300 us of the severe sample. The second adds 300 bytes per 100 Gbps of
  // BW_G to a window of r * 10 us * BW_G.
  const double afterFirst = Defaults::kMaxInc * kFirstCongestionRate;
  const double windowFs = static_cast<double>(Duration::fromUs(10).getFs());
  EXPECT_DOUBLE_EQ(
      (afterFirst * windowFs * kBandwidthBytesPerFs + kHaiBytes) /
          (windowFs * kBandwidthBytesPerFs),
      senderCc().rate());
  EXPECT_EQ(2u, senderCc().counters().hai);
}

TEST_F(ZtrRttTransportTest, BelowFullRateEveryTurnStillSendsAFullTurn) {
  connect();
  writeAt(Time::fromUs(2));
  setRtt(/*probeId=*/1, Duration::fromUs(300));
  // 1 MiB at 0.0625 of the rate: 16 turns of 64 KiB, not the few hundred bytes
  // the bucket gains between two of the transport's polls.
  writeAt(Time::fromUs(400), 16 * kTurnBytes);

  scheduler_.run();

  ASSERT_EQ(1u, senderCc().counters().firstCongestion);
  EXPECT_EQ(1u + 16u, *ztrRttStats(*src_).sendTurns());
}

TEST_F(ZtrRttTransportTest, ALostEchoTimesOutOnceAfterTheQueuePairDrains) {
  connect();
  writeAt(Time::fromUs(2));
  loseEcho(/*probeId=*/1);

  scheduler_.run();

  ASSERT_EQ(1u, ackedAt_.size());
  EXPECT_EQ(1u, senderCc().counters().probeTimeout);
  // The run ends once the timeout, the last event, has fired.
  EXPECT_GT(simCtx_.now(), ackedAt_.front() + Duration::fromUs(900));
}

TEST_F(ZtrRttTransportTest, ALostEchoDoesNotDelayTheWrite) {
  connect();
  writeAt(Time::fromUs(2));
  scheduler_.run();
  const std::vector<Time> withEcho = ackedAt_;

  ackedAt_.clear();
  writes_.clear();
  connect();
  writeAt(simCtx_.now() + Duration::fromUs(2));
  const Time secondStart = simCtx_.now();
  loseEcho(/*probeId=*/1);
  scheduler_.run();

  ASSERT_EQ(1u, withEcho.size());
  ASSERT_EQ(1u, ackedAt_.size());
  EXPECT_EQ(
      Duration::between(Time(), withEcho.front()),
      Duration::between(secondStart, ackedAt_.front()));
}

TEST_F(
    ZtrRttTransportTest,
    AWriteQueuedBeforeTheBucketRefillsAfterTheQueuePairDrainedIsSent) {
  connect();
  // The first sample, 300 us, paces at 0.0625 of the line from 302 us on: a
  // turn's tokens then take 21.5 us to come back.
  writeAt(Time::fromUs(2));
  setRtt(/*probeId=*/1, Duration::fromUs(300));
  // A turn at 400 us empties the bucket. Its probe's echo is lost, so nothing
  // changes the rate, and the queue pair drains once the turn is acked.
  writeAt(Time::fromUs(400));
  loseEcho(/*probeId=*/2);
  // Work again, at the same rate, before the bucket holds a turn.
  writeAt(Time::fromUs(405));

  scheduler_.run();

  ASSERT_EQ(3u, ackedAt_.size());
  EXPECT_GT(ackedAt_.back(), Time::fromUs(421));
}

TEST_F(ZtrRttTransportTest, ADrainedQueuePairLeavesNoWakeupArmed) {
  // At a BW_G of 100 Gbps a turn's tokens take 5374 ns to come back, longer
  // than the round trip of its ACK, and r stays at 1 throughout.
  roceCfg_.ztrRtt.bandwidthGbps() = 100;
  connect();
  // The bucket is full by 6 us; the turn then empties it, and the queue pair
  // drains before the bucket holds a turn again.
  writeAt(Time::fromUs(6));

  scheduler_.run();

  ASSERT_EQ(1u, ackedAt_.size());
  ASSERT_EQ(1.0, senderCc().minRate());
  // The run ends with the queue pair's last packet: no wakeup was left for the
  // refill.
  EXPECT_LT(simCtx_.now(), Time::fromUs(6) + Duration::fromNs(5374));
}

TEST_F(ZtrRttTransportTest, TheResultsCountTheProbesSamplesAndRules) {
  connect();
  writeAt(Time::fromUs(2));
  setRtt(/*probeId=*/1, Duration::fromUs(300));

  scheduler_.run();

  const packsim::thrift::ZtrRttStats sender = ztrRttStats(*src_);
  EXPECT_EQ(1u, *sender.sendTurns());
  EXPECT_EQ(1u, *sender.probesSent());
  EXPECT_GT(*sender.probeBytes(), 0u);
  EXPECT_EQ(0u, *sender.echoesSent());
  EXPECT_EQ(1u, *sender.rttSamples());
  EXPECT_EQ(1u, *sender.firstCongestions());
  EXPECT_EQ(kFirstCongestionRate, *sender.minRate());
  EXPECT_EQ(0u, *sender.qpsReachedMinRate());
  const packsim::thrift::ZtrRttStats receiver = ztrRttStats(*dst_);
  EXPECT_EQ(1u, *receiver.echoesSent());
  EXPECT_EQ(0u, *receiver.probesSent());
}

TEST_F(ZtrRttTransportTest, TheResultsCountAQueuePairThatReachedItsRateFloor) {
  // maxDec at its smallest, 2^-16: the second sample's hyper decrease,
  // maxDec * W / (d * BW_G), takes r below its floor of 2^-20, where the
  // clamp holds it.
  roceCfg_.ztrRtt.maxDecFxp16() = 1;
  connect();
  writeAt(Time::fromUs(2));
  setRtt(/*probeId=*/1, Duration::fromUs(300));
  writeAt(Time::fromUs(400));
  setRtt(/*probeId=*/2, Duration::fromUs(600));

  scheduler_.run();

  const packsim::thrift::ZtrRttStats sender = ztrRttStats(*src_);
  EXPECT_EQ(1u, *sender.hyperDecreases());
  EXPECT_EQ(senderCc().minRate(), *sender.minRate());
  EXPECT_EQ(1u, *sender.qpsReachedMinRate());
}

TEST_F(ZtrRttTransportTest, NoCongestionControlReportsNoTransportStats) {
  roceCfg_.congestionControl = RoceTransportConfig::CongestionControl::NONE;
  connect();
  writeAt(Time::fromUs(2));

  scheduler_.run();

  EXPECT_EQ(
      packsim::thrift::TransportStats::Type::__EMPTY__,
      src_->getNicStatsSummaryResults().nicStats()->transport()->getType());
}

TEST_F(ZtrRttTransportTest, DcqcnReportsNoTransportStats) {
  roceCfg_.congestionControl = RoceTransportConfig::CongestionControl::DCQCN;
  connect();
  writeAt(Time::fromUs(2));

  // DCQCN's timers keep running, so the clock stops well after the WRITE.
  scheduler_.runUntil(Time::fromMs(1));

  EXPECT_EQ(
      packsim::thrift::TransportStats::Type::__EMPTY__,
      src_->getNicStatsSummaryResults().nicStats()->transport()->getType());
}

TEST_F(ZtrRttTransportTest, GoBackNReportsItsStatsWithoutZtrRtt) {
  roceCfg_.congestionControl = RoceTransportConfig::CongestionControl::NONE;
  roceCfg_.errorRecovery = RoceTransportConfig::ErrorRecovery::GO_BACK_N;
  connect();
  writeAt(Time::fromUs(2));

  // Go-Back-N's timers keep running, so the clock stops well after the WRITE.
  scheduler_.runUntil(Time::fromMs(1));

  const auto results = src_->getNicStatsSummaryResults();
  const auto& transportStats = *results.nicStats()->transport();
  ASSERT_EQ(
      packsim::thrift::TransportStats::Type::roceV2, transportStats.getType());
  EXPECT_FALSE(transportStats.roceV2().value().ztrRtt().has_value());
}

using ZtrRttTransportDeathTest = ZtrRttTransportTest;

// The stats take every socket of a ZTR-RTT NIC to have the controller
// connect() gives it, and abort, naming the socket, on one without.
TEST_F(ZtrRttTransportDeathTest, ASocketWithoutItsControllerAbortsTheStats) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  SocketAddingRoceTransport transport(&simCtx_, srcId_, &nicCfg_, roceCfg_);
  transport.addSocketWithoutCongestionControl(dstId_);

  EXPECT_DEATH(
      transport.getNicStatsSummaryResults(),
      fmt::format(
          "The socket to {} of a ZTR-RTT NIC has no ZtrRttCongestionControl",
          dstId_.toString()));
}

} // namespace packsim
