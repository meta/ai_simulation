/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include <fmt/format.h>
#include <gflags/gflags.h>
#include <gtest/gtest.h>

#include "packsim/endpoint/endpoint.h"
#include "packsim/if/gen-cpp2/config_types.h"
#include "packsim/if/gen-cpp2/results_types.h"
#include "packsim/if/gen-cpp2/switches_types.h"
#include "packsim/if/gen-cpp2/workload_types.h"
#include "packsim/kernel/prefix-id-utils.h"
#include "packsim/simulator/packsim-simulation.h"
#include "packsim/topology/flex-topology.h"
#include "packsim/transport/lsmr/if/gen-cpp2/lsmr_config_types.h"
#include "packsim/transport/lsmr/if/gen-cpp2/lsmr_stats_types.h"
#include "packsim/transport/lsmr/lsmr-transport.h"
#include "packsim/util/config-builders.h"

DECLARE_uint32(pdes_threads);

namespace packsim::lsmr {

namespace {

// Hosts Accel_0..Accel_2 on one switch.
constexpr uint32_t kNumHosts = 3;
// The line rate of every link and NIC.
constexpr const char* kLinkSpeed = "100Gbps";
// NIC DMA read bandwidth, above line rate so that DMA never limits a flow.
constexpr double kNicReadGbps = 400.0;
// NIC per-class receive buffer, with PFC XOFF at 3/4 and XON at 1/2 of it.
constexpr uint32_t kNicBufferBytes = 1024 * 1024;
constexpr int32_t kNicXoffBytes = 768 * 1024;
constexpr int32_t kNicXonBytes = 512 * 1024;
// The link delay and switch pipeline delay of these runs, and the switch cell
// size that examples/incast-2host.json uses.
constexpr int64_t kLinkDelayNs = 1'000;
constexpr uint32_t kSwitchPipelineDelayNs = 1'250;
constexpr uint32_t kCellSizeBytes = 254;
// A shared switch buffer large enough that it never overflows in these runs.
constexpr uint64_t kSwitchBufferBytes = 64ULL * 1024 * 1024;
// A shared switch buffer that holds about 15 full frames.
constexpr uint64_t kSmallSwitchBufferBytes = 64 * 1024;
// lsmr's `static` congestion control gives each of a queue pair's 8 flows a
// fixed window of 64 frames and ignores the receiver's rate hints, so neither
// incast sender is limited by its window, and both send at line rate into
// kSmallSwitchBufferBytes.
constexpr const char* kFixedWindowCcAlgorithm = "static:64";
// log10 of the bit-error rate of the lossy links: about 3% of full frames are
// lost on each link, and about 6.5% over the two links of a path.
constexpr double kLossyLinkLog10Ber = -6;
// A log10 bit-error rate of 0 or more turns bit errors off. This is the
// topology's default.
constexpr double kErrorFreeLog10Ber = 1;
constexpr double kSwitchBufferAlpha = 8.0;
constexpr const char* kWorkloadName = "lsmr_e2e";
// Every run draws its random numbers from this seed, so that a run repeats.
constexpr uint64_t kSeed = 1;
// The bytes each incast sender sends, and each rank's whole all-to-all buffer:
// several path MTUs per peer, and within the transport's default
// maxMessageBytes.
constexpr uint64_t kMessageBytes = 256 * 1024;

// The FlexDeviceId field that holds a port's 1-based number in the addresses
// of a host with one NIC port per plane.
constexpr uint8_t kPortIndex = 5;

std::vector<uint32_t> hostIdOf(uint32_t host) {
  return {1, 0, 0, 0, host};
}

thrift::LinkId planeLinkIdOf(uint32_t host, uint32_t plane, uint32_t planes) {
  return static_cast<thrift::LinkId>(host * planes + plane);
}

std::string planeSwitchNameOf(uint32_t plane) {
  return fmt::format("Switch_{}", plane);
}

thrift::Node makeHost(uint32_t host) {
  thrift::Node node;
  node.name() = fmt::format("Accel_{}", host);
  node.id() = hostIdOf(host);
  node.type() = thrift::NodeType::ACCEL;
  node.role() = "ACCEL";
  thrift::EndpointConfig endpoint;
  endpoint.nicConfig() = "default";
  endpoint.linkIds()->emplace_back(host);
  endpoint.nicIds()->emplace_back(hostIdOf(host));
  endpoint.lpmSpec()->defaultRoute()->links()->emplace_back(host);
  endpoint.lpmSpec()->defaultRoute()->tiebreak()->ecmp() = {};
  node.endpointCfgs() = {endpoint};
  node.lpmSpec()->defaultRoute()->links()->emplace_back(host);
  node.lpmSpec()->defaultRoute()->tiebreak()->ecmp() = {};
  return node;
}

thrift::Node makeSwitch() {
  thrift::Node node;
  node.name() = "Switch_0";
  node.id() = {2, 0, 0, 0, 1};
  node.type() = thrift::NodeType::SWITCH;
  node.role() = "SW";
  for (uint32_t host = 0; host < kNumHosts; ++host) {
    auto& entry =
        (*node.lpmSpec()->prefixTable())[makePrefixKey(hostIdOf(host))];
    entry.links()->emplace_back(host);
    entry.tiebreak()->ecmp() = {};
  }
  node.lpmSpec()->validPrefixLengths() = {
      static_cast<uint32_t>(hostIdOf(0).size())};
  return node;
}

thrift::FlexLink makeLink(uint32_t host, double log10Ber) {
  thrift::FlexLink link;
  link.linkId() = host;
  link.node1() = fmt::format("Accel_{}", host);
  link.node2() = "Switch_0";
  link.node1PortGroup() = "uplinks";
  link.node2PortGroup() = "downlinks";
  link.speed() = kLinkSpeed;
  link.delayConfig()->delayNs() = kLinkDelayNs;
  link.log10Ber() = log10Ber;
  return link;
}

// A host with one NIC port per plane: port p, numbered p + 1 at kPortIndex,
// is joined to plane p's switch.
thrift::Node makeMultiPortHost(uint32_t host, uint32_t planes) {
  thrift::Node node;
  node.name() = fmt::format("Accel_{}", host);
  node.id() = hostIdOf(host);
  node.type() = thrift::NodeType::ACCEL;
  node.role() = "ACCEL";
  thrift::EndpointConfig endpoint;
  endpoint.nicConfig() = "default";
  endpoint.portIdx() = kPortIndex;
  for (uint32_t plane = 0; plane < planes; ++plane) {
    const thrift::LinkId link = planeLinkIdOf(host, plane, planes);
    endpoint.linkIds()->emplace_back(link);
    endpoint.nicIds()->emplace_back(hostIdOf(host));
    endpoint.lpmSpec()->defaultRoute()->links()->emplace_back(link);
    node.lpmSpec()->defaultRoute()->links()->emplace_back(link);
  }
  endpoint.lpmSpec()->defaultRoute()->tiebreak()->ecmp() = {};
  node.endpointCfgs() = {endpoint};
  node.lpmSpec()->defaultRoute()->tiebreak()->ecmp() = {};
  return node;
}

// Plane `plane`'s switch, joined to port `plane` of every host.
thrift::Node makePlaneSwitch(uint32_t plane, uint32_t planes) {
  thrift::Node node;
  node.name() = planeSwitchNameOf(plane);
  node.id() = {2, 0, plane, 0, 1};
  node.type() = thrift::NodeType::SWITCH;
  node.role() = "SW";
  for (uint32_t host = 0; host < kNumHosts; ++host) {
    auto& entry =
        (*node.lpmSpec()->prefixTable())[makePrefixKey(hostIdOf(host))];
    entry.links()->emplace_back(planeLinkIdOf(host, plane, planes));
    entry.tiebreak()->ecmp() = {};
  }
  node.lpmSpec()->validPrefixLengths() = {
      static_cast<uint32_t>(hostIdOf(0).size())};
  return node;
}

thrift::FlexLink
makePlaneLink(uint32_t host, uint32_t plane, uint32_t planes, double log10Ber) {
  thrift::FlexLink link;
  link.linkId() = planeLinkIdOf(host, plane, planes);
  link.node1() = fmt::format("Accel_{}", host);
  link.node2() = planeSwitchNameOf(plane);
  link.node1PortGroup() = "uplinks";
  link.node2PortGroup() = "downlinks";
  link.speed() = kLinkSpeed;
  link.delayConfig()->delayNs() = kLinkDelayNs;
  link.log10Ber() = log10Ber;
  link.sourceAddress() = {1, 0, 0, 0, host, plane + 1, 0, 0};
  link.destinationAddress() = {2, 0, plane, 0, 1, 0, 0, 0};
  return link;
}

thrift::SwitchConfig makeSwitchConfig(uint64_t bufferBytes) {
  thrift::SwitchParams params;
  params.numBuffs() = 1;
  params.numQueues() = 1;
  params.numDownlinks() = kNumHosts;
  params.cellSizeBytes() = kCellSizeBytes;
  params.bufSizeBytes() = bufferBytes;
  params.dynShareEn() = true;
  params.alpha() = kSwitchBufferAlpha;
  params.isLosslessPerPg() = {false};
  params.pipelineDelayNs() = kSwitchPipelineDelayNs;
  return switchParamsToConfig(params);
}

// A workload with one rank on each host, rank i on Accel_i, and no traffic
// pattern yet.
workload::thrift::Workload makeWorkloadOnEveryHost() {
  workload::thrift::Workload workload;
  workload.name() = kWorkloadName;
  workload.workloadId() = 0;
  workload.numEndpoints() = kNumHosts;
  for (uint32_t host = 0; host < kNumHosts; ++host) {
    workload.rankToId()[host] = hostIdOf(host);
  }
  return workload;
}

// Ranks 1 and 2 each send kMessageBytes to rank 0.
workload::thrift::Workload makeIncast(workload::thrift::WorkloadMode mode) {
  workload::thrift::Workload workload = makeWorkloadOnEveryHost();
  workload.config()->incast() = workload::thrift::Incast{};
  workload.config()->incast()->sizeBytes() = kMessageBytes;
  workload.config()->incast()->workloadMode() = mode;
  return workload;
}

// A uniform all-to-all splits each rank's kMessageBytes evenly over all
// kNumHosts ranks, itself included, so every rank sends
// kMessageBytes / kNumHosts to each other rank.
workload::thrift::Workload makeAllToAll(workload::thrift::WorkloadMode mode) {
  workload::thrift::Workload workload = makeWorkloadOnEveryHost();
  workload.config()->allToAll() = workload::thrift::AllToAll{};
  workload.config()->allToAll()->sizeBytes() = kMessageBytes;
  workload.config()->allToAll()->workloadMode() = mode;
  return workload;
}

} // namespace

/**
 * End-to-end PackSim runs whose NICs all use the lsmr transport, on hosts
 * Accel_0..Accel_2 joined by one switch at 100 Gbps.
 */
class LsmrTransportE2eTest : public ::testing::Test {
 protected:
  /**
   * Builds and runs a simulation of `workload` to its end.
   *
   * @param workload    The one workload of the run.
   */
  void runSimulation(const workload::thrift::Workload& workload) {
    sim_.reset();
    simCfg_ = thrift::Simulation{};
    simCfg_.snapshotIntervalNs() = -1;
    simCfg_.random()->useDeterministicSeed() = true;
    simCfg_.random()->seed() = kSeed;
    thrift::NicConfig nic;
    nic.speed() = kLinkSpeed;
    nic.readGbps() = kNicReadGbps;
    nic.perCosBufferSize() = {kNicBufferBytes};
    nic.perCosXon() = {kNicXonBytes};
    nic.perCosXoff() = {kNicXoffBytes};
    nic.transport()->lsmr() = lsmrConfig_;
    *simCfg_.nic() = nic;
    simCfg_.nicConfigMap()["default"] = nic;
    simCfg_.switchConfigMap()["SW"] = makeSwitchConfig(switchBufferBytes_);
    auto& topology = *simCfg_.flex_topology();
    topology.fullPrefixLength() = static_cast<int32_t>(hostIdOf(0).size());
    if (planes_ == 1) {
      topology.nodes()["Switch_0"] = makeSwitch();
      for (uint32_t host = 0; host < kNumHosts; ++host) {
        topology.nodes()[fmt::format("Accel_{}", host)] = makeHost(host);
        topology.links()[host] = makeLink(host, log10Ber_);
      }
    } else {
      for (uint32_t plane = 0; plane < planes_; ++plane) {
        topology.nodes()[planeSwitchNameOf(plane)] =
            makePlaneSwitch(plane, planes_);
      }
      for (uint32_t host = 0; host < kNumHosts; ++host) {
        topology.nodes()[fmt::format("Accel_{}", host)] =
            makeMultiPortHost(host, planes_);
        for (uint32_t plane = 0; plane < planes_; ++plane) {
          topology.links()[planeLinkIdOf(host, plane, planes_)] =
              makePlaneLink(host, plane, planes_, log10Ber_);
        }
      }
    }
    auto& schedule = *simCfg_.newWorkloadSchedule();
    schedule.unit() = thrift::SchedulingUnit::ENDPOINT;
    schedule.method() = thrift::SchedulingMethod::SEQUENTIAL;
    schedule.workloads()->emplace_back(workload);
    sim_ = std::make_unique<PackSimSimulation>(&simCfg_);
    sim_->run();
    result_ = sim_->getThriftResult();
  }

  // Get the lsmr transport of every host.
  std::vector<LsmrTransport*> getTransports() const {
    std::vector<LsmrTransport*> transports;
    for (const auto* endpoint : sim_->getFlexTopology()->getAllEndpoints()) {
      transports.emplace_back(
          dynamic_cast<LsmrTransport*>(endpoint->getTransport()));
    }
    return transports;
  }

  // Get what the lsmr transport of every host counted, in host order.
  std::vector<packsim::thrift::LsmrTransportStats> getLsmrStats() const {
    std::vector<packsim::thrift::LsmrTransportStats> stats;
    for (const LsmrTransport* transport : getTransports()) {
      if (transport != nullptr) {
        stats.emplace_back(*transport->getNicStatsSummaryResults()
                                .nicStats()
                                ->transport()
                                ->lsmr());
      }
    }
    return stats;
  }

  // Get the frames lsmr resent on every host, fast or after a timeout.
  uint64_t getRetransmissions() const {
    uint64_t total = 0;
    for (const auto& stats : getLsmrStats()) {
      total += *stats.fastRetransmissions() + *stats.timeoutRetransmissions();
    }
    return total;
  }

  // Get the number of packets the switch named `name` sent, over all of its
  // ports and classes of service.
  uint64_t getPacketsSentBy(const std::string& name) const {
    uint64_t total = 0;
    for (const auto& [port, perCos] :
         *result_.switchStats()->at(name).intfStats()) {
      for (const auto& stats : perCos) {
        total += *stats.txPkts();
      }
    }
    return total;
  }

  // Get the run time of the run's one workload.
  uint64_t getRunTimeNs() const {
    return *result_.workloads()->begin()->second.runTimeNs();
  }

  // Get the number of packets the switch dropped for `reason`.
  uint64_t getSwitchDropPkts(switches::thrift::PacketDropReason reason) const {
    uint64_t total = 0;
    for (const auto& [name, sw] : *result_.switchStats()) {
      for (const auto& drop : *sw.packetDropEvents()) {
        if (*drop.dropReason() == reason) {
          total += *drop.droppedPkts();
        }
      }
    }
    return total;
  }

  /**
   * Makes lsmr's retransmission timeout short enough for a unit test: a loss
   * before the first RTT sample otherwise waits about 1 s for lsmr's
   * slow-receiver timeout, and every later timeout at least 10 ms.
   */
  void useShortRetransmissionTimeouts() {
    lsmrConfig_.protocol()->slowReceiver() = false;
    lsmrConfig_.protocol()->minRtoUs() = 200;
  }

  /**
   * PackSimSimulation::run() already throws unless the workload completed
   * and every byte arrived once. This checks the rest: every NIC runs the
   * lsmr transport, no lsmr work is outstanding, and no packet arrived without
   * its frame, which happens when the fabric delivers a packet twice.
   */
  void expectCleanCompletion() const {
    const std::vector<LsmrTransport*> transports = getTransports();
    ASSERT_EQ(transports.size(), kNumHosts) << "every host has one NIC";
    for (LsmrTransport* transport : transports) {
      ASSERT_NE(transport, nullptr) << "every NIC runs the lsmr transport";
      EXPECT_TRUE(transport->verifyComplete())
          << "every posted work request completed";
      const auto stats = *transport->getNicStatsSummaryResults()
                              .nicStats()
                              ->transport()
                              ->lsmr();
      EXPECT_EQ(*stats.emptyPacketsReceived(), 0u)
          << "the fabric never delivered a packet twice";
    }
  }

  /**
   * Runs `workload` with frames carried as objects and then as bytes, and
   * checks that the two runs give the same results.
   *
   * @param workload    The one workload of both runs.
   */
  void expectBothPacketModesGiveTheSameRun(
      const workload::thrift::Workload& workload) {
    lsmrConfig_.adaptor()->packetMode() =
        packsim::thrift::LsmrPacketMode::OBJECT;
    runSimulation(workload);
    ASSERT_NO_FATAL_FAILURE(expectCleanCompletion());
    const auto objectWorkloads = *result_.workloads();
    const auto objectStats = getLsmrStats();

    lsmrConfig_.adaptor()->packetMode() =
        packsim::thrift::LsmrPacketMode::BYTES;
    runSimulation(workload);
    ASSERT_NO_FATAL_FAILURE(expectCleanCompletion());
    for (const auto& stats : getLsmrStats()) {
      EXPECT_EQ(*stats.undecodableFramesReceived(), 0u)
          << "every encoded frame passed its mCRC check and parsed";
    }
    EXPECT_EQ(*result_.workloads(), objectWorkloads)
        << "the packet mode changed the workload's per-rank results";
    EXPECT_EQ(getLsmrStats(), objectStats)
        << "the packet mode changed what a NIC's lsmr transport counted";
  }

  /**
   * Runs the incast of SENDs with one PDES thread and then with four, and
   * checks that the two runs give the same results.
   */
  void expectOneAndFourPdesThreadsGiveTheSameRun() {
    FLAGS_pdes_threads = 1;
    runSimulation(makeIncast(workload::thrift::WorkloadMode::SENDRCV));
    ASSERT_NO_FATAL_FAILURE(expectCleanCompletion());
    const auto oneThreadWorkloads = *result_.workloads();
    const auto oneThreadStats = getLsmrStats();

    FLAGS_pdes_threads = 4;
    runSimulation(makeIncast(workload::thrift::WorkloadMode::SENDRCV));
    ASSERT_NO_FATAL_FAILURE(expectCleanCompletion());
    EXPECT_EQ(*result_.workloads(), oneThreadWorkloads)
        << "the thread count changed the workload's per-rank results";
    EXPECT_EQ(getLsmrStats(), oneThreadStats)
        << "the thread count changed what a NIC's lsmr transport counted";
  }

  // Restores every flag after each case: the next case's lsmr transports
  // refuse lsmr flags that this case set and that case leaves unset, and the
  // thread-count case changes --pdes_threads. Declared first, so that it
  // restores them after the simulation is destroyed.
  const gflags::FlagSaver flagSaver_;
  packsim::thrift::LsmrTransportConfig lsmrConfig_;
  // With one plane, every host's one NIC port is joined to Switch_0. With more,
  // each host has one NIC port per plane and each plane its own switch.
  uint32_t planes_{1};
  uint64_t switchBufferBytes_{kSwitchBufferBytes};
  double log10Ber_{kErrorFreeLog10Ber};
  // The config of the last run. sim_ keeps a pointer to it, so it is
  // declared before sim_ and outlives it.
  thrift::Simulation simCfg_;
  std::unique_ptr<PackSimSimulation> sim_;
  thrift::SimulationResult result_;
};

TEST_F(LsmrTransportE2eTest, AnIncastOfSendsCompletes) {
  runSimulation(makeIncast(workload::thrift::WorkloadMode::SENDRCV));
  ASSERT_NO_FATAL_FAILURE(expectCleanCompletion());
}

TEST_F(LsmrTransportE2eTest, AnIncastOfWritesCompletes) {
  runSimulation(makeIncast(workload::thrift::WorkloadMode::PUSH));
  ASSERT_NO_FATAL_FAILURE(expectCleanCompletion());
}

TEST_F(LsmrTransportE2eTest, AnAllToAllOfWritesCompletes) {
  runSimulation(makeAllToAll(workload::thrift::WorkloadMode::PUSH));
  ASSERT_NO_FATAL_FAILURE(expectCleanCompletion());
}

TEST_F(LsmrTransportE2eTest, AnAllToAllOfReadsCompletes) {
  runSimulation(makeAllToAll(workload::thrift::WorkloadMode::PULL));
  ASSERT_NO_FATAL_FAILURE(expectCleanCompletion());
}

TEST_F(LsmrTransportE2eTest, AnIncastOfSendsCrossesEveryPlaneOfFourPortNics) {
  runSimulation(makeIncast(workload::thrift::WorkloadMode::SENDRCV));
  ASSERT_NO_FATAL_FAILURE(expectCleanCompletion());
  const uint64_t onePortNs = getRunTimeNs();

  planes_ = 4;
  runSimulation(makeIncast(workload::thrift::WorkloadMode::SENDRCV));
  ASSERT_NO_FATAL_FAILURE(expectCleanCompletion());
  for (uint32_t plane = 0; plane < planes_; ++plane) {
    EXPECT_GT(getPacketsSentBy(planeSwitchNameOf(plane)), 0u)
        << "plane " << plane << " carried frames";
  }
  EXPECT_LT(getRunTimeNs(), onePortNs / 2)
      << "four 100 Gbps ports per NIC carry the incast in under half the time "
         "of one, which they can only by sending in parallel";
}

TEST_F(LsmrTransportE2eTest, AnIncastRecoversFromSwitchDrops) {
  switchBufferBytes_ = kSmallSwitchBufferBytes;
  useShortRetransmissionTimeouts();
  lsmrConfig_.protocol()->ccAlgorithm() = kFixedWindowCcAlgorithm;
  runSimulation(makeIncast(workload::thrift::WorkloadMode::SENDRCV));
  ASSERT_GT(
      getSwitchDropPkts(switches::thrift::PacketDropReason::BUFFER_FULL), 0u)
      << "precondition: two senders overflow the small switch buffer";

  ASSERT_NO_FATAL_FAILURE(expectCleanCompletion());
  EXPECT_GT(getRetransmissions(), 0u) << "lsmr resent the dropped frames";
}

TEST_F(LsmrTransportE2eTest, AnAllToAllRecoversFromBitErrors) {
  log10Ber_ = kLossyLinkLog10Ber;
  useShortRetransmissionTimeouts();
  runSimulation(makeAllToAll(workload::thrift::WorkloadMode::SENDRCV));
  ASSERT_GT(
      getSwitchDropPkts(switches::thrift::PacketDropReason::BER_ERROR), 0u)
      << "precondition: bit errors destroyed frames on their way to the switch";

  ASSERT_NO_FATAL_FAILURE(expectCleanCompletion());
  EXPECT_GT(getRetransmissions(), 0u)
      << "lsmr resent the frames that bit errors destroyed";
}

TEST_F(LsmrTransportE2eTest, AnIncastOfSendsIsTheSameInBothPacketModes) {
  ASSERT_NO_FATAL_FAILURE(expectBothPacketModesGiveTheSameRun(
      makeIncast(workload::thrift::WorkloadMode::SENDRCV)));
}

TEST_F(LsmrTransportE2eTest, AnAllToAllOfReadsIsTheSameInBothPacketModes) {
  ASSERT_NO_FATAL_FAILURE(expectBothPacketModesGiveTheSameRun(
      makeAllToAll(workload::thrift::WorkloadMode::PULL)));
}

TEST_F(LsmrTransportE2eTest, OneAndFourPdesThreadsGiveTheSameRun) {
  ASSERT_NO_FATAL_FAILURE(expectOneAndFourPdesThreadsGiveTheSameRun());
}

TEST_F(LsmrTransportE2eTest, OneAndFourPdesThreadsGiveTheSameRunOnFourPlanes) {
  // Only a NIC with registered ports checks its port pairs, once per peer,
  // and names a port on each packet, so this run covers that work on the
  // worker threads.
  planes_ = 4;
  ASSERT_NO_FATAL_FAILURE(expectOneAndFourPdesThreadsGiveTheSameRun());
}

} // namespace packsim::lsmr
