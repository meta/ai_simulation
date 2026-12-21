/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include <folly/Function.h>
#include <folly/Synchronized.h>
#include <folly/system/HardwareConcurrency.h>
#include <gflags/gflags.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "packsim/kernel/pdes/Event.h"
#include "packsim/kernel/pdes/EventPool.h"
#include "packsim/kernel/pdes/PdesEngine.h"
#include "packsim/kernel/pdes/RawEvent.h"
#include "packsim/kernel/pdes/RunningContext.h"
#include "packsim/kernel/pdes/SimulationContext.h"

using ::testing::AllOf;
using ::testing::ElementsAre;
using ::testing::HasSubstr;
using ::testing::TestParamInfo;
using ::testing::ThrowsMessage;
using ::testing::Values;

namespace packsim::pdes {

namespace {

// Event body for the tests whose event throws. A named function rather than an
// inline lambda so it can carry [[noreturn]]: C++20 has no syntax for that
// attribute on a lambda.
[[noreturn]] void throwFromContext1Event() {
  throw std::runtime_error("Test func throws in context1.");
}

// Event bodies for the tests where two contexts throw in the same frame.
[[noreturn]] void throwFromContext1At7() {
  throw std::runtime_error("context1 throws at 7");
}

[[noreturn]] void throwFromContext2At5() {
  throw std::runtime_error("context2 throws at 5");
}

class RingNode : public SimulationContext {
 public:
  RingNode(
      PdesEngine* enginePtr,
      size_t id,
      std::vector<RingNode*> const& nodePtrs)
      : enginePtr_(enginePtr), id_(id), nodePtrs_(nodePtrs) {
    enginePtr_->registerContext(this);
  }

  virtual ~RingNode() = default;

  Event scheduleInitialEvent(uint64_t const initialDelayFs) {
    return enginePtr_->scheduleAfter(this, initialDelayFs, [this]() {
      const auto dstId = (id_ + 1) % nodePtrs_.size();
      sendMessage(dstId, id_);
    });
  }

  void sendMessage(size_t dstId, size_t message) {
    enginePtr_->scheduleRemote(
        this,
        nodePtrs_.at(dstId),
        getLatencyFs(id_, dstId),
        [dst = nodePtrs_.at(dstId), message]() {
          dst->receiveMessage(message);
        });
  }

  virtual void receiveMessage(size_t message) {
    if (message == id_) {
      finishTimeFs_ = enginePtr_->nowFs(nodePtrs_.at(id_));
      return;
    }
    // Forward the message to the next node when you get it.
    auto const dstId = (id_ + 1) % nodePtrs_.size();
    enginePtr_->scheduleAfter(
        this,
        /* delayFs= */ 0,
        [this, dstId, message]() { sendMessage(dstId, message); });
  }

  static uint64_t getLatencyFs(size_t /* srcId */, size_t dstId) {
    return 100 + dstId;
  }

  std::optional<uint64_t> getFinishTimeFs() const {
    return finishTimeFs_;
  }

 protected:
  PdesEngine* enginePtr_;
  size_t const id_;
  std::vector<RingNode*> const& nodePtrs_;
  std::optional<uint64_t> finishTimeFs_;
};

class RingNodeWithProcessingDelay : public RingNode {
 public:
  RingNodeWithProcessingDelay(
      PdesEngine* enginePtr,
      size_t id,
      std::vector<RingNode*> const& nodePtrs)
      : RingNode(enginePtr, id, nodePtrs) {}

  void receiveMessage(size_t message) override {
    if (message == id_) {
      finishTimeFs_ = enginePtr_->nowFs(this);
      return;
    }
    // Forward the message to the next node when you get it.
    auto const dstId = (id_ + 1) % nodePtrs_.size();
    enginePtr_->scheduleAfter(
        this, getProcessingLatencyFs(), [this, dstId, message]() {
          enginePtr_->scheduleAfter(
              this, /* delayFs= */ 0, [this, dstId, message]() {
                sendMessage(dstId, message);
              });
        });
  }

  static uint64_t getProcessingLatencyFs() {
    return 5;
  }
};

// Counts its copies, so a test can tell an argument that was copied from one
// that was moved.
class CopyCounter {
 public:
  explicit CopyCounter(int* copies) : copies_(copies) {}
  CopyCounter(const CopyCounter& other) : copies_(other.copies_) {
    ++*copies_;
  }
  CopyCounter(CopyCounter&& other) noexcept = default;
  CopyCounter& operator=(const CopyCounter&) = delete;
  CopyCounter& operator=(CopyCounter&&) = delete;

 private:
  int* copies_;
};

// Event body that keeps its argument, and so takes it by value.
void keepCounter(std::optional<CopyCounter>* kept, CopyCounter counter) {
  kept->emplace(std::move(counter));
}

// Time and value of each token a context received, in the order it ran them.
using TokenLog = std::vector<std::pair<uint64_t, uint64_t>>;

/**
 * Runs a model in which every context passes tokens on and logs each token it
 * receives. A token goes either to the same context or, at least a lookahead
 * later, to another context. All delays are multiples of 10 fs, so tokens
 * often reach a context at the same time, and the logs also record the order
 * of same-time events.
 *
 * @param workSharing  Value of `--pdes_work_sharing` for the engine.
 * @param numThreads   Number of worker threads.
 *
 * @return  Each context's log.
 */
std::vector<TokenLog> runTokenModel(
    const bool workSharing,
    const size_t numThreads) {
  const gflags::FlagSaver flagSaver;
  FLAGS_pdes_work_sharing = workSharing;
  constexpr uint64_t kLookaheadFs = 100;
  constexpr size_t kNumContexts = 32;
  constexpr uint64_t kTokensPerContext = 3;
  constexpr uint64_t kEndFs = 20'000;
  auto pdes = PdesEngine(kLookaheadFs, numThreads);
  std::vector<SimulationContext> contexts(kNumContexts);
  std::vector<TokenLog> logs(kNumContexts);

  std::function<void(size_t, uint64_t)> receive = [&](const size_t index,
                                                      const uint64_t token) {
    const uint64_t nowFs = pdes.nowFs(&contexts[index]);
    logs[index].emplace_back(nowFs, token);
    if (nowFs >= kEndFs) {
      return;
    }
    const uint64_t next = (token * 31 + index) % 1'009;
    if (token % 2 == 0) {
      pdes.scheduleAfter(
          &contexts[index],
          /* delayFs= */ 10 * (1 + token % 3),
          [&receive, index, next]() { receive(index, next); });
      return;
    }
    const size_t peer = (index * 7 + token) % kNumContexts;
    pdes.scheduleRemote(
        &contexts[index],
        &contexts[peer],
        kLookaheadFs + 10 * (token % 4),
        [&receive, peer, next]() { receive(peer, next); });
  };
  for (size_t index = 0; index < kNumContexts; ++index) {
    pdes.registerContext(&contexts[index]);
    for (uint64_t token = 0; token < kTokensPerContext; ++token) {
      pdes.scheduleAfter(
          &contexts[index],
          /* delayFs= */ 10 * token,
          [&receive, index, token]() { receive(index, token); });
    }
  }
  pdes.run();
  return logs;
}

/**
 * Runs one event on each context of worker 0 of two, while worker 1's
 * contexts have none. Each event waits until two threads have run these
 * events, or until `maxWait` has passed since the run started, so worker 1
 * runs out of its own contexts while worker 0 still has contexts left to run.
 *
 * @param workSharing  Value of `--pdes_work_sharing` for the engine.
 * @param maxWait      Longest time the events wait for a second thread.
 *
 * @return  The threads that ran those events.
 */
std::set<std::thread::id> runContextsOfOneWorker(
    const bool workSharing,
    const std::chrono::milliseconds maxWait) {
  const gflags::FlagSaver flagSaver;
  FLAGS_pdes_work_sharing = workSharing;
  constexpr size_t kNumThreads = 2;
  constexpr size_t kNumContexts = 8;
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 100, kNumThreads);
  std::vector<SimulationContext> contexts(kNumContexts);
  // Contexts go to workers round-robin in registration order, so the
  // even-numbered ones are worker 0's.
  for (auto& context : contexts) {
    pdes.registerContext(&context);
  }
  folly::Synchronized<std::set<std::thread::id>, std::mutex> threadIds;
  std::condition_variable secondThreadArrived;
  const auto deadline = std::chrono::steady_clock::now() + maxWait;
  for (size_t index = 0; index < kNumContexts; index += kNumThreads) {
    pdes.scheduleAfter(
        &contexts[index],
        /* delayFs= */ 1,
        [&threadIds, &secondThreadArrived, deadline]() {
          auto ids = threadIds.lock();
          ids->emplace(std::this_thread::get_id());
          secondThreadArrived.notify_all();
          secondThreadArrived.wait_until(
              ids.as_lock(), deadline, [&ids]() { return ids->size() > 1; });
        });
  }
  pdes.run();
  return threadIds.copy();
}

/**
 * Runs a two-worker engine whose only context, listed by worker 0, records
 * worker 1 as its worker. The engine must detect the mismatch before it runs
 * the context's event, which fails the test if it runs.
 *
 * @param workSharing  Value of `--pdes_work_sharing` for the engine.
 */
void runWithWrongWorkerIndex(const bool workSharing) {
  const gflags::FlagSaver flagSaver;
  FLAGS_pdes_work_sharing = workSharing;
  SimulationContext context;
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 100, /* numThreads= */ 2);
  pdes.registerContext(&context);
  pdes.scheduleAfter(&context, /* delayFs= */ 1, [] { ADD_FAILURE(); });
  ASSERT_EQ(context.threadIdx.load(), 0);
  context.threadIdx.store(1);
  pdes.run();
}

/**
 * Runs one frame, with the rebalancer due after every frame, on two workers
 * whose time so far is all charged to worker 0's contexts.
 *
 * @param workSharing  Value of `--pdes_work_sharing` for the engine.
 *
 * @return  Number of contexts assigned to another worker after the run.
 */
size_t countContextsReassignedByRun(const bool workSharing) {
  const gflags::FlagSaver flagSaver;
  FLAGS_pdes_work_sharing = workSharing;
  FLAGS_pdes_rebalance_seconds = 0;
  constexpr size_t kNumThreads = 2;
  constexpr size_t kNumContexts = 8;
  constexpr int64_t kOneSecondNs = 1'000'000'000;
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 100, kNumThreads);
  std::vector<SimulationContext> contexts(kNumContexts);
  std::vector<size_t> workersBefore;
  workersBefore.reserve(kNumContexts);
  for (auto& context : contexts) {
    pdes.registerContext(&context);
    workersBefore.emplace_back(context.threadIdx.load());
  }
  // Contexts go to workers round-robin in registration order, so the
  // even-numbered ones are worker 0's.
  for (size_t index = 0; index < kNumContexts; index += kNumThreads) {
    contexts[index].cpuTimeSpentNs = kOneSecondNs;
  }
  pdes.scheduleAfter(contexts.data(), /* delayFs= */ 1, []() {});
  pdes.run();
  size_t numMoved = 0;
  for (size_t index = 0; index < kNumContexts; ++index) {
    numMoved +=
        contexts[index].threadIdx.load() != workersBefore[index] ? 1 : 0;
  }
  return numMoved;
}

// Worker configuration of one `PdesEngineOutboxTest` case.
struct OutboxTestSetup {
  // Test name suffix, for example "TwoWorkersSharing".
  std::string name;
  // Number of engine workers.
  size_t numThreads = 1;
  // Value of `--pdes_work_sharing` for the engine.
  bool workSharing = false;
};

class PdesEngineOutboxTest : public ::testing::TestWithParam<OutboxTestSetup> {
 protected:
  gflags::FlagSaver flagSaver_;
};
} // namespace

TEST(PdesEngine, PdesEngineRingTransmissionModel) {
  constexpr auto kLookaheadTimeFs = 100;
  constexpr size_t kNumNodes = 100;
  constexpr auto kNumThreads = 20;
  constexpr auto kInitialDelayFs = 50;

  auto pdes = PdesEngine(kLookaheadTimeFs, kNumThreads);

  EXPECT_EQ(pdes.getLookaheadTimeFs(), kLookaheadTimeFs);

  // Create nodes for the simulation.
  std::vector<std::unique_ptr<RingNode>> nodes;
  std::vector<RingNode*> nodePtrs;
  nodes.reserve(kNumNodes);
  for (size_t i = 0; i < kNumNodes; ++i) {
    nodes.emplace_back(
        std::make_unique<RingNode>(&pdes, /* id= */ i, nodePtrs));
    nodePtrs.emplace_back(nodes.back().get());
  }

  for (auto& node : nodes) {
    node->scheduleInitialEvent(kInitialDelayFs);
  }

  pdes.run();

  constexpr auto kExpectedEndToEndDelay = 50 /* initial delay */ +
      (100 * 100) /* constant propagation latency */ +
      ((99 * 100) /
       2) /* additonal propagation latency, i.e., 0 + 1 + ... + 99 */;

  for (size_t i = 0; i < kNumNodes; ++i) {
    EXPECT_EQ(nodes[i]->getFinishTimeFs(), kExpectedEndToEndDelay);
  }

  std::unordered_map<size_t, int> contextIds;
  for (size_t i = 0; i < kNumNodes; ++i) {
    contextIds[pdes.contextToThreadNum(nodes[i].get())]++;
  }

  EXPECT_EQ(contextIds.size(), kNumThreads);
  for (size_t i = 0; i < kNumThreads; ++i) {
    EXPECT_EQ(contextIds[i], kNumNodes / kNumThreads);
  }
}

TEST(PdesEngine, RingTransmissionWithProcessingDelay) {
  constexpr auto kLookaheadTimeFs = 100;
  constexpr size_t kNumNodes = 100;
  constexpr auto kNumThreads = 20;
  constexpr auto kInitialDelayFs = 50;

  auto pdes = PdesEngine(kLookaheadTimeFs, kNumThreads);

  EXPECT_EQ(pdes.getLookaheadTimeFs(), kLookaheadTimeFs);

  // Create nodes for the simulation.
  std::vector<std::unique_ptr<RingNodeWithProcessingDelay>> nodes;
  std::vector<RingNode*> nodePtrs;
  nodes.reserve(kNumNodes);
  for (size_t i = 0; i < kNumNodes; ++i) {
    nodes.emplace_back(
        std::make_unique<RingNodeWithProcessingDelay>(
            &pdes, /* id= */ i, nodePtrs));
    nodePtrs.emplace_back(nodes.back().get());
  }

  for (auto& node : nodes) {
    node->scheduleInitialEvent(kInitialDelayFs);
  }

  pdes.run();

  constexpr auto kExpectedEndToEndDelay = 50 /* initial delay */ +
      (100 * 100) /* constant propagation latency */ +
      (99 * 5) /* constant processing latency (except for receiver) */ +
      ((99 * 100) /
       2) /* additonal propagation latency, i.e., 0 + 1 + ... + 99 */;

  for (size_t i = 0; i < kNumNodes; ++i) {
    EXPECT_EQ(nodes[i]->getFinishTimeFs(), kExpectedEndToEndDelay);
  }
}

TEST(PdesEngine, PdesEngineRingTransmissionModelRunLessThanLookahead) {
  constexpr auto kLookaheadTimeFs = 100;
  constexpr size_t kNumNodes = 100;
  constexpr auto kNumThreads = 20;
  constexpr auto kInitialDelayFs = 50;

  auto pdes = PdesEngine(kLookaheadTimeFs, kNumThreads);

  EXPECT_EQ(pdes.getLookaheadTimeFs(), kLookaheadTimeFs);

  // Create nodes for the simulation.
  std::vector<std::unique_ptr<RingNode>> nodes;
  std::vector<RingNode*> nodePtrs;
  nodes.reserve(kNumNodes);
  for (size_t i = 0; i < kNumNodes; ++i) {
    nodes.emplace_back(
        std::make_unique<RingNode>(&pdes, /* id= */ i, nodePtrs));
    nodePtrs.emplace_back(nodes.back().get());
  }

  EXPECT_EQ(pdes.getEventCount(), 0);

  std::vector<Event> initialEvents;
  initialEvents.reserve(nodes.size());
  for (auto& node : nodes) {
    initialEvents.emplace_back(node->scheduleInitialEvent(kInitialDelayFs));
  }

  EXPECT_EQ(pdes.getEventCount(), kNumNodes);

  pdes.run(/* durationFs= */ 20);

  for (auto& initialEvent : initialEvents) {
    EXPECT_EQ(initialEvent.getEventTimeFs() - pdes.nowFs(), 50 - 20);
  }

  // The first run stopped at 20 fs. Stop at 80, 180 and 1000 fs.
  auto firstStopEvent = pdes.scheduleAfter(
      nodes[0].get(), /* delayFs= */ 60, [&pdes]() { pdes.stop(); });
  auto secondStopEvent = pdes.scheduleAfter(
      nodes[0].get(), /* delayFs= */ 160, [&pdes]() { pdes.stop(); });
  auto thirdStopEvent = pdes.scheduleAfter(
      nodes[0].get(), /* delayFs= */ 980, [&pdes]() { pdes.stop(); });

  EXPECT_TRUE(firstStopEvent.isActive());
  EXPECT_TRUE(secondStopEvent.isActive());
  EXPECT_TRUE(thirdStopEvent.isActive());

  pdes.run();

  EXPECT_FALSE(firstStopEvent.isActive());
  EXPECT_TRUE(secondStopEvent.isActive());
  EXPECT_TRUE(thirdStopEvent.isActive());

  for (auto& node : nodes) {
    EXPECT_EQ(pdes.nowFs(node.get()), 80);
  }

  secondStopEvent.cancel();

  EXPECT_FALSE(secondStopEvent.isActive());
  EXPECT_TRUE(thirdStopEvent.isActive());

  pdes.run(/* durationFs= */ 950);

  EXPECT_FALSE(thirdStopEvent.isActive());

  // Stop is called at 1000fs, but other contexts can run until the end of their
  // frame, which is at 1030fs (80 + 950). The final event in that time occurs
  // at 1025fs.
  for (auto& node : nodes) {
    EXPECT_EQ(pdes.nowFs(node.get()), 1025);
  }

  pdes.run();

  EXPECT_FALSE(firstStopEvent.isActive());
  EXPECT_FALSE(secondStopEvent.isActive());
  EXPECT_FALSE(thirdStopEvent.isActive());

  constexpr auto kExpectedEndToEndDelay = 50 /* initial delay */ +
      (100 * 100) /* constant propagation latency */ +
      ((99 * 100) /
       2) /* additonal propagation latency, i.e., 0 + 1 + ... + 99 */;

  for (size_t i = 0; i < kNumNodes; ++i) {
    EXPECT_EQ(nodes[i]->getFinishTimeFs(), kExpectedEndToEndDelay);
  }
}

TEST(PdesEngine, PdesEngineInvalidLookahead) {
  EXPECT_THAT(
      []() { PdesEngine(0); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("Lookahead time must be a positive value.")));
}

TEST(PdesEngine, SetLookaheadTimeRejectsZero) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 100);

  EXPECT_THAT(
      [&pdes]() { pdes.setLookaheadTimeFs(0); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("Lookahead time must be a positive value.")));
}

TEST(PdesEngine, PdesEngineNumThreads) {
  auto const hardwareCpuCount = folly::available_concurrency();
  {
    auto pdes = PdesEngine(/* lookaheadTimeFs= */ 100, /* numThreads= */ 10);
    EXPECT_THAT(pdes.numThreads_, 10);
  }
  {
    auto pdes = PdesEngine(/* lookaheadTimeFs= */ 100, /* numThreads= */ 0);
    EXPECT_THAT(pdes.numThreads_, hardwareCpuCount);
  }
}

TEST(PdesEngine, PdesEngineAlreadyRunning) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 100, /* numThreads= */ 10);

  pdes.isRunning_ = true;
  pdes.isStopping_ = true;

  // Since the engine is already running, calling run again will return
  // immediately without affecting any system state.
  pdes.run();

  EXPECT_TRUE(pdes.isStopping_);
  EXPECT_TRUE(pdes.isRunning_);
}

TEST(PdesEngine, PdesEngineRunFrameInvalidDurationZero) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 100, /* numThreads= */ 10);

  EXPECT_THAT(
      [&pdes]() { pdes.runFrame(/* durationFs= */ 0); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("Cannot run durations that are non-positive.")));
}

TEST(PdesEngine, PdesEngineRunFrameInvalidDurationGreaterThanLookahead) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 100, /* numThreads= */ 10);

  EXPECT_THAT(
      [&pdes]() { pdes.runFrame(/* durationFs= */ 110); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("Cannot run longer than lookahead time in one shot.")));
}

TEST(PdesEngine, PdesEngineRunFrameInvalidDurationOverflow) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 100, /* numThreads= */ 10);

  pdes.nextFrameTimeFs_ = std::numeric_limits<uint64_t>::max() - 20;

  EXPECT_THAT(
      [&pdes]() { pdes.runFrame(/* durationFs= */ 50); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("Time overflow, cannot run simulation any further.")));
}

TEST(PdesEngine, PdesEngineRunInvalidDurationOverflow) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 100, /* numThreads= */ 10);

  pdes.nextFrameTimeFs_ = std::numeric_limits<uint64_t>::max() - 20;

  EXPECT_THAT(
      [&pdes]() { pdes.run(/* durationFs= */ 50); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("Time overflow, cannot run simulation any further.")));
  EXPECT_FALSE(pdes.isRunning_);
}

TEST(PdesEngine, PdesEngineCausalityParadox) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 100, /* numThreads= */ 2);

  SimulationContext context1;
  SimulationContext context2;
  pdes.registerContext(&context1);
  pdes.registerContext(&context2);

  pdes.scheduleAfter(&context1, /* delayFs= */ 0, []() { /* do nothing */ });
  pdes.scheduleAfter(&context2, /* delayFs= */ 0, []() { /* do nothing */ });

  context1.currentTimeFs = 20;
  context2.currentTimeFs = 20;

  EXPECT_THAT(
      [&pdes]() { pdes.run(); },
      ThrowsMessage<std::runtime_error>(HasSubstr("Causality Paradox")));
}

TEST(PdesEngine, HandleIsStaleOnceItsCallbackStarts) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext context;
  pdes.registerContext(&context);
  Event handle;
  bool activeDuringCallback = true;
  uint64_t eventTimeDuringCallbackFs = 1;
  handle = pdes.scheduleAfter(&context, /* delayFs= */ 15, [&]() {
    activeDuringCallback = handle.isActive();
    eventTimeDuringCallbackFs = handle.getEventTimeFs();
  });
  ASSERT_TRUE(handle.isActive());

  pdes.run();

  EXPECT_FALSE(activeDuringCallback);
  EXPECT_EQ(eventTimeDuringCallbackFs, 0u);
}

// A folly::Function<void()> moved in without arguments is stored as it is.
// Its 48-byte capture fills the function's inline storage, so a wrapper
// around it would take a heap allocation. The test schedules one between runs
// and one from an event on its own context.
TEST(PdesEngine, AnEventFunctionMovedInIsStoredWithoutAnAllocation) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext context;
  pdes.registerContext(&context);
  uint64_t sum = 0;
  const std::array<uint64_t, 5> addends{1, 2, 3, 4, 5};
  const auto makeFunc = [&sum, addends]() -> folly::Function<void()> {
    return [&sum, addends] {
      for (const uint64_t addend : addends) {
        sum += addend;
      }
    };
  };
  folly::Function<void()> first = makeFunc();
  ASSERT_EQ(first.heapAllocatedMemory(), 0U);
  std::optional<size_t> secondHeapBytes;
  const Event firstHandle =
      pdes.scheduleAfter(&context, /* delayFs= */ 15, std::move(first));
  pdes.scheduleAfter(&context, /* delayFs= */ 20, [&] {
    const Event secondHandle =
        pdes.scheduleAfter(&context, /* delayFs= */ 5, makeFunc());
    secondHeapBytes = secondHandle.rawEvent->func.heapAllocatedMemory();
  });
  const size_t firstHeapBytes =
      firstHandle.rawEvent->func.heapAllocatedMemory();

  pdes.run();

  EXPECT_EQ(firstHeapBytes, 0U);
  EXPECT_EQ(secondHeapBytes, std::optional<size_t>{0});
  EXPECT_EQ(sum, 30U);
}

TEST(PdesEngine, StoppedEngineRejectsAnUnregisteredDestination) {
  PdesEngine engine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext destination;
  engine.run(/* durationFs= */ 10);
  folly::Function<void()> callback = [] {};

  EXPECT_THAT(
      [&] {
        engine.scheduleAfter(
            &destination, /* delayFs= */ 0, std::move(callback));
      },
      ThrowsMessage<std::invalid_argument>(HasSubstr("not registered")));
  // The call failed before the engine took the callback.
  EXPECT_TRUE(callback);
  // A rejected send must not register the destination.
  EXPECT_EQ(destination.engineId.load(), 0u);
  EXPECT_EQ(destination.pendingEventCount(), 0u);
}

TEST(PdesEngine, RunningEngineRejectsAnUnregisteredDestination) {
  PdesEngine engine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext sender;
  SimulationContext destination;
  engine.registerContext(&sender);
  folly::Function<void()> callback = [] {};
  engine.scheduleAfter(&sender, /* delayFs= */ 0, [&] {
    // A full lookahead makes the timing valid. Only registration is missing.
    engine.scheduleRemote(
        &sender, &destination, /* delayFs= */ 10, std::move(callback));
  });

  EXPECT_THAT(
      [&] { engine.run(); },
      ThrowsMessage<std::invalid_argument>(HasSubstr("not registered")));
  // The call failed before the engine took the callback.
  EXPECT_TRUE(callback);
  // A rejected send must not register the destination.
  EXPECT_EQ(destination.engineId.load(), 0u);
  EXPECT_EQ(destination.pendingEventCount(), 0u);
}

TEST(PdesEngine, ScheduleAfterRejectsAContextRegisteredWithAnotherEngine) {
  SimulationContext context;
  PdesEngine first(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  PdesEngine second(/* lookaheadTimeFs= */ 10, /* numThreads= */ 1);
  bool ran = false;
  first.registerContext(&context);
  first.scheduleAfter(&context, /* delayFs= */ 5, [&] { ran = true; });

  EXPECT_THAT(
      [&] { second.scheduleAfter(&context, /* delayFs= */ 0, [] {}); },
      ThrowsMessage<std::invalid_argument>(HasSubstr("not registered")));
  EXPECT_EQ(first.getEventCount(), 1);
  first.run();
  EXPECT_TRUE(ran);
}

TEST(PdesEngine, ScheduleRemoteRejectsOverflow) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext sender;
  SimulationContext receiver;
  pdes.registerContext(&sender);
  pdes.registerContext(&receiver);
  pdes.scheduleAfter(&sender, /* delayFs= */ 15, [&]() {
    pdes.scheduleRemote(
        &sender, &receiver, std::numeric_limits<uint64_t>::max(), [] {});
  });

  EXPECT_THAT(
      [&pdes]() { pdes.run(); },
      ThrowsMessage<std::runtime_error>(HasSubstr("Time overflow")));
  EXPECT_EQ(pdes.getEventCount(), 0);
}

TEST(PdesEngine, PdesEngineDelayOverflowThrows) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext context;
  pdes.registerContext(&context);
  pdes.scheduleAfter(&context, /* delayFs= */ 15, [&]() {
    pdes.scheduleAfter(
        &context, std::numeric_limits<uint64_t>::max() - 9, [] {});
  });

  EXPECT_THAT(
      [&pdes]() { pdes.run(); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("Time overflow, cannot schedule the event.")));
}

TEST(PdesEngine, ScheduleAfterRejectsOverflowBetweenRuns) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext context;
  pdes.registerContext(&context);
  pdes.run(/* durationFs= */ 20);
  ASSERT_EQ(pdes.nowFs(), 20);

  EXPECT_THAT(
      [&]() {
        pdes.scheduleAfter(
            &context, std::numeric_limits<uint64_t>::max(), [] {});
      },
      ThrowsMessage<std::runtime_error>(HasSubstr("Time overflow")));
  EXPECT_EQ(pdes.getEventCount(), 0);
}

TEST(PdesEngine, ScheduleRemoteBeforeTheFrameEndThrows) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 100, /* numThreads= */ 1);
  SimulationContext sender;
  pdes.registerContext(&sender);
  // It has no event, so its clock stays at 0, before the event's time.
  SimulationContext receiver;
  pdes.registerContext(&receiver);
  pdes.scheduleAfter(&sender, /* delayFs= */ 15, [&]() {
    // The first frame ends at the lookahead, 100, so 20 is in this frame.
    pdes.scheduleRemote(&sender, &receiver, /* delayFs= */ 5, []() {});
  });

  EXPECT_THAT(
      [&pdes]() { pdes.run(); },
      ThrowsMessage<std::runtime_error>(HasSubstr(
          "Cannot schedule a remote event before the end of the current "
          "frame")));
}

TEST(PdesEngine, ScheduleRemoteForTheRunningContextBeforeTheFrameEndThrows) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 100, /* numThreads= */ 1);
  SimulationContext context;
  pdes.registerContext(&context);
  bool ran = false;
  pdes.scheduleAfter(&context, /* delayFs= */ 15, [&]() {
    // The event would reach the context's queue only at the end of the frame
    // (100), after its own time (20).
    pdes.scheduleRemote(
        &context, &context, /* delayFs= */ 5, [&ran]() { ran = true; });
  });

  EXPECT_THAT(
      [&pdes]() { pdes.run(); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("Cannot schedule a remote event before the end")));
  EXPECT_FALSE(ran);
}

TEST(PdesEngine, ScheduleAfterThrowsForAnotherContextDuringARun) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext sender("sender");
  SimulationContext receiver("receiver");
  pdes.registerContext(&sender);
  pdes.registerContext(&receiver);
  folly::Function<void()> callback = [] {};
  pdes.scheduleAfter(&sender, /* delayFs= */ 5, [&]() {
    // A full lookahead would make a remote event valid.
    pdes.scheduleAfter(&receiver, /* delayFs= */ 10, std::move(callback));
  });

  EXPECT_THAT(
      [&pdes]() { pdes.run(); },
      ThrowsMessage<std::invalid_argument>(AllOf(
          HasSubstr("sender"),
          HasSubstr("receiver"),
          HasSubstr("scheduleRemote"))));
  // The call failed before the engine took the callback.
  EXPECT_TRUE(callback);
  EXPECT_EQ(receiver.pendingEventCount(), 0u);
}

TEST(PdesEngine, ScheduleRemoteRejectsASenderOtherThanTheRunningContext) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext runner("runner");
  SimulationContext bystander("bystander");
  SimulationContext receiver("receiver");
  pdes.registerContext(&runner);
  pdes.registerContext(&bystander);
  pdes.registerContext(&receiver);
  folly::Function<void()> callback = [] {};
  pdes.scheduleAfter(&runner, /* delayFs= */ 5, [&]() {
    // A full lookahead makes the timing valid. Only the sender is wrong.
    pdes.scheduleRemote(
        &bystander, &receiver, /* delayFs= */ 10, std::move(callback));
  });

  EXPECT_THAT(
      [&pdes]() { pdes.run(); },
      ThrowsMessage<std::invalid_argument>(AllOf(
          HasSubstr("bystander"),
          HasSubstr("runner"),
          HasSubstr("the sender is the running context"))));
  // The call failed before the engine took the callback.
  EXPECT_TRUE(callback);
  EXPECT_EQ(receiver.pendingEventCount(), 0u);
}

TEST(PdesEngine, ScheduleRemoteRejectsANullSender) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext receiver;
  pdes.registerContext(&receiver);

  EXPECT_THAT(
      [&]() {
        pdes.scheduleRemote(nullptr, &receiver, /* delayFs= */ 0, [] {});
      },
      ThrowsMessage<std::invalid_argument>(HasSubstr("needs a sender")));
  EXPECT_EQ(receiver.pendingEventCount(), 0u);
}

TEST(PdesEngine, NowFsThrowsDuringARun) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext context;
  pdes.registerContext(&context);
  pdes.scheduleAfter(&context, /* delayFs= */ 5, [&pdes]() { pdes.nowFs(); });

  EXPECT_THAT(
      [&pdes]() { pdes.run(); },
      ThrowsMessage<std::logic_error>(
          HasSubstr("read the time from a context")));
}

TEST(PdesEngine, ScheduleRemoteBetweenRunsQueuesTheEventAtOnce) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext context;
  pdes.registerContext(&context);
  std::vector<uint64_t> ranFs;
  // With no frame running, a remote event needs no lookahead.
  pdes.scheduleRemote(&context, &context, /* delayFs= */ 0, [&]() {
    ranFs.emplace_back(context.nowFs());
  });
  EXPECT_EQ(context.pendingEventCount(), 1u);

  pdes.run();

  EXPECT_THAT(ranFs, ElementsAre(0));
}

TEST(PdesEngine, ZeroDelayQueuesAnEventRatherThanCallingItInline) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext context;
  pdes.registerContext(&context);
  std::vector<std::string> order;
  pdes.scheduleAfter(&context, /* delayFs= */ 5, [&] {
    pdes.scheduleAfter(&context, /* delayFs= */ 0, [&] {
      EXPECT_EQ(context.nowFs(), 5);
      order.emplace_back("queued event");
    });
    order.emplace_back("caller");
  });

  pdes.run();

  EXPECT_THAT(order, ElementsAre("caller", "queued event"));
}

TEST(PdesEngine, ScheduleAfterRejectsAnotherEnginesWorkerDuringRun) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 1);
  auto otherPdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 1);
  SimulationContext context;
  SimulationContext otherContext;
  pdes.registerContext(&context);
  otherPdes.registerContext(&otherContext);
  // Nest the runs so the other worker calls back while this engine is active.
  otherPdes.scheduleAfter(&otherContext, /* delayFs= */ 0, [&] {
    pdes.scheduleAfter(&context, /* delayFs= */ 10, [] {});
  });
  pdes.scheduleAfter(&context, /* delayFs= */ 5, [&] { otherPdes.run(); });

  EXPECT_THAT(
      [&pdes]() { pdes.run(); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("not part of the PDES thread pool")));
  EXPECT_EQ(pdes.getEventCount(), 0);
}

TEST(PdesEngine, PdesEngineFuncThrows) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);

  SimulationContext context1;
  SimulationContext context2;
  pdes.registerContext(&context1);
  pdes.registerContext(&context2);

  pdes.scheduleAfter(&context1, /* delayFs= */ 0, []() { /* do nothing */ });
  pdes.scheduleAfter(&context2, /* delayFs= */ 0, []() { /* do nothing */ });

  pdes.scheduleAfter(&context1, /* delayFs= */ 15, throwFromContext1Event);

  // If we run, context 1 should throw in frame 2.
  EXPECT_THAT(
      [&pdes]() { pdes.run(); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("Test func throws in context1.")));

  EXPECT_EQ(pdes.nowFs(&context1), 15);
  EXPECT_EQ(pdes.nowFs(&context2), 15);
}

TEST(PdesEngine, PdesEngineRethrowsEarliestOfSeveralFrameExceptions) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  // Contexts are assigned to workers round-robin in registration order, so
  // these two belong to different workers, and both throw in the same frame.
  SimulationContext context1;
  SimulationContext context2;
  pdes.registerContext(&context1);
  pdes.registerContext(&context2);
  pdes.scheduleAfter(&context1, /* delayFs= */ 7, throwFromContext1At7);
  pdes.scheduleAfter(&context2, /* delayFs= */ 5, throwFromContext2At5);

  EXPECT_THAT(
      [&pdes]() { pdes.run(); },
      ThrowsMessage<std::runtime_error>(HasSubstr("context2 throws at 5")));
}

TEST(PdesEngine, PdesEngineRethrowsEarliestExceptionOfContextsOnOneThread) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 1);
  // Both contexts run on the one thread, context1 first, so the later event's
  // exception is raised first and context2 runs after it.
  SimulationContext context1;
  SimulationContext context2;
  pdes.registerContext(&context1);
  pdes.registerContext(&context2);
  pdes.scheduleAfter(&context1, /* delayFs= */ 7, throwFromContext1At7);
  pdes.scheduleAfter(&context2, /* delayFs= */ 5, throwFromContext2At5);

  EXPECT_THAT(
      [&pdes]() { pdes.run(); },
      ThrowsMessage<std::runtime_error>(HasSubstr("context2 throws at 5")));
}

TEST(PdesEngine, PdesEngineDoesNotRethrowAnEarlierFramesException) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext context1;
  SimulationContext context2;
  pdes.registerContext(&context1);
  pdes.registerContext(&context2);
  pdes.scheduleAfter(&context1, /* delayFs= */ 7, throwFromContext1At7);
  pdes.scheduleAfter(&context2, /* delayFs= */ 5, throwFromContext2At5);
  ASSERT_THAT(
      [&pdes]() { pdes.run(); },
      ThrowsMessage<std::runtime_error>(HasSubstr("context2 throws at 5")));

  bool ranLaterEvent = false;
  ASSERT_EQ(pdes.nowFs(), 7);
  pdes.scheduleAfter(&context1, /* delayFs= */ 13, [&ranLaterEvent]() {
    ranLaterEvent = true;
  });

  EXPECT_NO_THROW(pdes.run());
  EXPECT_TRUE(ranLaterEvent);
}

TEST(PdesEngine, PdesEngineHandleToThrowingEventGoesStale) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext context;
  pdes.registerContext(&context);
  const Event handle =
      pdes.scheduleAfter(&context, /* delayFs= */ 5, throwFromContext1Event);

  EXPECT_THAT(
      [&pdes]() { pdes.run(); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("Test func throws in context1.")));

  // Reading the handle must not touch freed memory (ASAN would report it), and
  // cancelling it must not revive or disturb a recycled event.
  EXPECT_FALSE(handle.isActive());
  handle.cancel();
  EXPECT_FALSE(handle.isActive());
}

TEST(PdesEngine, PdesEngineRunsAMoveOnlyCallable) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10);
  SimulationContext context;
  pdes.registerContext(&context);
  int valueSeen = 0;
  auto value = std::make_unique<int>(42);
  pdes.scheduleAfter(
      &context,
      /* delayFs= */ 5,
      [&valueSeen, value = std::move(value)]() { valueSeen = *value; });

  pdes.run();

  EXPECT_EQ(valueSeen, 42);
}

TEST(PdesEngine, PdesEngineMovesAStoredArgumentIntoAByValueCallee) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10);
  SimulationContext context;
  pdes.registerContext(&context);
  int copies = 0;
  std::optional<CopyCounter> kept;
  pdes.scheduleAfter(
      &context, /* delayFs= */ 5, &keepCounter, &kept, CopyCounter(&copies));

  pdes.run();

  ASSERT_TRUE(kept.has_value());
  EXPECT_EQ(copies, 0);
}

TEST(PdesEngine, PdesEngineMovesAStoredArgumentIntoAByValueCalleeOnItsContext) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10);
  SimulationContext context;
  pdes.registerContext(&context);
  int copies = 0;
  std::optional<CopyCounter> kept;
  pdes.scheduleAfter(&context, /* delayFs= */ 5, [&]() {
    pdes.scheduleAfter(
        &context, /* delayFs= */ 1, &keepCounter, &kept, CopyCounter(&copies));
  });

  pdes.run();

  ASSERT_TRUE(kept.has_value());
  EXPECT_EQ(copies, 0);
}

TEST(PdesEngine, PdesEngineFuncExecutionOrder) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10);

  SimulationContext context;
  pdes.registerContext(&context);

  std::vector<std::string> funcNames;

  pdes.scheduleAfter(&context, /* delayFs= */ 0, [&funcNames]() {
    funcNames.emplace_back("func1");
  });
  pdes.scheduleAfter(&context, /* delayFs= */ 0, [&funcNames]() {
    funcNames.emplace_back("func2");
  });
  pdes.scheduleAfter(&context, /* delayFs= */ 0, [&funcNames]() {
    funcNames.emplace_back("func3");
  });

  pdes.run();

  EXPECT_THAT(funcNames, ElementsAre("func1", "func2", "func3"));
}

TEST(PdesEngine, SameTimeEventsRunInSortIdOrderRatherThanQueueOrder) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 100, /* numThreads= */ 1);
  SimulationContext context;
  pdes.registerContext(&context);
  std::vector<std::string> ranEvents;
  // Injections sort after all events scheduled by a context at the same time.
  pdes.scheduleAfter(&context, /* delayFs= */ 10, [&ranEvents]() {
    ranEvents.emplace_back("scheduled between runs");
  });
  pdes.scheduleAfter(
      &context, /* delayFs= */ 5, [&pdes, &context, &ranEvents]() {
        // Queued after the event above and at the same time, under the
        // context's own, lower sort id.
        pdes.scheduleAfter(&context, /* delayFs= */ 5, [&ranEvents]() {
          ranEvents.emplace_back("scheduled by the context");
        });
      });

  pdes.run();

  EXPECT_THAT(
      ranEvents,
      ElementsAre("scheduled by the context", "scheduled between runs"));
}

TEST(PdesEngine, CancelFromTheSameContextSkipsTheEventAndEndsItsHandle) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 100, /* numThreads= */ 1);
  SimulationContext context;
  pdes.registerContext(&context);
  std::vector<std::string> ranEvents;
  Event cancelled;
  bool staleAfterCancel = false;
  pdes.scheduleAfter(&context, /* delayFs= */ 10, [&]() {
    ranEvents.emplace_back("canceller");
    cancelled.cancel();
    staleAfterCancel = !cancelled.isActive();
  });
  cancelled = pdes.scheduleAfter(&context, /* delayFs= */ 20, [&ranEvents]() {
    ranEvents.emplace_back("cancelled");
  });
  pdes.scheduleAfter(&context, /* delayFs= */ 30, [&ranEvents]() {
    ranEvents.emplace_back("after the cancelled one");
  });

  pdes.run();

  EXPECT_THAT(ranEvents, ElementsAre("canceller", "after the cancelled one"));
  EXPECT_TRUE(staleAfterCancel);
}

TEST(PdesEngine, CancelFromItsOwnCallbackDoesNotStopTheRun) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext context;
  pdes.registerContext(&context);
  Event handle;
  bool activeAfterCancel = true;
  bool finished = false;
  handle = pdes.scheduleAfter(&context, /* delayFs= */ 5, [&]() {
    handle.cancel();
    activeAfterCancel = handle.isActive();
    finished = true;
  });

  pdes.run();

  EXPECT_FALSE(activeAfterCancel);
  EXPECT_TRUE(finished);
}

TEST(PdesEngine, CancelBetweenRunsUncountsTheEventAndEndsItsHandle) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext context;
  pdes.registerContext(&context);
  const Event event = pdes.scheduleAfter(&context, /* delayFs= */ 100, []() {});
  pdes.run(/* durationFs= */ 10);
  ASSERT_EQ(pdes.getEventCount(), 1);

  event.cancel();

  EXPECT_EQ(pdes.getEventCount(), 0);
  EXPECT_FALSE(event.isActive());
}

TEST(PdesEngine, CancelBeforeTheFirstRunReleasesTheCallbackImmediately) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext context;
  pdes.registerContext(&context);
  auto held = std::make_shared<int>(0);
  const std::weak_ptr<int> heldByEvent = held;
  const Event event = pdes.scheduleAfter(
      &context, /* delayFs= */ 5, [held = std::move(held)] { ADD_FAILURE(); });
  ASSERT_FALSE(heldByEvent.expired());
  ASSERT_EQ(context.pendingEventCount(), 1);
  ASSERT_EQ(pdes.getEventCount(), 1);

  event.cancel();

  EXPECT_TRUE(heldByEvent.expired());
  EXPECT_FALSE(event.isActive());
  EXPECT_EQ(context.pendingEventCount(), 0u);
  EXPECT_EQ(pdes.getEventCount(), 0);
  pdes.run();
  EXPECT_EQ(pdes.nowFs(), 0);
}

TEST(PdesEngine, InjectionAtTheStopTimeFollowsEventsAlreadyQueuedForThatTime) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext context;
  pdes.registerContext(&context);
  std::vector<std::string> order;
  const auto record = [&](const char* label) { order.emplace_back(label); };
  pdes.scheduleAfter(&context, /* delayFs= */ 10, record, "first injection");
  pdes.scheduleAfter(&context, /* delayFs= */ 5, [&] {
    pdes.scheduleAfter(&context, /* delayFs= */ 5, record, "local");
  });
  pdes.run(/* durationFs= */ 10);
  ASSERT_EQ(context.pendingEventCount(), 2);

  pdes.scheduleAfter(&context, /* delayFs= */ 0, record, "second injection");
  EXPECT_EQ(context.pendingEventCount(), 3);
  EXPECT_EQ(pdes.getEventCount(), 3);
  EXPECT_TRUE(order.empty());
  pdes.run();

  EXPECT_THAT(
      order, ElementsAre("local", "first injection", "second injection"));
  EXPECT_EQ(pdes.nowFs(), 10);
  EXPECT_EQ(pdes.getEventCount(), 0);
}

TEST(
    PdesEngine,
    CancelFromTheSameContextRecyclesTheEventOnceItReachesTheFront) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 100, /* numThreads= */ 1);
  SimulationContext context;
  pdes.registerContext(&context);
  Event cancelledEvent;
  Event nextEvent;
  pdes.scheduleAfter(&context, /* delayFs= */ 10, [&]() {
    cancelledEvent = pdes.scheduleAfter(&context, /* delayFs= */ 10, []() {});
    cancelledEvent.cancel();
    // Runs after the cancelled event's time, by which that event has reached
    // the front of the queue and gone back to the pool.
    pdes.scheduleAfter(&context, /* delayFs= */ 20, [&]() {
      nextEvent = pdes.scheduleAfter(&context, /* delayFs= */ 10, []() {});
    });
  });

  pdes.run();

  ASSERT_NE(cancelledEvent.rawEvent, nullptr);
  EXPECT_EQ(nextEvent.rawEvent, cancelledEvent.rawEvent);
  // Cancelling bumps the version to end the handles, and recycling bumps it
  // again; an event freed and allocated again at the same address would start
  // over at 0.
  EXPECT_EQ(nextEvent.rawEventVersion, cancelledEvent.rawEventVersion + 2);
}

// A context's frame starts by recycling its cancelled events once they
// outnumber the rest: the next event scheduled reuses one of them, the last the
// pool received. Without the compaction they would still be queued, and the
// next event would reuse the one that ran at time 5.
TEST(PdesEngine, AFrameStartsByRecyclingCancelledEventsThatOutnumberTheRest) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 1);
  SimulationContext context;
  pdes.registerContext(&context);
  std::vector<RawEvent*> cancelled;
  RawEvent* reused = nullptr;
  pdes.scheduleAfter(&context, /* delayFs= */ 5, [&]() {
    for (int i = 0; i < 64; ++i) {
      const Event event =
          pdes.scheduleAfter(&context, /* delayFs= */ 1'000, []() {});
      cancelled.emplace_back(event.rawEvent);
      event.cancel();
    }
    pdes.scheduleAfter(&context, /* delayFs= */ 10, [&]() {
      reused = pdes.scheduleAfter(&context, /* delayFs= */ 1, []() {}).rawEvent;
    });
  });

  pdes.run();

  EXPECT_THAT(cancelled, ::testing::Contains(reused));
}

TEST(PdesEngine, PdesEngineCheckTimeAdvancementDurationZero) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 100, /* numThreads= */ 10);

  SimulationContext context;
  pdes.registerContext(&context);
  pdes.scheduleAfter(&context, /* delayFs= */ 10, []() { /* do nothing */ });

  EXPECT_EQ(pdes.nowFs(&context), 0);

  // Duration is not provided, this means simulation must stop at 100 fs since
  // that's the frame time for last event.
  pdes.run();

  EXPECT_EQ(pdes.nowFs(&context), 10);

  // Time should be universally correct outside run call
  EXPECT_EQ(pdes.nowFs(), 10);
}

TEST(PdesEngine, PdesEngineCheckTimeAdvancementDurationGreaterThanZero) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 100, /* numThreads= */ 10);

  SimulationContext context;
  pdes.registerContext(&context);
  auto eventPtr1 = pdes.scheduleAfter(
      &context, /* delayFs= */ 10, []() { /* do nothing */ });
  auto eventPtr2 = pdes.scheduleAfter(
      &context, /* delayFs= */ 60, []() { /* do nothing */ });
  auto eventPtr3 = pdes.scheduleAfter(
      &context, /* delayFs= */ 90, []() { /* do nothing */ });

  EXPECT_EQ(pdes.nowFs(&context), 0);

  EXPECT_TRUE(eventPtr1.isActive());
  EXPECT_TRUE(eventPtr2.isActive());
  EXPECT_TRUE(eventPtr3.isActive());

  // Duration is provided, this means simulation must stop at current time +
  // duration exactly.
  pdes.run(/* durationFs= */ 80);

  EXPECT_EQ(pdes.nowFs(&context), 80);

  EXPECT_FALSE(eventPtr1.isActive());
  EXPECT_FALSE(eventPtr2.isActive());
  EXPECT_TRUE(eventPtr3.isActive());
}

TEST(PdesEngine, EachCallbackRunsOnItsDestination) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 1, /* numThreads= */ 2);
  SimulationContext context1;
  SimulationContext context2;
  pdes.registerContext(&context1);
  pdes.registerContext(&context2);
  std::vector<uint64_t> receivedTimes;
  // Only an event of context2 writes it.
  std::optional<uint64_t> context2ReceivedFs;
  const auto receive = [&] {
    EXPECT_EQ(RunningContext::get(), &context1);
    receivedTimes.emplace_back(context1.nowFs());
  };
  pdes.scheduleAfter(&context1, /* delayFs= */ 10, [&] {
    EXPECT_EQ(RunningContext::get(), &context1);
    pdes.scheduleRemote(&context1, &context2, /* delayFs= */ 5, [&] {
      EXPECT_EQ(RunningContext::get(), &context2);
      context2ReceivedFs = context2.nowFs();
    });
  });
  pdes.scheduleAfter(&context2, /* delayFs= */ 10, [&] {
    // Two local events at different times send back to context1 at 50 fs.
    pdes.scheduleAfter(&context2, /* delayFs= */ 0, [&] {
      EXPECT_EQ(RunningContext::get(), &context2);
      pdes.scheduleRemote(&context2, &context1, /* delayFs= */ 40, receive);
    });
    pdes.scheduleAfter(&context2, /* delayFs= */ 30, [&] {
      EXPECT_EQ(RunningContext::get(), &context2);
      pdes.scheduleRemote(&context2, &context1, /* delayFs= */ 10, receive);
    });
  });

  pdes.run();

  EXPECT_THAT(receivedTimes, ElementsAre(50, 50));
  EXPECT_EQ(context2ReceivedFs, 15);
}

TEST(PdesEngine, RunningContextFollowsTheContextWhoseEventsRun) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 1);
  SimulationContext context1;
  SimulationContext context2;
  pdes.registerContext(&context1);
  pdes.registerContext(&context2);
  std::vector<const SimulationContext*> seenContexts;
  // One worker runs both contexts, in different frames.
  pdes.scheduleAfter(&context1, /* delayFs= */ 1, [&] {
    seenContexts.emplace_back(RunningContext::get());
  });
  pdes.scheduleAfter(&context2, /* delayFs= */ 15, [&] {
    seenContexts.emplace_back(RunningContext::get());
  });
  const SimulationContext* const beforeTheRun = RunningContext::get();

  pdes.run();

  const std::vector<const SimulationContext*> expected{&context1, &context2};
  EXPECT_EQ(seenContexts, expected);
  EXPECT_EQ(beforeTheRun, nullptr);
  EXPECT_EQ(RunningContext::get(), nullptr);
}

TEST(PdesEngine, RunningContextIsNullOnAThreadOutsideThePoolDuringAnEvent) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 1);
  SimulationContext context;
  pdes.registerContext(&context);
  const SimulationContext* onTheEventsThread = nullptr;
  const SimulationContext* onAnotherThread = &context;
  pdes.scheduleAfter(&context, /* delayFs= */ 1, [&] {
    onTheEventsThread = RunningContext::get();
    std::thread([&onAnotherThread] {
      onAnotherThread = RunningContext::get();
    }).join();
  });

  pdes.run();

  EXPECT_EQ(onTheEventsThread, &context);
  EXPECT_EQ(onAnotherThread, nullptr);
}

TEST(PdesEngine, RebalanceEvents) {
  class MockPdesEngine : public PdesEngine {
   public:
    explicit MockPdesEngine(uint64_t lookaheadTimeFs, size_t numThreads = 0)
        : PdesEngine(lookaheadTimeFs, numThreads) {}

    PdesEngine::time_point getTime() const override {
      if (!overrideTime) {
        return PdesEngine::getTime();
      }
      return overrideTimeVal;
    }
    bool overrideTime{false};
    PdesEngine::time_point overrideTimeVal;
  };

  constexpr int kNumThreads = 4;
  constexpr int kNumContexts = 100;
  auto pdes =
      MockPdesEngine(/* lookaheadTimeFs= */ 100, /* numThreads= */ kNumThreads);

  std::vector<SimulationContext> contexts(kNumContexts);
  for (size_t ctx = 0; ctx < kNumContexts; ctx++) {
    pdes.registerContext(&contexts[ctx]);
    pdes.scheduleAfter(
        /*context=*/&contexts[ctx], /*delayFs=*/ctx, []() {
          /* do nothing */
        });
  }

  pdes.run();

  // A run charges each context the wall time its events took, which grows
  // whenever the host deschedules the worker, so the test sets each context's
  // time itself. Contexts go to workers round-robin, so worker 0's contexts,
  // every kNumThreads-th one, carry nearly all of the load.
  constexpr int64_t kBusyContextNs = 1'000'000'000;
  constexpr int64_t kIdleContextNs = 1'000'000;
  for (size_t ctx = 0; ctx < kNumContexts; ctx++) {
    contexts[ctx].cpuTimeSpentNs =
        (ctx % kNumThreads) == 0 ? kBusyContextNs : kIdleContextNs;
  }

  double totalTimeBefore = 0;
  auto timesBeforeRebalance = pdes.getThreadCpuWorkTimes();
  for (size_t i = 1; i < kNumThreads; i++) {
    totalTimeBefore += timesBeforeRebalance.at(i);
    EXPECT_GT(timesBeforeRebalance.at(0), timesBeforeRebalance.at(i));
  }
  double ratioBefore =
      timesBeforeRebalance.at(0) / totalTimeBefore / kNumThreads;
  EXPECT_GT(ratioBefore, FLAGS_pdes_rebalance_ratio);

  // Need to advance time past FLAGS_pdes_rebalance_seconds to trigger
  // rebalancing
  uint64_t advanceTime = std::round(2 * FLAGS_pdes_rebalance_seconds);
  pdes.overrideTimeVal = pdes.getTime() + std::chrono::seconds(advanceTime);
  pdes.overrideTime = true;

  EXPECT_TRUE(pdes.shouldRebalance());

  std::vector<size_t> threadIdxBefore;
  threadIdxBefore.reserve(contexts.size());
  for (const auto& context : contexts) {
    threadIdxBefore.emplace_back(context.threadIdx.load());
  }

  // Set FLAGS_pdes_integrate_balance to true so we don't set the per-context
  // CPU work time to 0. We can then use this to check that rebalanceing
  // happened in a sane way. The FlagSaver restores it when the test scope
  // exits, including on an early EXPECT/ASSERT failure below.
  const gflags::FlagSaver flagSaver;
  FLAGS_pdes_integrate_balance = true;

  pdes.rebalanceContexts();
  auto timesAfterRebalance = pdes.getThreadCpuWorkTimes();

  // Expect time to go down on the first thread and up on all the others
  EXPECT_GT(timesBeforeRebalance.at(0), timesAfterRebalance.at(0));

  double totalTimeAfter = timesAfterRebalance.at(0);
  for (size_t i = 1; i < kNumThreads; i++) {
    EXPECT_GT(timesAfterRebalance.at(i), timesBeforeRebalance.at(i));
    totalTimeAfter += timesAfterRebalance.at(i);
  }
  double ratioAfter = timesAfterRebalance.at(0) / totalTimeAfter / kNumThreads;
  EXPECT_LT(ratioAfter, ratioBefore);

  // Every context records the thread it was moved to, which is what the
  // workers check before running it.
  size_t numMoved = 0;
  for (size_t ctx = 0; ctx < kNumContexts; ctx++) {
    numMoved += contexts[ctx].threadIdx.load() != threadIdxBefore[ctx] ? 1 : 0;
  }
  EXPECT_GT(numMoved, 0);
  for (size_t thread = 0; thread < pdes.threadPool_.size(); thread++) {
    const auto lockedContexts = pdes.threadPool_[thread]->contexts.rlock();
    for (const auto* const context : *lockedContexts) {
      EXPECT_EQ(context->threadIdx.load(), thread) << context->nameWithPtr();
    }
  }
  constexpr uint64_t kSecondRunStartFs = 1'000'000;
  const uint64_t delayFs = kSecondRunStartFs - pdes.nowFs();
  for (size_t ctx = 0; ctx < kNumContexts; ctx++) {
    pdes.scheduleAfter(
        /*context=*/&contexts[ctx], delayFs + ctx, []() {
          /* do nothing */
        });
  }
  EXPECT_NO_THROW(pdes.run());
}

TEST(PdesEngine, PdesEnginePauseAndResume) {
  // Arrange: 3 events at times 5, 15, 25 with lookahead=10.
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 1);

  SimulationContext context;
  pdes.registerContext(&context);
  std::vector<uint64_t> executedTimes;

  pdes.scheduleAfter(&context, /* delayFs= */ 5, [&executedTimes]() {
    executedTimes.emplace_back(5);
  });
  pdes.scheduleAfter(&context, /* delayFs= */ 15, [&executedTimes]() {
    executedTimes.emplace_back(15);
  });
  pdes.scheduleAfter(&context, /* delayFs= */ 25, [&executedTimes]() {
    executedTimes.emplace_back(25);
  });

  // Act: Request pause before run, so engine pauses after first frame.
  pdes.requestPause();
  pdes.run();

  // Assert: Only the first frame's events should have executed.
  EXPECT_EQ(executedTimes, (std::vector<uint64_t>{5}));
  EXPECT_TRUE(pdes.isNotRunning());

  // Act: Clear pause and run again to completion.
  pdes.run();

  // Assert: All events should have executed now.
  EXPECT_EQ(executedTimes, (std::vector<uint64_t>{5, 15, 25}));
}

TEST(PdesEngine, PdesEngineBreakpointPause) {
  // Arrange: 3 events at times 5, 15, 25 with lookahead=10.
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 1);

  SimulationContext context;
  pdes.registerContext(&context);
  std::vector<uint64_t> executedTimes;

  pdes.scheduleAfter(&context, /* delayFs= */ 5, [&executedTimes]() {
    executedTimes.emplace_back(5);
  });
  pdes.scheduleAfter(&context, /* delayFs= */ 15, [&executedTimes]() {
    executedTimes.emplace_back(15);
  });
  pdes.scheduleAfter(&context, /* delayFs= */ 25, [&executedTimes]() {
    executedTimes.emplace_back(25);
  });

  // Act: Set breakpoint at 15fs and run. The engine checks
  // lastEventTimeFs_ >= breakpointFs_ after each frame, so it will pause
  // after the frame where the event at time 15 executes.
  pdes.addBreakpointFs(15);
  pdes.run();

  // Assert: Events at 5 and 15 should execute, but not 25.
  EXPECT_EQ(executedTimes, (std::vector<uint64_t>{5, 15}));
  EXPECT_TRUE(pdes.isNotRunning());

  // Act: Clear breakpoint and run to completion.
  pdes.clearAllBreakpoints();
  pdes.run();

  // Assert: All events should have executed.
  EXPECT_EQ(executedTimes, (std::vector<uint64_t>{5, 15, 25}));
}

TEST(PdesEngine, PdesEngineRemoveBreakpoint) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 1);

  SimulationContext context;
  pdes.registerContext(&context);
  std::vector<uint64_t> executedTimes;

  pdes.scheduleAfter(&context, /* delayFs= */ 5, [&executedTimes]() {
    executedTimes.emplace_back(5);
  });
  pdes.scheduleAfter(&context, /* delayFs= */ 15, [&executedTimes]() {
    executedTimes.emplace_back(15);
  });
  pdes.scheduleAfter(&context, /* delayFs= */ 25, [&executedTimes]() {
    executedTimes.emplace_back(25);
  });

  // Add breakpoint then remove it — engine should run to completion.
  pdes.addBreakpointFs(15);
  pdes.removeBreakpointFs(15);
  pdes.run();

  EXPECT_EQ(executedTimes, (std::vector<uint64_t>{5, 15, 25}));
}

TEST(PdesEngine, PdesEngineClearPauseRequest) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 1);

  SimulationContext context;
  pdes.registerContext(&context);
  std::vector<uint64_t> executedTimes;

  pdes.scheduleAfter(&context, /* delayFs= */ 5, [&executedTimes]() {
    executedTimes.emplace_back(5);
  });
  pdes.scheduleAfter(&context, /* delayFs= */ 15, [&executedTimes]() {
    executedTimes.emplace_back(15);
  });
  pdes.scheduleAfter(&context, /* delayFs= */ 25, [&executedTimes]() {
    executedTimes.emplace_back(25);
  });

  // Request pause then clear it — engine should run to completion.
  pdes.requestPause();
  pdes.clearPauseRequest();
  pdes.run();

  EXPECT_EQ(executedTimes, (std::vector<uint64_t>{5, 15, 25}));
}

TEST(PdesEngine, PdesEngineGetBreakpoints) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 1);

  EXPECT_TRUE(pdes.getBreakpointsFs().empty());

  pdes.addBreakpointFs(30);
  pdes.addBreakpointFs(10);
  pdes.addBreakpointFs(20);

  const std::set<uint64_t> expected{10, 20, 30};
  EXPECT_EQ(pdes.getBreakpointsFs(), expected);

  pdes.removeBreakpointFs(20);
  const std::set<uint64_t> expectedAfterRemove{10, 30};
  EXPECT_EQ(pdes.getBreakpointsFs(), expectedAfterRemove);

  pdes.clearAllBreakpoints();
  EXPECT_TRUE(pdes.getBreakpointsFs().empty());
}

TEST(PdesEngine, PdesEngineMultiThreadedPause) {
  // Use 2 threads with enough contexts and events across multiple frames.
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);

  SimulationContext ctx1;
  SimulationContext ctx2;
  pdes.registerContext(&ctx1);
  pdes.registerContext(&ctx2);
  std::atomic<int> eventCount{0};

  // Frame [0, 10): events at 5 on ctx1 and 7 on ctx2
  pdes.scheduleAfter(
      &ctx1, /* delayFs= */ 5, [&eventCount]() { eventCount++; });
  pdes.scheduleAfter(
      &ctx2, /* delayFs= */ 7, [&eventCount]() { eventCount++; });
  // Frame [10, 20): events at 15 on ctx1 and 17 on ctx2
  pdes.scheduleAfter(
      &ctx1, /* delayFs= */ 15, [&eventCount]() { eventCount++; });
  pdes.scheduleAfter(
      &ctx2, /* delayFs= */ 17, [&eventCount]() { eventCount++; });

  // Request pause — should pause after first frame completes.
  pdes.requestPause();
  pdes.run();

  // First frame [0,10) executed both events (at 5 and 7); engine is paused.
  EXPECT_TRUE(pdes.isNotRunning());
  EXPECT_EQ(eventCount.load(), 2);

  // Continue to completion (the two events in frame [10,20)).
  pdes.run();
  EXPECT_EQ(eventCount.load(), 4);
}

TEST(PdesEngine, PdesEngineMultipleSequentialBreakpoints) {
  // Breakpoints trigger after a frame completes when lastEventTimeFs_ >=
  // breakpointFs. With lookahead=10, frame boundaries are 0, 10, 20, 30...
  // Set breakpoints at event times to trigger at the end of their frames.
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 1);

  SimulationContext context;
  pdes.registerContext(&context);
  std::vector<uint64_t> executedTimes;

  pdes.scheduleAfter(&context, /* delayFs= */ 5, [&executedTimes]() {
    executedTimes.emplace_back(5);
  });
  pdes.scheduleAfter(&context, /* delayFs= */ 15, [&executedTimes]() {
    executedTimes.emplace_back(15);
  });
  pdes.scheduleAfter(&context, /* delayFs= */ 25, [&executedTimes]() {
    executedTimes.emplace_back(25);
  });

  // Breakpoint at 5: triggers after frame [0,10) when lastEventTimeFs_=5 >= 5.
  // Breakpoint at 15: triggers after frame [10,20) when lastEventTimeFs_=15
  // >= 15.
  pdes.addBreakpointFs(5);
  pdes.addBreakpointFs(15);
  pdes.run();

  // First breakpoint at 5 consumed after frame [0,10).
  EXPECT_EQ(executedTimes, (std::vector<uint64_t>{5}));
  EXPECT_EQ(pdes.getBreakpointsFs(), std::set<uint64_t>{15});

  pdes.run();

  // Second breakpoint at 15 consumed after frame [10,20).
  EXPECT_EQ(executedTimes, (std::vector<uint64_t>{5, 15}));
  EXPECT_TRUE(pdes.getBreakpointsFs().empty());

  pdes.run();

  // All events completed.
  EXPECT_EQ(executedTimes, (std::vector<uint64_t>{5, 15, 25}));
}

TEST(PdesEngine, PdesEngineMultipleBreakpointsInOneFrame) {
  // Several breakpoints packed within a single frame must trigger exactly one
  // pause and all be consumed at once, rather than lingering and pausing on
  // later frames at times past the user's breakpoint values.
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 1);

  SimulationContext context;
  pdes.registerContext(&context);
  std::vector<uint64_t> executedTimes;

  pdes.scheduleAfter(&context, /* delayFs= */ 8, [&executedTimes]() {
    executedTimes.emplace_back(8);
  });
  pdes.scheduleAfter(&context, /* delayFs= */ 25, [&executedTimes]() {
    executedTimes.emplace_back(25);
  });

  // Breakpoints at 3, 5, 7 all fall inside frame [0,10); after that frame
  // lastEventTimeFs_ = 8 is >= all three, so a single run() pauses once and
  // consumes all of them.
  pdes.addBreakpointFs(3);
  pdes.addBreakpointFs(5);
  pdes.addBreakpointFs(7);
  pdes.run();

  EXPECT_EQ(executedTimes, (std::vector<uint64_t>{8}));
  EXPECT_TRUE(pdes.getBreakpointsFs().empty());
  EXPECT_TRUE(pdes.isNotRunning());

  // Resume: no breakpoints linger, so it runs to completion.
  pdes.run();
  EXPECT_EQ(executedTimes, (std::vector<uint64_t>{8, 25}));
}

TEST(PdesEngine, PdesEnginePauseAndBreakpointInteraction) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 1);

  SimulationContext context;
  pdes.registerContext(&context);
  std::vector<uint64_t> executedTimes;

  pdes.scheduleAfter(&context, /* delayFs= */ 5, [&executedTimes]() {
    executedTimes.emplace_back(5);
  });
  pdes.scheduleAfter(&context, /* delayFs= */ 15, [&executedTimes]() {
    executedTimes.emplace_back(15);
  });
  pdes.scheduleAfter(&context, /* delayFs= */ 25, [&executedTimes]() {
    executedTimes.emplace_back(25);
  });

  // Set both pause request AND a breakpoint. Pause request takes priority
  // and the breakpoint at 15 should NOT be consumed.
  pdes.requestPause();
  pdes.addBreakpointFs(15);
  pdes.run();

  // Paused after first frame from requestPause.
  EXPECT_EQ(executedTimes, (std::vector<uint64_t>{5}));
  // Breakpoint should still be set (not consumed by requestPause).
  EXPECT_EQ(pdes.getBreakpointsFs(), std::set<uint64_t>{15});

  // Run again — breakpoint at 15 should trigger.
  pdes.run();

  EXPECT_EQ(executedTimes, (std::vector<uint64_t>{5, 15}));
  EXPECT_TRUE(pdes.getBreakpointsFs().empty());

  // Run to completion.
  pdes.run();
  EXPECT_EQ(executedTimes, (std::vector<uint64_t>{5, 15, 25}));
}

TEST(PdesEngine, PdesEnginePauseWithBoundedDuration) {
  // Test pause during run(durationFs) — verifies the wasPaused fix that
  // prevents lastEventTimeFs_ from being advanced to finishTimeFs.
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 1);

  SimulationContext context;
  pdes.registerContext(&context);
  std::vector<uint64_t> executedTimes;

  pdes.scheduleAfter(&context, /* delayFs= */ 5, [&executedTimes]() {
    executedTimes.emplace_back(5);
  });
  pdes.scheduleAfter(&context, /* delayFs= */ 15, [&executedTimes]() {
    executedTimes.emplace_back(15);
  });
  pdes.scheduleAfter(&context, /* delayFs= */ 25, [&executedTimes]() {
    executedTimes.emplace_back(25);
  });

  // Breakpoint at 5 triggers after frame [0,10) when lastEventTimeFs_=5 >= 5.
  pdes.addBreakpointFs(5);
  pdes.run(/* durationFs= */ 30);

  // Should pause at breakpoint, NOT advance lastEventTimeFs_ to 30.
  EXPECT_EQ(executedTimes, (std::vector<uint64_t>{5}));
  EXPECT_TRUE(pdes.isNotRunning());

  // Resume with remaining duration — engine should complete remaining events.
  pdes.run(/* durationFs= */ 25);

  EXPECT_EQ(executedTimes, (std::vector<uint64_t>{5, 15, 25}));
}

TEST(PdesEngine, PrintExitStatsReportsEveryWorkerThread) {
  const gflags::FlagSaver flagSaver;
  ASSERT_FALSE(
      gflags::SetCommandLineOption("pdes_print_cpu_load", "true").empty());
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext context;
  pdes.registerContext(&context);
  pdes.scheduleAfter(&context, /* delayFs= */ 5, []() {});
  pdes.run();

  testing::internal::CaptureStdout();
  pdes.printExitStats();
  const std::string output = testing::internal::GetCapturedStdout();

  EXPECT_THAT(output, HasSubstr("CPU Time for thread 0 contexts: "));
  EXPECT_THAT(output, HasSubstr("CPU Time for thread 1 contexts: "));
}

// The stats read every registered context, and owners commonly destroy their
// contexts before the engine.
TEST(PdesEngine, DestructorDoesNotPrintExitStats) {
  const gflags::FlagSaver flagSaver;
  ASSERT_FALSE(
      gflags::SetCommandLineOption("pdes_print_cpu_load", "true").empty());
  auto pdes = std::make_unique<PdesEngine>(
      /* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  auto context = std::make_unique<SimulationContext>();
  pdes->registerContext(context.get());
  pdes->scheduleAfter(context.get(), /* delayFs= */ 5, []() {});
  pdes->run();
  context.reset();

  testing::internal::CaptureStdout();
  pdes.reset();
  EXPECT_EQ(testing::internal::GetCapturedStdout(), "");
}

TEST(PdesEngine, AFailureToFillTheQueuesIsRethrownAfterTheNextFrame) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext context;
  pdes.registerContext(&context);
  bool ran = false;
  pdes.scheduleAfter(&context, /* delayFs= */ 5, [&ran]() { ran = true; });
  // As if worker 0 had run out of memory filling its queues after a frame.
  constexpr uint64_t kNoEventKey = std::numeric_limits<uint64_t>::max();
  pdes.threadPool_.at(0)->fillFailure.emplace(
      /* stackTrace= */ "",
      /* exceptionPtr= */ std::make_exception_ptr(std::bad_alloc()),
      /* eventKey= */ std::tuple{kNoEventKey, kNoEventKey, size_t{0}});

  EXPECT_THROW(pdes.run(), std::bad_alloc);
  // run() rethrows the failure only after the next frame has run.
  EXPECT_TRUE(ran);
}

TEST(PdesEngine, ARunQueuesEventsLeftInAnOutbox) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext context;
  pdes.registerContext(&context);
  bool ran = false;
  // Simulate an outbox left undrained by a failed queue fill.
  const size_t worker = pdes.contextToThreadNum(&context);
  auto* const event = EventPool::get().pop();
  event->context = &context;
  event->timeFs = 5;
  event->func = [&ran] { ran = true; };
  pdes.outboxes_.at(pdes.outboxIndex(/* producer= */ 1 - worker, worker))
      .events.emplace_back(event);
  EXPECT_EQ(pdes.getEventCount(), 1);

  pdes.run();

  EXPECT_TRUE(ran);
  EXPECT_EQ(pdes.getEventCount(), 0);
}

TEST(PdesEngine, DestructorFreesEventsLeftInAnOutbox) {
  auto held = std::make_shared<int>(0);
  const std::weak_ptr<int> heldByTheEvent = held;
  {
    auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
    SimulationContext context;
    pdes.registerContext(&context);
    // As in ARunQueuesEventsLeftInAnOutbox.
    const size_t worker = pdes.contextToThreadNum(&context);
    auto* const event = EventPool::get().pop();
    event->context = &context;
    event->func = [held = std::move(held)] {};
    pdes.outboxes_.at(pdes.outboxIndex(/* producer= */ 1 - worker, worker))
        .events.emplace_back(event);
    EXPECT_FALSE(heldByTheEvent.expired());
  }

  EXPECT_TRUE(heldByTheEvent.expired());
}

TEST_P(PdesEngineOutboxTest, RemoteEventsWaitInTheProducersOutbox) {
  FLAGS_pdes_work_sharing = GetParam().workSharing;
  PdesEngine engine(/* lookaheadTimeFs= */ 10, GetParam().numThreads);
  SimulationContext sender;
  SimulationContext receiver;
  engine.registerContext(&sender);
  engine.registerContext(&receiver);
  std::vector<uint64_t> deliveries;
  engine.scheduleAfter(&sender, /* delayFs= */ 5, [&] {
    engine.scheduleRemote(&sender, &receiver, /* delayFs= */ 5, [&] {
      deliveries.emplace_back(receiver.nowFs());
    });
    // Until the end barrier, only the worker running the sender appends to
    // this outbox. Do not inspect the receiver's queue while its worker could
    // be running.
    const auto index = engine.outboxIndex(
        engine.getCurrentThread()->threadId,
        engine.contextToThreadNum(&receiver));
    const std::vector<RawEvent*>& outbox = engine.outboxes_.at(index).events;
    ASSERT_EQ(outbox.size(), 1u);
    EXPECT_EQ(outbox.front()->context, &receiver);
  });

  engine.run(/* durationFs= */ 10);

  EXPECT_TRUE(deliveries.empty());
  EXPECT_EQ(receiver.pendingEventCount(), 1u);
  for (const auto& outbox : engine.outboxes_) {
    EXPECT_TRUE(outbox.events.empty());
  }
  engine.run();
  EXPECT_THAT(deliveries, ElementsAre(10));
}

TEST_P(PdesEngineOutboxTest, RemoteEventsForTheRunningContextWaitThereToo) {
  FLAGS_pdes_work_sharing = GetParam().workSharing;
  PdesEngine engine(/* lookaheadTimeFs= */ 10, GetParam().numThreads);
  SimulationContext context;
  engine.registerContext(&context);
  std::vector<uint64_t> deliveries;
  engine.scheduleAfter(&context, /* delayFs= */ 5, [&] {
    engine.scheduleRemote(&context, &context, /* delayFs= */ 5, [&] {
      deliveries.emplace_back(context.nowFs());
    });
    EXPECT_EQ(context.pendingEventCount(), 0u);
    const auto index = engine.outboxIndex(
        engine.getCurrentThread()->threadId,
        engine.contextToThreadNum(&context));
    const std::vector<RawEvent*>& outbox = engine.outboxes_.at(index).events;
    ASSERT_EQ(outbox.size(), 1u);
    EXPECT_EQ(outbox.front()->context, &context);
  });

  engine.run(/* durationFs= */ 10);

  EXPECT_TRUE(deliveries.empty());
  EXPECT_EQ(context.pendingEventCount(), 1u);
  engine.run();
  EXPECT_THAT(deliveries, ElementsAre(10));
}

INSTANTIATE_TEST_SUITE_P(
    WorkerSetups,
    PdesEngineOutboxTest,
    Values(
        OutboxTestSetup{.name = "OneWorker", .numThreads = 1},
        OutboxTestSetup{.name = "TwoWorkers", .numThreads = 2},
        OutboxTestSetup{
            .name = "TwoWorkersSharing",
            .numThreads = 2,
            .workSharing = true}),
    [](const TestParamInfo<OutboxTestSetup>& info) { return info.param.name; });

TEST(PdesEngine, AnEventForAnotherContextFromARunsLastFrameRunsInTheNextRun) {
  auto pdes = PdesEngine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext sender;
  SimulationContext receiver;
  pdes.registerContext(&sender);
  pdes.registerContext(&receiver);
  bool received = false;
  pdes.scheduleAfter(&sender, /* delayFs= */ 5, [&]() {
    pdes.scheduleRemote(&sender, &receiver, /* delayFs= */ 10, [&received]() {
      received = true;
    });
  });

  pdes.run(/* durationFs= */ 10);
  EXPECT_FALSE(received);
  // The workers moved the event out of the outbox before run() returned.
  EXPECT_EQ(receiver.pendingEventCount(), 1);
  EXPECT_EQ(pdes.getEventCount(), 1);

  pdes.run();
  EXPECT_TRUE(received);
  EXPECT_EQ(pdes.getEventCount(), 0);
}

TEST(PdesEngine, TwoSendersReachAContextInSourceOrder) {
  PdesEngine engine(/* lookaheadTimeFs= */ 10, /* numThreads= */ 2);
  SimulationContext left;
  SimulationContext right;
  SimulationContext destination;
  engine.registerContext(&left);
  engine.registerContext(&right);
  engine.registerContext(&destination);
  std::vector<int> received;
  const auto send = [&](SimulationContext* sender, int value) {
    engine.scheduleRemote(sender, &destination, /* delayFs= */ 10, [&, value] {
      received.emplace_back(value);
    });
  };
  engine.scheduleAfter(&right, /* delayFs= */ 0, send, &right, 2);
  engine.scheduleAfter(&left, /* delayFs= */ 0, send, &left, 1);

  engine.run(/* durationFs= */ 10);
  ASSERT_EQ(engine.getEventCount(), 2);
  engine.run();

  EXPECT_THAT(received, ElementsAre(1, 2));
}

TEST(
    PdesEngine,
    WithoutWorkSharingSeveralThreadsKeepEveryContextsEventsAndTheirOrder) {
  const std::vector<TokenLog> oneThread =
      runTokenModel(/* workSharing= */ false, /* numThreads= */ 1);
  size_t numEvents = 0;
  for (const TokenLog& log : oneThread) {
    numEvents += log.size();
  }
  ASSERT_GT(numEvents, 10'000);

  EXPECT_EQ(
      runTokenModel(/* workSharing= */ false, /* numThreads= */ 4), oneThread);
}

TEST(PdesEngine, RebalancingEveryFrameKeepsEveryContextsEventsAndTheirOrder) {
  const std::vector<TokenLog> oneThread =
      runTokenModel(/* workSharing= */ false, /* numThreads= */ 1);
  // Due after every frame, the rebalancer moves contexts between workers right
  // after the workers have moved the frame's events into their queues. The
  // engine rebalances only without work sharing.
  const gflags::FlagSaver flagSaver;
  FLAGS_pdes_rebalance_seconds = 0;
  FLAGS_pdes_rebalance_ratio = 0;

  EXPECT_EQ(
      runTokenModel(/* workSharing= */ false, /* numThreads= */ 4), oneThread);
}

TEST(PdesEngine, WorkSharingKeepsEveryContextsEventsAndTheirOrder) {
  const std::vector<TokenLog> oneThread =
      runTokenModel(/* workSharing= */ false, /* numThreads= */ 1);
  size_t numEvents = 0;
  for (const TokenLog& log : oneThread) {
    numEvents += log.size();
  }
  ASSERT_GT(numEvents, 10'000);

  EXPECT_EQ(
      runTokenModel(/* workSharing= */ true, /* numThreads= */ 4), oneThread);
}

TEST(PdesEngine, WorkSharingRunsABusyWorkersContextsOnAnIdleWorker) {
  // The wait ends as soon as worker 1 runs one of worker 0's contexts, so the
  // limit only keeps a broken engine from hanging the test.
  constexpr auto kMaxWait = std::chrono::seconds(30);
  EXPECT_EQ(
      runContextsOfOneWorker(/* workSharing= */ true, kMaxWait).size(), 2);
}

TEST(PdesEngine, WithoutWorkSharingAWorkerRunsOnlyItsOwnContexts) {
  // Time for worker 1 to run worker 0's contexts, if it could.
  constexpr auto kMaxWait = std::chrono::seconds(1);
  EXPECT_EQ(
      runContextsOfOneWorker(/* workSharing= */ false, kMaxWait).size(), 1);
}

TEST(PdesEngine, WorkSharingRejectsAnInconsistentWorkerAssignment) {
  EXPECT_THAT(
      [] { runWithWrongWorkerIndex(/* workSharing= */ true); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("is on the wrong thread: 1 != 0")));
}

TEST(PdesEngine, WithoutWorkSharingRejectsAnInconsistentWorkerAssignment) {
  EXPECT_THAT(
      [] { runWithWrongWorkerIndex(/* workSharing= */ false); },
      ThrowsMessage<std::runtime_error>(
          HasSubstr("is on the wrong thread: 1 != 0")));
}

TEST(PdesEngine, WorkSharingNeverReassignsAContext) {
  EXPECT_EQ(countContextsReassignedByRun(/* workSharing= */ true), 0);
}

TEST(PdesEngine, WithoutWorkSharingTheRebalancerReassignsContexts) {
  EXPECT_GT(countContextsReassignedByRun(/* workSharing= */ false), 0);
}

} // namespace packsim::pdes
