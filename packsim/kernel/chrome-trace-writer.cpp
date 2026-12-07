/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/kernel/chrome-trace-writer.h"

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <initializer_list>
#include <iterator>
#include <memory>
#include <optional>
#include <queue>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include <fmt/core.h>
#include <fmt/format.h>
#include <folly/Range.h>
#include <folly/compression/Compression.h>
#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <folly/hash/Hash.h>
#include <folly/json/json.h>
#include <folly/logging/xlog.h>

namespace packsim {

namespace {
constexpr uint64_t kFsPerNs = 1'000'000;
constexpr uint64_t kNsPerUs = 1'000;
// The text is handed out in pieces of about this size.
constexpr size_t kFlushBytes = size_t{1} << 20;
// Above this much JSON, a browser tab struggles to open the trace.
constexpr uint64_t kLargeTraceBytes = uint64_t{1} << 30;

// Perfetto gives each flow of points the next value of a 32-bit counter that
// starts at 0, whatever its "id", and keys each marker flow by its "bind_id"
// value in the same map, so marker flows start above every value of that
// counter.
constexpr uint64_t kFirstMarkerFlowId = uint64_t{1} << 32;

// Whether an event of `phase` starts a flow: a flow start point or marker.
constexpr bool isFlowStart(const char phase) noexcept {
  return phase == 's' || phase == 'S';
}

// Whether an event of `phase` ends a flow: a flow end point or marker.
constexpr bool isFlowEnd(const char phase) noexcept {
  return phase == 'f' || phase == 'F';
}

// Whether an event of `phase` is one end of a flow.
constexpr bool isFlowEndpoint(const char phase) noexcept {
  return isFlowStart(phase) || isFlowEnd(phase);
}

// Whether an event of `phase` is a flow marker, a zero-length slice that the
// file binds its flow to, rather than a flow point.
constexpr bool isFlowMarker(const char phase) noexcept {
  return phase == 'S' || phase == 'F';
}

// Microseconds with three decimals, from whole nanoseconds: 1234567 ns is
// "1234.567".
std::string formatUs(const uint64_t ns) {
  return fmt::format("{}.{:03}", ns / kNsPerUs, ns % kNsPerUs);
}

std::string quote(const std::string& text) {
  std::string out;
  folly::json::escapeString(text, out, folly::json::serialization_opts());
  return out;
}

std::string toSortedJson(const folly::dynamic& value) {
  folly::json::serialization_opts opts;
  opts.sort_keys = true;
  return folly::json::serialize(value, opts);
}

// Hands text to `out` in pieces of at least kFlushBytes, and counts it.
class TextBuffer {
 public:
  explicit TextBuffer(folly::FunctionRef<void(std::string_view)> out)
      : out_{out} {}

  TextBuffer(const TextBuffer&) = delete;
  TextBuffer& operator=(const TextBuffer&) = delete;
  TextBuffer(TextBuffer&&) = delete;
  TextBuffer& operator=(TextBuffer&&) = delete;
  // Does not flush: `out` can throw, and a destructor that runs while an
  // exception unwinds must not. The writer flushes explicitly.
  ~TextBuffer() = default;

  void append(std::string_view text) {
    text_.append(text);
    bytes_ += text.size();
    if (text_.size() >= kFlushBytes) {
      flush();
    }
  }

  void flush() {
    if (!text_.empty()) {
      out_(text_);
      text_.clear();
    }
  }

  uint64_t bytes() const noexcept {
    return bytes_;
  }

 private:
  folly::FunctionRef<void(std::string_view)> out_;
  std::string text_;
  uint64_t bytes_{0};
};

// Writes text to a file, gzip-compressed or plain.
class FileSink {
 public:
  FileSink(const std::string& path, const bool gzip)
      : file_{path, std::ios::binary | std::ios::trunc}, buffer_(kFlushBytes) {
    if (!file_) {
      throw std::runtime_error(fmt::format("cannot open {} for writing", path));
    }
    if (gzip) {
      codec_ = folly::compression::getStreamCodec(
          folly::compression::CodecType::GZIP);
      codec_->resetStream();
    }
  }

  void write(const std::string_view text) {
    if (codec_ == nullptr) {
      file_.write(text.data(), static_cast<std::streamsize>(text.size()));
      return;
    }
    folly::ByteRange input(folly::StringPiece(text.data(), text.size()));
    while (!input.empty()) {
      compress(input, folly::compression::StreamCodec::FlushOp::NONE);
    }
  }

  void close(const std::string& path) {
    if (codec_ != nullptr) {
      folly::ByteRange input;
      while (!compress(input, folly::compression::StreamCodec::FlushOp::END)) {
      }
    }
    file_.close();
    if (!file_) {
      throw std::runtime_error(fmt::format("cannot write {}", path));
    }
  }

 private:
  // Compresses what of `input` fits in one output buffer and writes it.
  // Returns whether the stream ended.
  bool compress(
      folly::ByteRange& input,
      const folly::compression::StreamCodec::FlushOp flushOp) {
    folly::MutableByteRange output(buffer_.data(), buffer_.size());
    const bool ended = codec_->compressStream(input, output, flushOp);
    file_.write(
        reinterpret_cast<const char*>(buffer_.data()),
        static_cast<std::streamsize>(output.begin() - buffer_.data()));
    return ended;
  }

  std::ofstream file_;
  std::unique_ptr<folly::compression::StreamCodec> codec_;
  std::vector<uint8_t> buffer_;
};

// Places the events of one row, given in sort order, on lanes. A span that
// nests in an open span takes the lane of the innermost such span, and any
// other span the lowest lane with no open span. A point takes the lane of the
// innermost span that holds its time, end included.
class RowLanes {
 public:
  uint32_t
  placeSpan(const uint64_t beginFs, const uint64_t endFs, size_t index) {
    expireBefore(beginFs);
    const uint32_t lane = chooseLane(beginFs, endFs);
    const Span span{beginFs, endFs, lane, index};
    laneStacks_.at(lane).push_back(span);
    holding_.insert(span);
    holdingByEnd_.push(span);
    return lane;
  }

  uint32_t placePoint(const uint64_t at) {
    expireBefore(at);
    return holding_.empty() ? 0 : std::prev(holding_.end())->lane;
  }

  // The lanes the spans took so far, at least 1.
  uint32_t count() const {
    return std::max<uint32_t>(1, static_cast<uint32_t>(laneStacks_.size()));
  }

 private:
  struct Span {
    uint64_t beginFs;
    uint64_t endFs;
    uint32_t lane;
    // The span's position among the row's events, which makes it unique.
    size_t index;
  };
  // The innermost of the spans that hold a time sorts last: the latest
  // begin, then the earliest end, then the highest lane. A span that begins
  // at a time is therefore inner to one that ends at it.
  struct InnerLess {
    bool operator()(const Span& a, const Span& b) const {
      return std::tie(a.beginFs, b.endFs, a.lane, a.index) <
          std::tie(b.beginFs, a.endFs, b.lane, b.index);
    }
  };
  struct EndsLater {
    bool operator()(const Span& a, const Span& b) const {
      return a.endFs > b.endFs;
    }
  };

  // Forgets the spans that end before `at`, for placing points.
  void expireBefore(const uint64_t at) {
    while (!holdingByEnd_.empty() && holdingByEnd_.top().endFs < at) {
      holding_.erase(holdingByEnd_.top());
      holdingByEnd_.pop();
    }
  }

  // The lane of a span from `beginFs` to `endFs`, adding a lane when every
  // lane holds an open span the new one does not nest in.
  uint32_t chooseLane(const uint64_t beginFs, const uint64_t endFs) {
    std::optional<std::pair<uint64_t, uint32_t>> parent;
    std::optional<uint32_t> emptyLane;
    for (uint32_t l = 0; l < laneStacks_.size(); ++l) {
      auto& stack = laneStacks_[l];
      while (!stack.empty() && stack.back().endFs <= beginFs) {
        stack.pop_back();
      }
      if (stack.empty()) {
        if (!emptyLane.has_value()) {
          emptyLane = l;
        }
      } else if (endFs <= stack.back().endFs) {
        parent = std::max(
            parent.value_or(std::pair<uint64_t, uint32_t>{0, 0}),
            std::pair<uint64_t, uint32_t>{stack.back().beginFs, l});
      }
    }
    if (parent.has_value()) {
      return parent->second;
    }
    if (emptyLane.has_value()) {
      return *emptyLane;
    }
    laneStacks_.emplace_back();
    return static_cast<uint32_t>(laneStacks_.size() - 1);
  }

  // Each lane's open spans, innermost last; a lane is empty when its stack
  // is.
  std::vector<std::vector<Span>> laneStacks_;
  // The spans that end at or after the current time, for placing points.
  std::set<Span, InnerLess> holding_;
  std::priority_queue<Span, std::vector<Span>, EndsLater> holdingByEnd_;
};
} // namespace

ChromeTraceWriter::ChromeTraceWriter(
    const std::vector<const ProfileRecorder*>& recorders) {
  merge(recorders);
  sortEvents();
  assignLanes();
  assignFlowIds();
}

void ChromeTraceWriter::merge(
    const std::vector<const ProfileRecorder*>& recorders) {
  folly::F14FastMap<std::string, ProfileStringId> ids;
  for (const ProfileRecorder* recorder : recorders) {
    const auto localStrings = recorder->strings();
    std::vector<ProfileStringId> remap;
    remap.reserve(localStrings.size());
    for (const auto& text : localStrings) {
      const auto [it, inserted] =
          ids.try_emplace(text, static_cast<ProfileStringId>(strings_.size()));
      if (inserted) {
        strings_.emplace_back(text);
      }
      remap.emplace_back(it->second);
    }
    mergeRecorder(*recorder, remap);
  }
  dedupeProcesses();
  dedupeRows();
  dedupeDevices();
}

void ChromeTraceWriter::mergeRecorder(
    const ProfileRecorder& recorder,
    const std::span<const ProfileStringId> remap) {
  const auto args = recorder.args();
  for (ProfileEvent event : recorder.events()) {
    event.name = remap[event.name];
    event.category = remap[event.category];
    events_.emplace_back(
        event,
        event.tid,
        formatArgs(args.subspan(event.firstArg, event.numArgs), remap));
  }
  for (ProfileProcess process : recorder.processes()) {
    process.name = remap[process.name];
    process.labels = remap[process.labels];
    processes_.emplace_back(process);
  }
  for (ProfileRow row : recorder.rows()) {
    row.name = remap[row.name];
    rows_.emplace_back(row);
  }
  for (const auto& device : recorder.devices()) {
    devices_.emplace_back(device);
  }
  droppedEvents_ += recorder.droppedEvents();
}

std::string ChromeTraceWriter::formatArgs(
    const std::span<const ProfileArg> args,
    const std::span<const ProfileStringId> remap) const {
  std::string text;
  for (const auto& arg : args) {
    if (!text.empty()) {
      text += ", ";
    }
    text += quote(strings_[remap[arg.key]]);
    text += ": ";
    switch (arg.kind) {
      case ProfileArgKind::INT:
        text += fmt::format("{}", static_cast<int64_t>(arg.value));
        break;
      case ProfileArgKind::UINT:
        text += fmt::format("{}", arg.value);
        break;
      case ProfileArgKind::STRING:
        text += quote(strings_[remap[arg.value]]);
        break;
    }
  }
  return text;
}

// A pid, (pid, tid) or rank registered twice keeps the registration that sorts
// first, whichever recorder held it.
void ChromeTraceWriter::dedupeProcesses() {
  std::ranges::sort(processes_, [&](const auto& a, const auto& b) {
    return std::tie(
               a.pid,
               strings_[a.name],
               strings_[a.labels],
               a.sortIndex,
               a.rank) <
        std::tie(
               b.pid,
               strings_[b.name],
               strings_[b.labels],
               b.sortIndex,
               b.rank);
  });
  const auto [end, _] = std::ranges::unique(
      processes_, [](const auto& a, const auto& b) { return a.pid == b.pid; });
  processes_.erase(end, processes_.end());
}

void ChromeTraceWriter::dedupeRows() {
  std::ranges::sort(rows_, [&](const Row& a, const Row& b) {
    return std::tie(
               a.row.pid,
               a.row.tid,
               strings_[a.row.name],
               a.row.sortIndex,
               a.row.laneTidStride,
               a.row.numberLanes) <
        std::tie(
               b.row.pid,
               b.row.tid,
               strings_[b.row.name],
               b.row.sortIndex,
               b.row.laneTidStride,
               b.row.numberLanes);
  });
  const auto [end, _] =
      std::ranges::unique(rows_, [](const Row& a, const Row& b) {
        return a.row.pid == b.row.pid && a.row.tid == b.row.tid;
      });
  rows_.erase(end, rows_.end());
}

void ChromeTraceWriter::dedupeDevices() {
  std::ranges::sort(devices_, [](const auto& a, const auto& b) {
    return std::tuple(
               a.rank,
               toSortedJson(a.properties),
               a.distributedBackend,
               a.worldSize) <
        std::tuple(
               b.rank,
               toSortedJson(b.properties),
               b.distributedBackend,
               b.worldSize);
  });
  const auto [end, _] = std::ranges::unique(
      devices_, [](const auto& a, const auto& b) { return a.rank == b.rank; });
  devices_.erase(end, devices_.end());
}

void ChromeTraceWriter::sortEvents() {
  std::ranges::sort(events_, [&](const Event& a, const Event& b) {
    const auto& x = a.event;
    const auto& y = b.event;
    // A marker comes after the other events of its time, so that on a row with
    // lanes it sees a zero-length span that begins then, as a flow point does.
    const bool xIsMarker = isFlowMarker(x.phase);
    const bool yIsMarker = isFlowMarker(y.phase);
    return std::tie(
               x.pid,
               x.tid,
               x.beginFs,
               y.endFs,
               xIsMarker,
               x.phase,
               strings_[x.name],
               strings_[x.category],
               a.argsText,
               x.flowKey) <
        std::tie(
               y.pid,
               y.tid,
               y.beginFs,
               x.endFs,
               yIsMarker,
               y.phase,
               strings_[y.name],
               strings_[y.category],
               b.argsText,
               y.flowKey);
  });
}

void ChromeTraceWriter::assignLanes() {
  folly::F14FastMap<uint64_t, Row*> laneRows;
  for (auto& row : rows_) {
    if (row.row.laneTidStride > 0) {
      laneRows.emplace((uint64_t{row.row.pid} << 32) | row.row.tid, &row);
    }
  }
  if (laneRows.empty()) {
    return;
  }
  for (auto first = events_.begin(); first != events_.end();) {
    const auto last = std::find_if(first, events_.end(), [&](const Event& e) {
      return e.event.pid != first->event.pid || e.event.tid != first->event.tid;
    });
    const auto it =
        laneRows.find((uint64_t{first->event.pid} << 32) | first->event.tid);
    if (it != laneRows.end()) {
      assignRowLanes(first, last, *it->second);
    }
    first = last;
  }
  std::ranges::stable_sort(events_, [](const Event& a, const Event& b) {
    return std::tie(a.event.pid, a.tid) < std::tie(b.event.pid, b.tid);
  });
}

void ChromeTraceWriter::assignRowLanes(
    const std::vector<Event>::iterator first,
    const std::vector<Event>::iterator last,
    Row& row) {
  RowLanes lanes;
  for (auto item = first; item != last; ++item) {
    const auto& event = item->event;
    const uint32_t lane = event.phase == 'X'
        ? lanes.placeSpan(
              event.beginFs, event.endFs, static_cast<size_t>(item - first))
        : lanes.placePoint(event.beginFs);
    item->tid = event.tid + uint64_t{lane} * row.row.laneTidStride;
  }
  row.lanes = std::max(row.lanes, lanes.count());
}

void ChromeTraceWriter::assignFlowIds() {
  struct FlowPoints {
    Event* start = nullptr;
    Event* end = nullptr;
  };
  // A flow's two ends share their category and key, and are both points or
  // both markers, since the file writes the two kinds in different flow
  // encodings. The first start and the first end of a key in sort order are
  // its ends; any later start or end of the key joins no flow.
  using FlowKey = std::tuple<ProfileStringId, uint64_t, bool>;
  folly::F14FastMap<FlowKey, FlowPoints, folly::hasher<FlowKey>> flows;
  const auto keyOf = [](const ProfileEvent& event) {
    return FlowKey{event.category, event.flowKey, isFlowMarker(event.phase)};
  };
  for (auto& item : events_) {
    const auto& event = item.event;
    if (!isFlowEndpoint(event.phase)) {
      continue;
    }
    auto& points = flows[keyOf(event)];
    auto& slot = isFlowStart(event.phase) ? points.start : points.end;
    if (slot == nullptr) {
      slot = &item;
    }
  }
  uint64_t nextPointFlowId = 1;
  uint64_t nextMarkerFlowId = kFirstMarkerFlowId;
  for (auto& item : events_) {
    const auto& event = item.event;
    if (!isFlowStart(event.phase)) {
      continue;
    }
    const auto& points = flows.at(keyOf(event));
    if (points.start == &item && points.end != nullptr) {
      uint64_t& nextId =
          isFlowMarker(event.phase) ? nextMarkerFlowId : nextPointFlowId;
      points.start->flowId = nextId;
      points.end->flowId = nextId;
      ++nextId;
    }
  }
}

std::vector<uint32_t> ChromeTraceWriter::ranks() const {
  std::vector<uint32_t> ranks;
  ranks.reserve(processes_.size());
  for (const auto& process : processes_) {
    ranks.emplace_back(process.rank);
  }
  std::ranges::sort(ranks);
  const auto [end, _] = std::ranges::unique(ranks);
  ranks.erase(end, ranks.end());
  return ranks;
}

const ProfileProcess* ChromeTraceWriter::processOf(const uint32_t pid) const {
  const auto it = std::ranges::lower_bound(
      processes_, pid, std::less<>(), &ProfileProcess::pid);
  return it != processes_.end() && it->pid == pid ? &*it : nullptr;
}

ChromeTraceWriteStats ChromeTraceWriter::write(
    folly::FunctionRef<void(std::string_view)> out,
    const ChromeTraceWriteOptions& options) const {
  ChromeTraceWriteStats stats;
  const auto selected = selectEvents(options, stats);
  TextBuffer text(out);
  text.append(headerText(options, stats));
  bool first = true;
  const auto record = [&](const std::string& line) {
    text.append(first ? "\n    " : ",\n    ");
    text.append(line);
    first = false;
  };
  for (const auto& line : metadataRecords(selected)) {
    record(line);
  }
  // Of the records at one timestamp, Perfetto reads the longer slices first,
  // then zero-length slices, instants and flow events in file order. It drops
  // a flow whose end it reads before its start. It binds a flow point to the
  // slice on top of its row's stack, so a marker read just before a point at
  // the same time would take the point's flow. So every span and instant comes
  // first, then every flow start point, then every flow end point, then the
  // markers that start flows, then the markers that end them.
  for (const char phase : {'\0', 's', 'f', 'S', 'F'}) {
    for (const Event* item : selected) {
      const char eventPhase = item->event.phase;
      if (phase == '\0' ? !isFlowEndpoint(eventPhase) : eventPhase == phase) {
        record(eventRecord(*item));
      }
    }
  }
  text.append("\n  ]\n}\n");
  text.flush();
  stats.bytes = text.bytes();
  return stats;
}

std::vector<const ChromeTraceWriter::Event*> ChromeTraceWriter::selectEvents(
    const ChromeTraceWriteOptions& options,
    ChromeTraceWriteStats& stats) const {
  std::vector<const Event*> selected;
  stats.droppedEvents = droppedEvents_;
  for (const auto& item : events_) {
    if (options.rank.has_value()) {
      const ProfileProcess* process = processOf(item.event.pid);
      if (process == nullptr) {
        ++stats.unregisteredPidEvents;
        continue;
      }
      if (process->rank != *options.rank) {
        continue;
      }
    }
    if (isFlowEndpoint(item.event.phase) && item.flowId == 0) {
      ++stats.unmatchedFlows;
      continue;
    }
    selected.emplace_back(&item);
  }
  stats.events = selected.size();
  if (stats.unregisteredPidEvents > 0) {
    XLOGF(
        WARN,
        "The profiler trace of rank {} leaves out {} events whose pid no "
        "process registration names",
        *options.rank,
        stats.unregisteredPidEvents);
  }
  return selected;
}

std::string ChromeTraceWriter::headerText(
    const ChromeTraceWriteOptions& options,
    const ChromeTraceWriteStats& stats) const {
  folly::dynamic deviceProperties = folly::dynamic::array();
  for (const auto& device : devices_) {
    if (!options.rank.has_value() || device.rank == *options.rank) {
      deviceProperties.push_back(device.properties);
    }
  }
  folly::dynamic runMetadata = options.runMetadata;
  runMetadata["events"] = stats.events;
  runMetadata["droppedEvents"] = stats.droppedEvents;
  runMetadata["unmatchedFlows"] = stats.unmatchedFlows;
  std::string text = "{\n  \"schemaVersion\": 1,\n  \"deviceProperties\": ";
  text += toSortedJson(deviceProperties);
  if (options.rank.has_value()) {
    const auto device =
        std::ranges::find(devices_, *options.rank, &ProfileDevice::rank);
    const bool known = device != devices_.end();
    text += fmt::format(
        ",\n  \"distributedInfo\": {{\"backend\": {}, \"rank\": {}",
        known ? quote(device->distributedBackend) : quote(""),
        *options.rank);
    if (known && device->worldSize > 0) {
      text += fmt::format(", \"world_size\": {}", device->worldSize);
    }
    text += "}";
  }
  text += ",\n  \"packsim\": ";
  text += toSortedJson(runMetadata);
  text +=
      ",\n  \"displayTimeUnit\": \"ms\",\n  \"baseTimeNanoseconds\": 0,\n"
      "  \"traceEvents\": [";
  return text;
}

std::vector<std::string> ChromeTraceWriter::metadataRecords(
    const std::span<const Event* const> selected) const {
  folly::F14FastSet<uint32_t> usedPids;
  folly::F14FastSet<
      std::pair<uint32_t, uint64_t>,
      folly::hasher<std::pair<uint32_t, uint64_t>>>
      usedRows;
  for (const Event* item : selected) {
    usedPids.insert(item->event.pid);
    usedRows.insert({item->event.pid, item->tid});
  }
  std::vector<std::string> records;
  const auto metadata = [&](const char* name,
                            const uint32_t pid,
                            const uint64_t tid,
                            const std::string& args) {
    records.emplace_back(
        fmt::format(
            "{{\"name\": \"{}\", \"ph\": \"M\", \"ts\": 0, \"pid\": {}, "
            "\"tid\": {}, \"args\": {{{}}}}}",
            name,
            pid,
            tid,
            args));
  };
  for (const auto& process : processes_) {
    if (!usedPids.contains(process.pid)) {
      continue;
    }
    metadata(
        "process_name",
        process.pid,
        0,
        fmt::format("\"name\": {}", quote(strings_[process.name])));
    if (!strings_[process.labels].empty()) {
      metadata(
          "process_labels",
          process.pid,
          0,
          fmt::format("\"labels\": {}", quote(strings_[process.labels])));
    }
    metadata(
        "process_sort_index",
        process.pid,
        0,
        fmt::format("\"sort_index\": {}", process.sortIndex));
  }
  for (const auto& row : rows_) {
    for (uint32_t lane = 0; lane < row.lanes; ++lane) {
      const uint64_t tid = row.row.tid + uint64_t{lane} * row.row.laneTidStride;
      if (!usedRows.contains({row.row.pid, tid})) {
        continue;
      }
      std::string name = strings_[row.row.name];
      if (lane > 0 && row.row.numberLanes) {
        name += fmt::format(" {}", lane);
      }
      metadata(
          "thread_name",
          row.row.pid,
          tid,
          fmt::format("\"name\": {}", quote(name)));
      metadata(
          "thread_sort_index",
          row.row.pid,
          tid,
          fmt::format(
              "\"sort_index\": {}",
              row.row.sortIndex +
                  static_cast<int64_t>(lane * row.row.laneTidStride)));
    }
  }
  return records;
}

std::string ChromeTraceWriter::eventRecord(const Event& item) const {
  const auto& event = item.event;
  const uint64_t beginNs = event.beginFs / kFsPerNs;
  const std::string& name = strings_[event.name];
  const std::string& category = strings_[event.category];
  switch (event.phase) {
    case 'X':
      return fmt::format(
          "{{\"name\": {}, \"cat\": {}, \"ph\": \"X\", \"ts\": {}, "
          "\"dur\": {}, \"pid\": {}, \"tid\": {}, \"args\": {{{}}}}}",
          quote(name),
          quote(category),
          formatUs(beginNs),
          formatUs(event.endFs / kFsPerNs - beginNs),
          event.pid,
          item.tid,
          item.argsText);
    case 'i':
      return fmt::format(
          "{{\"name\": {}, \"cat\": {}, \"ph\": \"i\", \"ts\": {}, "
          "\"s\": \"t\", \"pid\": {}, \"tid\": {}, \"args\": {{{}}}}}",
          quote(name),
          quote(category),
          formatUs(beginNs),
          event.pid,
          item.tid,
          item.argsText);
    case 'S':
    case 'F':
      // bind_id with flow_out or flow_in binds the flow to this slice itself.
      return fmt::format(
          "{{\"name\": {}, \"cat\": {}, \"ph\": \"X\", \"ts\": {}, "
          "\"dur\": 0.000, \"pid\": {}, \"tid\": {}, \"bind_id\": {}, "
          "\"{}\": true, \"args\": {{{}}}}}",
          quote(name),
          quote(category),
          formatUs(beginNs),
          event.pid,
          item.tid,
          item.flowId,
          event.phase == 'S' ? "flow_out" : "flow_in",
          item.argsText);
    default:
      return fmt::format(
          "{{\"ph\": \"{}\", \"id\": {}, \"pid\": {}, \"tid\": {}, "
          "\"ts\": {}, \"cat\": {}, \"name\": {}{}}}",
          event.phase,
          item.flowId,
          event.pid,
          item.tid,
          formatUs(beginNs),
          quote(category),
          quote(name),
          event.phase == 'f' ? ", \"bp\": \"e\"" : "");
  }
}

ChromeTraceWriteStats ChromeTraceWriter::writeFile(
    const std::string& path,
    const ChromeTraceWriteOptions& options) const {
  const std::filesystem::path filePath(path);
  if (filePath.has_parent_path()) {
    std::filesystem::create_directories(filePath.parent_path());
  }
  FileSink sink(path, /*gzip=*/path.ends_with(".gz"));
  const auto stats =
      write([&](const std::string_view text) { sink.write(text); }, options);
  sink.close(path);
  if (stats.bytes > kLargeTraceBytes) {
    XLOGF(
        WARN,
        "Profiler trace {} holds {} MB of JSON, more than a browser opens "
        "comfortably; record fewer ranks, a time window or a lower verbosity",
        path,
        stats.bytes >> 20);
  }
  return stats;
}

} // namespace packsim
