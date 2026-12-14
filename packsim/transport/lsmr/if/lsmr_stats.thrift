/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

include "thrift/annotation/cpp.thrift"

// @oss-disable
include "thrift/annotation/thrift.thrift" // @oss-enable
@thrift.AllowLegacyMissingUris // @oss-enable
package; // @oss-enable

namespace cpp2 packsim.thrift
namespace py3 packsim

// An unsigned 64-bit integer type. It keeps the signed wire type i64 and
// generates std::uint64_t.
@cpp.Type{name = "::std::uint64_t"}
typedef i64 uint64

// What one NIC's lsmr transport counted over a run. A frame is counted under
// its libsoftmetaroce opcode when it leaves or reaches the NIC: as an
// acknowledgement, an RNR-Cancel, a control frame, or otherwise a data frame
// (SEND, RDMA WRITE, RDMA READ request or response). The sent counters include
// retransmissions.
struct LsmrTransportStats {
  1: uint64 dataFramesSent = 0;
  // The payload bytes of the data frames sent.
  2: uint64 dataPayloadBytesSent = 0;
  3: uint64 ackFramesSent = 0;
  4: uint64 rnrCancelFramesSent = 0;
  5: uint64 controlFramesSent = 0;
  // Data frames libsoftmetaroce resent because acknowledgements showed them
  // missing: those whose header has the retransmission bit set and the
  // timeout bit clear. libsoftmetaroce writes both bits when it queues the
  // resend, so a resend queued this way counts here even if a timeout expires
  // before it is sent. With libsoftmetaroce_rto_retransmission_count above 0,
  // this also counts the resends that acknowledgements release after a
  // timeout, which libsoftmetaroce queues with the timeout bit clear.
  6: uint64 fastRetransmissions = 0;
  // Data frames libsoftmetaroce resent after a retransmission timeout: those
  // whose header has both bits set. A resend queued at a timeout counts here
  // even if an acknowledgement arrives before it is sent.
  7: uint64 timeoutRetransmissions = 0;
  8: uint64 dataFramesReceived = 0;
  9: uint64 ackFramesReceived = 0;
  10: uint64 rnrCancelFramesReceived = 0;
  11: uint64 controlFramesReceived = 0;
  // LSMR_FRAME packets that arrived with no frame in them.
  12: uint64 emptyPacketsReceived = 0;
  // Sockets made because a peer's frame arrived before the workload on this
  // NIC used the queue pair.
  13: uint64 socketsMadeOnArrival = 0;
  // Completions of work requests posted on the NIC.
  14: uint64 completions = 0;
  // Encoded frames dropped on arrival because their mCRC was wrong or the
  // codec could not parse them.
  15: uint64 undecodableFramesReceived = 0;
}
