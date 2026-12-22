# Changelog

Notable changes to this repository are recorded here, newest release first, in
the format of [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). The
repository is published continuously from Meta's internal tree and has no
numbered releases yet, so changes collect under Unreleased; the commit history
on `main` has the detail.

## [Unreleased]

### Added

- An AllToAll with `vectorizedSizesBytes` (`packsim/if/workload.thrift`) runs
  with `workloadMode` PUSH or PULL as well as SENDRCV: each rank writes to
  (PUSH) or reads from (PULL) each peer that pair's own size, split over the
  chunks as in SENDRCV, and expects no notifies. With PUSH or PULL it takes
  neither `msgDelaysNs` nor `usePxn`. Before, building its ranks failed.
- The lsmr transport (`packsim/transport/lsmr/`), which runs libsoftmetaroce
  from facebookincubator/metaroce on simulated time. A NIC selects it with the
  `lsmr` field of `TransportConfig` (`packsim/if/transport_config.thrift`), and
  its counts are in the `lsmr` field of `TransportStats`. CMake builds it only
  when `-DPACKSIM_METAROCE_SOURCE_DIR` names a checkout of that repository,
  which needs GCC 13 or newer and Boost 1.78 or newer; see `packsim/README.md`.
  In a build without it, a NIC configured for lsmr fails when the simulation is
  built.
- `ReduceScatter.nicSelectionMode` in `packsim/if/workload.thrift`: with
  `ALL_AVAILABLE_NICS`, a RING `ReduceScatter` sends its chunks round-robin over
  every NIC that can be paired with a distinct NIC of the peer, as an
  `AllReduce` or `AllGather` RING with that mode does for a rank pair without a
  `Workload.nicWeightsPct` entry. Unlike theirs, its ring edges do not read
  `Workload.nicWeightsPct`, so its NICs always take equal shares. The default,
  `SINGLE_NIC`, keeps every chunk on the first compatible NIC pair, as before.
- `AllReduce`, `AllGather` and `ReduceScatter` `exitPacing`
  (`RingExitPacing` in `packsim/if/workload.thrift`): when a RING collective's
  NV-domain exit rank may send its chunks. It releases the first chunk
  `startDelayNs` after the rank starts and one more every `chunkIntervalNs`
  (all of them at once when that is 0), standing in for the NVLink segment and
  the per-step work of the ring that the network does not see. Unset, every
  chunk is released at the start, as before.
- `RoceV2TransportStats.staleAckPkts` (`packsim/if/transport_stats.thrift`):
  ACKs dropped as naming another queue pair's connection, set only when not 0;
  its NIC then reports `RoceV2TransportStats` even without loss recovery.
- `RoceV2LossRecoveryConfig.adpRetx` (`AdpRetxLrConfig` in
  `packsim/if/roce_v2_config.thrift`): adaptive retransmission. A queue pair
  resends every unacknowledged packet, oldest first, once no cumulative ACK
  has made progress for its current timeout. The timeout starts at a random
  exponent, backs off through up to four ranges, steps down after progress,
  and never exceeds the queue pair's ACK timeout; a queue pair with no progress
  for its total budget fails. The receiver never sends a NACK; with
  `NicConfig.outofOrderPktSupport` it keeps packets that arrive past a gap,
  otherwise it drops them. `timeoutRanges` has no default and must be set. It
  runs with `NicConfig.ackCoalescingFactor` and
  `RoceV2TransportConfig.maxUnackedPktsPerQp`, which Go-Back-N cannot.
- `RoceV2TransportStats.adpRetx` (`AdpRetxStats` in
  `packsim/if/transport_stats.thrift`): a NIC's adaptive retransmission
  timeouts, failed queue pairs, RNR drops and the most packets one queue pair
  held unacknowledged. Set only for a NIC that runs adaptive retransmission.
- `DcqcnConfig.npMinTimeBetweenCnpsUs`: under DCQCN, a NIC port sends at
  most one CNP every that many microseconds over all its queue pairs (per
  queue pair with `npCnpPacingPerQp`). 0 answers every CE-marked packet, as
  before.
- `DcqcnConfig.rpWholePackets`: with true, a DCQCN queue pair waits for a full
  packet's tokens instead of cutting a shorter packet mid-message.
- `DcqcnConfig.rpAlphaFromFirstCnp`: with `dcqcnEnable`, true keeps a queue
  pair's DCQCN alpha at its initial value until its first CNP and starts its
  alpha-update timer then, and its rate-increase timer at the first CNP, or at
  the first rate cut with `rpCutAtPeriodEnd`, instead of when the queue pair is
  created. False keeps starting them at creation.
- DCQCN reads `DcqcnConfig.rpMinDecFac`: a cut takes at most `rpMinDecFac`
  percent, 0 to 100, off the rate. The default, 50, gives the same rates as
  before.
- `DcqcnConfig.rpCutAtPeriodEnd`: with true, a DCQCN sender cuts its rate when
  a `rpRateReduceMonitorPeriod` window that saw a CNP ends, once per window
  while CNPs keep arriving, instead of at the first CNP. False keeps the cut
  at the first CNP.
- DCQCN reads `DcqcnConfig.byteCntEnable`: true raises the rate after every
  `rpByteReset` x 64 payload bytes sent as well as on the rate-increase timer,
  and adds hyper increase (`rpHaiRate`) once both counts since the last rate
  cut reach `rpThreshold`. False keeps the timer alone.
- `DcqcnConfig.rpTimersRunWhileLimited`: true keeps the DCQCN timers of a
  RoCEv2 queue pair that goes idle below the line rate running until it is back
  at the line rate, so that alpha and the rate keep recovering between messages.
  It needs `rpAiRate` of at least 1 bps. False stops them at once.
- `RoceV2TransportConfig.maxUnackedPktsPerQp`: the most data packets a RoCEv2
  queue pair keeps unacknowledged. Beyond it, new data waits for a coalesced
  ACK (`NicConfig.ackCoalescingFactor`, which a limit needs, at most the limit)
  or for the ACK of the last message sent whole. 0, the default, sets no limit.
- RoCEv2 reads `NicConfig.ackCoalescingFactor`: a data packet whose PSN is a
  multiple of it also asks for one cumulative ACK, sent once every packet up to
  it has arrived. The default, 2147483647, keeps ACKs on last packets only.
- `SwitchBufferConfig.perPacketOverheadBytes` in
  `packsim/if/switch_config.thrift`: bytes a switch buffer stores with every
  packet besides the packet itself, such as a per-packet descriptor. A packet
  of B bytes then takes `ceil((B + perPacketOverheadBytes) / cellSizeBytes)`
  cells. Unset, it is 0 and packets take the cells they did before.
- Workload ranks in the profiler trace: with `Simulation.profiler` set, each
  workload rank records one kernel on its accelerator, from the start to the
  end its result reports (to the end of the run for a rank still running),
  named in the style of NCCL's kernels, for example `ncclDevKernel_AllToAll`;
  at verbosity 1 and up, it also records a `send` and an `arrive` marker for
  each data message, joined by an arrow.
  Each accelerator is one process, labeled `GPU <n>` with the accelerators
  numbered in device id order, and one file of a per-rank trace, so Holistic
  Trace Analysis loads the trace as a distributed job.
- `dataflow` ranks in the profiler trace show their operations instead of one
  kernel: each COMPUTE and SEND is a kernel, a COMPUTE on the workload's
  COMPUTE row from its issue to its completion, and a SEND on the row of its
  data queue pair, one row per queue pair named after the peer, from the time
  the queue pair starts it to its completion (to the end of the run for one
  still running). A RECV, a receive posted to the NIC, is no kernel. At
  verbosity 1 and up, each JOIN is also an instant, and an arrow joins each
  SEND to the `arrive` marker of its message on the receiver's row of the same
  queue pair.
- Phases of a `dataflow` program: `DataflowOp.phase` and `Dataflow.phases`
  (`DataflowPhase`) in `packsim/if/workload.thrift` put operations in named
  phases, such as the waves of an all-to-all. In the profiler trace, the
  kernel of a COMPUTE or a SEND of a phase is named after the phase, and each
  phase of a rank is a `gpu_user_annotation` span on the row the phase names,
  which the phases that name it share, or on the workload's `phases` row.
  Phases change no simulation output.
- Callback forms of the NIC datapath's reservations in
  `packsim/nic/nic-datapath.h`, `reserveTxWithCallback()` and
  `reserveRxWithCallback()`, which raise a callback when a packet may go on,
  so that a datapath can finish a packet on events after its reservation. By
  default they schedule the callback at the delay of the synchronous form, so
  a datapath that does not override them gives the same events in the same
  order.
- The `tcp-loss` conditional-trace category for TCP sockets:
  `<qp>_rtos`, `<qp>_loss_probes`, `<qp>_fast_recoveries` and
  `<qp>_lost_retransmissions`, the cumulative loss-recovery counts
  `TcpSocket::getTcpStats()` returns, sampled per socket as time series.
  The end-of-run socket summary also prints `tlps=` and `fastRecoveries=`
  next to `rtos=`.
- `sendQuota` in `RoceV2TransportConfig`: `DEFICIT_ROUND_ROBIN` carries what a
  RoCEv2 send turn leaves of its 64 KiB into the queue pair's next turn;
  `PER_TURN`, the default, keeps every existing config's results.
- `sendOrder` (`RoceV2SendOrder`) and `maxInFlightSendTurns` in
  `RoceV2TransportConfig` (`packsim/if/roce_v2_config.thrift`): the order of the
  round robin in which a NIC's RoCEv2 transport hands out send turns to its
  queue pairs, and the most turns it keeps in flight. `CREATION_ORDER` keeps
  the queue pairs in the order they were created; `SCATTERED` reorders them by
  a multiplicative hash of that order, so queue pairs created one after another,
  such as several to one peer, no longer take consecutive turns. `SCATTERED`
  only reorders queue pairs that wait while all send turns are in flight; it
  does not change who goes first at the start of an all-to-all. A positive
  `maxInFlightSendTurns` replaces the default limit of 8 turns, or 256 with
  DCQCN or ZTR-RTT. Both default to the previous behaviour, so every existing
  config gives the same results.
- ZTR-RTT congestion control for the RoCEv2 transport, selected by the
  `ztrRtt` arm (`ZtrRttCcConfig`) of `RoceV2CongestionControlConfig` in
  `packsim/if/roce_v2_config.thrift`. Each queue pair probes its round trip
  after a send turn and paces its sends at a rate that each RTT sample sets
  against a target delay. The algorithm's parameters default to their public
  defaults; the probe timeout and the pacer's bucket are the simulator's own
  choices. A value out of its range fails the build of the simulation. `RoceV2TransportStats.ztrRtt` in
  `packsim/if/transport_stats.thrift` reports each NIC's probes, samples and
  rule counts; it is set only for a NIC that runs ZTR-RTT, so the results of
  every other configuration are unchanged.
- `ZtrRttCcConfig.hyperDecFloorEnabled` in `packsim/if/roce_v2_config.thrift`:
  keeps the floor `maxDecFxp16` sets on ZTR-RTT's decreases above `maxDelayNs`
  after the first, so each of them lowers r by at most that factor; the first
  still sets r to `rateOnFirstCongestionFxp20`, or on a send turn only lowers
  it to that. It is off by default, which keeps every existing configuration's
  results.

- `Workload.nicWeightsPct` in `packsim/if/workload.thrift`: the share of each
  NIC, in whole percent, in the data a rank pair's channels send, as a list of
  `RankPairNicWeights` entries, e.g.
  `[{"ranks": {"srcRank": 0, "dstRank": 1}, "weightsPct": [40, 60]}]`. Every M
  of a channel's messages form a step of M * `channelMessageSizeBytes`, M being
  the number of NIC addresses each rank has in `rankToIdList`, and NIC k
  carries its share of each step rounded up to 128 bytes, the last NIC the
  rest, as NCCL's net_ib splits a request over the devices of a merged NIC. A
  rank pair it does not list splits evenly. Building the simulation rejects it
  on a workload that neither has `channelSettings` nor is a RING that reads it
  (see below), on a batch child, on ranks with one NIC address, for a rank
  outside the workload or a rank pair without queue pairs, for a rank pair
  listed twice, and unless it gives each NIC a weight in [1, 100] and the
  weights sum to 100; it then fills `Workload.nicWeightsPctMap`, which channels
  and those RINGs read and a config leaves empty. A rail-split collective keeps
  the entries of each rail, renumbered, and rejects one between ranks of two
  rails.
- A RING `AllReduce` or `AllGather` with `nicSelectionMode`
  `ALL_AVAILABLE_NICS` reads `Workload.nicWeightsPct` too, for each ring edge,
  whose rank pair is a rank and the next rank of its ring: a smooth weighted
  round robin gives each NIC of the sending rank its weight's share of the
  edge's chunks, exact over every 100 of them, and a weighted edge needs a NIC
  path on every NIC. Building the simulation rejects an entry for any other
  rank pair, and an edge of fewer than 100 chunks that its weights do not split
  exactly logs a warning. A rank pair without an entry still takes the NICs in
  turn, so results without weights do not change.
- A warning when a workload's ranks have several NIC addresses in
  `rankToIdList` but it sends on NIC 0 alone: it has no `channelSettings`, and
  every queue pair it sends on across the network is on NIC pair (0, 0). An
  `AllReduce`, `AllGather` or `ReduceScatter` sends only on the first NIC pair
  of each rank pair, in (srcNicIdx, dstNicIdx) order, unless it is a RING with
  `nicSelectionMode` `ALL_AVAILABLE_NICS`; every other workload counts all its
  queue pairs. A second warning fires when a channel workload's ranks are on
  nodes with several NIC endpoints but have one NIC address each in
  `rankToIdList`, which leaves their channels on NIC 0. The simulation still
  runs.
- The `--packsim_profile` flags of the `packsim` binary, which write into
  `Simulation.profiler`: with the profiler on, the run writes a Kineto-format
  Chrome JSON trace (gzip by default) next to the result file, also when the
  run fails, and records it in `SimulationResult.profileTrace`. Recording
  schedules no event, so every simulation output is the same with it on.
- `--packsim_stop_sim_time_ns`: stops a simulation once its simulated time
  reaches the given value and still writes its results, with the unfinished
  workloads allowed. 0, the default, runs to completion. A workload that never
  completes now gets a result with its name, id and iteration 1, so its
  per-message results match it.
- `Simulation.profiler` (`ProfilerConfig`) in `packsim/if/config.thrift` and
  `SimulationResult.profileTrace` (`ProfileTraceResult`) in
  `packsim/if/results.thrift`: the settings of an in-simulator profiler that
  records a Kineto-format trace, and where its trace went. Both are optional;
  unset, configs and results serialize as before.
- The `dataflow` workload in `packsim/if/workload.thrift`: each rank runs a
  program of RECV, SEND, COMPUTE and JOIN operations in queues, and an
  operation starts once the operations it depends on have completed. It
  describes a collective algorithm message by message, with only the waits the
  algorithm has. Ranks in symmetric positions share one program through peers
  written relative to the rank. Each rank pair gets one queue pair for every
  channel up to the highest its operations use.
- `Simulation.includeWorkloadConfigsInResults` in `packsim/if/config.thrift`:
  set it false to leave each `WorkloadResult.workCfg` empty instead of a copy
  of its `newWorkloadSchedule` entry, which the result already holds when
  `includeConfigInResults` is true. Unset, nothing changes.
- `NicConfig.writeLatencyNs` in `packsim/if/nic_config.thrift`: the fixed
  latency of a NIC writing a received payload into its memory, for a transport
  that holds each received packet until its payload is written. Unset, nothing
  changes. RoCEv2 never charges it: a valid value has no effect with it, and a
  negative or non-finite one is rejected when the transport is built.
- PackSim, a packet-level, discrete-event simulator for AI training fabrics. It
  models endpoints and their NICs, RoCEv2 transport with Go-Back-N loss
  recovery and DCQCN congestion control, switches and their buffers, and links
  with link-layer retry and credit-based flow control. See
  `packsim/README.md`.
- A CMake build for Linux with a getdeps manifest, and a GitHub Actions
  workflow that builds PackSim and runs its unit tests on every push and pull
  request against `main`.
- A documentation site, rendered from `packsim/README.md` and
  `packsim/transport/DESIGN.md` and published with GitHub Pages.
- The BSD 3-Clause License, in `LICENSE`.
- `Duration`, a span of simulated time, in `packsim/kernel/duration.h`. It and
  `Time` do not convert to each other, so a function that takes a `Duration`
  rejects a `Time`, and the reverse. `Scheduler::scheduleAfter` and
  `SimContext::schedule` also accept a `Duration` delay; their `Time` overloads
  stay.
- `Scheduler::runUntil(Time)`, which runs the simulation up to a point in time.
  `Scheduler::run(Time)` runs for a span, and its zero runs until no events are
  left; `runUntil` at the current time runs nothing.
- Remote scheduling with a chosen delay, which reaches any context and returns
  no handle: `PdesEngine::scheduleRemote(sender, context, delayFs, ...)`,
  `Scheduler::scheduleRemote(sender, ctx, delay, ...)`, and
  `SimContext::scheduleRemote(destination, delay, ...)`, which is called on the
  sending context. The sender's clock times the event; during a run, name the
  running context.
- `packsim/examples/make_example_config.py`, the Python script that writes
  `packsim/examples/incast-2host.json`, using nothing beyond the standard
  library.
- `Duration::fromUs(double, mode)`, which rounds a floating-point length with
  one of the `Rounding` rules: `TruncateToUnit` drops the fraction of a
  microsecond, `NearestFs` rounds to the nearest femtosecond, and `CeilFs` rounds
  up to the next one. A floating-point length has to name its rule:
  `Duration::fromUs(1.7)` and the other factories given a floating-point value
  do not compile.
- `Ticker`, in `packsim/kernel/ticker.h`, which raises a callback once per
  period of simulated time until it is stopped or destroyed, and rejects a
  zero period.
- `fmt` formatters for `Time` and `Duration`, which print the value in the
  largest unit it fills without losing a femtosecond: "1.5us", "300ns", "1fs",
  "0s". The Go-Back-N NACK debug log prints its times this way instead of as
  whole nanoseconds.
- `PortReachability::dstPortsOnFirstHopSwitch`, in
  `packsim/node/port-reachability.h`, which lists the destination ports the
  first-hop switch delivers to itself, without crossing another switch. A
  transport receives it as `Transport::PortTopology::firstHopDstPorts`, beside
  `reachableDstPorts`.
- `INicDatapath`, in `packsim/nic/nic-datapath.h`: the NIC hardware that
  times each packet a transport sends or receives, including the NIC's payload
  reads and writes. Every transport times its packets through one:
  `SimpleNicDatapath`, in `packsim/nic/simple-nic-datapath.h`, which keeps
  `NicConfig`'s flat memory, unless its owner installs another with
  `Transport::setNicDatapath`. `Transport::shareNicDatapath` makes the
  transports of one NIC, such as the planes of a `PerPlaneTransport`, reserve
  the same datapath. With `SimpleNicDatapath`, results do not change.
- `INicDatapath::PayloadAccess::regionKey`, in `packsim/nic/nic-datapath.h`:
  the memory region a received payload lands in, when the transport knows
  one, for example the key of the receive buffer a SEND lands in.
  `SimpleNicDatapath::PayloadLatencyFns::getRegionWriteLatencyNsFn`, in
  `packsim/nic/simple-nic-datapath.h`, sets the fixed latency of a payload
  write that names a region, by the region's key; the datapath reads it only
  when it also has a write latency function. Without it, or for a write that
  names no region, nothing changes.
- `Message::writeAddr` in `packsim/transport/transport.h`: a RoCEv2 WRITE that
  carries one is handed to the receiving workload, once its last packet is in
  memory, as a message of its own with `isWrite`, `writeAddr`,
  `sendOrWriteData`, `sizeBytes`, `workloadId` and `dstRank` set. Per-message
  tracking does not record it as received. As with the RDMA Extended Transport
  Header (RETH) of RoCEv2, only its first packet carries the address: a
  `RoceWritePacket`, in `packsim/packet/roce.h`, of the new type
  `PacketType::ROCE_WRITE`. `PacketPtr::is<RocePacket>()` matches it, and a
  `pktType == PacketType::ROCE` test does not. Unset, nothing changes.
- `SimpleNicDatapath::TxNocHooks`, in `packsim/nic/simple-nic-datapath.h`, for a
  NIC whose memory sits behind an on-chip fabric shared with other traffic. A
  new constructor takes a function that gives the share of the read bandwidth
  each payload read gets, kept between `SimpleNicDatapath::kMinNocGain` and 1
  (a NaN share throws `std::invalid_argument`), and a subscriber told when a
  run of those reads starts and when its transfers,
  without the fixed read latency, have had their time.
  `SimpleMemory::getReadTiming` times a read at such a share and returns its
  transfer time beside its delay. Unset, nothing changes.
- `Transport::setGetRxNocGainFn` and `Transport::setOnRxBacklogChangedCallback`,
  in `packsim/transport/transport.h`: a RoCEv2 transport drains its received
  packets into memory at the share the function gives, kept between
  `NicRxBuffer::kMinNocGain` and 1 (a NaN share throws `std::invalid_argument`),
  and tells the subscriber when its receive buffers start and stop draining.
  Other transports reject a function or subscriber.
  `NicRxBuffer::setGetNocGainFn` and `NicRxBuffer::setOnBacklogChangedCallback`
  do the same for one buffer. Unset, nothing changes.
- `RoceV2TransportConfig.creditFlowControl` in
  `packsim/if/roce_v2_config.thrift`: credit-based flow control of RoCEv2
  SENDs and WRITEs with immediate. Every ACK reports the receives the
  acknowledging side has posted, and a SEND or WRITE with immediate the sender
  holds no credit for goes as its first packet alone, the rest following the
  next ACK. Plain WRITEs need no credit. Off by default, since whether real
  networks and hardware behave this way is not yet clear and may need
  validating. Off, nothing changes.
- `Message::samplePacketLatency`, in `packsim/transport/transport.h`: whether a
  transport may sample the one-way latency of the message's packets.
  `WorkloadRank::notify` clears it, so that the packets of a notify, which
  carry no data of their own, add no latency samples.
- `Tracer::isConditionalTraceEnabled(category)` and
  `Tracer::anyConditionalTraceEnabled(categoryPrefix)`, in
  `packsim/kernel/trace.h`: whether `logPeriodicConditional()` would schedule a
  series of the category, or of some category that starts with the prefix, so
  that a caller can skip building series that would never be traced.
- `IPortObserver::onChannelStateChanged`, in
  `packsim/link-layer/port-observer.h`, and
  `Transport::onEgressPortStateChanged`, in `packsim/transport/transport.h`: a
  port reports a change of its channel state, to UP or DOWN, to its observer
  before it drops its queued frames, and the endpoint passes the change on to
  its transport, which can drop anything it caches from port liveness. Both
  do nothing unless overridden.
- `INicDatapath::readsPayloadWriteAddresses()`, in
  `packsim/nic/nic-datapath.h`: whether the datapath's `reserveRx()` can read
  the address of a packet's payload write, so that a transport can skip
  finding the address for a datapath that answers false. It answers true
  unless overridden; `SimpleNicDatapath` answers true only when its NIC has a
  write latency function.
- The `--pdes_work_sharing` flag of the simulation engine, in
  `packsim/kernel/pdes/PdesEngine.cpp`, on by default: within a frame, a
  worker thread with none of its own contexts left to start runs other
  workers' contexts that have not started. Each context's events still run
  one thread at a time and in the same order, so results do not change, and
  threads spend less time waiting for each other at the end of each frame.

### Changed

- Wire traces (`--packsim_trace_wire_events`) number `PING` and
  `ROCE_RTT_PROBE` packets one higher, because the new `LSMR_FRAME` packet type
  comes before them in `PacketType` (`packsim/packet/base.h`).
- In a `RelWithDebInfo` build, the build type getdeps and the GitHub Actions
  workflow use, PackSim's own sources compile at `-O3`, as in `Release`,
  instead of CMake's `-O2`. The dependencies keep their own flags.
- `RoceSocketBase::isPsnOk` takes the received packet, not its sequence number
  and PSN, and `emitAckPacket` the connection the ACK names as a fourth
  argument; an override or a caller must change with them. A socket drops an
  ACK whose `ackedConn` is not its own, so code that builds ACKs must set it.
- DCQCN defaults follow NVIDIA's DCQCN documentation (DOCA 3.6): its defaults
  `DcqcnConfig.npMinTimeBetweenCnpsUs` 4 (was 0), `rpAiRate` 5 Mbps (was 1)
  and `rpMinRate` 1 Mbps (was 1.5), and `byteCntEnable`, `rpAlphaFromFirstCnp`
  and `rpCutAtPeriodEnd` true as it describes the algorithm (were false).
  `rpWholePackets` true follows the DCQCN paper and `rpTimersRunWhileLimited`
  true NVIDIA's description of the timers (both were false). A DCQCN run that
  leaves these fields unset gets different results, and its first rate cut now
  waits for the end of a `rpRateReduceMonitorPeriod` window; set the fields to
  the old values to keep the old behavior. Such a config is also rejected now
  if its `rpAiRate` is below 1 bps, its `rateLimiterBucketSize` cannot hold a
  full packet, its `rpByteReset` is outside [1, 2^32) or its `rpHaiRate` is
  outside 0 to the NIC speed.
- DCQCN applies `DcqcnConfig.rpGd` as Gd: a cut multiplies the rate by
  `1 - alpha / Gd`, with `Gd = 2^(rpGd - 10)`, and alpha starts at
  `rpInitialAlpha / 1024` whatever `rpGd` is. `rpGd` must be 10 or 11 and
  `rpInitialAlpha` 0 to 1024; the default `rpGd`, 11, gives the same rates as
  before.
- A paused PG (`PriorityGroupBufferConfig`) counts `resumeOffsetCells` down
  from its shared limit at the time, `floor(alpha * F)`, not from the shared
  cells it held at the pause; at an offset of 0 it resumes below that limit,
  or once it holds no shared cells when the limit is 0.
  `resumeOffsetBase` and `PfcResumeOffsetBase` are
  removed; a JSON config that still sets the field loads and ignores it.
  A PG with `dynamicSharing` and `pfc`
  and neither resume field now resumes as with an offset of 0 instead of
  never.
- A PG's `xonHystCells` is read as its `resumeOffsetCells`: the old
  `xonHystCells` behavior, except that a PG holding no shared cell resumes when
  its limit is below the offset or is 0.
- A lossless PG with `pfc` and `maxHdrmCells` above 0 must set
  `dynamicSharing`; building the switch throws `std::invalid_argument`
  otherwise. The CTSW and ATSW of the C++ 4-zone Clos builder, the
  `deep_buffer_params()` default and the deep-buffer intent hardware template
  are now dynamically shared, with the alpha of their generator's other
  switches.

- A workload with `channelSettings` whose ranks have several NIC addresses in
  `rankToIdList` spreads its channel QPs over them: QP q of a channel uses NIC
  q % M at both ranks, M being each rank's number of addresses. Every channel
  QP used to be on NIC 0. Both ranks of a channel need the same M, and with M
  above 1 `numQPsPerChannel` must be a multiple of it; building the simulation
  throws otherwise. With one address per rank, results do not change.
- `Channel::send()`, `Channel::recv()`, `ChannelManager::send()` and
  `ChannelManager::recv()` no longer take an `endpointId`: each message goes
  on the NIC of its QP. A call that still passes one can compile with each
  later argument landing in the parameter after its own, so remove it.
- `WorkloadRank::send()` and `recv()` no longer take an `endpointId`: the
  queue pair they use decides the NICs. A call that still passes one can
  compile with each later argument landing in the parameter after its own, so
  remove it.
- `RingNicSelectionMode::ALL_AVAILABLE_NICS` in `packsim/if/workload.thrift`
  stripes a ring edge's chunks over as many NICs as can each be paired with a
  distinct NIC of the peer, and leaves the rest unused. It used to reject the
  workload unless every NIC could be paired; it now rejects it only when no NIC
  pair has a path. Where every NIC can be paired, the selected paths are
  unchanged.
- `GoBackNRecovery::rnrFieldToTime()` is now `rnrFieldToDuration()` and
  returns a `Duration`: the RNR back-off is a span of time, not a point.
- `LlrConfig::dataAgeTimerMax` and `LlrConfig::pcsLostStatusTimerMax` in
  `packsim/link-layer/llr/llr-types.h` are now `std::optional<Time>`, empty
  meaning the timer is disabled, and a timer set to 0 in the config is left
  empty instead of becoming one hour. A disabled timer is never started, so a
  run with link-layer retry no longer keeps an event queued for each
  acknowledgement, and needs much less memory.
- Each thread keeps at most 4,096 spare packets of each type and frees any
  more it is given back, so packets freed on switch threads return to the
  heap. Runs with link-layer retry need much less memory at higher thread
  counts; results do not change.
- `WorkloadNode`, in `packsim/endpoint/runtime/workload-node.h`, can host
  several ranks of one workload; it used to reject a second rank of a workload
  on one node. A message goes to the rank it names, `dstRank` for a delivery
  or a READ's completion and `srcRank` for any other acknowledgement, and the
  workload completes on the node once every rank it has there has finished. A
  workload in a DAG still places at most one rank on a node, and a second
  collective barrier for it on one node is now rejected instead of replacing
  the first. A node that holds one rank of each workload behaves as before.
- `RoceSocketBase::fetchDataAndSend` takes the `Message` instead of its
  sequence number and WRITE fields, and whether the bytes start the message;
  an override must change with it.
- Register a bare `SimulationContext` with `registerContext()` before scheduling
  on it. In debug builds, `scheduleAfter()` and `scheduleRemote()` abort when
  the context that runs the event is not registered with the engine.
  `SimContext` already registers itself at construction. Registration sets the
  context's clock to the time the engine has reached.
- `PdesEngine::registerContext()` and `Scheduler::registerContext()` abort on a
  second registration of a context, even with the same engine. A second
  registration with the same engine used to do nothing, and one with another
  engine moved the context to it.
- Events scheduled before or between runs go directly into the destination
  context's queue. Cancelling one immediately releases its callback,
  ends its handle and removes it from `PdesEngine::getEventCount()`
  without waiting for the next `run()`.
- `Scheduler::EventHandle::cancel()` of an event in its context's queue now
  destroys the event's callback and ends its handles at once, so
  `getEventTimeFs()` returns 0. The event stays queued, marked cancelled, until
  it reaches the front, or until the context's cancelled events number at least
  64 and outnumber the rest, when the engine drops them all at the start of a
  frame. This bounds the dead events that a timer leaves behind when it is
  restarted by cancelling and rescheduling its event. Results do not change.
  In every build, `cancel()` aborts when a worker thread cancels an event of a
  context it is not running.
- A `Scheduler::EventHandle` now ends when its event starts running: inside the
  event's own callback, `isActive()` returns false, `getEventTimeFs()` returns
  0 and `cancel()` does nothing.
- Local and remote scheduling are separate calls. During a run,
  `SimContext::schedule()`, `SimContext::scheduleNow()`,
  `Scheduler::scheduleAfter()` and `PdesEngine::scheduleAfter()` schedule only
  on the running context, and throw `std::invalid_argument` for any other, so
  every handle they return is active. To schedule on another context, use
  `scheduleRemote()`. It returns no handle, so the event cannot be cancelled.
  During a run, a remote event waits in the calling worker's outbox until the
  frame ends, even when its context is the running one, so it must be due in a
  later frame; a delay of one lookahead always is. Between runs, both calls
  reach any context. `EthernetChannel::scheduleRemoteReceive()` and
  `EthernetChannel::sendPacket()` return nothing. When a channel's ports run on
  different contexts, `sendPacket()` accepts only the other port as `dst`.
- `SimContext::scheduleRemote(func, args...)` is now
  `SimContext::scheduleNextFrame(destination, func, args...)`, called on the
  sending context, and returns nothing: it schedules on `destination` one
  lookahead after the running event's time (between runs, after the stop
  time), in the next frame. Likewise, `coro::simScheduleOn(targetCtx)` is now
  `coro::simScheduleOn(currentCtx, targetCtx)`: the current context sends the
  resume.
- Call `SimBarrier::arrive()`, `SimCoordRoutedBarrier::arrive()` and
  `GlobalDagCoordinator::arrive()` from an event of the context they are
  given, and `CollectiveBarrier::arrive()` from an event of its rank's
  context. That context now sends the arrival, except in `SimBarrier`, where
  it sends every participant's resume if its participant arrives last.
- `PackSimSimulation::workloadRankComplete()` takes the node's completion time.
- Events that a context schedules on itself, and events put into it before or
  between runs, run in the order they were scheduled when they are due at the
  same time. A remote event sent during a run still sorts by its sender. An
  event scheduled before or between runs used to run after every event its
  context scheduled during a run for the same time.
- `SimulationContext::threadIdx` is now `assignedThreadIdx`, a plain `size_t`.
- `SimpleNicDatapath` can no longer be copied or moved, since it may hold the
  event that ends a busy period; hold it by pointer.
- `RoceSocketBase::ackRcvd` takes the receive credit the ACK carries, and
  `emitAckPacket` the credit to report, as a third argument, and `isPsnOk`
  takes whether the received packet's message holds a posted receive, before
  `ackRequested`; an override or a caller must change with them.
- `Socket::onPacketSent` and `Socket::onPacketWrittenToMemory`, in
  `packsim/transport/transport.h`, are no longer pure virtual and do nothing
  unless overridden.
- By default, with `--pdes_work_sharing` on, the simulation engine no longer
  moves contexts between worker threads, and `--pdes_rebalance_seconds`,
  `--pdes_rebalance_ratio` and `--pdes_integrate_balance` have no effect; the
  three flags apply only with work sharing off. Results do not change.
- Scheduling an event on another context no longer reads that context's
  clock, which another worker may be advancing: a remote event counts its delay
  from its sender's clock. It throws when the event is before the end of the
  current frame, and no longer when it is before that context's clock. An
  event at least the lookahead time after the event that schedules it is
  always accepted.
- A congestion control may set its own TSO floor
  (`TcpCongestionOps::getMinTsoSegs`), used in place of
  `net.ipv4.tcp_min_tso_segs`. GLIDE sets it to one segment more than fits
  in a 12,000-byte TSO frame (9 at a 1,428-byte MSS), so its bursts at low
  per-connection rates match the kernel's; other algorithms keep the
  sysctl floor.
- `Packet::pktType` is `const`: each packet class's constructor sets its own
  type, and nothing can change it afterwards. Packets can no longer be
  assigned, and `createPacket` no longer writes the type.
- `EthernetChannel::sendPacket()` in `packsim/link-layer/eth-channel.h` takes
  as `dst` only one of the channel's two ports, and needs both attached.
- `Queues::popPacket()`, in `packsim/queues/queues.h`, sets its output packet
  to null whenever it returns `std::nullopt`. Until a packet was first queued
  in a `Queues`, it used to leave the output unchanged.
- When the simulation engine has fewer worker threads (`--pdes_threads`) than
  the CPUs the process may run on, its threads poll a frame barrier for up to
  50 ms before they sleep: a thread waiting for the others at the start or end
  of a frame keeps its CPU busy, and the main thread, which waits out every
  frame, keeps one CPU busy while frames last less than 50 ms. A polling thread
  yields its CPU after every 64 polls, so that when other processes keep every
  CPU busy, the threads it waits for still get to run. A polling thread that
  loses its CPU for 100 microseconds or more stops polling and sleeps. The CPUs
  counted are those in the process's affinity mask; a CPU quota on its cgroup
  is not taken into account. In open-source builds, the default of four
  workers polls wherever the process may run on five or more CPUs. With as
  many workers as CPUs or more, each thread polls 64 times and then sleeps,
  about as before. Results do not change.
- `DscpQueueFilter`, in `packsim/queues/queue-filter.h`, is a final class
  without virtual functions. It looks up a packet's queue and color in two
  64-entry tables indexed by DSCP value, which it builds from its
  `QueueFilterConfig`, and no longer keeps a copy of the config. Results do not
  change.
- A `Dataflow` rank no longer posts a receive for the notify message, which no
  Dataflow rank sends. The transport then never creates the notify queue pair
  of a Dataflow rank pair, so a NIC's `perDestStats` loses one all-zero row per
  rank and peer, and a DCQCN run with `rpAlphaFromFirstCnp` false no longer
  runs the timers of those queue pairs. Every queue pair that NIC creates
  later, for any workload, takes a different UDP source port, and a transport
  that draws from the node's random generator when it creates a connection, as
  TCP with BBR does, makes fewer draws. Where switches or endpoints pick a link
  by hashing the source port, such runs can change as they would with another
  seed.

### Deprecated

- `PriorityGroupBufferConfig.xonHystCells`: set `resumeOffsetCells` instead.
  A config that sets it loads with a warning; setting both still fails.
- `Queue.xonHystCells` in results (`packsim/if/switches.thrift`): it stays and
  holds the same value as `Queue.resumeOffsetCells`; read that field instead.

### Removed

- `RunningContext`. Code that needs the running context takes it as an
  argument and reads the time from it (`SimContext::now()`).
- `Scheduler::timeNow()`, and `PdesEngine::nowFs()` with or without a context.
  Between runs, `Scheduler::getLastEventTimeFs()` returns where the last run
  stopped; an event reads its own time from its context (`SimContext::now()` or
  `SimulationContext::nowFs()`).
- `Scheduler::EventHandle::isValid()` (`Event::isValid()` in
  `packsim/kernel/pdes/Event.h`). Call `isActive()`, which returns the same
  value.
- `SimContext::getScheduler()` in `packsim/kernel/sim-context.h`. Code that
  runs on a context schedules through `SimContext`, and whatever owns the
  simulation keeps its `Scheduler`.
- `DropEvent`, `Scheduler::setOnPacketDroppedCallback()` and
  `Scheduler::onPacketDropped()` in `packsim/kernel/scheduler.h`. Nothing
  outside tests subscribed.
- `LsmrProtocolConfig.rfc6298FirstRttSample` in
  `packsim/transport/lsmr/if/lsmr_config.thrift`. The lsmr transport always
  seeds a flow's RTT estimates from its first sample, as the field's default
  did.
- `SimulationContext::eventQ` in `packsim/kernel/pdes/SimulationContext.h` is
  no longer public. Schedule through the engine, cancel through the event
  handle and use `pendingEventCount()` to count queued events. The count leaves
  out events that another context sent during the current frame.
- `Scheduler::buildNewEngine()` in `packsim/kernel/scheduler.h`. A scheduler
  owns one engine. Set `--pdes_threads` before constructing the scheduler.
- `PdesEngine::scheduleAt`, `schedule` and `scheduleNow` in
  `packsim/kernel/pdes/PdesEngine.h`. Use `scheduleAfter(context, delayFs, ...)`
  with an explicit destination and a delay from the calling event or the last
  stop time between runs. A zero delay queues an event at the current time on
  the same context. The convenience methods on `SimContext` are unchanged.
- `Transport::setGetPayloadReadLatencyNsFn`, `setGetPayloadWriteLatencyNsFn`,
  their function types, `readBytesFromMemory`, `writeBytesToMemory` and
  `setSharedMemory`. A transport reserves its NIC's datapath instead
  (`Transport::nicDatapath`), and an owner that sets payload latencies by
  address gives them to `SimpleNicDatapath`
  (`SimpleNicDatapath::PayloadLatencyFns`).
- `Scheduler::getTimeUntilEvent` in `packsim/kernel/scheduler.h` and
  `SimContext::getTimeUntilEvent` in `packsim/kernel/sim-context.h`, which
  nothing in PackSim calls any more. A pending event's due time is still on its
  handle, `Scheduler::EventHandle::getEventTimeFs()`.
- `RawEvent::isActive` in `packsim/kernel/pdes/Event.h`.
  `Scheduler::EventHandle::isActive()` tells whether the handle's event is still
  pending.
- `RawEvent::queueIndex` and its constants `kNotQueued`, `kQueued` and
  `kCancelled` in `packsim/kernel/pdes/RawEvent.h`. `RawEvent::cancelled`
  records whether a queued event was cancelled.
- `PdesEngine::eventPool()` in `packsim/kernel/pdes/PdesEngine.h`.
  `EventPool::get()`, in `packsim/kernel/pdes/EventPool.h`, returns the same
  per-thread pool.
- `SimpleMemory::getReadDelayNs`, both forms. `SimpleMemory::getReadTiming`
  times a read instead, with the fixed latency the caller gives, and returns its
  transfer time beside its delay.
- `EventComparator` in `packsim/kernel/pdes/RawEvent.h`, and `EventQueue::top()`,
  `pop()` and `erase()` in `packsim/kernel/pdes/EventQueue.h`. `frontTimeFs()`
  and `popFront()` read and take a queue's earliest event, and a cancelled event
  stays queued, marked by `markCancelled()`, until it reaches the front or
  `compact()` drops it.
- `QueueFilter`, the abstract base class in `packsim/queues/queue-filter.h`.
  `DscpQueueFilter`, its only subclass, stays.

### Fixed

- Runs that repeat a DAG (`minIterationsPerDag` in `packsim/if/config.thrift`)
  with a RoCEv2 `maxUnackedPktsPerQp` window no longer stall in a repeated
  iteration. A coalesced ACK of an iteration's data could arrive after its
  queue pair had finished and reach the next iteration's queue pair, which
  reuses that queue pair's number. That queue pair then counted more PSNs
  acknowledged than it had sent, and its window never opened again. A
  coalesced ACK now moves a queue pair's window only when it acknowledges that
  queue pair's own data. Runs where no queue pair reuses the number of an
  earlier one give the same results; where a late ACK named no PSN beyond those
  sent, it had opened the window early, and those runs now give other results.
- Runs with a DAG schedule no longer abort with "Received ACK with no
  outstanding sent messages", or complete a message before its own ACK, when
  the ACK of a finished workload's message reaches a queue pair that took its
  number, with or without a window: a queue pair now drops every ACK that names
  another queue pair's connection. A deferred ACK (Go-Back-N with out-of-order
  delivery and selective gap repair) names the sender of the packet that
  releases it, so one can still get through.
- With both `DcqcnConfig.byteCntEnable` and `rpTimersRunWhileLimited`, a DCQCN
  queue pair that went idle below the line rate kept its timers running to the
  end of the run; they now stop once it is back at the line rate, as with
  `byteCntEnable` false.
- Runs where workloads with and without `qpTemplates` share a NIC no longer
  abort: `fixupSimCfg` renumbers the generated queue pair numbers they repeat.
- A switch queue that shares its buffer dynamically with an `alpha` above 1
  (`PriorityGroupBufferConfig` and `EgressQueueBufferConfig` in
  `packsim/if/switch_config.thrift`) no longer takes more shared cells than
  the buffer has free. Its dynamic limit, `floor(alpha * F)` for F free shared
  cells, can exceed F, and a packet that took more than F wrapped the buffer's
  count of free shared cells, so the dynamic limits of all its queues stopped
  binding until the cells drained. Such a packet now takes the cells the pool
  lacks from headroom where the packet may use it (a lossless PG, which on a
  CBFC port takes only packets CBFC treats as lossless, or an egress queue
  whose buffer has `headroomPoolCells`), and is dropped when they do not fit
  there, which ends the run while `SwitchConfig.enableFatalOnDrop` is at its
  default of true. The limit also saturates at the largest `uint32_t` instead
  of overflowing when `alpha * F` exceeds it. Runs in which no packet took more
  shared cells than were free give the same results.
- A `Permutation` workload's receives (`packsim/if/workload.thrift`) now use
  the data queue pair count of the incoming rank pair, fixing runs that stalled
  when a rank's incoming and outgoing rank pairs had different numbers of data
  queue pairs. The receives were spread over the outgoing pair's count, so a
  chunk could arrive on a queue pair with no receive posted for it. When a rank
  pair of any workload in the simulation is listed differently at its two ends
  (other queue pairs, a queue pair listed twice, or NIC pairs in another
  order), permutations keep the outgoing pair's count and the run logs one
  warning naming the first such rank pair. Runs in which every permutation
  rank completed before give the same results.
- A double binary tree `AllReduce` (`packsim/if/workload.thrift`) now sends
  each peer every up-tree chunk it owes that peer before any down-tree chunk.
  When a rank started late or a notify was delayed, a down-tree chunk could go
  first and land in the receive the peer had posted for an up-tree chunk, so
  the run completed with chunks in the wrong receives: messages received
  before they were sent, and reductions finished before their data could
  arrive. Runs in which no chunk landed in another chunk's receive give the
  same results.
- A workload in a `WorkloadDag` (`packsim/if/workload.thrift`) now starts when
  some of its ranks run on nodes that none of its dependencies use. Those
  ranks waited for a dependency that never finished on their node, so the
  workload never started and the run reported its ranks incomplete. A
  workload still waits for each dependency on the nodes the two share. A DAG
  in which a workload shares no node with any of its dependencies, which
  never completed before, is now rejected, since the workload would wait for
  none of them.
- Collectives that send through `WorkloadRank::send()` and `recv()` -- the
  double binary tree and recursive algorithms, and the ring in
  `RingNicSelectionMode.SINGLE_NIC` -- send their data between the NICs of the
  NIC pair that owns its queue pair. They took the queue pair from the rank
  pair's first NIC pair but always sent from NIC 0 to the peer's NIC 0, so a
  workload whose first NIC pair is not (0, 0), such as one whose `qpTemplates`
  leave out NIC 0, sent its data on the wrong NICs. A workload whose first NIC
  pair is (0, 0) runs as before.
- The documentation site deploys again. The repository's GitHub organisation
  was renamed from `facebook` to `meta`, and the deploy job ran only in
  `facebook/ai_simulation`. The job, the site's configuration and the
  repository's links now name `meta/ai_simulation`, and the site's host
  `https://meta.github.io`.
- A workload rank no longer posts a new notify receive when a notification
  reaches it after it has completed.

### Changed

- A frame's link-layer retry sequence number now travels with that transmission
  in `EthernetFrame` (`packsim/packet/ethernet-frame.h`) instead of on the
  packet: `EthernetPacket::llrHeader`, `LlrHeader` and `Llr::stampLlrHeader`
  are removed, and `EthernetPort::receive` and the `EthernetChannel` send and
  receive calls take an `EthernetFrame`.

### Fixed

- Link-layer retry no longer misclassifies a frame when a replay resends one
  the next hop has already accepted. Each transmission now carries its own
  sequence number instead of every hop sharing one on the packet, so runs that
  replay accepted frames no longer depend on the number of simulation threads.
- A link-layer retry replay counts the ECN congestion-experienced and TTL marks
  the frame carried when it was first sent, instead of the packet's current
  marks: a CE mark added downstream, or a TTL mark a downstream hop-limit
  decrement cleared.

[Unreleased]: https://github.com/meta/ai_simulation/commits/main
