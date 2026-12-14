# Results

rhel-lat (Dell R640, Xeon Gold 6244, isolated CPUs 5-15 on node 1), JDK 27, 4 GB heap, 2026-10-20.
Medians of 2 runs per cell (`perf.sh v2`, `res`, `raw2`, `rawres`, `work40`); latency in microseconds, p50 / p99.
Run-to-run variation between sessions at 5 MT/s is about ±10-20%, so differences below that are noise.

## Latency, plain transport (`perf.work=0`)

| Scenario | MT/s | Revelator | Disruptor | raw |
|---|---|---|---|---|
| UNICAST | 1 | 0.20 / 0.24 | 0.20 / 0.24 | 0.23 / 0.27 |
| UNICAST | 10 | 0.27 / 0.46 | 0.36 / 1.19 | 0.22 / 0.34 |
| PIPELINE3 | 1 | 0.43 / 0.56 | 0.42 / 0.57 | 0.44 / 0.51 |
| PIPELINE3 | 10 | 0.54 / 0.94 | 0.59 / 1.58 | 0.63 / 1.37 |
| PIPELINE3_1T | 1 | 0.21 / 0.28 | 0.20 / 0.29 | 0.24 / 0.28 |
| PIPELINE3_1T | 10 | 0.35 / 0.89 | 0.35 / 1.16 | 0.35 / 0.81 |
| MULTICAST3 | 1 | 0.23 / 0.36 | 0.22 / 0.36 | 0.27 / 0.32 |
| MULTICAST3 | 10 | 0.67 / 2.58 | 17 / 88 | 2.3 / 12 |
| DIAMOND | 1 | 0.37 / 0.48 | 0.38 / 0.50 | 0.38 / 0.45 |
| DIAMOND | 10 | 0.65 / 1.77 | 67 / 249 | 0.97 / 2.90 |
| SHARDED4 | 1 | 0.35 / 0.53 | 0.46 / 0.61 | 0.39 / 0.47 |
| SHARDED4 | 5 | 0.46 / 0.77 | 0.63 / 1.06 | 0.46 / 0.75 |

SHARDED4 saturates at about 8-10 MT/s in all three implementations.

## Latency with stage results (`perf.results=true`)

Disruptor writes results into the event, Revelator and raw into a column per stage.

| Scenario | MT/s | Revelator | Disruptor | raw |
|---|---|---|---|---|
| PIPELINE3 | 1 | 0.43 / 0.63 | 0.66 / 0.75 | 0.46 / 0.59 |
| DIAMOND | 1 | 0.34 / 0.47 | 0.54 / 0.63 | 0.37 / 0.47 |
| MULTICAST3 | 5 | 0.23 / 0.44 | 0.41 / 0.72 | 0.25 / 0.45 |
| SHARDED4 | 1 | 0.45 / 0.67 | 0.56 / 0.69 | 0.43 / 0.53 |

## Burst throughput, MT/s

Not a capacity measure yet: it depends on whether consumers catch up with the publisher (see below), and some
cells flip between ~20 and ~120 MT/s from one session to the next.

| Scenario | Revelator | Disruptor | raw |
|---|---|---|---|
| UNICAST | 121 | 81 | 146 |
| PIPELINE3 | 118 | 20 | 150 |
| PIPELINE3_1T | 22 | 118 | 93 |
| MULTICAST3 | 120 | 13 | 148 |
| DIAMOND | 16 | 12 | 12 |
| SHARDED4 | 8.5 | 8.8 | 9.5 |
| PIPELINE3, results | 51 | 90 | 111 |
| DIAMOND, results | 58 | 86 | 96 |
| MULTICAST3, results | 81 | 118 | 141 |
| PIPELINE3, work=40 (see note) | 72 | 72 | 86 |

Note: at that time `perf.work` was an LCG loop that the JIT folded (1000 steps cost ~30 ns), so the work=40 row ran
practically without stage work; its difference from the plain row is the regime variation described below, not
the effect of work. Stage work is now xorshift rounds, ~1.4 ns each.

The SHARDED4 latency rows above sampled only shard 0 messages (key % 16 == 0 implies key % 4 == 0). Shards are
symmetric there, so the numbers stand; the sampling now uses a key hash.

## Findings

- At low load all three are within noise for simple shapes: one cross-core hop costs about 200 ns here.
- SHARDED4: waiting only for the owner shard (Revelator, raw) is 20-25% faster than Disruptor's minimum over all
  shards at 1-5 MT/s.
- Near 10 MT/s Disruptor falls apart on MULTICAST3 and DIAMOND while Revelator stays below 3 us p99.
- Stage results in a single-writer column instead of the shared event: 20-40% lower latency (Revelator, raw vs
  Disruptor). Dense columns (raw, indexed by sequence) also give the highest throughput; Revelator's columns are
  indexed by message offset, one result per ~80 bytes, which costs throughput.
- PipelinedFlowProcessor (PIPELINE3_1T) tops out at ~22 MT/s while a fused handler does ~100; its latency matches.
  Fusing three cheap stages on one thread halves latency against three threads (0.21 vs 0.43 us).
- More work per stage can raise throughput (results mode): when consumers are as fast as the
  publisher they spin on its cursor, which it writes for every message, and each publish then has to take the line
  back from all spinning readers. SHARDED4 stays at ~8-10 MT/s even with work because shards skip 3 of 4 messages and
  always catch up. Candidates: header-commit publication, batched publish, reader back-off.
- The first raw version was slower than both frameworks: the publisher wrote a counter on every message next to the
  fields consumers read (false sharing). Fixed by moving publisher state into its own padded object.

## Publication: cursor, batches, header-commit

`pubmatrix.sh pub` and `pub2` (2026-10-20, one session, one run per cell). `b16` = the publisher makes messages
visible every 16 messages and always before it waits for the schedule; `header` = commit word per message
(Revelator rows for `header` are from `pub2`, after the placeholder store into the commit word was removed).
Columns: p50 at 1 MT/s, p50 / p99 at 15 MT/s ("sat" = could only send that many MT/s), burst MT/s.

| Scenario | Config | 1 MT/s p50 | 15 MT/s | burst |
|---|---|---|---|---|
| UNICAST | Revelator cursor | 0.23 | 0.35 / 0.99 | 115 |
| | Revelator cursor b16 | 0.21 | 0.32 / 0.51 | 83 |
| | Revelator header | 0.18 | 0.33 / 0.80 | 83 |
| | Disruptor | 0.20 | 2.91 / 121 | 28 |
| | Disruptor b16 | 0.24 | 0.32 / 0.53 | 92 |
| | raw header | 0.14 | 0.25 / 0.52 | 120 |
| PIPELINE3 | Revelator cursor | 0.48 | 0.91 / 3.25 | 117 |
| | Revelator cursor b16 | 0.47 | 0.68 / 1.09 | 61 |
| | Disruptor | 0.46 | 79 / 235 | 15 |
| | Disruptor b16 | 0.50 | 0.62 / 1.52 | 48 |
| | raw header | 0.37 | 0.56 / 1.00 | 125 |
| MULTICAST3 | Revelator cursor | 0.26 | 573 / 4014 | 120 |
| | Revelator cursor b16 | 0.24 | 0.45 / 0.76 | 73 |
| | Revelator header | 0.20 | 1.05 / 4.38 | 75 |
| | Disruptor | 0.23 | sat 9.3 | 10 |
| | Disruptor b16 | 0.30 | 0.46 / 0.87 | 73 |
| | raw header | 0.18 | 0.46 / 1.50 | 117 |
| DIAMOND | Revelator cursor | 0.41 | sat 11.8 | 12 |
| | Revelator cursor b16 | 0.37 | 0.62 / 0.96 | 56 |
| | Revelator header | 0.33 | 40 / 179 | 79 |
| | Disruptor | 0.38 | sat 12.2 | 13 |
| | Disruptor b16 | 0.43 | 0.62 / 1.08 | 63 |
| | raw header | 0.30 | 0.66 / 1.45 | 144 |
| SHARDED4 | Revelator cursor | 0.39 | sat 8.0 | 8 |
| | Revelator cursor b16 | 0.38 | 0.82 / 1.27 | 49 |
| | Revelator header | 0.34 | sat 9.7 | 10 |
| | Disruptor | 0.46 | sat 8.9 | 9 |
| | Disruptor b16 | 0.48 | 0.85 / 1.34 | 52 |
| | raw header | 0.29 | 1.53 / 3.60 | 117 |

- Batches remove the cursor bottleneck in every implementation: SHARDED4, DIAMOND and MULTICAST3 hold 15 MT/s at
  p99 ~1-1.3 us instead of saturating at 8-12 MT/s, and latency at low load does not change (the publisher flushes
  before it waits). With batches Revelator and Disruptor are level on these shapes; the earlier "Disruptor collapses
  at 10 MT/s" was this cursor effect.
- Header-commit gives the lowest latency at low load (raw -20..-35% p50, Revelator -15..-20%) and, in raw, removes
  the bottleneck without batches. Revelator's header-commit still saturates SHARDED4 at ~10 MT/s and DIAMOND near
  15 MT/s - open: it parses headers during the scan and its 80-byte messages straddle cache lines; raw scans fixed
  64-byte slots.
- Burst throughput still depends on the regime (cursor b16 bursts are lower than cursor b1 in some shapes); use the
  15 MT/s column to compare capacity.

## Header-commit on SHARDED4 (2026-10-22)

`ab_hdr.sh`: capacity = highest load from a 4..30 MT/s sweep with p99 <= 10 us and the publisher keeping up.

| Variant | Capacity, MT/s (p99 there) | Burst, MT/s |
|---|---|---|
| before: header, batch 1 | 8-10 | 10 |
| before: header, batch 16 (forward commit) | 16 (3.1 us) | 19.6 |
| header, batch 1 | 8-10 | 10-14 |
| header, batch 4 (reverse commit) | 14 (2.1 us) | 22.8 |
| header, batch 16 (reverse commit) | 24 (3.0 us) | 35 |
| cursor, batch 16 | >= 30 (1.9 us) | 50 |
| raw header, batch 1 | 22 (9.0 us) | 114 |

What was found on the way (perf counters per message at a fixed rate):
- The publisher was the bottleneck: `claimSingleMessage` did not inline (argument errors with string building,
  padding and waits in one method) - 216 instructions and 38 stores per message. The hot path is now small.
- With batches the readers chased the publisher through the batch: commit words written in order, each reader moved
  to the next message while its line was still being written. Commits now go last message first; a reader that sees
  the first commit sees the whole batch.
- Deferring the header to publish (so it is written next to the commit word) did not help (8-10 vs 10-12 MT/s with
  the header written at claim) and was dropped.
- Batch 1: the commit word sits in the header and the payload starts in the same cache line, so readers waiting
  for the commit hold that line while the payload is written - two ownership transfers per message where raw
  (commit word last in the slot) needs one. Addressed by `FrameLayout.LINE_ALIGNED`, below.

## Line-aligned frames (2026-10-22)

`FrameLayout.LINE_ALIGNED` (`-Dperf.frames=aligned`): the header fills the last 32 bytes of a cache line, the payload
starts on the next line, frames round up to whole lines (80-byte messages take 128); with HEADER_COMMIT the header is
written at publish together with the commit word. Java does not expose array addresses, so the layout assumes the
ring is a G1 humongous array (region-aligned, lines start at element 6); the wrong-phase rows are the control.
`ab_frames.sh`, header-commit, capacity with p99 <= 10 us:

| Scenario | Variant | Capacity, MT/s | p99 at 8 MT/s | Burst, MT/s |
|---|---|---|---|---|
| SHARDED4 | packed, batch 1 | 8 | 1.78 us | 12.2 |
| | aligned, batch 1 | 12 (3.7 us) | 1.51 us | 14.9 |
| | aligned with a wrong line phase, batch 1 | 10 | 1.94 us | 11.5 |
| | aligned, batch 16 | >= 30 (3.4 us) | 1.47 us | 29.7 |
| MULTICAST, 5 readers | packed, batch 1 | 12 | 1.44 us | 16.6 |
| | aligned, batch 1 | 16 (2.7 us) | 0.47 us | 18.7 |
| | aligned with a wrong line phase, batch 1 | 4 | saturated | 8.5 |
| | aligned, batch 16 | >= 30 (1.8 us) | 0.51 us | 34.4 |

Aligned frames lift header-commit at batch 1 by 30-50% and cut p99 at mid load up to 3x (MULTICAST); a wrong line
phase loses all of it, which confirms the cache-line explanation. Raw header-commit (64-byte slots, commit word
last) still does more at batch 1 (SHARDED4 22 MT/s).

## Key-based reordering, E5 (2026-10-22)

`ReorderingFlowProcessor` takes a `ReorderingMessageHandler`: `signature()` gives a 64-bit key set of a message (-1
orders it against everything), `tryHandle()` may refuse a message that is not ready yet. A refused message is
postponed (up to 64), later messages go ahead of it unless their signature intersects a postponed one, and the
released fence stops at the oldest postponed message. `-Dperf.bypass` runs the SHARDED4 join this way: the message
is not ready while its owner shard is behind, the signature is one bit of a 64-bucket key hash, and the handler counts
an error if keys of a bucket arrive out of order (`-Dperf.bypassNoOrder`, empty signatures, gives ~540k errors).
`charts_e5.sh`, cursor publication, p50 / p90 / p99 in ns.

Shard S0 spends ~1 us per message (`perf.slowShard=0`, `perf.slowWork=700`), so it is busy 25/50/75% at 1/2/3 MT/s:

| Rate | revelator, in order | revelator, bypass | disruptor | raw |
|---|---|---|---|---|
| 1 MT/s | 379 / 1335 / 1383 | 409 / 1407 / 1471 | 531 / 1487 / 1583 | 419 / 1383 / 1423 |
| 2 MT/s | 763 / 1335 / 1383 | 397 / 1407 / 1463 | 771 / 1479 / 1575 | 803 / 1375 / 1423 |
| 3 MT/s | 979 / 1343 / 1487 | 393 / 1407 / 1503 | 1031 / 1463 / 1655 | 983 / 1351 / 1399 |

Equal shards, nothing to reorder:

| Rate | revelator, in order | revelator, bypass |
|---|---|---|
| 1 MT/s | 391 / 479 / 547 | 383 / 443 / 531 |
| 5 MT/s | 467 / 619 / 787 | 501 / 727 / 959 |

An in-order join stalls behind each S0 message, so p50 follows the slow shard's queue (~1 us at 75% busy) in all
three implementations; with the bypass the messages of fast shards stay at ~0.4 us at any S0 load and only S0's own
messages are slow (p90 ~1.4 us everywhere), p99.999 ~4 us against 8-10 us. Where nothing can be reordered the
postpone-and-retry path costs +7% p50 and +22% p99 at 5 MT/s; a join that spins on the head message while the
postponed list is empty would remove most of it.

## 0.5 development against 0.1 (2026-11-06)

`scripts/ab_release.sh`: a7adc42 (baseline) and the 0.5 development code (candidate) alternate, 3 runs each, JDK 27,
rhel-lat with HT on (JVM on CPUs 1,3, threads on the isolated 5..15), batch 1 unless noted; medians, p50 / p99 ns.

| Config | Scenario | Rate | Baseline | Candidate |
|---|---|---|---|---|
| cursor | UNICAST | 1 / 5 / 10 MT/s | 239/291, 208/301, 283/531 | 204/297, 200/303, 277/527 |
| cursor | SHARDED4 | 1 / 5 MT/s | 367/505, 467/791 | 375/519, 475/807 |
| cursor | PIPELINE3_1T | 5 / 10 MT/s | 239/419, 6687/7007 | 219/347, 365/983 |
| header, aligned | MULTICAST, 5 readers | 5 / 10 MT/s | 218/393, 248/671 | 222/401, 275/771 |
| header, aligned, batch 16 | SHARDED4 | 5 / 10 / 20 MT/s | 351/735, 863/2175, 1295/2495 | 349/743, 887/2255, 1391/2495 |

Burst, MT/s (median, min-max): UNICAST 30.6 (24.7-103) / 105.8 (104-106), SHARDED4 8.4 / 8.1, PIPELINE3_1T
18.1 (16.4-26.9) / 26.8 (25.8-27.0), MULTICAST5 header 20.0 / 17.2, SHARDED4 header b16 30.5 / 30.9.

On the way there:

* The rewritten PipelinedFlowProcessor first published progress after every message: PIPELINE3_1T burst 25.8 -> 12.6
  MT/s and 10 MT/s saturated (p50 6.3 us). Publishing when caught up with the producer or every 4096 longs fixed it.
* Clearing the commit word of the next frame before publishing (deterministic protection against payload left in
  that place) cost MULTICAST5 header b1 a third: burst 19.8 -> 13.7 MT/s, p50 at 10 MT/s 250 -> 930 ns, the same
  whether cleared at publish or at claim; without the clearing (probe) the numbers were the baseline's. The likely
  reason is that readers have the next lines prefetched, so the extra store takes the line away from 5 cores. A random
  tag per ring in the commit word replaced it.

## DOUBLE_DIAMOND (2026-11-12)

`perf.sh dd 3 DOUBLE_DIAMOND`: P -> {A, B} -> C -> {D, E} -> F, publisher on CPU 15, stages on 13, 11, 9, 7, 5, 3,
JVM on 1 and 17 (HT on). Cursor publication, batch 1, packed frames, `perf.work=0`. Medians of 3 runs, p50 / p99 /
p99.99 us. "fix" is db92b86 (claim writes the header after the space wait), "main" is 741b89c (0.5.0 + snapshot).

| MT/s | Revelator fix | Revelator main | Disruptor | raw |
|---|---|---|---|---|
| 1 | 0.65 / 0.78 / 1.81 | 0.64 / 0.76 / 1.83 | 0.73 / 0.95 / 1.98 | 0.59 / 0.73 / 1.80 |
| 5 | 0.75 / 1.06 / 2.16 | 0.73 / 0.99 / 2.19 | 0.88 / 1.43 / 2.54 | 0.78 / 1.09 / 2.22 |
| 10 | 1.19 / 2.32 / 4.03 | 33 ms (sent 9.7) | 45 / 221 / 297 | 1.33 / 3.66 / 6.59 |
| 20 | 25 ms (sent 19.9) | 1.1 s (sent 9.7) | 0.9 s (sent 10.8) | 19 / 134 / 477 |
| burst, MT/s | 105.5 (104.9-106.3) | 12.2 (11.5-12.9) | 11.1 (10.0-11.5) | 132 (64-143) |

- main holds 10 MT/s in 1 run of 3 (9.3 and 9.7 in the others) and bursts at 12 MT/s: the same publisher store-buffer
  limit as MULTICAST3 and DIAMOND since a756779. The fix holds 10 MT/s in all runs and bursts at 105 MT/s.
- At 20 MT/s Revelator sends the full rate but falls behind (ms latency, all 3 runs); raw held it in 2 runs of 3.
- At 1-5 MT/s Disruptor is 10-20% behind Revelator and raw; the four hops from P to F cost 0.6-0.9 us at p50.
- All checksums OK. The earlier double-diamond runs (2026-11-01, `~/bench-ht/ht-dd.sh`, scratch classes,
  `perf.work=50`, also on shared cores) are not comparable to these.

## Ring off-heap: Unsafe and FFM (2026-12-11)

`scripts/ab_ring.sh` on main 0.7 (e0cec06, baseline: the ring a `long[]`) and three ways to read a `Ring`, each on a
`long[]` (-heap) or off-heap (-native, `Arena.ofShared`, page-aligned, `lineAligned(0)` frames):

* ring: branch ring-0.7, Agrona's UnsafeApi;
* ffm: branch ring-0.7-ffm, a VarHandle of JAVA_LONG over the segment, with all FFM checks;
* ffmall: branch ring-0.7-ffmall, off-heap a static final segment over all memory at absolute addresses, plain
  access unaligned; on the heap the segment over the `long[]`.

JDK 27, rhel-lat as above, 3 runs each, the order rotating; burst, MT/s, median (min-max):

| Config | Scenario | baseline | ring-heap | ring-native | ffm-heap | ffm-native | ffmall-heap | ffmall-native |
|---|---|---|---|---|---|---|---|---|
| cursor | UNICAST | 106.2 | 73.4 | 97.5 | 30.8 | 28.6 (13.7-32.3) | 27.2 | 87.5 |
| cursor | PIPELINE3_1T | 26.4 | 20.3 | 24.2 | 13.3 | 15.5 | 13.6 | 23.2 |
| header, aligned, b16 | SHARDED4 | 30.4 | 30.1 | 31.4 | 23.7 | 25.3 | 24.6 | 32.3 |
| header, aligned | MULTICAST, 5 readers | 16.6 | 19.6 | 19.2 | 18.4 | 18.7 | 17.4 | 18.5 |
| cursor | SHARDED4 | 8.6 | 8.1 | 8.7 | 8.1 | 9.0 | 8.4 | 8.8 |

ring-heap and ffm-heap are from another run of the same script (the other columns of that run within 4%).

* Off-heap through Unsafe costs 8% in UNICAST, nothing elsewhere. The `Ring` over a `long[]` costs 30% in UNICAST.
* FFM with its checks loses 60-70% of UNICAST and 35% of PIPELINE3_1T against Unsafe, on the heap and off it: bounds,
  liveness and alignment are checked on every access, and the handler no longer inlines into the processor loop
  (`-XX:InlineSmallCode` does not help).
* ffmall gets most of it back off-heap: the JIT sees a constant segment of the global arena with bounds
  0..Long.MAX_VALUE, and unaligned access has no alignment check. What remains per access is a load of the global
  session's `state` (`@Stable`, but OPEN is 0, the default, so it does not fold). On the heap ffmall is as slow as ffm.
* Latency at 1-5 MT/s: p50 UNICAST 199 ns baseline, 203 ring-native, 225 ffm-native, 239 ffmall-native: FFM costs
  20-40 ns per message there, ffmall no less than ffm.
* `-XX:+TrustFinalNonStaticFields` changes nothing for ring-native or ffmall-native (AWS c8a.2xlarge, UNICAST 166.0 /
  166.5 and 152.8 / 152.8).

AWS m8azn.3xlarge (EPYC 9R05, 12 cores, two L3), threads on cores 1-6, UNICAST: baseline 201, ring-native 188,
ffmall-native 183, ffm-native 71, ffm-heap 62. MULTICAST there: 23 for all but ffmall-native, 7.1 in all 3 runs; with
the threads in one L3 (c8a.2xlarge) both give 60-75, on rhel-lat with one reader on the other socket both 32-33. The
cause is not found. Details: 04-revelator measurements/2026-12-11-revelator07.

## Ring on the heap: the long[] itself (2026-12-13)

On main (88fb045, ffmall) a ring created with a capacity is a heap segment read through FFM: ffmall-heap above, a
quarter of UNICAST. harr (branch ring-0.7-heaparray): `Ring.Heap` keeps the `long[]` and reads it as 0.6 did, plain
array access and `MethodHandles.arrayElementVarHandle(long[].class)` for acquire and release; the FFM statics moved
into `Ring.Native`, so a heap ring loads nothing of FFM (no restricted method, no `--enable-native-access` for it). A
heap ring has to be a whole `long[]`. Native is the same code as ffmall-native.

`ab_ring.sh` (rhel-lat ~/rev07-ring, out jdk27-harr), JDK 27, 3 runs each, baseline = e0cec06 (0.7 before the Ring);
burst, MT/s, median (min-max):

| Config | Scenario | baseline | ffmall-heap | harr-heap | ffmall-native | harr-native |
|---|---|---|---|---|---|---|
| cursor | UNICAST | 107.0 (106.2-108.0) | 27.0 (23.9-32.1) | 108.1 (105.1-109.5) | 86.4 (85.7-88.4) | 88.2 (88.1-97.3) |
| cursor | PIPELINE3_1T | 26.1 (25.8-29.5) | 14.6 (13.7-19.4) | 23.9 (23.6-24.2) | 23.5 (22.8-26.1) | 22.6 (22.4-23.1) |
| header, aligned, b16 | SHARDED4 | 31.8 (30.7-32.6) | 26.2 (23.9-26.7) | 30.3 (29.9-30.8) | 31.4 (30.8-31.8) | 32.4 (31.9-32.6) |
| header, aligned | MULTICAST, 5 readers | 17.2 (17.1-17.4) | 16.9 (16.9-19.1) | 17.1 (15.3-17.2) | 18.4 (17.7-18.8) | 18.6 (17.7-20.6) |
| cursor | SHARDED4 | 8.2 (8.1-8.9) | 8.4 (8.2-9.5) | 8.4 (8.3-8.8) | 8.5 (8.3-8.6) | 8.3 (7.9-8.8) |

Latency, p50 / p99 ns: UNICAST 5 MT/s baseline 196 / 293, ffmall-heap 228 / 359, harr-heap 203 / 299; PIPELINE3_1T
10 MT/s 387 / 1271, 6623 / 6719 (saturated), 1167 / 3823.

* harr-heap gets UNICAST back to the long[] and nearly all of PIPELINE3_1T (-8%; every Ring variant loses about as
  much there, native ones and Unsafe ring-native 24.2 above included, so probably the Ring indirection, not FFM; not
  profiled).
* Native does not change (harr-native = ffmall-native within the spread).
* Disruptor 4.0.0 on the same box right after (`-Dperf.impl=disruptor`, baseline jars, out jdk27-harr-disr): UNICAST
  72.2 (60.6-99.5) MT/s, p50 / p99 at 5 MT/s 197 / 305 ns; PIPELINE3_1T 84.8 (73.7-89.7), but there it is one handler
  running A, B and C per event, not three stages with their own progress as `PipelinedFlowProcessor`.
