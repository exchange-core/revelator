# 0.7.0 (2026-12-14)

* The ring is a `Ring` instead of a `long[]`, so that it can be memory Revelator does not own: an off-heap ring, one a
  device writes into. `create(MemorySegment, ...)` takes it; handlers, `RevelatorConfig.getBuffer()`,
  `HeaderCommitFence` and the processors get the `Ring`. Off the heap it is read through the FFM API without the
  checks it can be spared: a static final segment over all memory at the address of the ring, plain access
  unaligned, no liveness or alignment check. `reinterpret` is restricted: `--enable-native-access` is needed for an
  off-heap ring, no `--add-opens`. On the heap the `Ring` reads the `long[]` itself, as 0.6 did (array access, an
  array element VarHandle for acquire and release), with no FFM on the path; a heap ring is a whole `long[]`.
  Handlers change `buffer[i]` to `buffer.get(i)` and `long[] buffer` to `Ring buffer` in their signatures.
* tests-perf: `-Dperf.ring=native` puts the ring off-heap, `scripts/ab_ring.sh` compares the variants.
* On rhel-lat, JDK 27, UNICAST off-heap 87.5 MT/s against 97.5 through Unsafe (branch ring-0.7), 183 against 188 on AWS
  m8azn. On the heap 108 against 107 for 0.6's `long[]` (27 while the heap ring went through a segment).
  Latency at low rates off the heap is 20-40 ns higher than through Unsafe.
* exchange-core on rhel-lat (Epsilon GC), the same code with 0.6.1 and with the heap `Ring`: throughput within 1-2%
  (noise), Margin latency the same at every step.
* Dependencies: agrona 2.7.2, slf4j-api 2.0.20.

# 0.6.1 (2026-12-03)

* Less false sharing, no changes in the API or behaviour. The producer state of `Revelator`, the step 2 state of
  `TwoStepFlowProcessor` and the fields of `LongColumn`, `IntColumn` and `ObjectColumn` have 128 bytes of padding on both
  sides, as `SingleWriterFence` had. These objects are small, and the GC could put them next to something another
  thread writes on every message, such as the scratch object of a stage.
* exchange-core on rhel-lat, saturated, the same code with both versions, 8 JVMs each: 6.9 MT/s (6.4-8.0) with 0.6.0,
  7.95 (7.7-8.1) with 0.6.1. tests-perf has no such neighbours and shows no difference.
* If your handler keeps a mutable scratch object, pad it too: the library cannot protect the fields of your objects.

# 0.6.0 (2026-12-02)

* The artifact is `exchange.core2:revelator`, it was `revelator-core`. The packages are the same, change the
  artifactId; nothing was removed from the 0.5.0 API. There is no relocation: 0.5.0 stays the only `revelator-core`.
* Fixed a regression of 0.5.0 in claim: with readers right behind it the publisher was held back by extra stores, and
  cursor publication without batches topped out at about 9-10 MT/s with several readers (MULTICAST3, DIAMOND).
  DOUBLE_DIAMOND on rhel-lat: burst 12 -> 105 MT/s, 10 MT/s held in 3 runs of 3 (0.5.0: 1 of 3).
* Fixed `publish(prefix)`: it threw IllegalArgumentException when a claim of the same batch had waited for space and
  published that prefix already, which depended on how fast the readers were. Such an end is now accepted.
* Wait strategies for processors: `BUSY_SPIN` (the default, as before), `YIELDING`, `BACKOFF`, `BLOCKING` or your
  own, given to `Revelator.create`. The publisher has a separate one for a full ring, `BUSY_SPIN` by default.
  `BLOCKING` saves CPU on idle rings and is not for throughput: UNICAST bursts of 8-15 MT/s, about 105 with
  `BUSY_SPIN`.
* `TwoStepFlowProcessor`: two dependent phases on one thread with another stage between them, a fence for each, and
  groups of messages the handler defines. A group that cannot fit fails the ring instead of hanging it.
* `onBatchEnd()` in the handlers of Simple, Pipelined and Reordering: called before the processor releases the messages
  it has handled, the place to flush a journal.
* `frameOrdinal`, the 0-based number of a message, in all processors (`SimpleOrdinalMessageHandler` for lambdas), and
  `LongColumn`, `IntColumn`, `ObjectColumn` indexed by it: results of a stage outside of the ring, one writer each.
* `ShardedFence` can wait: for the shard of an id, for one shard or for all of them, with the wait strategy of the ring.
* `terminationFuture()` completes when the ring has stopped or failed, without stopping it. `writeLongData` takes a
  `long[]` range.
* Fixed a hang of PipelinedFlowProcessor: with 64 messages in work it did not release the finished ones, so a stage
  that waited for a processor downstream waited forever. It now releases them while a stage retries.
* SimpleFlowProcessor calls `onShutdown()` before it releases the shutdown message, as Pipelined does. A processor
  interrupted while it drains makes the ring FAILED, not TERMINATED.

The contract of all this is in docs/API.md. Known: UNICAST at 10 MT/s is about 10 ns slower at p50 than before the
wait strategies (rhel-lat).

# 0.5.0 (2026-11-07)

* Java 25 is the minimum. Thread pinning comes from collections-affinity 0.7.0 (Maven Central), which uses the FFM
  API.
* Removed revelator-raft (and the Chronicle dependency), the scalable processors and the old payments/primes
  examples; where to find them is in docs/HISTORY.md. revelator-examples has two small programs instead.
* Lifecycle: NEW -> RUNNING -> STOPPING -> TERMINATED, or FAILED. `close()` drains and joins (it used to do
  nothing); `stopAsync(Duration)` returns at once and fails after the timeout; a handler exception stops the
  whole ring instead of being logged and skipped; claims and publishes after stop are rejected.
* `publish(end)` takes the end of any claimed message (a prefix of the batch), not an arbitrary position.
* HEADER_COMMIT (experimental): the commit word is the position XOR-ed with a random tag of the ring instead of a
  constant, so payload left from the previous lap cannot be made to look like a commit (2^-64 by chance). Padding
  is published right away, which removes a deadlock when a large message follows padding.
* PipelinedFlowProcessor rewritten: the shutdown message is no longer handed to stages, sessions get
  `frameStart`/`endExclusive` and a `reset()` hook, stages get `onShutdown()`, and progress is published when the
  processor has caught up with the producer or every 4096 longs (it used to be published only when all 64 sessions
  were done).
* ReorderingFlowProcessor: a barrier (signature -1) is no longer passed by messages with signature 0 and does
  not pass them.
* Removed ExceptionHandler, MSG_TYPE_TEST_CONTROL handling, `getHitWorkWeight`, the session `globalOffset` and
  `AFFINITY_LOGICAL_CORE` (it pinned whole cores anyway).

Measured against a7adc42 on rhel-lat: tests-perf/RESULTS.md, "0.5 development".
