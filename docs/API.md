# Runtime contract

* Single producer: claim, payload writes and publish are one producer's responsibility. Shutdown callers
  must first stop/join that producer and publish outstanding claims; shutdown is not a second concurrent producer.
* The ring is a `Ring`: a `long[]` on the heap when Revelator allocates it, or memory the caller passes to
  `create(MemorySegment, ...)` or `Ring.of` (a power of two of longs, aligned to 8 bytes, off-heap or shared for
  example, or a whole `long[]`), which has to outlive the processors. The processors are threads of their own: a
  segment of a confined arena, or of one already closed, is refused. Off the heap the ring is read through the FFM API,
  a static final segment over all memory at its address: as with Unsafe, nothing checks that a handler stays inside
  its message, and memory freed under a processor crashes the JVM; `--enable-native-access` is needed. On the heap the
  `Ring` reads the array itself, bounds checked as any array access, with no FFM. Handlers read element i with
  `ring.get(i)`; `ring.segment()` is the same memory.
* `capacityLongs` and `payloadLongs` count 64-bit words. claim returns payload start; publish takes the end
  of a claimed message: the last one, or an earlier one to publish a prefix of the batch. An end that admission
  has published already (next item) is accepted and does nothing. Correlation IDs have 56 bits. Application message
  types are 1..30; 31 is reserved for runtime shutdown. Type 30 has no special runtime meaning.
* All earlier claims must be fully filled before the next claim: admission may publish them for progress.
  Ordinary stores and writeLongDataUnsafe are trusted low-level writes, not checked message transactions.
  If filling fails, abort the runtime rather than publishing partial data. There is no transactional rollback.
* Simple/Reordering handler `globalOffset` is frame start. Pipelined sessions expose `frameStart`, `endExclusive`
  and `frameOrdinal` explicitly; no legacy offset alias remains. Every built-in processor assigns a 0-based
  `frameOrdinal` to each data frame in log order (padding and shutdown frames are not counted).
* Handler/session/buffer references are borrowed. Do not use them after completion. Override session.reset()
  to clear custom fields on reuse; leave scheduler metadata unchanged. false means retry with no repeated
  observable effect. `onBatchEnd()` runs after handling one or more frames and strictly before advancing the
  releasing fence past them (and before `onShutdown()`); use it to flush buffered outputs such as journals.
  A stalled pipeline exposes the completed prefix through the start of its oldest pending frame, including wrap padding.
  `onShutdown()` executes once only on a successful graceful drain, before the processor releases the shutdown
  frame, and not on abort/failure.
* Dense single-writer columns (`LongColumn`, `IntColumn`, `ObjectColumn`) are indexed by `frameOrdinal`. Size them
  with `forRing(config[, minPayloadLongs])` so their capacity covers the maximum number of simultaneously live
  frames (including wrap and lap-0 unaligned starts), and include every reader in the runtime's releasing fence.
* `TwoStepFlowProcessor` runs two dependent phases on one thread with two fences: `getStep1Fence()` for intermediate
  downstream stages and `getReleasingFence()` (step 2) for ring reclamation. Groups must stay below `maxGroupLongs`
  (defaults to half of ring capacity); exceeding it fails the runtime fast rather than deadlocking.
  Custom two-step processors can register their exact `SingleWriterFence` cursors for both phases during graph assembly.
* `ShardedFence` is a per-consumer cached view over shard fences providing conditional single-shard waits
  (`awaitForId` / `isReadyForId`) and global barriers (`awaitAll` / `isAllReady`) using the configured `WaitStrategy`
  (and `WaitGate` in `BLOCKING` mode) while cooperating with thread interruption.
* Reordering signature includes every conflict key; collisions can conservatively reduce concurrency.
  Signature -1 is global, including against zero-signature operations. Different-key effects must commute.
* NEW -> RUNNING -> STOPPING -> TERMINATED, with FAILED possible on startup, processing, abort, premature/interrupted
  drain or timeout. start is one-shot. close before start terminates without launching workers. stopAsync is idempotent;
  `stopAsync` and `terminationFuture()` return copies of the termination future so callers cannot complete the
  runtime's internal future. `terminationFuture()` observes normal or failed termination without initiating shutdown.
* Worker failure or interruption does not advance its fence. Peers are interrupted; failed/partial business effects
  require application recovery. A timeout cannot forcibly stop a handler that ignores interruption.
* Consumers use the configured consumer `WaitStrategy` (`BUSY_SPIN` default, `YIELDING`, `BACKOFF`, wakeable
  `BLOCKING` via `WaitGate`, or custom). External publishers (such as FPGA `HEADER_COMMIT` DMA writers) do not
  signal `WaitGate`, so consumers in `BLOCKING` mode wake on the 10 ms fallback park timeout when driven externally.
  Full-ring publisher admission uses an independent publisher `WaitStrategy` (default `BUSY_SPIN` so consumer
  CPU-saving policies do not add park timer slack to saturated publishing) and checks failure/interruption. Use a
  bounded external admission policy if application-level tryClaim is required; this version does not provide
  nonblocking claims.
* CURSOR is the default and works with every processor. HEADER_COMMIT is experimental: commit words are the
  position XOR-ed with a random tag of the ring (HeaderCommitFence.tag() for a publisher outside of Revelator), so
  a stale payload word passes for a commit with probability 2^-64.
  LINE_ALIGNED assumes where cache lines start in the ring (G1 humongous array, -Drevelator.linePhase;
  lineAligned(0) for memory aligned to 64 bytes) and is experimental, as is reordering.

A processor factory must return a nonempty graph and a gating fence covering every reader of borrowed data.
Custom processors must cooperate with interruption and publish only their actual completed prefix.
