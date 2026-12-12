package exchange.core2.revelator.processors.pipelined;

import exchange.core2.revelator.FrameLayout;
import exchange.core2.revelator.Revelator;
import exchange.core2.revelator.RevelatorConfig;
import exchange.core2.revelator.Ring;
import exchange.core2.revelator.WaitGate;
import exchange.core2.revelator.WaitStrategy;
import exchange.core2.revelator.fences.IFence;
import exchange.core2.revelator.fences.SingleWriterFence;
import exchange.core2.revelator.processors.IFlowProcessor;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;

/**
 * Runs several stages on one thread. Up to WINDOW messages are in flight; every stage takes them in log order and
 * may return false to try the same message again later (a dependency is not ready) while the stages before it go on.
 * Sessions are reused once the last stage is done with them. A stage must not repeat observable effects on retry.
 */
public final class PipelinedFlowProcessor<S extends PipelinedFlowSession> implements IFlowProcessor {

    private static final int WINDOW = 64; // 2^N

    // progress is published when the processor has caught up with the producer, otherwise at least this often
    // (longs): publishing after every message made the producer, spinning on a full ring, pull the line away from
    // this thread once per message (PIPELINE3_1T burst 26 -> 12 M msg/s)
    private static final int RELEASE_EVERY = Integer.getInteger("revelator.releaseEvery", 4096);

    private final PipelinedStageHandler<S>[] handlers;
    private final S[] sessions;
    private final IFence inboundFence;
    private final SingleWriterFence releasingFence;
    private final int indexMask;
    private final Ring buffer;
    private final int bufferSize;
    private final FrameLayout frameLayout;
    private final WaitStrategy waitStrategy;
    private final WaitGate waitGate;
    private final boolean hasBatchEnd;
    private final boolean busySpin;

    public PipelinedFlowProcessor(final List<PipelinedStageHandler<S>> handlers,
                                  final Supplier<S> sessionsFactory,
                                  final IFence inboundFence,
                                  final RevelatorConfig config) {
        this(handlers, sessionsFactory, inboundFence,
                config.getIndexMask(), config.getBuffer(), config.getFrameLayout(),
                config.getWaitStrategy(), config.getWaitGate());
    }

    public PipelinedFlowProcessor(final List<PipelinedStageHandler<S>> handlers,
                                  final Supplier<S> sessionsFactory,
                                  final IFence inboundFence,
                                  final int indexMask,
                                  final Ring buffer) {
        this(handlers, sessionsFactory, inboundFence, indexMask, buffer,
                FrameLayout.packed(), WaitStrategy.BUSY_SPIN, null);
    }

    public PipelinedFlowProcessor(final List<PipelinedStageHandler<S>> handlers,
                                  final Supplier<S> sessionsFactory,
                                  final IFence inboundFence,
                                  final int indexMask,
                                  final Ring buffer,
                                  final FrameLayout frameLayout) {
        this(handlers, sessionsFactory, inboundFence, indexMask, buffer, frameLayout, WaitStrategy.BUSY_SPIN, null);
    }

    public PipelinedFlowProcessor(final List<PipelinedStageHandler<S>> handlers,
                                  final Supplier<S> sessionsFactory,
                                  final IFence inboundFence,
                                  final int indexMask,
                                  final Ring buffer,
                                  final FrameLayout frameLayout,
                                  final WaitStrategy waitStrategy) {
        this(handlers, sessionsFactory, inboundFence, indexMask, buffer, frameLayout, waitStrategy, null);
    }

    @SuppressWarnings("unchecked")
    public PipelinedFlowProcessor(final List<PipelinedStageHandler<S>> handlers,
                                  final Supplier<S> sessionsFactory,
                                  final IFence inboundFence,
                                  final int indexMask,
                                  final Ring buffer,
                                  final FrameLayout frameLayout,
                                  final WaitStrategy waitStrategy,
                                  final WaitGate waitGate) {
        if (handlers.isEmpty()) {
            throw new IllegalArgumentException("pipeline must have at least one stage");
        }
        this.handlers = handlers.toArray(PipelinedStageHandler[]::new);
        this.sessions = (S[]) new PipelinedFlowSession[WINDOW];
        for (int i = 0; i < WINDOW; i++) {
            sessions[i] = Objects.requireNonNull(sessionsFactory.get());
        }
        this.inboundFence = Objects.requireNonNull(inboundFence);
        this.indexMask = indexMask;
        this.buffer = Objects.requireNonNull(buffer);
        this.bufferSize = buffer.size();
        this.frameLayout = Objects.requireNonNull(frameLayout);
        this.waitStrategy = Objects.requireNonNull(waitStrategy);
        this.waitGate = waitGate;
        this.releasingFence = SingleWriterFence.create(waitGate);
        this.busySpin = waitStrategy == WaitStrategy.BUSY_SPIN;
        boolean batchEnd = false;
        for (final PipelinedStageHandler<S> h : this.handlers) {
            if (overridesBatchEnd(h.getClass())) {
                batchEnd = true;
                break;
            }
        }
        this.hasBatchEnd = batchEnd;
    }

    private static boolean overridesBatchEnd(final Class<?> cls) {
        try {
            return cls.getMethod("onBatchEnd").getDeclaringClass() != PipelinedStageHandler.class;
        } catch (final NoSuchMethodException ex) {
            return false;
        }
    }

    @Override
    public void run() {
        if (!hasBatchEnd && busySpin) {
            runFast();
        } else {
            runGeneral();
        }
    }

    /**
     * Busy-spin loop for stages with no batch-end hooks. Successful stages use the normal batched release policy.
     */
    private void runFast() {
        final Thread currentThread = Thread.currentThread();
        final PipelinedStageHandler<S>[] handlers = this.handlers;
        final int lastStage = handlers.length - 1;
        final long[] stageNext = new long[handlers.length];

        long nextFrame = 0L;
        long available = 0L;
        long admitted = 0L;
        long completed = 0L;
        long completedEnd = 0L;
        long released = 0L;
        long poisonEnd = -1L;

        while (!currentThread.isInterrupted()) {

            boolean work = false;

            if (poisonEnd < 0 && admitted - completed < WINDOW) {
                if (nextFrame >= available) {
                    available = inboundFence.getAcquire(nextFrame);
                }
                while (nextFrame < available && admitted - completed < WINDOW) {
                    final int index = (int) (nextFrame & indexMask);
                    if (bufferSize - index < Revelator.MSG_HEADER_SIZE || buffer.get(index) == 0L) {
                        nextFrame = frameLayout.nextLap(nextFrame, indexMask);
                        continue;
                    }
                    final long header1 = buffer.get(index);
                    final byte msgType = (byte) ((int) (header1 >>> 56) & 0x1F);
                    final int payloadSize = (int) buffer.get(index + 2);
                    if (payloadSize < 0 || payloadSize > bufferSize - index - Revelator.MSG_HEADER_SIZE) {
                        throw new IllegalStateException("invalid frame at " + nextFrame + ": payloadSize=" + payloadSize);
                    }
                    final long end = nextFrame + Revelator.MSG_HEADER_SIZE + payloadSize;
                    if (msgType == Revelator.MSG_TYPE_POISON_PILL) {
                        poisonEnd = end;
                        break;
                    }
                    final S session = sessions[(int) admitted & (WINDOW - 1)];
                    session.frameStart = nextFrame;
                    session.endExclusive = end;
                    session.frameOrdinal = admitted;
                    session.bufferIndex = index + Revelator.MSG_HEADER_SIZE;
                    session.payloadSize = payloadSize;
                    session.messageType = msgType;
                    session.timestamp = buffer.get(index + 1);
                    session.correlationId = header1 & 0x00FF_FFFF_FFFF_FFFFL;
                    session.userCookie = 0;
                    session.reset();
                    admitted++;
                    nextFrame = frameLayout.nextFrame(end);
                    work = true;
                }
            }

            long ready = admitted;
            for (int stage = 0; stage <= lastStage; stage++) {
                final long seq = stageNext[stage];
                if (seq < ready) {
                    final S session = sessions[(int) seq & (WINDOW - 1)];
                    final boolean ok = handlers[stage].process(session);
                    if (currentThread.isInterrupted()) return;
                    if (ok) {
                        stageNext[stage] = seq + 1;
                        work = true;
                        if (stage == lastStage) {
                            completed = seq + 1;
                            completedEnd = frameLayout.nextFrame(session.endExclusive);
                        }
                    } else {
                        released = releaseBlockedPrefix(completed, released);
                        completedEnd = released;
                    }
                }
                ready = stageNext[stage];
            }

            if (completed == admitted && completedEnd < nextFrame) {
                completedEnd = nextFrame;
            }

            if (completedEnd != released
                    && (nextFrame >= available || completedEnd - released >= RELEASE_EVERY)) {
                releasingFence.setRelease(completedEnd);
                released = completedEnd;
            }

            if (poisonEnd >= 0 && completed == admitted) {
                if (currentThread.isInterrupted()) return;
                for (final PipelinedStageHandler<S> handler : handlers) {
                    handler.onShutdown();
                    if (currentThread.isInterrupted()) return;
                }
                releasingFence.setRelease(poisonEnd);
                return;
            }

            if (!work) {
                Thread.onSpinWait();
            }
        }
    }

    // A retry can depend on downstream acknowledging every frame before the oldest live session.
    // Its start includes any wrap padding after the last completed frame.
    private long releaseBlockedPrefix(final long completed, final long released) {
        final long safeEnd = sessions[(int) completed & (WINDOW - 1)].frameStart;
        if (safeEnd > released) {
            releasingFence.setRelease(safeEnd);
            return safeEnd;
        }
        return released;
    }

    private void runGeneral() {
        final Thread currentThread = Thread.currentThread();
        final PipelinedStageHandler<S>[] handlers = this.handlers;
        final int lastStage = handlers.length - 1;
        final long[] stageNext = new long[handlers.length]; // next message number for each stage
        final boolean hasBatchEnd = this.hasBatchEnd;
        final boolean busySpin = this.busySpin;
        final WaitStrategy waitStrategy = this.waitStrategy;
        final WaitGate waitGate = this.waitGate;
        final boolean blocking = waitStrategy == WaitStrategy.BLOCKING && waitGate != null;

        long nextFrame = 0L;     // next frame to admit
        long available = 0L;     // known end of published messages
        long admitted = 0L;      // messages admitted so far
        long completed = 0L;     // messages done by the last stage
        long completedEnd = 0L;  // frame after the last completed message
        long released = 0L;
        long poisonEnd = -1L;    // >= 0 once the shutdown message is seen; it is not admitted
        long dirtyMask = 0L;
        final long[] dirtyWords = (hasBatchEnd && handlers.length > 64)
                ? new long[(handlers.length + 63) >>> 6]
                : null;
        boolean anyDirtyWords = false;
        int retries = 0;

        while (!currentThread.isInterrupted()) {

            boolean work = false;

            if (poisonEnd < 0 && admitted - completed < WINDOW) {
                if (nextFrame >= available) {
                    available = inboundFence.getAcquire(nextFrame);
                }
                while (nextFrame < available && admitted - completed < WINDOW) {
                    final int index = (int) (nextFrame & indexMask);
                    if (bufferSize - index < Revelator.MSG_HEADER_SIZE || buffer.get(index) == 0L) {
                        nextFrame = frameLayout.nextLap(nextFrame, indexMask); // padding
                        continue;
                    }
                    final long header1 = buffer.get(index);
                    final byte msgType = (byte) ((int) (header1 >>> 56) & 0x1F);
                    final int payloadSize = (int) buffer.get(index + 2);
                    if (payloadSize < 0 || payloadSize > bufferSize - index - Revelator.MSG_HEADER_SIZE) {
                        throw new IllegalStateException("invalid frame at " + nextFrame + ": payloadSize=" + payloadSize);
                    }
                    final long end = nextFrame + Revelator.MSG_HEADER_SIZE + payloadSize;
                    if (msgType == Revelator.MSG_TYPE_POISON_PILL) {
                        poisonEnd = end;
                        break;
                    }
                    final S session = sessions[(int) admitted & (WINDOW - 1)];
                    session.frameStart = nextFrame;
                    session.endExclusive = end;
                    session.frameOrdinal = admitted;
                    session.bufferIndex = index + Revelator.MSG_HEADER_SIZE;
                    session.payloadSize = payloadSize;
                    session.messageType = msgType;
                    session.timestamp = buffer.get(index + 1);
                    session.correlationId = header1 & 0x00FF_FFFF_FFFF_FFFFL;
                    session.userCookie = 0;
                    session.reset();
                    admitted++;
                    nextFrame = frameLayout.nextFrame(end);
                    work = true;
                }
            }

            // one step of every stage, in stage order, so a message can pass all stages in one turn
            long ready = admitted;
            for (int stage = 0; stage <= lastStage; stage++) {
                final long seq = stageNext[stage];
                if (seq < ready) {
                    final S session = sessions[(int) seq & (WINDOW - 1)];
                    if (handlers[stage].process(session)) {
                        if (currentThread.isInterrupted()) return;
                        stageNext[stage] = seq + 1;
                        if (hasBatchEnd) {
                            if (dirtyWords == null) {
                                dirtyMask |= (1L << stage);
                            } else {
                                dirtyWords[stage >>> 6] |= (1L << (stage & 63));
                                anyDirtyWords = true;
                            }
                        }
                        work = true;
                        if (stage == lastStage) {
                            completed = seq + 1;
                            completedEnd = frameLayout.nextFrame(session.endExclusive);
                        }
                    } else if (currentThread.isInterrupted()) {
                        return;
                    }
                }
                ready = stageNext[stage];
            }

            if (completed == admitted && completedEnd < nextFrame) {
                completedEnd = nextFrame;
            }

            if (completedEnd != released
                    && (nextFrame >= available || completedEnd - released >= RELEASE_EVERY)) {
                if (hasBatchEnd) {
                    if (dirtyWords == null) {
                        if (dirtyMask != 0L) {
                            if (!flushDirty(currentThread, handlers, dirtyMask)) return;
                            dirtyMask = 0L;
                        }
                    } else if (anyDirtyWords) {
                        if (!flushDirtyWords(currentThread, handlers, dirtyWords)) return;
                        anyDirtyWords = false;
                    }
                }
                releasingFence.setRelease(completedEnd);
                released = completedEnd;
            }

            if (poisonEnd >= 0 && completed == admitted) {
                if (hasBatchEnd) {
                    if (dirtyWords == null) {
                        if (dirtyMask != 0L) {
                            if (!flushDirty(currentThread, handlers, dirtyMask)) return;
                            dirtyMask = 0L;
                        }
                    } else if (anyDirtyWords) {
                        if (!flushDirtyWords(currentThread, handlers, dirtyWords)) return;
                        anyDirtyWords = false;
                    }
                }
                for (final PipelinedStageHandler<S> handler : handlers) {
                    handler.onShutdown();
                    if (currentThread.isInterrupted()) return;
                }
                releasingFence.setRelease(poisonEnd);
                return;
            }

            if (work) {
                if (!busySpin) {
                    retries = 0;
                }
            } else {
                if (hasBatchEnd) {
                    if (dirtyWords == null) {
                        if (dirtyMask != 0L) {
                            if (!flushDirty(currentThread, handlers, dirtyMask)) return;
                            dirtyMask = 0L;
                        }
                    } else if (anyDirtyWords) {
                        if (!flushDirtyWords(currentThread, handlers, dirtyWords)) return;
                        anyDirtyWords = false;
                    }
                }
                if (completed != admitted) {
                    if (currentThread.isInterrupted()) return;
                    released = releaseBlockedPrefix(completed, released);
                    completedEnd = released;
                }
                if (busySpin) {
                    Thread.onSpinWait();
                } else if (blocking && retries >= WaitGate.DEFAULT_SPIN_RETRIES + WaitGate.DEFAULT_YIELD_RETRIES) {
                    waitGate.enterWait();
                    try {
                        if (!currentThread.isInterrupted()) {
                            if (admitted == completed) {
                                if ((available = inboundFence.getAcquire(nextFrame)) <= nextFrame) {
                                    LockSupport.parkNanos(WaitGate.DEFAULT_FALLBACK_PARK_NS);
                                }
                            } else {
                                // A stage is waiting on an external dependency: wake immediately on any WaitGate signal
                                LockSupport.parkNanos(1_000_000L);
                            }
                        }
                    } finally {
                        waitGate.exitWait();
                    }
                } else {
                    retries = waitStrategy.idle(retries);
                }
            }
        }
    }

    private static <S extends PipelinedFlowSession> boolean flushDirty(
            final Thread currentThread, final PipelinedStageHandler<S>[] handlers, long dirtyMask) {
        while (dirtyMask != 0L) {
            final int stage = Long.numberOfTrailingZeros(dirtyMask);
            handlers[stage].onBatchEnd();
            if (currentThread.isInterrupted()) {
                return false;
            }
            dirtyMask &= dirtyMask - 1L;
        }
        return true;
    }

    private static <S extends PipelinedFlowSession> boolean flushDirtyWords(
            final Thread currentThread, final PipelinedStageHandler<S>[] handlers, final long[] dirtyWords) {
        for (int w = 0; w < dirtyWords.length; w++) {
            long word = dirtyWords[w];
            if (word != 0L) {
                dirtyWords[w] = 0L;
                final int base = w << 6;
                while (word != 0L) {
                    final int stage = base + Long.numberOfTrailingZeros(word);
                    handlers[stage].onBatchEnd();
                    if (currentThread.isInterrupted()) {
                        return false;
                    }
                    word &= word - 1L;
                }
            }
        }
        return true;
    }

    @Override
    public SingleWriterFence getReleasingFence() {
        return releasingFence;
    }
}
