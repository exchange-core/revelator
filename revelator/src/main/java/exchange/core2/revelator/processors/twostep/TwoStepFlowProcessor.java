package exchange.core2.revelator.processors.twostep;

import exchange.core2.revelator.FrameLayout;
import exchange.core2.revelator.Revelator;
import exchange.core2.revelator.RevelatorConfig;
import exchange.core2.revelator.Ring;
import exchange.core2.revelator.WaitGate;
import exchange.core2.revelator.WaitStrategy;
import exchange.core2.revelator.fences.IFence;
import exchange.core2.revelator.fences.SingleWriterFence;
import exchange.core2.revelator.processors.IFlowProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.locks.LockSupport;

// 128 bytes of padding on both sides of the step-2 state, as in SingleWriterFence
abstract class TwoStepLhsPad {
    int p00;
    long p01, p02, p03, p04, p05, p06, p07, p08, p09, p10, p11, p12, p13, p14, p15, p16;
}

// owned exclusively by the processor thread once run() starts
abstract class TwoStepState extends TwoStepLhsPad {
    long step2Position;
    long step2Available;
    long step2Ordinal;
    long step2Released;
}

abstract class TwoStepRhsPad extends TwoStepState {
    long p17, p18, p19, p20, p21, p22, p23, p24, p25, p26, p27, p28, p29, p30, p31, p32;
}

/**
 * Single-thread two-phase processor exposing two completed-prefix fences:
 * <ul>
 *   <li>{@link #getStep1Fence()} — progress of step 1 (consumed by downstream stages such as matching engines)</li>
 *   <li>{@link #getReleasingFence()} — progress of step 2 (used for ring reclamation so frames remain live until
 *       step 2 finishes)</li>
 * </ul>
 * At every group boundary signaled by {@link TwoStepMessageHandler#isStep2Boundary}, step-1 progress is published up
 * to the boundary frame, step 2 drains all preceding frames (waiting on {@code step2InboundFence} when configured, or
 * letting {@link TwoStepMessageHandler#handleStep2} wait via a custom fence such as a {@code ShardedFence}), and
 * {@link #getReleasingFence()} advances before step 1 processes the new group. On graceful shutdown, the shutdown
 * frame is published on {@link #getStep1Fence()} so downstream stages drain, then step 2 finishes the final group
 * before {@link TwoStepMessageHandler#onShutdown()} runs and {@link #getReleasingFence()} advances.
 * <p>
 * To prevent deadlock when an open group grows too large to admit the boundary frame that would close it, step 1
 * fails fast with {@link IllegalStateException} if pending step-2 longs exceed {@code maxGroupLongs} (defaults to half
 * of the ring capacity).
 */
public final class TwoStepFlowProcessor extends TwoStepRhsPad implements IFlowProcessor {

    private static final Logger log = LoggerFactory.getLogger(TwoStepFlowProcessor.class);

    private static final int RELEASE_EVERY = Integer.getInteger("revelator.releaseEvery", 4096);

    private final TwoStepMessageHandler handler;
    private final IFence inboundFence;
    private volatile IFence step2InboundFence;
    private volatile boolean started;

    private final SingleWriterFence step1Fence;
    private final SingleWriterFence releasingFence;

    private final int indexMask;
    private final Ring buffer;
    private final int bufferSize;
    private final FrameLayout frameLayout;
    private final WaitStrategy waitStrategy;
    private final WaitGate waitGate;
    private final boolean busySpin;
    private final int releaseEvery;
    private final int maxGroupLongs;

    /**
     * Creates a processor whose {@code step2InboundFence} can either be wired later via
     * {@link #setStep2InboundFence(IFence)} before {@link Revelator#start()} (to break graph construction cycles), or
     * left unset when {@link TwoStepMessageHandler#handleStep2} manages its own dependency waiting (for example, via a
     * {@code ShardedFence}).
     */
    public TwoStepFlowProcessor(final TwoStepMessageHandler handler,
                                final IFence inboundFence,
                                final RevelatorConfig config) {
        this(handler, inboundFence, null, config, RELEASE_EVERY, config.getBufferSize() >>> 1);
    }

    public TwoStepFlowProcessor(final TwoStepMessageHandler handler,
                                final IFence inboundFence,
                                final IFence step2InboundFence,
                                final RevelatorConfig config) {
        this(handler, inboundFence, step2InboundFence, config, RELEASE_EVERY, config.getBufferSize() >>> 1);
    }

    public TwoStepFlowProcessor(final TwoStepMessageHandler handler,
                                final IFence inboundFence,
                                final IFence step2InboundFence,
                                final RevelatorConfig config,
                                final int releaseEveryLongs) {
        this(handler, inboundFence, step2InboundFence, config, releaseEveryLongs, config.getBufferSize() >>> 1);
    }

    public TwoStepFlowProcessor(final TwoStepMessageHandler handler,
                                final IFence inboundFence,
                                final IFence step2InboundFence,
                                final RevelatorConfig config,
                                final int releaseEveryLongs,
                                final int maxGroupLongs) {
        Objects.requireNonNull(config);
        if (releaseEveryLongs <= 0) {
            throw new IllegalArgumentException("releaseEveryLongs must be positive: " + releaseEveryLongs);
        }
        if (maxGroupLongs <= 0 || maxGroupLongs >= config.getBufferSize()) {
            throw new IllegalArgumentException("maxGroupLongs must satisfy 0 < maxGroupLongs < bufferSize: " + maxGroupLongs);
        }
        this.handler = Objects.requireNonNull(handler);
        this.inboundFence = Objects.requireNonNull(inboundFence);
        this.step2InboundFence = step2InboundFence;
        this.indexMask = config.getIndexMask();
        this.buffer = config.getBuffer();
        this.bufferSize = config.getBufferSize();
        this.frameLayout = config.getFrameLayout();
        this.waitStrategy = config.getWaitStrategy();
        this.waitGate = config.getWaitGate();
        this.busySpin = this.waitStrategy == WaitStrategy.BUSY_SPIN;
        this.step1Fence = SingleWriterFence.create(this.waitGate);
        this.releasingFence = SingleWriterFence.create(this.waitGate);
        this.releaseEvery = releaseEveryLongs;
        this.maxGroupLongs = maxGroupLongs;
        config.registerTwoStepFences(this.step1Fence, this.releasingFence);
    }

    /**
     * Wires the downstream fence that step 2 waits on before processing each frame. Must be called before
     * {@link Revelator#start()}.
     */
    public void setStep2InboundFence(final IFence step2InboundFence) {
        if (started) {
            throw new IllegalStateException("step2InboundFence cannot be changed after processor start");
        }
        this.step2InboundFence = Objects.requireNonNull(step2InboundFence);
    }

    /**
     * Fence reflecting step-1 completion. Wire intermediate stages (such as matching engines) to this fence rather than
     * {@link #getReleasingFence()} to avoid circular waits.
     */
    public SingleWriterFence getStep1Fence() {
        return step1Fence;
    }

    /**
     * Fence reflecting step-2 completion. Include this fence in the runtime's releasing fence so ring slots and
     * stage result columns stay live until step 2 completes.
     */
    @Override
    public SingleWriterFence getReleasingFence() {
        return releasingFence;
    }

    @Override
    public void run() {
        started = true;
        final Thread currentThread = Thread.currentThread();
        final IFence step2Fence = this.step2InboundFence;
        final boolean busySpin = this.busySpin;
        final boolean blocking = waitStrategy == WaitStrategy.BLOCKING && waitGate != null;

        long step1Position = 0L;
        long step1Released = 0L;
        long step1Ordinal = 0L;

        while (true) {
            if (currentThread.isInterrupted()) return;

            long availableSeq;
            int retries = 0;
            while ((availableSeq = inboundFence.getAcquire(step1Position)) <= step1Position) {
                if (currentThread.isInterrupted()) return;
                if (busySpin) {
                    Thread.onSpinWait();
                } else if (blocking && retries >= WaitGate.DEFAULT_SPIN_RETRIES + WaitGate.DEFAULT_YIELD_RETRIES) {
                    waitGate.enterWait();
                    try {
                        if (!currentThread.isInterrupted()
                                && (availableSeq = inboundFence.getAcquire(step1Position)) <= step1Position) {
                            LockSupport.parkNanos(WaitGate.DEFAULT_FALLBACK_PARK_NS);
                        }
                    } finally {
                        waitGate.exitWait();
                    }
                    if (availableSeq > step1Position) {
                        break;
                    }
                } else {
                    retries = waitStrategy.idle(retries);
                }
            }

            while (step1Position < availableSeq) {
                final int index = (int) (step1Position & indexMask);
                if (bufferSize - index < Revelator.MSG_HEADER_SIZE || buffer.get(index) == 0L) {
                    step1Position = frameLayout.nextLap(step1Position, indexMask);
                    final long pendingGroupLongs = step1Position - step2Position;
                    if (pendingGroupLongs > maxGroupLongs) {
                        throw new IllegalStateException("TwoStep open group exceeded maxGroupLongs ("
                                + maxGroupLongs + "): pending=" + pendingGroupLongs
                                + " longs including wrap padding (ring capacity=" + bufferSize + ")");
                    }
                    continue;
                }

                final long header1 = buffer.get(index);
                final long correlationId = header1 & 0x00FF_FFFF_FFFF_FFFFL;
                final byte msgType = (byte) ((int) (header1 >>> 56) & 0x1F);

                if (msgType == Revelator.MSG_TYPE_POISON_PILL) {
                    final long poisonEnd = step1Position + Revelator.MSG_HEADER_SIZE;
                    // Publish step 1 including the shutdown frame so downstream stages drain and finish the last group
                    step1Fence.setRelease(poisonEnd);
                    step1Released = poisonEnd;

                    if (step2Position < step1Position) {
                        final int drained = drainStep2(currentThread, step2Fence, step1Position, busySpin, blocking);
                        if (drained < 0) {
                            return; // interrupted
                        }
                        if (drained > 0) {
                            handler.onStep2GroupComplete();
                            if (currentThread.isInterrupted()) return;
                        }
                    }

                    handler.onShutdown();
                    if (currentThread.isInterrupted()) return;
                    log.debug("twostep processor shutdown at {}", step1Position);
                    releasingFence.setRelease(poisonEnd);
                    return;
                }

                final long timestamp = buffer.get(index + 1);
                final int payloadSize = (int) buffer.get(index + 2);
                final int indexMsg = index + Revelator.MSG_HEADER_SIZE;
                if (payloadSize < 0 || payloadSize > bufferSize - indexMsg) {
                    throw new IllegalStateException("Failed to decode message: headerSize=" + Revelator.MSG_HEADER_SIZE
                            + " payloadSize=" + payloadSize
                            + " correlationId=" + correlationId
                            + " at " + step1Position);
                }

                final boolean boundary;
                try {
                    boundary = handler.isStep2Boundary(buffer, indexMsg, payloadSize, timestamp,
                            step1Position, correlationId, msgType, step1Ordinal);
                } catch (final Exception ex) {
                    throw new IllegalStateException("boundary check failed at frame " + step1Position, ex);
                }
                if (currentThread.isInterrupted()) return;

                if (boundary && step2Position < step1Position) {
                    if (step1Position != step1Released) {
                        step1Fence.setRelease(step1Position);
                        step1Released = step1Position;
                    }
                    final int drained = drainStep2(currentThread, step2Fence, step1Position, busySpin, blocking);
                    if (drained < 0) {
                        return; // interrupted
                    }
                    if (drained > 0) {
                        handler.onStep2GroupComplete();
                        if (currentThread.isInterrupted()) return;
                    }
                }

                final boolean forcePublish;
                try {
                    forcePublish = handler.handleStep1(buffer, indexMsg, payloadSize, timestamp,
                            step1Position, correlationId, msgType, step1Ordinal);
                } catch (final Exception ex) {
                    throw new IllegalStateException("step1 handler failed at frame " + step1Position, ex);
                }
                if (currentThread.isInterrupted()) return;

                step1Ordinal++;
                step1Position = frameLayout.nextFrame(step1Position + Revelator.MSG_HEADER_SIZE + payloadSize);

                final long pendingGroupLongs = step1Position - step2Position;
                if (pendingGroupLongs > maxGroupLongs) {
                    throw new IllegalStateException("TwoStep open group exceeded maxGroupLongs ("
                            + maxGroupLongs + "): pending=" + pendingGroupLongs
                            + " longs (ring capacity=" + bufferSize + ")");
                }

                if (forcePublish || step1Position - step1Released >= releaseEvery) {
                    step1Fence.setRelease(step1Position);
                    step1Released = step1Position;
                }
            }

            if (step1Position != step1Released) {
                step1Fence.setRelease(step1Position);
                step1Released = step1Position;
            }
        }
    }

    /**
     * Drives step 2 from {@code step2Position} up to {@code targetPosition}.
     *
     * @return number of data frames processed (0 if only padding was skipped), or {@code -1} if interrupted
     */
    private int drainStep2(final Thread currentThread,
                           final IFence step2Fence,
                           final long targetPosition,
                           final boolean busySpin,
                           final boolean blocking) {
        int handled = 0;
        while (step2Position < targetPosition) {
            if (currentThread.isInterrupted()) {
                return -1;
            }

            final int index = (int) (step2Position & indexMask);
            if (bufferSize - index < Revelator.MSG_HEADER_SIZE || buffer.get(index) == 0L) {
                step2Position = frameLayout.nextLap(step2Position, indexMask);
                continue;
            }

            final long header1 = buffer.get(index);
            final long correlationId = header1 & 0x00FF_FFFF_FFFF_FFFFL;
            final byte msgType = (byte) ((int) (header1 >>> 56) & 0x1F);
            final long timestamp = buffer.get(index + 1);
            final int payloadSize = (int) buffer.get(index + 2);
            final int indexMsg = index + Revelator.MSG_HEADER_SIZE;
            final long frameEnd = step2Position + Revelator.MSG_HEADER_SIZE + payloadSize;

            if (step2Fence != null && step2Available < frameEnd) {
                int retries = 0;
                while ((step2Available = step2Fence.getAcquire(step2Position)) < frameEnd) {
                    if (currentThread.isInterrupted()) {
                        return -1;
                    }
                    if (busySpin) {
                        Thread.onSpinWait();
                    } else if (blocking && retries >= WaitGate.DEFAULT_SPIN_RETRIES + WaitGate.DEFAULT_YIELD_RETRIES) {
                        waitGate.enterWait();
                        try {
                            if (!currentThread.isInterrupted()
                                    && (step2Available = step2Fence.getAcquire(step2Position)) < frameEnd) {
                                LockSupport.parkNanos(WaitGate.DEFAULT_FALLBACK_PARK_NS);
                            }
                        } finally {
                            waitGate.exitWait();
                        }
                        if (step2Available >= frameEnd) {
                            break;
                        }
                    } else {
                        retries = waitStrategy.idle(retries);
                    }
                }
            }

            if (currentThread.isInterrupted()) {
                return -1;
            }
            try {
                handler.handleStep2(buffer, indexMsg, payloadSize, timestamp,
                        step2Position, correlationId, msgType, step2Ordinal);
            } catch (final Exception ex) {
                throw new IllegalStateException("step2 handler failed at frame " + step2Position, ex);
            }

            // If a custom handler aborted early on interruption (e.g. via ShardedFence), do not advance past the frame
            if (currentThread.isInterrupted()) {
                return -1;
            }

            step2Ordinal++;
            handled++;
            step2Position = frameLayout.nextFrame(frameEnd);

            if (step2Position - step2Released >= releaseEvery) {
                releasingFence.setRelease(step2Position);
                step2Released = step2Position;
            }
        }

        if (step2Position != step2Released) {
            releasingFence.setRelease(step2Position);
            step2Released = step2Position;
        }
        return handled;
    }

    @Override
    public String toString() {
        return "TwoStepFlowProcessor{" + handler + '}';
    }
}
