package exchange.core2.revelator.processors.simple;

import exchange.core2.revelator.FrameLayout;
import exchange.core2.revelator.Revelator;
import exchange.core2.revelator.RevelatorConfig;
import exchange.core2.revelator.Ring;
import exchange.core2.revelator.WaitGate;
import exchange.core2.revelator.WaitStrategy;
import exchange.core2.revelator.fences.HeaderCommitFence;
import exchange.core2.revelator.fences.IFence;
import exchange.core2.revelator.fences.SingleWriterFence;
import exchange.core2.revelator.processors.IFlowProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.locks.LockSupport;

public final class SimpleFlowProcessor implements IFlowProcessor {

    private static final Logger log = LoggerFactory.getLogger(SimpleFlowProcessor.class);

    private final SimpleMessageHandler handler;

    private final IFence inboundFence;
    private final SingleWriterFence releasingFence;

    private final int indexMask;
    private final Ring buffer;
    private final int bufferSize;
    private final FrameLayout frameLayout;
    private final WaitStrategy waitStrategy;
    private final WaitGate waitGate;
    private final int releaseEvery;
    private final int headerReleaseEvery;
    private final boolean usesOrdinal;
    private final boolean usesBatchEnd;
    private final boolean defaultRelease;
    private final boolean busySpin;

    // release consumed space at least this often (in longs): with an unbounded batch a full ring was released only
    // after processing all of it, so publisher and consumer took turns instead of running in parallel
    private static final int RELEASE_EVERY = Integer.getInteger("revelator.releaseEvery", 4096);

    // header-commit loop: progress is published at least this often (messages), as often as HeaderCommitFence scans
    private static final int HEADER_RELEASE_EVERY = 64;

    public SimpleFlowProcessor(final SimpleMessageHandler handler,
                               final IFence inboundFence,
                               final RevelatorConfig config) {
        this(handler, inboundFence, config, RELEASE_EVERY, HEADER_RELEASE_EVERY, true);
    }

    /**
     * Creates a processor with an explicit mid-batch release interval in longs. Pass {@link Integer#MAX_VALUE} to
     * release progress (and invoke {@link SimpleMessageHandler#onBatchEnd()}) only at the end of each available batch.
     */
    public SimpleFlowProcessor(final SimpleMessageHandler handler,
                               final IFence inboundFence,
                               final RevelatorConfig config,
                               final int releaseEveryLongs) {
        this(handler, inboundFence, config, releaseEveryLongs, Integer.MAX_VALUE, false);
    }

    private SimpleFlowProcessor(final SimpleMessageHandler handler,
                                final IFence inboundFence,
                                final RevelatorConfig config,
                                final int releaseEveryLongs,
                                final int headerReleaseEvery,
                                final boolean defaultRelease) {
        if (releaseEveryLongs <= 0) {
            throw new IllegalArgumentException("releaseEveryLongs must be positive: " + releaseEveryLongs);
        }
        this.handler = Objects.requireNonNull(handler);
        this.inboundFence = Objects.requireNonNull(inboundFence);
        this.indexMask = config.getIndexMask();
        this.buffer = config.getBuffer();
        this.bufferSize = config.getBufferSize();
        this.frameLayout = config.getFrameLayout();
        this.waitStrategy = config.getWaitStrategy();
        this.waitGate = config.getWaitGate();
        this.releasingFence = SingleWriterFence.create(this.waitGate);
        this.releaseEvery = releaseEveryLongs;
        this.headerReleaseEvery = headerReleaseEvery;
        this.defaultRelease = defaultRelease;
        this.busySpin = this.waitStrategy == WaitStrategy.BUSY_SPIN;
        this.usesOrdinal = overridesMethod(handler.getClass(), "handleMessage",
                Ring.class, int.class, int.class, long.class, long.class, long.class, byte.class, long.class);
        this.usesBatchEnd = overridesMethod(handler.getClass(), "onBatchEnd");
    }

    private static boolean overridesMethod(final Class<?> cls, final String name, final Class<?>... params) {
        try {
            return cls.getMethod(name, params).getDeclaringClass() != SimpleMessageHandler.class;
        } catch (final NoSuchMethodException ex) {
            return false;
        }
    }

    @Override
    public void run() {
        if (inboundFence instanceof HeaderCommitFence) {
            runHeaderCommit();
        } else if (!usesOrdinal && !usesBatchEnd && defaultRelease && busySpin) {
            runCursorFast();
        } else {
            runCursorGeneral();
        }
    }

    /**
     * Specialized cursor loop for plain 7-argument handlers with BUSY_SPIN and default release policy: avoids ordinal
     * tracking, batch-end bookkeeping, and default-method forwarding on the hot path.
     */
    private void runCursorFast() {
        final Thread currentThread = Thread.currentThread();
        final SimpleMessageHandler handler = this.handler;
        final IFence inboundFence = this.inboundFence;
        final SingleWriterFence releasingFence = this.releasingFence;
        final Ring buffer = this.buffer;
        final int indexMask = this.indexMask;
        final int bufferSize = this.bufferSize;
        final FrameLayout frameLayout = this.frameLayout;

        long positionSeq = 0L;
        long releasedSeq = 0L;

        while (true) {
            if (currentThread.isInterrupted()) return;

            long availableSeq;
            while ((availableSeq = inboundFence.getAcquire(positionSeq)) <= positionSeq) {
                if (currentThread.isInterrupted()) return;
                Thread.onSpinWait();
            }

            while (positionSeq < availableSeq) {
                final int index = (int) (positionSeq & indexMask);
                final long header1 = buffer.get(index);

                if (header1 == 0L) {
                    positionSeq = frameLayout.nextLap(positionSeq, indexMask);
                    continue;
                }

                final long correlationId = header1 & 0x00FF_FFFF_FFFF_FFFFL;
                final byte msgType = (byte) ((int) (header1 >>> 56) & 0x1F);

                if (msgType == Revelator.MSG_TYPE_POISON_PILL) {
                    handler.onShutdown();
                    if (currentThread.isInterrupted()) return;
                    log.debug("processor shutdown (received msgType={}, publishing positionSeq={}+{})",
                            msgType, positionSeq, Revelator.MSG_HEADER_SIZE);
                    releasingFence.setRelease(positionSeq + Revelator.MSG_HEADER_SIZE);
                    return;
                }

                final long timestamp = buffer.get(index + 1);
                final int payloadSize = (int) buffer.get(index + 2);
                final int indexMsg = index + Revelator.MSG_HEADER_SIZE;
                if (payloadSize < 0 || payloadSize > bufferSize - indexMsg) {
                    throw new IllegalStateException("Failed to decode message: headerSize=" + Revelator.MSG_HEADER_SIZE
                            + " payloadSize=" + payloadSize
                            + " correlationId=" + correlationId
                            + " unexpected " + (indexMsg + payloadSize - bufferSize) + " bytes");
                }

                try {
                    handler.handleMessage(buffer, indexMsg, payloadSize, timestamp, positionSeq, correlationId, msgType);
                } catch (final Exception ex) {
                    throw new IllegalStateException("handler failed at frame " + positionSeq, ex);
                }
                if (currentThread.isInterrupted()) return;

                positionSeq = frameLayout.nextFrame(positionSeq + Revelator.MSG_HEADER_SIZE + payloadSize);

                if (positionSeq - releasedSeq >= RELEASE_EVERY) {
                    releasingFence.setRelease(positionSeq);
                    releasedSeq = positionSeq;
                }
            }

            releasingFence.setRelease(positionSeq);
            releasedSeq = positionSeq;
        }
    }

    private void runCursorGeneral() {
        final Thread currentThread = Thread.currentThread();
        final SimpleMessageHandler handler = this.handler;
        final IFence inboundFence = this.inboundFence;
        final SingleWriterFence releasingFence = this.releasingFence;
        final Ring buffer = this.buffer;
        final int indexMask = this.indexMask;
        final int bufferSize = this.bufferSize;
        final FrameLayout frameLayout = this.frameLayout;
        final WaitStrategy waitStrategy = this.waitStrategy;
        final WaitGate waitGate = this.waitGate;
        final boolean blocking = waitStrategy == WaitStrategy.BLOCKING && waitGate != null;
        final boolean busySpin = this.busySpin;
        final boolean usesOrdinal = this.usesOrdinal;
        final boolean usesBatchEnd = this.usesBatchEnd;
        final int releaseEvery = this.releaseEvery;

        long positionSeq = 0L;
        long releasedSeq = 0L;
        long frameOrdinal = 0L;
        long batchStartOrdinal = 0L;

        while (true) {
            if (currentThread.isInterrupted()) return;

            long availableSeq;
            int retries = 0;
            while ((availableSeq = inboundFence.getAcquire(positionSeq)) <= positionSeq) {
                if (currentThread.isInterrupted()) return;
                if (busySpin) {
                    Thread.onSpinWait();
                } else if (blocking && retries >= WaitGate.DEFAULT_SPIN_RETRIES + WaitGate.DEFAULT_YIELD_RETRIES) {
                    waitGate.enterWait();
                    try {
                        if (!currentThread.isInterrupted()
                                && (availableSeq = inboundFence.getAcquire(positionSeq)) <= positionSeq) {
                            LockSupport.parkNanos(WaitGate.DEFAULT_FALLBACK_PARK_NS);
                        }
                    } finally {
                        waitGate.exitWait();
                    }
                    if (availableSeq > positionSeq) {
                        break;
                    }
                } else {
                    retries = waitStrategy.idle(retries);
                }
            }

            while (positionSeq < availableSeq) {
                final int index = (int) (positionSeq & indexMask);
                final long header1 = buffer.get(index);

                if (header1 == 0L) {
                    positionSeq = frameLayout.nextLap(positionSeq, indexMask);
                    continue;
                }

                final long correlationId = header1 & 0x00FF_FFFF_FFFF_FFFFL;
                final byte msgType = (byte) ((int) (header1 >>> 56) & 0x1F);

                if (msgType == Revelator.MSG_TYPE_POISON_PILL) {
                    if (usesBatchEnd && frameOrdinal != batchStartOrdinal) {
                        handler.onBatchEnd();
                        if (currentThread.isInterrupted()) return;
                        batchStartOrdinal = frameOrdinal;
                    }
                    handler.onShutdown();
                    if (currentThread.isInterrupted()) return;
                    log.debug("processor shutdown (received msgType={}, publishing positionSeq={}+{})",
                            msgType, positionSeq, Revelator.MSG_HEADER_SIZE);
                    releasingFence.setRelease(positionSeq + Revelator.MSG_HEADER_SIZE);
                    return;
                }

                final long timestamp = buffer.get(index + 1);
                final int payloadSize = (int) buffer.get(index + 2);
                final int indexMsg = index + Revelator.MSG_HEADER_SIZE;
                if (payloadSize < 0 || payloadSize > bufferSize - indexMsg) {
                    throw new IllegalStateException("Failed to decode message: headerSize=" + Revelator.MSG_HEADER_SIZE
                            + " payloadSize=" + payloadSize
                            + " correlationId=" + correlationId
                            + " unexpected " + (indexMsg + payloadSize - bufferSize) + " bytes");
                }

                try {
                    if (usesOrdinal) {
                        handler.handleMessage(buffer, indexMsg, payloadSize, timestamp, positionSeq,
                                correlationId, msgType, frameOrdinal);
                    } else {
                        handler.handleMessage(buffer, indexMsg, payloadSize, timestamp, positionSeq,
                                correlationId, msgType);
                    }
                } catch (final Exception ex) {
                    throw new IllegalStateException("handler failed at frame " + positionSeq, ex);
                }
                if (currentThread.isInterrupted()) return;

                frameOrdinal++;
                positionSeq = frameLayout.nextFrame(positionSeq + Revelator.MSG_HEADER_SIZE + payloadSize);

                if (positionSeq - releasedSeq >= releaseEvery) {
                    if (usesBatchEnd && frameOrdinal != batchStartOrdinal) {
                        handler.onBatchEnd();
                        if (currentThread.isInterrupted()) return;
                        batchStartOrdinal = frameOrdinal;
                    }
                    releasingFence.setRelease(positionSeq);
                    releasedSeq = positionSeq;
                }
            }

            if (usesBatchEnd && frameOrdinal != batchStartOrdinal) {
                handler.onBatchEnd();
                if (currentThread.isInterrupted()) return;
                batchStartOrdinal = frameOrdinal;
            }
            if (positionSeq != releasedSeq) {
                releasingFence.setRelease(positionSeq);
                releasedSeq = positionSeq;
            }
        }
    }

    /**
     * Reads the producer's messages in one pass: checks the commit word of the next message and handles it right away
     * (scanning commit words ahead and then reading the same headers again cost a second pass over every message).
     * Progress is published when no committed message follows, and at least every HEADER_RELEASE_EVERY messages.
     */
    private void runHeaderCommit() {
        final Thread currentThread = Thread.currentThread();
        final HeaderCommitFence commits = (HeaderCommitFence) inboundFence;
        final SimpleMessageHandler handler = this.handler;
        final SingleWriterFence releasingFence = this.releasingFence;
        final Ring buffer = this.buffer;
        final int indexMask = this.indexMask;
        final int bufferSize = this.bufferSize;
        final FrameLayout frameLayout = this.frameLayout;
        final WaitStrategy waitStrategy = this.waitStrategy;
        final WaitGate waitGate = this.waitGate;
        final boolean blocking = waitStrategy == WaitStrategy.BLOCKING && waitGate != null;
        final boolean busySpin = this.busySpin;
        final boolean usesOrdinal = this.usesOrdinal;
        final boolean usesBatchEnd = this.usesBatchEnd;
        final int releaseEvery = this.releaseEvery;
        final int headerReleaseEvery = this.headerReleaseEvery;

        long positionSeq = 0L;
        long releasedSeq = 0L;
        long frameOrdinal = 0L;
        long batchStartOrdinal = 0L;
        int unreleased = 0;
        int retries = 0;

        while (true) {
            if (currentThread.isInterrupted()) return;

            final int index = (int) (positionSeq & indexMask);

            if (bufferSize - index < Revelator.MSG_HEADER_SIZE) {
                // implicit padding: no header fits before the end of the ring
                positionSeq = frameLayout.nextLap(positionSeq, indexMask);
                continue;
            }

            if (!commits.isCommitted(index, positionSeq)) {
                if (usesBatchEnd && frameOrdinal != batchStartOrdinal) {
                    handler.onBatchEnd();
                    if (currentThread.isInterrupted()) return;
                    batchStartOrdinal = frameOrdinal;
                }
                if (positionSeq != releasedSeq) {
                    releasingFence.setRelease(positionSeq);
                    releasedSeq = positionSeq;
                    unreleased = 0;
                }
                if (currentThread.isInterrupted()) return;
                if (busySpin) {
                    Thread.onSpinWait();
                } else if (blocking && retries >= WaitGate.DEFAULT_SPIN_RETRIES + WaitGate.DEFAULT_YIELD_RETRIES) {
                    waitGate.enterWait();
                    try {
                        if (!currentThread.isInterrupted() && !commits.isCommitted(index, positionSeq)) {
                            LockSupport.parkNanos(WaitGate.DEFAULT_FALLBACK_PARK_NS);
                        }
                    } finally {
                        waitGate.exitWait();
                    }
                } else {
                    retries = waitStrategy.idle(retries);
                }
                continue;
            }
            if (!busySpin) {
                retries = 0;
            }

            final long header1 = buffer.get(index);

            if (header1 == 0L) {
                // padding header: skip to the next lap
                positionSeq = frameLayout.nextLap(positionSeq, indexMask);
                continue;
            }

            final long correlationId = header1 & 0x00FF_FFFF_FFFF_FFFFL;
            final byte msgType = (byte) ((int) (header1 >>> 56) & 0x1F);

            if (msgType == Revelator.MSG_TYPE_POISON_PILL) {
                if (usesBatchEnd && frameOrdinal != batchStartOrdinal) {
                    handler.onBatchEnd();
                    if (currentThread.isInterrupted()) return;
                    batchStartOrdinal = frameOrdinal;
                }
                handler.onShutdown();
                if (currentThread.isInterrupted()) return;
                log.debug("processor shutdown (received msgType={}, publishing positionSeq={}+{})",
                        msgType, positionSeq, Revelator.MSG_HEADER_SIZE);
                releasingFence.setRelease(positionSeq + Revelator.MSG_HEADER_SIZE);
                return;
            }

            final long timestamp = buffer.get(index + 1);
            final int payloadSize = (int) buffer.get(index + 2);
            final int indexMsg = index + Revelator.MSG_HEADER_SIZE;
            if (payloadSize < 0 || payloadSize > bufferSize - indexMsg) {
                throw new IllegalStateException("Failed to decode message: payloadSize=" + payloadSize
                        + " correlationId=" + correlationId + " at " + positionSeq);
            }

            try {
                if (usesOrdinal) {
                    handler.handleMessage(buffer, indexMsg, payloadSize, timestamp, positionSeq,
                            correlationId, msgType, frameOrdinal);
                } else {
                    handler.handleMessage(buffer, indexMsg, payloadSize, timestamp, positionSeq,
                            correlationId, msgType);
                }
            } catch (final Exception ex) {
                throw new IllegalStateException("handler failed at frame " + positionSeq, ex);
            }
            if (currentThread.isInterrupted()) return;

            frameOrdinal++;
            positionSeq = frameLayout.nextFrame(positionSeq + Revelator.MSG_HEADER_SIZE + payloadSize);

            if (++unreleased >= headerReleaseEvery || positionSeq - releasedSeq >= releaseEvery) {
                if (usesBatchEnd && frameOrdinal != batchStartOrdinal) {
                    handler.onBatchEnd();
                    if (currentThread.isInterrupted()) return;
                    batchStartOrdinal = frameOrdinal;
                }
                releasingFence.setRelease(positionSeq);
                releasedSeq = positionSeq;
                unreleased = 0;
            }
        }
    }

    public SingleWriterFence getReleasingFence() {
        return releasingFence;
    }

    @Override
    public String toString() {
        return "SimpleFlowProcessor{" + handler + '}';
    }
}
