package exchange.core2.revelator.processors.reordering;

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

/**
 * Handles messages out of log order when that cannot be observed: a message the handler cannot take yet is postponed
 * together with its key signature, and later messages go ahead unless their signature intersects a postponed one
 * (then they are postponed too, keeping their order). Postponed messages are offered again, oldest first, on every
 * turn of the loop. The releasing fence never passes the oldest postponed message, so its data stays in the ring.
 * <p>
 * Removes head-of-line blocking behind a slow dependency for messages that do not share keys with the blocked ones.
 * The result is deterministic only if the handler's effects on different keys commute.
 */
public final class ReorderingFlowProcessor implements IFlowProcessor {

    private static final Logger log = LoggerFactory.getLogger(ReorderingFlowProcessor.class);

    private static final int PUBLISH_EVERY = 64; // messages; progress is also published whenever input runs dry

    private final ReorderingMessageHandler handler;
    private final IFence inboundFence;
    private final SingleWriterFence releasingFence;

    private final int indexMask;
    private final Ring buffer;
    private final int bufferSize;
    private final FrameLayout frameLayout;
    private final WaitStrategy waitStrategy;
    private final WaitGate waitGate;
    private final boolean busySpin;
    private final boolean usesOrdinal;
    private final boolean usesBatchEnd;

    // postponed messages, oldest first
    private final long[] postponedPosition;
    private final long[] postponedSignature;
    private final long[] postponedOrdinal;
    private int postponed = 0;

    public ReorderingFlowProcessor(final ReorderingMessageHandler handler,
                                   final IFence inboundFence,
                                   final RevelatorConfig config,
                                   final int maxPostponed) {
        if (maxPostponed <= 0) throw new IllegalArgumentException("maxPostponed must be positive");
        this.handler = Objects.requireNonNull(handler);
        this.inboundFence = Objects.requireNonNull(inboundFence);
        this.indexMask = config.getIndexMask();
        this.buffer = config.getBuffer();
        this.bufferSize = config.getBufferSize();
        this.frameLayout = config.getFrameLayout();
        this.waitStrategy = config.getWaitStrategy();
        this.waitGate = config.getWaitGate();
        this.releasingFence = SingleWriterFence.create(this.waitGate);
        this.busySpin = this.waitStrategy == WaitStrategy.BUSY_SPIN;
        this.usesOrdinal = overridesMethod(handler.getClass(), "tryHandle",
                Ring.class, int.class, int.class, long.class, long.class, long.class, byte.class, long.class);
        this.usesBatchEnd = overridesMethod(handler.getClass(), "onBatchEnd");
        this.postponedPosition = new long[maxPostponed];
        this.postponedSignature = new long[maxPostponed];
        this.postponedOrdinal = new long[maxPostponed];
    }

    private static boolean overridesMethod(final Class<?> cls, final String name, final Class<?>... params) {
        try {
            return cls.getMethod(name, params).getDeclaringClass() != ReorderingMessageHandler.class;
        } catch (final NoSuchMethodException ex) {
            return false;
        }
    }

    @Override
    public void run() {
        final Thread currentThread = Thread.currentThread();
        final boolean busySpin = this.busySpin;
        final boolean blocking = waitStrategy == WaitStrategy.BLOCKING && waitGate != null;
        final boolean usesBatchEnd = this.usesBatchEnd;

        long positionSeq = 0L;
        long available = 0L;
        long released = 0L;
        long nextOrdinal = 0L;
        long handledCount = 0L;
        long batchStartHandled = 0L;
        int sincePublish = 0;
        int retries = 0;

        while (true) {
            if (currentThread.isInterrupted()) return;

            final int prevPostponed = postponed;
            final long blocked = postponed == 0 ? 0L : retryPostponed(currentThread);
            if (currentThread.isInterrupted()) return;
            final int retried = prevPostponed - postponed;
            if (retried > 0) {
                handledCount += retried;
                if (!busySpin) {
                    retries = 0;
                }
            }

            if (positionSeq >= available) {
                available = inboundFence.getAcquire(positionSeq);
                if (available <= positionSeq) {
                    if (usesBatchEnd && handledCount != batchStartHandled) {
                        handler.onBatchEnd();
                        if (currentThread.isInterrupted()) return;
                        batchStartHandled = handledCount;
                    }
                    final long progress = progress(positionSeq);
                    if (progress != released) {
                        releasingFence.setRelease(progress);
                        released = progress;
                        sincePublish = 0;
                    }
                    if (retried == 0) {
                        if (busySpin) {
                            Thread.onSpinWait();
                        } else if (blocking && retries >= WaitGate.DEFAULT_SPIN_RETRIES + WaitGate.DEFAULT_YIELD_RETRIES) {
                            waitGate.enterWait();
                            try {
                                if (!currentThread.isInterrupted()) {
                                    if (postponed == 0) {
                                        if ((available = inboundFence.getAcquire(positionSeq)) <= positionSeq) {
                                            LockSupport.parkNanos(WaitGate.DEFAULT_FALLBACK_PARK_NS);
                                        }
                                    } else {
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
                    continue;
                }
            }

            final int index = (int) (positionSeq & indexMask);
            if (bufferSize - index < Revelator.MSG_HEADER_SIZE || buffer.get(index) == 0L) {
                positionSeq = frameLayout.nextLap(positionSeq, indexMask); // padding
                continue;
            }

            final long header1 = buffer.get(index);
            final byte msgType = (byte) ((int) (header1 >>> 56) & 0x1F);
            final int payloadSize = (int) buffer.get(index + 2);

            if (msgType == Revelator.MSG_TYPE_POISON_PILL) {
                if (postponed != 0) {
                    if (usesBatchEnd && handledCount != batchStartHandled) {
                        handler.onBatchEnd();
                        if (currentThread.isInterrupted()) return;
                        batchStartHandled = handledCount;
                    }
                    final long progress = progress(positionSeq);
                    if (progress != released) {
                        releasingFence.setRelease(progress);
                        released = progress;
                        sincePublish = 0;
                    }
                    if (retried == 0) {
                        if (busySpin) {
                            Thread.onSpinWait();
                        } else if (blocking && retries >= WaitGate.DEFAULT_SPIN_RETRIES + WaitGate.DEFAULT_YIELD_RETRIES) {
                            waitGate.enterWait();
                            try {
                                if (!currentThread.isInterrupted()) {
                                    LockSupport.parkNanos(1_000_000L);
                                }
                            } finally {
                                waitGate.exitWait();
                            }
                        } else {
                            retries = waitStrategy.idle(retries);
                        }
                    }
                    continue;
                }
                if (usesBatchEnd && handledCount != batchStartHandled) {
                    handler.onBatchEnd();
                    if (currentThread.isInterrupted()) return;
                    batchStartHandled = handledCount;
                }
                handler.onShutdown();
                if (currentThread.isInterrupted()) return;
                log.debug("processor shutdown at {}", positionSeq);
                releasingFence.setRelease(positionSeq + Revelator.MSG_HEADER_SIZE);
                return;
            }

            if (postponed == postponedPosition.length) {
                if (usesBatchEnd && handledCount != batchStartHandled) {
                    handler.onBatchEnd();
                    if (currentThread.isInterrupted()) return;
                    batchStartHandled = handledCount;
                }
                final long progress = progress(positionSeq);
                if (progress != released) {
                    releasingFence.setRelease(progress);
                    released = progress;
                    sincePublish = 0;
                }
                if (retried == 0) {
                    if (busySpin) {
                        Thread.onSpinWait();
                    } else if (blocking && retries >= WaitGate.DEFAULT_SPIN_RETRIES + WaitGate.DEFAULT_YIELD_RETRIES) {
                        waitGate.enterWait();
                        try {
                            if (!currentThread.isInterrupted()) {
                                LockSupport.parkNanos(1_000_000L);
                            }
                        } finally {
                            waitGate.exitWait();
                        }
                    } else {
                        retries = waitStrategy.idle(retries);
                    }
                }
                continue;
            }

            if (!busySpin) {
                retries = 0;
            }
            final long ordinal = nextOrdinal++;
            final long signature = handler.signature(buffer, index + Revelator.MSG_HEADER_SIZE, payloadSize, msgType);
            final boolean blockedNow = (postponed != 0 && (signature == -1L || blocked == -1L))
                    || (signature & blocked) != 0;
            if (blockedNow || !handle(index, positionSeq, header1, payloadSize, msgType, ordinal)) {
                if (currentThread.isInterrupted()) return;
                postponedPosition[postponed] = positionSeq;
                postponedSignature[postponed] = signature;
                postponedOrdinal[postponed] = ordinal;
                postponed++;
            } else {
                if (currentThread.isInterrupted()) return;
                handledCount++;
            }

            positionSeq = frameLayout.nextFrame(positionSeq + Revelator.MSG_HEADER_SIZE + payloadSize);

            if (++sincePublish == PUBLISH_EVERY) {
                if (usesBatchEnd && handledCount != batchStartHandled) {
                    handler.onBatchEnd();
                    if (currentThread.isInterrupted()) return;
                    batchStartHandled = handledCount;
                }
                final long progress = progress(positionSeq);
                releasingFence.setRelease(progress);
                released = progress;
                sincePublish = 0;
            }
        }
    }

    // everything before the oldest postponed message is handled
    private long progress(final long positionSeq) {
        return postponed == 0 ? positionSeq : postponedPosition[0];
    }

    /**
     * Offers postponed messages again in log order; a message is not offered while an older one with an intersecting
     * signature is still waiting.
     *
     * @return signatures of the messages still postponed
     */
    private long retryPostponed(final Thread currentThread) {
        long stillBlocked = 0L;
        int kept = 0;
        for (int i = 0; i < postponed; i++) {
            final long position = postponedPosition[i];
            final long signature = postponedSignature[i];
            final long ordinal = postponedOrdinal[i];
            if ((kept == 0 || (signature != -1L && stillBlocked != -1L)) && (signature & stillBlocked) == 0) {
                final int index = (int) (position & indexMask);
                final long header1 = buffer.get(index);
                if (handle(index, position, header1, (int) buffer.get(index + 2),
                        (byte) ((int) (header1 >>> 56) & 0x1F), ordinal)) {
                    if (currentThread.isInterrupted()) return stillBlocked;
                    continue;
                }
                if (currentThread.isInterrupted()) return stillBlocked;
            }
            stillBlocked |= signature;
            postponedPosition[kept] = position;
            postponedSignature[kept] = signature;
            postponedOrdinal[kept] = ordinal;
            kept++;
        }
        postponed = kept;
        return stillBlocked;
    }

    private boolean handle(final int index, final long position, final long header1,
                           final int payloadSize, final byte msgType, final long ordinal) {
        try {
            if (usesOrdinal) {
                return handler.tryHandle(buffer, index + Revelator.MSG_HEADER_SIZE, payloadSize, buffer.get(index + 1),
                        position, header1 & 0x00FF_FFFF_FFFF_FFFFL, msgType, ordinal);
            }
            return handler.tryHandle(buffer, index + Revelator.MSG_HEADER_SIZE, payloadSize, buffer.get(index + 1),
                    position, header1 & 0x00FF_FFFF_FFFF_FFFFL, msgType);
        } catch (final Exception ex) {
            throw new IllegalStateException("handler failed at frame " + position, ex);
        }
    }

    @Override
    public SingleWriterFence getReleasingFence() {
        return releasingFence;
    }

    @Override
    public String toString() {
        return "ReorderingFlowProcessor{" + handler + '}';
    }
}
