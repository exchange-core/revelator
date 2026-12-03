package exchange.core2.revelator.fences;

import exchange.core2.revelator.WaitGate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

// 128 bytes of padding on both sides of value: the adjacent-line prefetcher pulls cache lines in pairs
abstract class SingleWriterFenceLhsPad {
    long p01, p02, p03, p04, p05, p06, p07, p08, p09, p10, p11, p12, p13, p14, p15, p16;
}

abstract class SingleWriterFenceValue extends SingleWriterFenceLhsPad {
    protected volatile long value = -1;
}

abstract class SingleWriterFenceRhsPad extends SingleWriterFenceValue {
    long p17, p18, p19, p20, p21, p22, p23, p24, p25, p26, p27, p28, p29, p30, p31, p32;
}

/**
 * Progress of a single writer. {@link #create(WaitGate)} returns a fence that also wakes the threads parked on a
 * {@link WaitGate} after every store, for {@link exchange.core2.revelator.WaitStrategy#BLOCKING} runtimes. The stores
 * of a plain fence have no signaling branch at all: a null check of the gate there made MULTICAST3 at 10 MT/s saturate
 * in half of the runs (rhel-lat, 2026-12-01). The factory chooses the signaling implementation at construction.
 */
public sealed class SingleWriterFence extends SingleWriterFenceRhsPad implements IFence
        permits SingleWriterFence.Signaling {

    private final static Logger logger = LoggerFactory.getLogger(SingleWriterFence.class);

    private static final VarHandle VALUE;

    static {
        try {
            VALUE = MethodHandles.lookup().findVarHandle(SingleWriterFenceValue.class, "value", long.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    public SingleWriterFence() {
    }

    /**
     * @param waitGate gate to signal after every store, or {@code null} for a plain fence
     */
    public static SingleWriterFence create(final WaitGate waitGate) {
        return waitGate == null ? new SingleWriterFence() : Signaling.of(waitGate);
    }

    /**
     * Perform a acquire-read (RA-mode) of this sequence's value.
     *
     * @return The current value of the sequence.
     */
    @Override
    public long getAcquire(final long ignore) {
        return (long) VALUE.getAcquire(this);
    }

    @Override
    public long getVolatile() {
        return (long) VALUE.getVolatile(this);
    }

    @Override
    public long getOpaque() {
        return (long) VALUE.getOpaque(this);
    }

    /**
     * Perform an ordered write of this sequence.  The intent is
     * a Store/Store barrier between this write and any previous
     * store.
     *
     * @param value The new value for the sequence.
     */
    public void setRelease(final long value) {
        VALUE.setRelease(this, value);
    }

    /**
     * Performs a volatile write of this sequence.  The intent is
     * a Store/Store barrier between this write and any previous
     * write and a Store/Load barrier between this write and any
     * subsequent volatile read.
     *
     * @param value The new value for the sequence.
     */
    public void setVolatile(final long value) {
        VALUE.setVolatile(this, value);
    }

    // the gate field lives after the RHS padding, away from value
    static final class Signaling extends SingleWriterFence {

        private final WaitGate waitGate;

        // a factory here, not new Signaling in create(): verifying create() would load this class, and with a loaded
        // subclass the setRelease calls of a non-blocking runtime need a type check
        static SingleWriterFence of(final WaitGate waitGate) {
            return new Signaling(waitGate);
        }

        private Signaling(final WaitGate waitGate) {
            this.waitGate = waitGate;
        }

        @Override
        public void setRelease(final long value) {
            super.setRelease(value);
            waitGate.signalIfWaiting();
        }

        @Override
        public void setVolatile(final long value) {
            super.setVolatile(value);
            waitGate.signalIfWaitingAfterVolatile();
        }
    }
}
