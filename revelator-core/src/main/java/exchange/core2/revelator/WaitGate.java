package exchange.core2.revelator;

import java.lang.invoke.VarHandle;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

/**
 * Wake-up gate shared across fences of a {@link WaitStrategy#BLOCKING} runtime.
 * <p>
 * When no consumer is parked, signaling requires no lock and no allocation; when consumers are idle and parked,
 * publishing progress unparks them outside any lock instead of waiting for a timer expiry.
 */
public final class WaitGate {

    public static final int DEFAULT_SPIN_RETRIES = 50;
    public static final int DEFAULT_YIELD_RETRIES = 20;
    public static final long DEFAULT_FALLBACK_PARK_NS = 10_000_000L;

    private static final Thread[] EMPTY = new Thread[0];

    private final AtomicInteger waiterCount = new AtomicInteger();
    private final Object lock = new Object();
    private volatile Thread[] parked = EMPTY;

    /**
     * Registers the current thread as about to park and establishes a StoreLoad barrier before the caller re-checks
     * its fence condition. Must be paired with {@link #exitWait()} in a {@code finally} block.
     */
    public void enterWait() {
        final Thread self = Thread.currentThread();
        synchronized (lock) {
            final Thread[] cur = parked;
            final Thread[] next = Arrays.copyOf(cur, cur.length + 1);
            next[cur.length] = self;
            parked = next;
            waiterCount.incrementAndGet();
        }
    }

    /**
     * Unregisters the current thread after parking (or after observing progress on the pre-park re-check).
     */
    public void exitWait() {
        final Thread self = Thread.currentThread();
        synchronized (lock) {
            final Thread[] cur = parked;
            for (int i = cur.length - 1; i >= 0; i--) {
                if (cur[i] == self) {
                    if (cur.length == 1) {
                        parked = EMPTY;
                    } else {
                        final Thread[] next = new Thread[cur.length - 1];
                        System.arraycopy(cur, 0, next, 0, i);
                        System.arraycopy(cur, i + 1, next, i, cur.length - i - 1);
                        parked = next;
                    }
                    break;
                }
            }
            waiterCount.decrementAndGet();
        }
    }

    /**
     * Called by a fence writer immediately after a release store to wake any parked consumers.
     */
    public void signalIfWaiting() {
        VarHandle.fullFence();
        if (waiterCount.get() > 0) {
            signalAll();
        }
    }

    /**
     * Called by a fence writer immediately after a volatile store to wake any parked consumers.
     */
    public void signalIfWaitingAfterVolatile() {
        if (waiterCount.get() > 0) {
            signalAll();
        }
    }

    private void signalAll() {
        final Thread[] snapshot = parked;
        for (final Thread t : snapshot) {
            LockSupport.unpark(t);
        }
    }
}
