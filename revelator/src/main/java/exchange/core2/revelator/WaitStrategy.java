package exchange.core2.revelator;

import java.util.concurrent.locks.LockSupport;

/**
 * Stateless waiting policy used when a processor waits for upstream progress or the publisher waits for free space.
 * <p>
 * Implementations must be thread-safe (one instance is shared across the runtime and all processors), must not throw
 * on thread interruption, and should cooperate with {@link Thread#interrupt()} so shutdown and abort remain prompt.
 */
@FunctionalInterface
public interface WaitStrategy {

    /**
     * Pure busy spin using {@link Thread#onSpinWait()}. Lowest latency on pinned cores; burns 100% CPU while idle.
     */
    WaitStrategy BUSY_SPIN = retries -> {
        Thread.onSpinWait();
        return 0;
    };

    /**
     * Spins briefly with {@link Thread#onSpinWait()}, then yields the CPU with {@link Thread#yield()}.
     */
    WaitStrategy YIELDING = yielding(100);

    /**
     * Progressive CPU-saving backoff: spins, yields, then parks with {@link LockSupport#parkNanos(long)} ramping from
     * 1 microsecond up to 1 millisecond. Suitable for tests, CI, and non-pinned deployments.
     */
    WaitStrategy BACKOFF = backoff(100, 100, 1_000L, 1_000_000L);

    /**
     * Wakeable CPU-saving strategy: spins briefly, yields, then parks on the runtime's {@link WaitGate} until upstream
     * progress is published (avoiding multi-millisecond wake-up stacking across stages while keeping idle CPU near
     * zero). Falls back to {@link LockSupport#parkNanos(long)} when invoked standalone without a {@link WaitGate}.
     */
    WaitStrategy BLOCKING = backoff(WaitGate.DEFAULT_SPIN_RETRIES, WaitGate.DEFAULT_YIELD_RETRIES, 1_000L, 1_000_000L);

    /**
     * Executes one idle step after {@code retries} consecutive unsuccessful polls (starting from 0).
     *
     * @param retries number of consecutive idle steps so far (non-negative)
     * @return next retry counter to pass on the following unsuccessful poll
     */
    int idle(int retries);

    /**
     * Creates a yielding strategy that spins {@code maxSpins} times before calling {@link Thread#yield()}.
     */
    static WaitStrategy yielding(final int maxSpins) {
        if (maxSpins < 0) {
            throw new IllegalArgumentException("maxSpins must be non-negative: " + maxSpins);
        }
        return retries -> {
            if (retries < maxSpins) {
                Thread.onSpinWait();
                return retries + 1;
            }
            Thread.yield();
            return retries;
        };
    }

    /**
     * Creates a progressive backoff strategy: spins {@code maxSpins} times, yields {@code maxYields} times, then
     * calls {@link LockSupport#parkNanos(long)} doubling from {@code minParkNs} up to {@code maxParkNs}.
     */
    static WaitStrategy backoff(final int maxSpins,
                                final int maxYields,
                                final long minParkNs,
                                final long maxParkNs) {
        if (maxSpins < 0 || maxYields < 0) {
            throw new IllegalArgumentException("maxSpins and maxYields must be non-negative");
        }
        if (minParkNs <= 0 || maxParkNs < minParkNs) {
            throw new IllegalArgumentException("park bounds must satisfy 0 < minParkNs <= maxParkNs");
        }
        final int yieldLimit = Math.addExact(maxSpins, maxYields);
        return retries -> {
            if (retries < maxSpins) {
                Thread.onSpinWait();
                return retries + 1;
            }
            if (retries < yieldLimit) {
                Thread.yield();
                return retries + 1;
            }
            final int parkStep = retries - yieldLimit;
            final long parkNs = parkStep >= 63 ? maxParkNs : Math.min(maxParkNs, safeShiftLeft(minParkNs, parkStep));
            LockSupport.parkNanos(parkNs);
            return parkNs < maxParkNs ? retries + 1 : retries;
        };
    }

    private static long safeShiftLeft(final long value, final int shift) {
        if (shift >= 63 || value > (Long.MAX_VALUE >>> shift)) {
            return Long.MAX_VALUE;
        }
        return value << shift;
    }
}
