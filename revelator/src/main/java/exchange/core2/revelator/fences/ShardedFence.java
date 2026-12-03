package exchange.core2.revelator.fences;

import exchange.core2.revelator.RevelatorConfig;
import exchange.core2.revelator.WaitGate;
import exchange.core2.revelator.WaitStrategy;
import exchange.core2.revelator.processors.IFlowProcessor;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.LockSupport;
import java.util.function.LongToIntFunction;

/**
 * Per-consumer cached view over an array of shard fences, supporting conditional single-shard joins
 * ({@link #awaitForId(long, long)}, {@link #isReadyForId(long, long)}) and global all-shard barriers
 * ({@link #awaitAll(long)}, {@link #isAllReady(long)}).
 * <p>
 * Not thread-safe: each consumer thread must own its own {@code ShardedFence} instance.
 */
public final class ShardedFence {

    public static ShardedFence createFromProcessors(final List<? extends IFlowProcessor> processors,
                                                    final LongToIntFunction shardFunction) {
        return createFromProcessors(processors, shardFunction, WaitStrategy.BUSY_SPIN, null);
    }

    public static ShardedFence createFromProcessors(final List<? extends IFlowProcessor> processors,
                                                    final LongToIntFunction shardFunction,
                                                    final RevelatorConfig config) {
        Objects.requireNonNull(config);
        return createFromProcessors(processors, shardFunction, config.getWaitStrategy(), config.getWaitGate());
    }

    public static ShardedFence createFromProcessors(final List<? extends IFlowProcessor> processors,
                                                    final LongToIntFunction shardFunction,
                                                    final WaitStrategy waitStrategy) {
        return createFromProcessors(processors, shardFunction, waitStrategy, null);
    }

    public static ShardedFence createFromProcessors(final List<? extends IFlowProcessor> processors,
                                                    final LongToIntFunction shardFunction,
                                                    final WaitStrategy waitStrategy,
                                                    final WaitGate waitGate) {
        final IFence[] fences = Objects.requireNonNull(processors).stream()
                .map(IFlowProcessor::getReleasingFence)
                .toArray(IFence[]::new);
        return create(fences, shardFunction, waitStrategy, waitGate);
    }

    public static ShardedFence create(final List<? extends IFence> fences,
                                      final LongToIntFunction shardFunction,
                                      final RevelatorConfig config) {
        Objects.requireNonNull(config);
        return create(fences, shardFunction, config.getWaitStrategy(), config.getWaitGate());
    }

    public static ShardedFence create(final List<? extends IFence> fences,
                                      final LongToIntFunction shardFunction,
                                      final WaitStrategy waitStrategy) {
        return create(fences, shardFunction, waitStrategy, null);
    }

    public static ShardedFence create(final List<? extends IFence> fences,
                                      final LongToIntFunction shardFunction,
                                      final WaitStrategy waitStrategy,
                                      final WaitGate waitGate) {
        return create(Objects.requireNonNull(fences).toArray(IFence[]::new), shardFunction, waitStrategy, waitGate);
    }

    public static ShardedFence create(final IFence[] fences,
                                      final LongToIntFunction shardFunction,
                                      final RevelatorConfig config) {
        Objects.requireNonNull(config);
        return create(fences, shardFunction, config.getWaitStrategy(), config.getWaitGate());
    }

    public static ShardedFence create(final IFence[] fences,
                                      final LongToIntFunction shardFunction,
                                      final WaitStrategy waitStrategy) {
        return create(fences, shardFunction, waitStrategy, null);
    }

    public static ShardedFence create(final IFence[] fences,
                                      final LongToIntFunction shardFunction,
                                      final WaitStrategy waitStrategy,
                                      final WaitGate waitGate) {
        final IFence[] copy = Objects.requireNonNull(fences).clone();
        final long[] lastKnown = new long[copy.length];
        Arrays.fill(lastKnown, -1L);
        return new ShardedFence(copy, shardFunction, lastKnown, waitStrategy, waitGate);
    }

    public ShardedFence(final IFence[] fences,
                        final LongToIntFunction shardFunction,
                        final long[] lastKnown) {
        this(fences, shardFunction, lastKnown, WaitStrategy.BUSY_SPIN, null);
    }

    public ShardedFence(final IFence[] fences,
                        final LongToIntFunction shardFunction,
                        final long[] lastKnown,
                        final WaitStrategy waitStrategy) {
        this(fences, shardFunction, lastKnown, waitStrategy, null);
    }

    public ShardedFence(final IFence[] fences,
                        final LongToIntFunction shardFunction,
                        final long[] lastKnown,
                        final WaitStrategy waitStrategy,
                        final WaitGate waitGate) {
        Objects.requireNonNull(fences);
        Objects.requireNonNull(lastKnown);
        if (fences.length == 0) {
            throw new IllegalArgumentException("fences must not be empty");
        }
        if (lastKnown.length != fences.length) {
            throw new IllegalArgumentException("lastKnown length " + lastKnown.length + " != fences length " + fences.length);
        }
        for (int i = 0; i < fences.length; i++) {
            Objects.requireNonNull(fences[i], "fence at index " + i + " is null");
        }
        this.fences = fences;
        this.shardFunction = Objects.requireNonNull(shardFunction);
        this.lastKnown = lastKnown;
        this.waitStrategy = Objects.requireNonNull(waitStrategy);
        this.waitGate = waitGate;
        this.busySpin = waitStrategy == WaitStrategy.BUSY_SPIN;
        this.blocking = waitStrategy == WaitStrategy.BLOCKING && waitGate != null;
    }

    private final IFence[] fences;

    private final LongToIntFunction shardFunction;

    private final long[] lastKnown;

    private final WaitStrategy waitStrategy;

    private final WaitGate waitGate;

    private final boolean busySpin;

    private final boolean blocking;

    public int shardCount() {
        return fences.length;
    }

    public int shardForId(final long id) {
        return shardFunction.applyAsInt(id);
    }

    public long getForId(final long id) {
        final int fenceId = shardFunction.applyAsInt(id);
        final IFence fence = fences[fenceId];
        final long prev = lastKnown[fenceId];
        final long seq = fence.getAcquire(prev < 0L ? 0L : prev);
        if (seq > prev) {
            lastKnown[fenceId] = seq;
        }
        return seq;
    }

    /**
     * Non-blocking check whether shard {@code shardIndex} has reached {@code requiredPosition}. Avoids acquire reads
     * when the cached progress already covers {@code requiredPosition}.
     */
    public boolean isShardReady(final int shardIndex, final long requiredPosition) {
        final long known = lastKnown[shardIndex];
        if (known >= requiredPosition) {
            return true;
        }
        final long seq = fences[shardIndex].getAcquire(known < 0L ? 0L : known);
        if (seq > known) {
            lastKnown[shardIndex] = seq;
        }
        return seq >= requiredPosition;
    }

    /**
     * Non-blocking check whether the shard owning {@code id} has reached {@code requiredPosition}.
     */
    public boolean isReadyForId(final long id, final long requiredPosition) {
        return isShardReady(shardFunction.applyAsInt(id), requiredPosition);
    }

    /**
     * Non-blocking check whether all shards have reached {@code requiredPosition}.
     */
    public boolean isAllReady(final long requiredPosition) {
        for (int i = 0; i < fences.length; i++) {
            if (!isShardReady(i, requiredPosition)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Waits using this fence's {@link WaitStrategy} until shard {@code shardIndex} reaches at least
     * {@code requiredPosition}, or returns {@code false} if the current thread is interrupted first.
     */
    public boolean awaitShard(final int shardIndex, final long requiredPosition) {
        long known = lastKnown[shardIndex];
        if (known >= requiredPosition) {
            return true;
        }
        final Thread currentThread = Thread.currentThread();
        final IFence fence = fences[shardIndex];
        int retries = 0;
        while (true) {
            final long seq = fence.getAcquire(known < 0L ? 0L : known);
            if (seq >= requiredPosition) {
                lastKnown[shardIndex] = seq;
                return true;
            }
            if (seq > known) {
                known = seq;
            }
            if (currentThread.isInterrupted()) {
                lastKnown[shardIndex] = known;
                return false;
            }
            if (busySpin) {
                Thread.onSpinWait();
            } else if (blocking && retries >= WaitGate.DEFAULT_SPIN_RETRIES + WaitGate.DEFAULT_YIELD_RETRIES) {
                waitGate.enterWait();
                try {
                    if (!currentThread.isInterrupted()) {
                        final long recheck = fence.getAcquire(known < 0L ? 0L : known);
                        if (recheck >= requiredPosition) {
                            lastKnown[shardIndex] = recheck;
                            return true;
                        }
                        if (recheck > known) {
                            known = recheck;
                        }
                        LockSupport.parkNanos(WaitGate.DEFAULT_FALLBACK_PARK_NS);
                    }
                } finally {
                    waitGate.exitWait();
                }
            } else {
                retries = waitStrategy.idle(retries);
            }
        }
    }

    /**
     * Waits until the shard owning {@code id} reaches at least {@code requiredPosition}, or returns {@code false}
     * if interrupted.
     */
    public boolean awaitForId(final long id, final long requiredPosition) {
        return awaitShard(shardFunction.applyAsInt(id), requiredPosition);
    }

    /**
     * Waits until every shard has reached at least {@code requiredPosition}, or returns {@code false} if interrupted.
     */
    public boolean awaitAll(final long requiredPosition) {
        for (int i = 0; i < fences.length; i++) {
            if (!awaitShard(i, requiredPosition)) {
                return false;
            }
        }
        return true;
    }

}
