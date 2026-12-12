package exchange.core2.revelator.processors.reordering;

import exchange.core2.revelator.Ring;

/**
 * Handler that may postpone a message: ReorderingFlowProcessor then goes on with later messages whose signatures do
 * not intersect the postponed ones and comes back to it later.
 */
public interface ReorderingMessageHandler {

    /**
     * Ordering keys of the message as a bit set (e.g. one bit chosen by a hash of each account it touches). Two
     * messages whose signatures intersect are always handled in log order; others may be handled in any order.
     * A signature of -1 orders the message against everything.
     */
    long signature(Ring buffer, int index, int msgSize, byte msgType);

    /**
     * A false result must leave no observable effects; the signature stays stable across retries.
     * @return false if the message cannot be handled yet (a dependency is not ready); it will be offered again
     */
    boolean tryHandle(Ring buffer, int index, int msgSize, long timestamp, long globalOffset, long correlationId, byte msgType);

    /**
     * Variant that also receives the 0-based {@code frameOrdinal} assigned in log order (padding and shutdown frames
     * are not counted). Defaults to delegating to {@link #tryHandle(Ring, int, int, long, long, long, byte)}.
     */
    default boolean tryHandle(Ring buffer, int index, int msgSize, long timestamp, long globalOffset,
                              long correlationId, byte msgType, long frameOrdinal) {
        return tryHandle(buffer, index, msgSize, timestamp, globalOffset, correlationId, msgType);
    }

    /**
     * Called after one or more messages have been handled and before the processor publishes progress past them
     * (and before {@link #onShutdown()}).
     */
    default void onBatchEnd() {
    }

    default void onShutdown() {
    }
}
