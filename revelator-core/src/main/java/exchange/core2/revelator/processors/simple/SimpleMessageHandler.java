package exchange.core2.revelator.processors.simple;

@FunctionalInterface
public interface SimpleMessageHandler {

    /**
     * Handles a single data frame in log order.
     *
     * @param msgSize payload size in longs
     */
    void handleMessage(long[] buffer, // TODO use off-heap memory region
                       int index,
                       int msgSize,
                       long timestamp,
                       long globalOffset,
                       long correlationId,
                       byte msgType);

    /**
     * Handles a single data frame with its 0-based {@code frameOrdinal} (padding and shutdown frames are not counted).
     * Defaults to delegating to {@link #handleMessage(long[], int, int, long, long, long, byte)}.
     */
    default void handleMessage(long[] buffer,
                               int index,
                               int msgSize,
                               long timestamp,
                               long globalOffset,
                               long correlationId,
                               byte msgType,
                               long frameOrdinal) {
        handleMessage(buffer, index, msgSize, timestamp, globalOffset, correlationId, msgType);
    }

    /**
     * Called after one or more messages have been handled and before the processor advances its releasing fence past
     * them (including before mid-batch releases and before {@link #onShutdown()}).
     */
    default void onBatchEnd() {
    }

    default void onShutdown() {
    }

}
