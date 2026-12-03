package exchange.core2.revelator.processors.simple;

/**
 * Functional specialization of {@link SimpleMessageHandler} for handlers that need the 0-based {@code frameOrdinal}
 * (for example, to index dense single-writer result columns).
 */
@FunctionalInterface
public interface SimpleOrdinalMessageHandler extends SimpleMessageHandler {

    @Override
    default void handleMessage(long[] buffer,
                               int index,
                               int msgSize,
                               long timestamp,
                               long globalOffset,
                               long correlationId,
                               byte msgType) {
        throw new UnsupportedOperationException("Use handleMessage with frameOrdinal");
    }

    @Override
    void handleMessage(long[] buffer,
                       int index,
                       int msgSize,
                       long timestamp,
                       long globalOffset,
                       long correlationId,
                       byte msgType,
                       long frameOrdinal);
}
