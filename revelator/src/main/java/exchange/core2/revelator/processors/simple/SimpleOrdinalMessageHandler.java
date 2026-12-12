package exchange.core2.revelator.processors.simple;

import exchange.core2.revelator.Ring;

/**
 * Functional specialization of {@link SimpleMessageHandler} for handlers that need the 0-based {@code frameOrdinal}
 * (for example, to index dense single-writer result columns).
 */
@FunctionalInterface
public interface SimpleOrdinalMessageHandler extends SimpleMessageHandler {

    @Override
    default void handleMessage(Ring buffer,
                               int index,
                               int msgSize,
                               long timestamp,
                               long globalOffset,
                               long correlationId,
                               byte msgType) {
        throw new UnsupportedOperationException("Use handleMessage with frameOrdinal");
    }

    @Override
    void handleMessage(Ring buffer,
                       int index,
                       int msgSize,
                       long timestamp,
                       long globalOffset,
                       long correlationId,
                       byte msgType,
                       long frameOrdinal);
}
