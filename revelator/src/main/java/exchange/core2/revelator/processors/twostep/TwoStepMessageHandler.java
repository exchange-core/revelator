package exchange.core2.revelator.processors.twostep;

import exchange.core2.revelator.Ring;

/**
 * Handler for {@link TwoStepFlowProcessor}, which executes two dependent phases (step 1 and step 2) on a single
 * thread with an external downstream stage between them.
 * <p>
 * Before executing step 1 on a frame that starts a new group, the processor publishes step-1 progress up to that frame,
 * drives step 2 through every frame of the preceding group (waiting for the downstream stage), and advances the
 * releasing fence. Step 1 therefore never observes a frame of group {@code g + 1} before step 2 has completed group
 * {@code g}.
 */
public interface TwoStepMessageHandler {

    /**
     * Inspects the incoming frame before step 1 runs and returns {@code true} if step 2 must finish all earlier
     * frames before step 1 processes this frame (for example, when the frame belongs to a new group).
     * <p>
     * Called once per data frame in log order before {@link #handleStep1}.
     */
    boolean isStep2Boundary(Ring buffer,
                            int index,
                            int msgSize,
                            long timestamp,
                            long globalOffset,
                            long correlationId,
                            byte msgType,
                            long frameOrdinal);

    /**
     * Executes step 1 on a data frame.
     *
     * @return {@code true} to publish {@link TwoStepFlowProcessor#getStep1Fence()} immediately after this frame
     * (for example, before a barrier or snapshot command); {@code false} to publish periodically and at batch end
     */
    boolean handleStep1(Ring buffer,
                        int index,
                        int msgSize,
                        long timestamp,
                        long globalOffset,
                        long correlationId,
                        byte msgType,
                        long frameOrdinal);

    /**
     * Executes step 2 on a frame that has already passed step 1 and whose downstream dependency is ready.
     */
    void handleStep2(Ring buffer,
                     int index,
                     int msgSize,
                     long timestamp,
                     long globalOffset,
                     long correlationId,
                     byte msgType,
                     long frameOrdinal);

    /**
     * Called after step 2 finishes draining one or more frames of a group (including the final group during graceful
     * shutdown) and before step 1 proceeds to the next group.
     */
    default void onStep2GroupComplete() {
    }

    /**
     * Called once on graceful shutdown after step 2 has drained the final group, before the releasing fence advances
     * past the shutdown frame.
     */
    default void onShutdown() {
    }
}
