package exchange.core2.revelator.processors.pipelined;

public interface PipelinedStageHandler<S extends PipelinedFlowSession> {

    /**
     * Process single message
     *
     * @return true if processing succeeded, false to retry later
     */
    boolean process(S messageSession);

    /**
     * Called after this stage has processed one or more messages and before the processor publishes progress past
     * completed frames or idles.
     */
    default void onBatchEnd() {}

    /** Called once after all admitted messages drain on graceful shutdown. */
    default void onShutdown() {}
}
