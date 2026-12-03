package exchange.core2.revelator;

import exchange.core2.revelator.fences.IFence;
import exchange.core2.revelator.fences.SingleWriterFence;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public class RevelatorConfig {

    private final int indexMask;
    private final int bufferSize;
    private final long[] buffer;
    private final FrameLayout frameLayout;
    private final WaitStrategy waitStrategy;
    private final WaitGate waitGate;
    private List<IFence> twoStepFencePairs;

    public RevelatorConfig(final int indexMask,
                           final int bufferSize,
                           final long[] buffer) {
        this(indexMask, bufferSize, buffer, FrameLayout.packed(), WaitStrategy.BUSY_SPIN, null);
    }

    public RevelatorConfig(final int indexMask,
                           final int bufferSize,
                           final long[] buffer,
                           final FrameLayout frameLayout) {
        this(indexMask, bufferSize, buffer, frameLayout, WaitStrategy.BUSY_SPIN, null);
    }

    public RevelatorConfig(final int indexMask,
                           final int bufferSize,
                           final long[] buffer,
                           final FrameLayout frameLayout,
                           final WaitStrategy waitStrategy) {
        this(indexMask, bufferSize, buffer, frameLayout, waitStrategy, null);
    }

    public RevelatorConfig(final int indexMask,
                           final int bufferSize,
                           final long[] buffer,
                           final FrameLayout frameLayout,
                           final WaitStrategy waitStrategy,
                           final WaitGate waitGate) {
        this.indexMask = indexMask;
        this.bufferSize = bufferSize;
        this.buffer = Objects.requireNonNull(buffer);
        this.frameLayout = Objects.requireNonNull(frameLayout);
        this.waitStrategy = Objects.requireNonNull(waitStrategy);
        this.waitGate = waitGate;
    }

    public int getIndexMask() {
        return indexMask;
    }

    public int getBufferSize() {
        return bufferSize;
    }

    public long[] getBuffer() {
        return buffer;
    }

    public FrameLayout getFrameLayout() {
        return frameLayout;
    }

    public WaitStrategy getWaitStrategy() {
        return waitStrategy;
    }

    /**
     * Wake-up gate shared by fences of a {@link WaitStrategy#BLOCKING} runtime, or {@code null} for non-blocking
     * wait strategies.
     */
    public WaitGate getWaitGate() {
        return waitGate;
    }

    /**
     * Registers a {@code (step1Fence, step2ReleasingFence)} pair for publisher-side TwoStep deadlock detection.
     * Built-in {@code TwoStepFlowProcessor} registers its fences automatically, so wrapping it in a decorator
     * {@code IFlowProcessor} preserves deadlock detection; custom two-step processors may also call this method
     * during graph assembly. Each cursor must publish the exact completed prefix for its phase.
     *
     * @throws IllegalArgumentException if either fence is not a {@link SingleWriterFence}
     */
    public void registerTwoStepFences(final IFence step1Fence, final IFence step2ReleasingFence) {
        Objects.requireNonNull(step1Fence);
        Objects.requireNonNull(step2ReleasingFence);
        if (!(step1Fence instanceof SingleWriterFence) || !(step2ReleasingFence instanceof SingleWriterFence)) {
            throw new IllegalArgumentException("TwoStep deadlock detection requires exact SingleWriterFence cursors for both steps");
        }
        if (twoStepFencePairs == null) {
            twoStepFencePairs = new ArrayList<>(4);
        }
        twoStepFencePairs.add(step1Fence);
        twoStepFencePairs.add(step2ReleasingFence);
    }

    IFence[] copyTwoStepFencePairs() {
        return twoStepFencePairs == null ? null : twoStepFencePairs.toArray(IFence[]::new);
    }
}
