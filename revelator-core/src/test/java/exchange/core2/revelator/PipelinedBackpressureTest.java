package exchange.core2.revelator;

import exchange.core2.revelator.fences.SingleWriterFence;
import exchange.core2.revelator.processors.IFlowProcessorsFactory.ProcessorsChain;
import exchange.core2.revelator.processors.pipelined.PipelinedFlowProcessor;
import exchange.core2.revelator.processors.pipelined.PipelinedFlowSession;
import exchange.core2.revelator.processors.pipelined.PipelinedStageHandler;
import exchange.core2.revelator.processors.simple.SimpleFlowProcessor;
import exchange.core2.revelator.processors.simple.SimpleMessageHandler;
import org.junit.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertTrue;

public class PipelinedBackpressureTest {

    @Test(timeout = 15000)
    public void retryOnYoungerFrameKeepsTheOldestSessionLive() throws Exception {
        for (Revelator.PublicationMode mode : Revelator.PublicationMode.values()) {
            for (WaitStrategy wait : List.of(WaitStrategy.BUSY_SPIN, WaitStrategy.BLOCKING)) {
                var fence = new AtomicReference<SingleWriterFence>();
                var youngerRetries = new AtomicInteger();
                var oldestDone = new AtomicBoolean();
                PipelinedStageHandler<PipelinedFlowSession> first = s -> {
                    if (s.frameOrdinal == 1 && !oldestDone.get()) {
                        youngerRetries.incrementAndGet();
                        return false;
                    }
                    return true;
                };
                PipelinedStageHandler<PipelinedFlowSession> last = s -> {
                    if (s.frameOrdinal == 0) {
                        assertTrue("oldest session released while still in use",
                                fence.get().getAcquire(s.frameStart) <= s.frameStart);
                        if (youngerRetries.get() < 2) return false;
                        oldestDone.set(true);
                    }
                    return true;
                };
                try (Revelator r = Revelator.create(1024, (inbound, config) -> {
                    var pipe = new PipelinedFlowProcessor<>(List.of(first, last), PipelinedFlowSession::new, inbound, config);
                    fence.set(pipe.getReleasingFence());
                    return new ProcessorsChain(List.of(pipe), pipe.getReleasingFence());
                }, Thread::new, mode, FrameLayout.packed(), wait)) {
                    r.start();
                    r.claimSingleMessage(0, 0, 0, (byte) 1);
                    r.publish(r.claimSingleMessage(0, 0, 1, (byte) 1));
                    r.stopAsync(Duration.ofSeconds(2)).get(3, TimeUnit.SECONDS);
                    assertTrue(oldestDone.get());
                }
            }
        }
    }

    @Test(timeout = 30000)
    public void fullWindowPublishesCompletedFramesBeforeDownstreamRetry() throws Exception {
        for (Revelator.PublicationMode mode : Revelator.PublicationMode.values()) {
            for (WaitStrategy wait : List.of(WaitStrategy.BUSY_SPIN, WaitStrategy.BLOCKING)) {
                for (boolean withFlush : List.of(false, true)) {
                    var downstream = new AtomicReference<SingleWriterFence>();
                    var flushed = new AtomicLong(-1);
                    var delivered = new CountDownLatch(100);
                    PipelinedStageHandler<PipelinedFlowSession> barrier = s ->
                            s.frameOrdinal == 0 || downstream.get().getAcquire(s.frameStart) >= s.frameStart;
                    PipelinedStageHandler<PipelinedFlowSession> stage = withFlush ? new PipelinedStageHandler<>() {
                        private long handled = -1;

                        @Override
                        public boolean process(PipelinedFlowSession s) {
                            if (!barrier.process(s)) return false;
                            handled = s.frameOrdinal;
                            return true;
                        }

                        @Override
                        public void onBatchEnd() {
                            flushed.set(handled);
                        }
                    } : barrier;
                    Revelator r = createPipeline(mode, wait, stage, downstream, (b, i, n, t, pos, id, k) -> {
                        assertTrue("released before batch flush", !withFlush || flushed.get() >= id);
                        delivered.countDown();
                    });
                    try {
                        r.start();
                        long end = 0;
                        for (int id = 0; id < 100; id++) {
                            end = r.claimSingleMessage(1, 0, id, (byte) 1) + 1;
                        }
                        r.publish(end);
                        assertTrue("stalled with a full pipeline window", delivered.await(2, TimeUnit.SECONDS));
                        r.stopAsync(Duration.ofSeconds(2)).get(3, TimeUnit.SECONDS);
                    } finally {
                        r.abort(new IllegalStateException("test cleanup"));
                    }
                }
            }
        }
    }

    @Test(timeout = 15000)
    public void retryAfterWrapReleasesPaddingBeforeThePendingFrame() throws Exception {
        for (Revelator.PublicationMode mode : Revelator.PublicationMode.values()) {
            for (WaitStrategy wait : List.of(WaitStrategy.BUSY_SPIN, WaitStrategy.BLOCKING)) {
                var downstream = new AtomicReference<SingleWriterFence>();
                var middleEntered = new CountDownLatch(1);
                var lastPublished = new CountDownLatch(1);
                var delivered = new CountDownLatch(3);
                PipelinedStageHandler<PipelinedFlowSession> stage = s -> {
                    if (s.frameOrdinal == 1) {
                        // Make padding and the first frame of lap 2 visible in the same admission pass.
                        middleEntered.countDown();
                        try {
                            if (!lastPublished.await(2, TimeUnit.SECONDS)) throw new AssertionError("publisher stalled");
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return false;
                        }
                    }
                    return s.frameOrdinal < 2 || downstream.get().getAcquire(s.frameStart) >= s.frameStart;
                };
                Revelator r = createPipeline(mode, wait, stage, downstream,
                        (b, i, n, t, pos, id, k) -> delivered.countDown());
                try {
                    r.start();
                    r.publish(r.claimSingleMessage(396, 0, 0, (byte) 1) + 396);
                    r.publish(r.claimSingleMessage(396, 0, 1, (byte) 1) + 396);
                    assertTrue(middleEntered.await(2, TimeUnit.SECONDS));
                    r.publish(r.claimSingleMessage(296, 0, 2, (byte) 1) + 296);
                    lastPublished.countDown();
                    assertTrue("downstream did not cross padding at 800..1024", delivered.await(2, TimeUnit.SECONDS));
                    r.stopAsync(Duration.ofSeconds(2)).get(3, TimeUnit.SECONDS);
                } finally {
                    lastPublished.countDown();
                    r.abort(new IllegalStateException("test cleanup"));
                }
            }
        }
    }

    private static Revelator createPipeline(Revelator.PublicationMode mode, WaitStrategy wait,
                                            PipelinedStageHandler<PipelinedFlowSession> stage,
                                            AtomicReference<SingleWriterFence> downstream, SimpleMessageHandler consume) {
        return Revelator.create(1024, (inbound, config) -> {
            var pipe = new PipelinedFlowProcessor<>(List.of(stage), PipelinedFlowSession::new, inbound, config);
            var tail = new SimpleFlowProcessor(consume, pipe.getReleasingFence(), config);
            downstream.set(tail.getReleasingFence());
            return new ProcessorsChain(List.of(pipe, tail), tail.getReleasingFence());
        }, Thread::new, mode, FrameLayout.packed(), wait);
    }
}
