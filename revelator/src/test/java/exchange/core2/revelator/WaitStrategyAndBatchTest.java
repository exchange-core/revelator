package exchange.core2.revelator;

import exchange.core2.revelator.fences.AggregatingMinFence;
import exchange.core2.revelator.fences.HeaderCommitFence;
import exchange.core2.revelator.fences.IFence;
import exchange.core2.revelator.fences.ShardedFence;
import exchange.core2.revelator.fences.SingleWriterFence;
import exchange.core2.revelator.processors.IFlowProcessor;
import exchange.core2.revelator.processors.IFlowProcessorsFactory;
import exchange.core2.revelator.processors.ProcessorsFactories;
import exchange.core2.revelator.processors.pipelined.PipelinedFlowProcessor;
import exchange.core2.revelator.processors.pipelined.PipelinedFlowSession;
import exchange.core2.revelator.processors.pipelined.PipelinedStageHandler;
import exchange.core2.revelator.processors.reordering.ReorderingFlowProcessor;
import exchange.core2.revelator.processors.reordering.ReorderingMessageHandler;
import exchange.core2.revelator.processors.simple.SimpleFlowProcessor;
import exchange.core2.revelator.processors.simple.SimpleMessageHandler;
import exchange.core2.revelator.processors.simple.SimpleOrdinalMessageHandler;
import org.junit.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class WaitStrategyAndBatchTest {

    @Test(timeout = 10000)
    public void backoffAndYieldingWakeOnSingleMessage() throws Exception {
        for (WaitStrategy strategy : List.of(WaitStrategy.YIELDING, WaitStrategy.BACKOFF, WaitStrategy.BLOCKING)) {
            for (Revelator.PublicationMode mode : Revelator.PublicationMode.values()) {
                CountDownLatch seen = new CountDownLatch(1);
                AtomicLong received = new AtomicLong(-1);
                try (Revelator r = Revelator.create(
                        1024,
                        ProcessorsFactories.single((SimpleOrdinalMessageHandler) (b, i, n, t, p, id, k, ord) -> {
                            assertEquals(0L, ord);
                            received.set(b.get(i));
                            seen.countDown();
                        }),
                        Thread::new,
                        mode,
                        FrameLayout.packed(),
                        strategy)) {
                    r.start();
                    // Let consumer spin -> yield -> park while ring is idle
                    Thread.sleep(30);
                    long p = r.claimSingleMessage(1, 0, 1, (byte) 1);
                    r.writeLongData(p, 0, 42L);
                    r.publish(p + 1);
                    assertTrue("consumer did not wake up under " + mode, seen.await(2, TimeUnit.SECONDS));
                }
                assertEquals(42L, received.get());
            }
        }
    }

    @Test(timeout = 10000)
    public void backoffFullRingShutdownAndFailureUnblockProducer() throws Exception {
        // 1. Full ring shutdown respects deadline even with a slow custom backoff strategy
        WaitStrategy slowBackoff = WaitStrategy.backoff(2, 2, 100_000L, 500_000_000L);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Revelator r1 = Revelator.create(
                1024,
                ProcessorsFactories.single((b, i, n, t, p, id, k) -> {
                    entered.countDown();
                    while (release.getCount() != 0) {
                        try {
                            release.await();
                        } catch (InterruptedException ignored) {
                        }
                    }
                }),
                job -> {
                    Thread t = new Thread(job);
                    t.setDaemon(true);
                    return t;
                },
                Revelator.PublicationMode.CURSOR,
                FrameLayout.packed(),
                slowBackoff,
                slowBackoff);
        r1.start();
        long p = r1.claimSingleMessage(1012, 0, 0, (byte) 1);
        r1.publish(p + 1012);
        assertTrue(entered.await(1, TimeUnit.SECONDS));
        p = r1.claimSingleMessage(0, 0, 0, (byte) 1);
        r1.publish(p);
        p = r1.claimSingleMessage(0, 0, 0, (byte) 1);
        r1.publish(p);
        long startNs = System.nanoTime();
        CompletableFuture<Void> stopped = r1.stopAsync(Duration.ofMillis(100));
        try {
            stopped.get(2, TimeUnit.SECONDS);
            fail("expected timeout failure");
        } catch (ExecutionException expected) {
        } finally {
            release.countDown();
        }
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
        assertTrue("shutdown overshot deadline: " + elapsedMs + "ms", elapsedMs < 1000);
        assertEquals(Revelator.State.FAILED, r1.state());

        // 2. Consumer failure unblocks producer waiting in awaitSpace under WaitStrategy.BACKOFF
        CountDownLatch consumerBlocked = new CountDownLatch(1);
        CountDownLatch failNow = new CountDownLatch(1);
        Revelator r2 = Revelator.create(
                1024,
                ProcessorsFactories.single((b, i, n, t, pos, id, k) -> {
                    consumerBlocked.countDown();
                    try {
                        failNow.await(2, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        return;
                    }
                    throw new IllegalStateException("boom");
                }),
                Thread::new,
                Revelator.PublicationMode.CURSOR,
                FrameLayout.packed(),
                WaitStrategy.BLOCKING,
                WaitStrategy.BLOCKING);
        r2.start();
        p = r2.claimSingleMessage(1012, 0, 0, (byte) 1);
        r2.publish(p + 1012);
        assertTrue(consumerBlocked.await(1, TimeUnit.SECONDS));

        AtomicReference<Throwable> producerError = new AtomicReference<>();
        CountDownLatch producerDone = new CountDownLatch(1);
        Thread producer = new Thread(() -> {
            try {
                // This blocks in awaitSpace because consumer hasn't released the 1016-long frame
                r2.claimSingleMessage(100, 0, 1, (byte) 1);
            } catch (Throwable t) {
                producerError.set(t);
            } finally {
                producerDone.countDown();
            }
        });
        producer.start();
        Thread.sleep(30);
        failNow.countDown();
        assertTrue(producerDone.await(2, TimeUnit.SECONDS));
        assertTrue("expected IllegalStateException, got " + producerError.get(),
                producerError.get() instanceof IllegalStateException);
        assertEquals(Revelator.State.FAILED, r2.state());
    }

    @Test(timeout = 5000)
    public void terminationFutureSignalsNormalAndFailedOutcomes() throws Exception {
        // Normal close
        Revelator ok = Revelator.create(1024, ProcessorsFactories.single((b, i, n, t, p, id, k) -> {}),
                Thread::new, WaitStrategy.BACKOFF);
        CompletableFuture<Void> f1 = ok.terminationFuture();
        assertFalse(f1.isDone());
        // Mutating caller's copy does not complete the runtime
        f1.complete(null);
        CompletableFuture<Void> f2 = ok.terminationFuture();
        assertFalse(f2.isDone());
        ok.start();
        long p = ok.claimSingleMessage(1, 0, 0, (byte) 1);
        ok.publish(p + 1);
        ok.close();
        f2.get(1, TimeUnit.SECONDS);
        assertEquals(Revelator.State.TERMINATED, ok.state());

        // Failure while RUNNING (without calling stopAsync)
        Revelator bad = Revelator.create(1024, ProcessorsFactories.single((b, i, n, t, pos, id, k) -> {
            throw new IllegalArgumentException("handler crash");
        }), Thread::new, WaitStrategy.BACKOFF);
        CompletableFuture<Void> term = bad.terminationFuture();
        bad.start();
        long p2 = bad.claimSingleMessage(0, 0, 0, (byte) 1);
        bad.publish(p2);
        try {
            term.get(2, TimeUnit.SECONDS);
            fail("expected exceptional completion");
        } catch (ExecutionException expected) {
            assertNotNull(expected.getCause());
        }
        assertEquals(Revelator.State.FAILED, bad.state());
    }

    @Test(timeout = 10000)
    public void onBatchEndFlushesBeforeReleasingFenceAdvances() {
        for (Revelator.PublicationMode mode : Revelator.PublicationMode.values()) {
            for (int releaseEvery : new int[]{64, Integer.MAX_VALUE}) {
                AtomicLong pendingMaxOrdinal = new AtomicLong(-1);
                AtomicLong flushedMaxOrdinal = new AtomicLong(-1);
                AtomicInteger batchEnds = new AtomicInteger();
                AtomicBoolean journalShutdownDone = new AtomicBoolean();
                AtomicBoolean downstreamSawJournalShutdown = new AtomicBoolean();
                AtomicLong downstreamCount = new AtomicLong();

                SimpleMessageHandler journal = new SimpleOrdinalMessageHandler() {
                    @Override
                    public void handleMessage(Ring buffer, int index, int msgSize, long timestamp,
                                              long globalOffset, long correlationId, byte msgType, long frameOrdinal) {
                        assertEquals(frameOrdinal, buffer.get(index));
                        pendingMaxOrdinal.set(frameOrdinal);
                    }

                    @Override
                    public void onBatchEnd() {
                        flushedMaxOrdinal.set(pendingMaxOrdinal.get());
                        batchEnds.incrementAndGet();
                    }

                    @Override
                    public void onShutdown() {
                        assertEquals(pendingMaxOrdinal.get(), flushedMaxOrdinal.get());
                        journalShutdownDone.set(true);
                    }
                };

                SimpleMessageHandler downstream = new SimpleOrdinalMessageHandler() {
                    @Override
                    public void handleMessage(Ring buffer, int index, int msgSize, long timestamp,
                                              long globalOffset, long correlationId, byte msgType, long frameOrdinal) {
                        long flushed = flushedMaxOrdinal.get();
                        assertTrue("downstream saw ordinal " + frameOrdinal + " before journal flush " + flushed,
                                flushed >= frameOrdinal);
                        downstreamCount.incrementAndGet();
                    }

                    @Override
                    public void onShutdown() {
                        downstreamSawJournalShutdown.set(journalShutdownDone.get());
                    }
                };

                try (Revelator r = Revelator.create(1024, (inbound, config) -> {
                    SimpleFlowProcessor j = new SimpleFlowProcessor(journal, inbound, config, releaseEvery);
                    SimpleFlowProcessor e = new SimpleFlowProcessor(downstream, j.getReleasingFence(), config);
                    return new IFlowProcessorsFactory.ProcessorsChain(List.of(j, e), e.getReleasingFence());
                }, Thread::new, mode, FrameLayout.packed(), WaitStrategy.BACKOFF)) {
                    r.start();
                    int total = 2000;
                    for (int n = 0; n < total; ) {
                        int batch = Math.min(1 + (n % 13), total - n);
                        long end = 0;
                        for (int b = 0; b < batch; b++) {
                            int size = 1 + ((n + b) % 7);
                            long pos = r.claimSingleMessage(size, 0, n + b, (byte) 1);
                            r.writeLongData(pos, 0, n + b);
                            end = pos + size;
                        }
                        r.publish(end);
                        n += batch;
                    }
                }
                assertEquals(2000L, downstreamCount.get());
                assertEquals(1999L, flushedMaxOrdinal.get());
                assertTrue(batchEnds.get() > 0);
                assertTrue("journal onShutdown must complete before downstream observes poison pill",
                        downstreamSawJournalShutdown.get());
            }
        }
    }

    @Test(timeout = 5000)
    public void onBatchEndFailureDoesNotAdvanceReleasingFence() throws Exception {
        AtomicReference<SingleWriterFence> fenceRef = new AtomicReference<>();
        SimpleMessageHandler failingFlusher = new SimpleMessageHandler() {
            @Override
            public void handleMessage(Ring buffer, int index, int msgSize, long timestamp,
                                      long globalOffset, long correlationId, byte msgType) {
            }

            @Override
            public void onBatchEnd() {
                throw new IllegalStateException("disk full");
            }
        };
        Revelator r = Revelator.create(1024, (inbound, config) -> {
            SimpleFlowProcessor p = new SimpleFlowProcessor(failingFlusher, inbound, config);
            fenceRef.set(p.getReleasingFence());
            return new IFlowProcessorsFactory.ProcessorsChain(List.of(p), p.getReleasingFence());
        }, Thread::new, WaitStrategy.BACKOFF);
        CompletableFuture<Void> term = r.terminationFuture();
        r.start();
        long pos = r.claimSingleMessage(1, 0, 1, (byte) 1);
        r.publish(pos + 1);
        try {
            term.get(2, TimeUnit.SECONDS);
            fail("expected failure");
        } catch (ExecutionException expected) {
        }
        assertEquals(Revelator.State.FAILED, r.state());
        assertEquals(-1L, fenceRef.get().getVolatile());
    }

    @Test(timeout = 10000)
    public void pipelinedBatchEndAndFrameOrdinal() {
        AtomicLong flushedOrdinal = new AtomicLong(-1);
        AtomicInteger flushes = new AtomicInteger();
        AtomicLong downstreamChecked = new AtomicLong();

        try (Revelator r = Revelator.create(1024, (inbound, config) -> {
            AtomicLong stagedMax = new AtomicLong(-1);
            PipelinedStageHandler<PipelinedFlowSession> s1 = session -> {
                assertEquals(config.getBuffer().get(session.bufferIndex), session.frameOrdinal);
                return true;
            };
            PipelinedStageHandler<PipelinedFlowSession> s2 = new PipelinedStageHandler<>() {
                @Override
                public boolean process(PipelinedFlowSession session) {
                    stagedMax.set(session.frameOrdinal);
                    return true;
                }

                @Override
                public void onBatchEnd() {
                    flushedOrdinal.set(stagedMax.get());
                    flushes.incrementAndGet();
                }
            };
            PipelinedFlowProcessor<PipelinedFlowSession> pipe =
                    new PipelinedFlowProcessor<>(List.of(s1, s2), PipelinedFlowSession::new, inbound, config);
            SimpleFlowProcessor downstream = new SimpleFlowProcessor(
                    (SimpleOrdinalMessageHandler) (b, i, n, t, p, id, k, ord) -> {
                        assertTrue("downstream saw " + ord + " before pipeline batch end " + flushedOrdinal.get(),
                                flushedOrdinal.get() >= ord);
                        downstreamChecked.incrementAndGet();
                    },
                    pipe.getReleasingFence(),
                    config);
            return new IFlowProcessorsFactory.ProcessorsChain(List.of(pipe, downstream), downstream.getReleasingFence());
        }, Thread::new, WaitStrategy.BACKOFF)) {
            r.start();
            for (int i = 0; i < 1500; i++) {
                int size = 1 + (i % 19);
                long p = r.claimSingleMessage(size, 0, i, (byte) 1);
                r.writeLongData(p, 0, i);
                r.publish(p + size);
            }
        }
        assertEquals(1500L, downstreamChecked.get());
        assertEquals(1499L, flushedOrdinal.get());
        assertTrue(flushes.get() > 0);
    }

    @Test(timeout = 5000)
    public void reorderingPreservesFrameOrdinalAcrossPostponeAndBackoff() throws Exception {
        AtomicBoolean releaseFirst = new AtomicBoolean();
        CountDownLatch secondHandled = new CountDownLatch(1);
        List<Long> observedOrdinals = new ArrayList<>();
        ReorderingMessageHandler handler = new ReorderingMessageHandler() {
            @Override
            public long signature(Ring buffer, int index, int msgSize, byte msgType) {
                return 1L << (buffer.get(index) & 63);
            }

            @Override
            public boolean tryHandle(Ring buffer, int index, int msgSize, long timestamp,
                                     long globalOffset, long correlationId, byte msgType) {
                throw new AssertionError("expected 8-arg tryHandle");
            }

            @Override
            public boolean tryHandle(Ring buffer, int index, int msgSize, long timestamp,
                                     long globalOffset, long correlationId, byte msgType, long frameOrdinal) {
                long value = buffer.get(index);
                assertEquals(value, frameOrdinal);
                if (frameOrdinal == 0 && !releaseFirst.get()) {
                    return false;
                }
                observedOrdinals.add(frameOrdinal);
                if (frameOrdinal == 1) {
                    secondHandled.countDown();
                }
                return true;
            }
        };

        try (Revelator r = Revelator.create(1024, (inbound, config) -> {
            ReorderingFlowProcessor proc = new ReorderingFlowProcessor(handler, inbound, config, 16);
            return new IFlowProcessorsFactory.ProcessorsChain(List.of(proc), proc.getReleasingFence());
        }, Thread::new, WaitStrategy.BACKOFF)) {
            r.start();
            for (int i = 0; i < 3; i++) {
                long p = r.claimSingleMessage(1, 0, i, (byte) 1);
                r.writeLongData(p, 0, i);
                r.publish(p + 1);
            }
            assertTrue(secondHandled.await(2, TimeUnit.SECONDS));
            releaseFirst.set(true);
        }
        assertEquals(List.of(1L, 2L, 0L), observedOrdinals);
    }

    @Test(timeout = 10000)
    public void writeLongDataArrayCopyAcrossWrap() {
        long[] src = new long[32];
        for (int i = 0; i < src.length; i++) {
            src[i] = 10_000L + i;
        }
        AtomicLong checked = new AtomicLong();
        try (Revelator r = Revelator.create(1024, ProcessorsFactories.single((b, i, n, t, p, id, k) -> {
            assertEquals(16, n);
            for (int j = 0; j < n; j++) {
                assertEquals(10_000L + 5 + j, b.get(i + j));
            }
            checked.incrementAndGet();
        }), Thread::new, WaitStrategy.BACKOFF)) {
            r.start();
            for (int m = 0; m < 500; m++) {
                long pos = r.claimSingleMessage(16, 0, m, (byte) 1);
                r.writeLongData(pos, 0, src, 5, 16);
                r.publish(pos + 16);
            }
        }
        assertEquals(500L, checked.get());
    }

    @Test(timeout = 10000)
    public void blockingWaitWakesMultiStageChainPromptly() throws Exception {
        for (Revelator.PublicationMode mode : Revelator.PublicationMode.values()) {
            AtomicReference<CountDownLatch> stepLatch = new AtomicReference<>();
            AtomicLong lastSeen = new AtomicLong(-1);
            try (Revelator r = Revelator.create(
                    1024,
                    ProcessorsFactories.chain(List.of(
                            (b, i, n, t, p, id, k) -> {},
                            (b, i, n, t, p, id, k) -> {},
                            (b, i, n, t, p, id, k) -> {},
                            (b, i, n, t, p, id, k) -> {
                                lastSeen.set(b.get(i));
                                CountDownLatch latch = stepLatch.get();
                                if (latch != null) {
                                    latch.countDown();
                                }
                            })),
                    Thread::new,
                    mode,
                    FrameLayout.packed(),
                    WaitStrategy.BLOCKING)) {
                r.start();
                // Wait so all 4 stages park on WaitGate
                Thread.sleep(30);
                long totalNs = 0;
                int probes = 10;
                for (int i = 0; i < probes; i++) {
                    CountDownLatch done = new CountDownLatch(1);
                    stepLatch.set(done);
                    long t0 = System.nanoTime();
                    long p = r.claimSingleMessage(1, 0, i, (byte) 1);
                    r.writeLongData(p, 0, i);
                    r.publish(p + 1);
                    assertTrue("4-stage BLOCKING chain did not wake for msg " + i, done.await(2, TimeUnit.SECONDS));
                    totalNs += System.nanoTime() - t0;
                    assertEquals(i, lastSeen.get());
                    // Let stages re-park before next probe
                    Thread.sleep(5);
                }
                // With 10ms fallback park per stage (40ms/msg = 400ms total), signal-driven wake-up must stay well below 200ms
                assertTrue("4-stage wake-up took too long (" + TimeUnit.NANOSECONDS.toMillis(totalNs) + " ms)",
                        totalNs < TimeUnit.MILLISECONDS.toNanos(200));
            }
        }
    }

    @Test(timeout = 10000)
    public void abortedConditionalJoinDoesNotAdvanceFenceOrProcessNextMessage() throws Exception {
        for (Revelator.PublicationMode mode : Revelator.PublicationMode.values()) {
            CountDownLatch shardBlocked = new CountDownLatch(1);
            CountDownLatch joinWaiting = new CountDownLatch(1);
            AtomicInteger joinInvocations = new AtomicInteger();
            AtomicInteger joinCompleted = new AtomicInteger();
            AtomicInteger joinBatchEnds = new AtomicInteger();
            AtomicReference<SingleWriterFence> joinFenceRef = new AtomicReference<>();

            Revelator r = Revelator.create(1024, (inbound, config) -> {
                SimpleFlowProcessor shard = new SimpleFlowProcessor((b, i, n, t, pos, id, k) -> {
                    shardBlocked.countDown();
                    try {
                        Thread.sleep(60_000);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }, inbound, config);

                ShardedFence shardedFence = ShardedFence.createFromProcessors(List.of(shard), id -> 0, config);
                SimpleMessageHandler joinHandler = new SimpleOrdinalMessageHandler() {
                    @Override
                    public void handleMessage(Ring b, int i, int n, long t, long pos, long id, byte k, long ord) {
                        joinInvocations.incrementAndGet();
                        joinWaiting.countDown();
                        if (!shardedFence.awaitForId(id, pos + Revelator.MSG_HEADER_SIZE + n)) {
                            return;
                        }
                        joinCompleted.incrementAndGet();
                    }

                    @Override
                    public void onBatchEnd() {
                        joinBatchEnds.incrementAndGet();
                    }
                };
                SimpleFlowProcessor join = new SimpleFlowProcessor(joinHandler, inbound, config);
                joinFenceRef.set(join.getReleasingFence());
                return new IFlowProcessorsFactory.ProcessorsChain(
                        List.of(shard, join),
                        new AggregatingMinFence(new IFence[]{shard.getReleasingFence(), join.getReleasingFence()}));
            }, Thread::new, mode, FrameLayout.packed(), WaitStrategy.BLOCKING);

            CompletableFuture<Void> term = r.terminationFuture();
            r.start();
            // Publish two commands in one batch
            long p0 = r.claimSingleMessage(1, 0, 0, (byte) 1);
            r.writeLongData(p0, 0, 100L);
            long p1 = r.claimSingleMessage(1, 0, 1, (byte) 1);
            r.writeLongData(p1, 0, 200L);
            r.publish(p1 + 1);

            assertTrue(shardBlocked.await(1, TimeUnit.SECONDS));
            assertTrue(joinWaiting.await(1, TimeUnit.SECONDS));
            Thread.sleep(20);
            r.abort(new RuntimeException("forced abort"));
            try {
                term.get(2, TimeUnit.SECONDS);
                fail("expected failure");
            } catch (ExecutionException expected) {
            }
            // Give workers a brief moment to finish unwinding after interrupt
            Thread.sleep(30);
            assertEquals(Revelator.State.FAILED, r.state());
            assertEquals("join must not process second message after abort", 1, joinInvocations.get());
            assertEquals("zero messages were completed", 0, joinCompleted.get());
            assertEquals("onBatchEnd must not run after interrupted handler", 0, joinBatchEnds.get());
            assertEquals("releasing fence must stay at -1", -1L, joinFenceRef.get().getVolatile());
        }
    }

    @Test(timeout = 5000)
    public void reorderingBatchEndRunsBeforeFenceRelease() {
        AtomicInteger batchEnds = new AtomicInteger();
        AtomicLong flushed = new AtomicLong(-1);
        AtomicLong downstreamSeen = new AtomicLong();

        try (Revelator r = Revelator.create(1024, (inbound, config) -> {
            AtomicLong maxHandled = new AtomicLong(-1);
            ReorderingMessageHandler h = new ReorderingMessageHandler() {
                @Override
                public long signature(Ring b, int i, int n, byte type) {
                    return 1L << (b.get(i) & 63);
                }

                @Override
                public boolean tryHandle(Ring b, int i, int n, long t, long pos, long id, byte type) {
                    maxHandled.set(Math.max(maxHandled.get(), b.get(i)));
                    return true;
                }

                @Override
                public void onBatchEnd() {
                    flushed.set(maxHandled.get());
                    batchEnds.incrementAndGet();
                }
            };
            ReorderingFlowProcessor re = new ReorderingFlowProcessor(h, inbound, config, 16);
            SimpleFlowProcessor down = new SimpleFlowProcessor((b, i, n, t, pos, id, k) -> {
                assertTrue(flushed.get() >= b.get(i));
                downstreamSeen.incrementAndGet();
            }, re.getReleasingFence(), config);
            return new IFlowProcessorsFactory.ProcessorsChain(List.of(re, down), down.getReleasingFence());
        }, Thread::new, WaitStrategy.BLOCKING)) {
            r.start();
            for (int i = 0; i < 200; i++) {
                long p = r.claimSingleMessage(1, 0, i, (byte) 1);
                r.writeLongData(p, 0, i);
                r.publish(p + 1);
            }
        }
        assertEquals(200L, downstreamSeen.get());
        assertTrue(batchEnds.get() > 0);
    }

    @Test(timeout = 10000)
    public void interruptedOnBatchEndDoesNotInvokeShutdownOrAdvanceFence() throws Exception {
        for (Revelator.PublicationMode mode : Revelator.PublicationMode.values()) {
            CountDownLatch inFlush = new CountDownLatch(1);
            AtomicBoolean flushed = new AtomicBoolean(false);
            AtomicInteger shutdownCalls = new AtomicInteger();
            AtomicReference<SingleWriterFence> fenceRef = new AtomicReference<>();

            SimpleMessageHandler journal = new SimpleMessageHandler() {
                @Override
                public void handleMessage(Ring b, int i, int n, long t, long pos, long id, byte k) {
                }

                @Override
                public void onBatchEnd() {
                    inFlush.countDown();
                    try {
                        Thread.sleep(60_000);
                        flushed.set(true);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }

                @Override
                public void onShutdown() {
                    shutdownCalls.incrementAndGet();
                }
            };

            Revelator r = Revelator.create(1024, (inbound, config) -> {
                SimpleFlowProcessor proc = new SimpleFlowProcessor(journal, inbound, config);
                fenceRef.set(proc.getReleasingFence());
                return new IFlowProcessorsFactory.ProcessorsChain(List.of(proc), proc.getReleasingFence());
            }, Thread::new, mode, FrameLayout.packed(), WaitStrategy.BLOCKING);

            CompletableFuture<Void> term = r.terminationFuture();
            r.start();
            long p = r.claimSingleMessage(1, 0, 1, (byte) 1);
            r.writeLongData(p, 0, 7L);
            r.publish(p + 1);

            assertTrue(inFlush.await(2, TimeUnit.SECONDS));
            r.abort(new RuntimeException("interrupt during flush"));
            try {
                term.get(2, TimeUnit.SECONDS);
                fail("expected failure");
            } catch (ExecutionException expected) {
            }
            Thread.sleep(30);
            assertEquals(Revelator.State.FAILED, r.state());
            assertFalse(flushed.get());
            assertEquals("onShutdown must not run after interrupted onBatchEnd", 0, shutdownCalls.get());
            assertEquals("releasingFence must not advance after interrupted onBatchEnd",
                    -1L, fenceRef.get().getVolatile());
        }
    }

    @Test(timeout = 5000)
    public void positionalReleasingFenceTerminatesCleanlyOnShutdown() {
        try (Revelator r = Revelator.create(1024, (inbound, config) -> {
            // Positional HeaderCommitFence used as releasingFence (expects frame start, not poisonEnd - 1)
            SimpleFlowProcessor proc = new SimpleFlowProcessor((b, i, n, t, pos, id, k) -> {}, inbound, config);
            HeaderCommitFence positional = (HeaderCommitFence) inbound;
            return new IFlowProcessorsFactory.ProcessorsChain(List.of(proc), positional);
        }, Thread::new, Revelator.PublicationMode.HEADER_COMMIT, FrameLayout.packed(), WaitStrategy.BLOCKING)) {
            r.start();
            long p = r.claimSingleMessage(1, 0, 0, (byte) 1);
            r.publish(p + 1);
        }
    }

    @Test(timeout = 10000)
    public void pipelinedSupportsMoreThan64StagesWithAndWithoutBatchEnd() {
        for (boolean withBatchEnd : new boolean[]{false, true}) {
            final int stagesCount = 65;
            AtomicInteger lastStageProcessed = new AtomicInteger();
            AtomicInteger lastStageFlushes = new AtomicInteger();

            List<PipelinedStageHandler<PipelinedFlowSession>> stages = new ArrayList<>(stagesCount);
            for (int s = 0; s < stagesCount - 1; s++) {
                stages.add(session -> true);
            }
            if (withBatchEnd) {
                stages.add(new PipelinedStageHandler<>() {
                    @Override
                    public boolean process(PipelinedFlowSession session) {
                        lastStageProcessed.incrementAndGet();
                        return true;
                    }

                    @Override
                    public void onBatchEnd() {
                        lastStageFlushes.incrementAndGet();
                    }
                });
            } else {
                stages.add(session -> {
                    lastStageProcessed.incrementAndGet();
                    return true;
                });
            }

            try (Revelator r = Revelator.create(1024, (inbound, config) -> {
                PipelinedFlowProcessor<PipelinedFlowSession> pipe =
                        new PipelinedFlowProcessor<>(stages, PipelinedFlowSession::new, inbound, config);
                return new IFlowProcessorsFactory.ProcessorsChain(List.of(pipe), pipe.getReleasingFence());
            }, Thread::new, WaitStrategy.BLOCKING)) {
                r.start();
                for (int i = 0; i < 50; i++) {
                    long p = r.claimSingleMessage(1, 0, i, (byte) 1);
                    r.publish(p + 1);
                }
            }
            assertEquals(50, lastStageProcessed.get());
            if (withBatchEnd) {
                assertTrue(lastStageFlushes.get() > 0);
            }
        }
    }

    @Test(timeout = 10000)
    public void reorderingFlushesOnBatchEndBeforeWaitingOnShutdownOrFullQueue() {
        for (Revelator.PublicationMode mode : Revelator.PublicationMode.values()) {
            // 1. Frame 0 buffered, Frame 1 waits for Frame 0's flush, immediately followed by shutdown (POISON_PILL)
            AtomicBoolean flushed0 = new AtomicBoolean();
            AtomicInteger handled = new AtomicInteger();
            try (Revelator r = Revelator.create(1024, (inbound, config) -> {
                AtomicBoolean buffered0 = new AtomicBoolean();
                ReorderingMessageHandler h = new ReorderingMessageHandler() {
                    @Override
                    public long signature(Ring b, int i, int n, byte type) {
                        return 1L << (b.get(i) & 63);
                    }

                    @Override
                    public boolean tryHandle(Ring b, int i, int n, long t, long pos, long id, byte type) {
                        long v = b.get(i);
                        if (v == 0L) {
                            buffered0.set(true);
                            handled.incrementAndGet();
                            return true;
                        }
                        if (!flushed0.get()) {
                            return false;
                        }
                        handled.incrementAndGet();
                        return true;
                    }

                    @Override
                    public void onBatchEnd() {
                        if (buffered0.get()) {
                            flushed0.set(true);
                        }
                    }
                };
                ReorderingFlowProcessor re = new ReorderingFlowProcessor(h, inbound, config, 1);
                return new IFlowProcessorsFactory.ProcessorsChain(List.of(re), re.getReleasingFence());
            }, Thread::new, mode, FrameLayout.packed(), WaitStrategy.BLOCKING)) {
                r.start();
                long p0 = r.claimSingleMessage(1, 0, 0, (byte) 1);
                r.writeLongData(p0, 0, 0L);
                long p1 = r.claimSingleMessage(1, 0, 1, (byte) 1);
                r.writeLongData(p1, 0, 1L);
                // Publish both + close immediately so POISON_PILL arrives while frame 1 is postponed
                r.publish(p1 + 1);
            }
            assertTrue(flushed0.get());
            assertEquals(2, handled.get());

            // 2. Full postponed queue (maxPostponed=1) with frame 2 waiting behind postponed frame 1
            AtomicBoolean flushedFull = new AtomicBoolean();
            AtomicInteger handledFull = new AtomicInteger();
            try (Revelator r = Revelator.create(1024, (inbound, config) -> {
                AtomicBoolean buffered0 = new AtomicBoolean();
                ReorderingMessageHandler h = new ReorderingMessageHandler() {
                    @Override
                    public long signature(Ring b, int i, int n, byte type) {
                        return 1L << (b.get(i) & 63);
                    }

                    @Override
                    public boolean tryHandle(Ring b, int i, int n, long t, long pos, long id, byte type) {
                        long v = b.get(i);
                        if (v == 0L) {
                            buffered0.set(true);
                            handledFull.incrementAndGet();
                            return true;
                        }
                        if (!flushedFull.get()) {
                            return false;
                        }
                        handledFull.incrementAndGet();
                        return true;
                    }

                    @Override
                    public void onBatchEnd() {
                        if (buffered0.get()) {
                            flushedFull.set(true);
                        }
                    }
                };
                ReorderingFlowProcessor re = new ReorderingFlowProcessor(h, inbound, config, 1);
                return new IFlowProcessorsFactory.ProcessorsChain(List.of(re), re.getReleasingFence());
            }, Thread::new, mode, FrameLayout.packed(), WaitStrategy.BLOCKING)) {
                r.start();
                long p0 = r.claimSingleMessage(1, 0, 0, (byte) 1);
                r.writeLongData(p0, 0, 0L);
                long p1 = r.claimSingleMessage(1, 0, 1, (byte) 1);
                r.writeLongData(p1, 0, 1L);
                long p2 = r.claimSingleMessage(1, 0, 2, (byte) 1);
                r.writeLongData(p2, 0, 2L);
                r.publish(p2 + 1);
            }
            assertTrue(flushedFull.get());
            assertEquals(3, handledFull.get());
        }
    }

    @Test(timeout = 5000)
    public void pipelinedBusySpinAbortDoesNotInvokeNextStage() throws Exception {
        CountDownLatch stage0BlockingOnSecond = new CountDownLatch(1);
        AtomicInteger stage1Calls = new AtomicInteger();
        AtomicReference<SingleWriterFence> fenceRef = new AtomicReference<>();

        Revelator r = Revelator.create(1024, (inbound, config) -> {
            PipelinedStageHandler<PipelinedFlowSession> stage0 = session -> {
                if (session.frameOrdinal == 0) {
                    return true;
                }
                stage0BlockingOnSecond.countDown();
                try {
                    Thread.sleep(60_000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return false;
            };
            PipelinedStageHandler<PipelinedFlowSession> stage1 = session -> {
                if (session.frameOrdinal == 0 && stage0BlockingOnSecond.getCount() > 0) {
                    // Wait until stage0 reaches frame 1 on the next turn
                    return false;
                }
                stage1Calls.incrementAndGet();
                return true;
            };
            PipelinedFlowProcessor<PipelinedFlowSession> pipe =
                    new PipelinedFlowProcessor<>(List.of(stage0, stage1), PipelinedFlowSession::new, inbound, config);
            fenceRef.set(pipe.getReleasingFence());
            return new IFlowProcessorsFactory.ProcessorsChain(List.of(pipe), pipe.getReleasingFence());
        }, Thread::new, WaitStrategy.BUSY_SPIN);

        CompletableFuture<Void> term = r.terminationFuture();
        r.start();
        long p0 = r.claimSingleMessage(1, 0, 0, (byte) 1);
        long p1 = r.claimSingleMessage(1, 0, 1, (byte) 1);
        r.publish(p1 + 1);

        assertTrue(stage0BlockingOnSecond.await(2, TimeUnit.SECONDS));
        r.abort(new RuntimeException("abort during stage0"));
        try {
            term.get(2, TimeUnit.SECONDS);
            fail("expected failure");
        } catch (ExecutionException expected) {
        }
        Thread.sleep(30);
        assertEquals(Revelator.State.FAILED, r.state());
        assertEquals("stage1 must not run after stage0 was interrupted", 0, stage1Calls.get());
        assertEquals(-1L, fenceRef.get().getVolatile());
    }

    @Test(timeout = 10000)
    public void pipelinedReleasesWrapPaddingForLargeNextFrame() throws Exception {
        for (WaitStrategy strategy : List.of(WaitStrategy.BUSY_SPIN, WaitStrategy.BLOCKING)) {
            CountDownLatch firstDone = new CountDownLatch(1);
            AtomicInteger processed = new AtomicInteger();
            try (Revelator r = Revelator.create(1024, (inbound, config) -> {
                PipelinedStageHandler<PipelinedFlowSession> stage = session -> {
                    processed.incrementAndGet();
                    if (session.frameOrdinal == 0) {
                        firstDone.countDown();
                    }
                    return true;
                };
                PipelinedFlowProcessor<PipelinedFlowSession> pipe =
                        new PipelinedFlowProcessor<>(List.of(stage), PipelinedFlowSession::new, inbound, config);
                return new IFlowProcessorsFactory.ProcessorsChain(List.of(pipe), pipe.getReleasingFence());
            }, Thread::new, strategy)) {
                r.start();
                // Frame 0: 64 longs total (payload 60)
                long p0 = r.claimSingleMessage(60, 0, 0, (byte) 1);
                r.publish(p0 + 60);
                assertTrue(firstDone.await(2, TimeUnit.SECONDS));
                // Frame 1: 1000 longs total (payload 996) -> forces wrap padding 64..1024 and requires releasingFence >= 1000
                long p1 = r.claimSingleMessage(996, 0, 1, (byte) 1);
                r.publish(p1 + 996);
            }
            assertEquals(2, processed.get());
        }
    }
}
