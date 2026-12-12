package exchange.core2.revelator;

import exchange.core2.revelator.buffers.LongColumn;
import exchange.core2.revelator.fences.AggregatingMinFence;
import exchange.core2.revelator.fences.HeaderCommitFence;
import exchange.core2.revelator.fences.IFence;
import exchange.core2.revelator.fences.ShardedFence;
import exchange.core2.revelator.fences.SingleWriterFence;
import exchange.core2.revelator.processors.IFlowProcessor;
import exchange.core2.revelator.processors.IFlowProcessorsFactory;
import exchange.core2.revelator.processors.simple.SimpleFlowProcessor;
import exchange.core2.revelator.processors.simple.SimpleOrdinalMessageHandler;
import exchange.core2.revelator.processors.twostep.TwoStepFlowProcessor;
import exchange.core2.revelator.processors.twostep.TwoStepMessageHandler;
import org.junit.Test;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class TwoStepFlowProcessorTest {

    @Test
    public void deadlockDetectorRejectsPositionalFencesDuringAssembly() {
        Ring buffer = Ring.of(MemorySegment.ofArray(new long[1024]));
        var config = new RevelatorConfig(1023, buffer.size(), buffer);
        var scanner = new HeaderCommitFence(buffer, 1023, config.getFrameLayout());
        var cursor = new SingleWriterFence();
        assertThrows(IllegalArgumentException.class, () -> config.registerTwoStepFences(scanner, cursor));
        assertThrows(IllegalArgumentException.class, () -> config.registerTwoStepFences(cursor, scanner));
        assertNull(config.copyTwoStepFencePairs());
    }

    /**
     * Full exchange-core topology:
     * Publisher -> { Journal, TwoStepRisk[0..1] } -> ME[0..1] -> { TwoStepRisk(Step2), Results (after ME + J) }.
     * Verifies:
     * 1. Client callback (Results) can complete while R2 settlement for the open group is still pending.
     * 2. R1 never processes group g+1 before R2 finishes every frame of group g.
     * 3. Wraparound, padding, variable-size frames, and final-group R2 drain on shutdown work in CURSOR and HEADER_COMMIT.
     */
    @Test(timeout = 15000)
    public void exchangeGraphOrderingCallbackIntervalWrapAndShutdown() throws Exception {
        for (Revelator.PublicationMode mode : Revelator.PublicationMode.values()) {
            FrameLayout layout = mode == Revelator.PublicationMode.HEADER_COMMIT
                    ? FrameLayout.lineAligned()
                    : FrameLayout.packed();

            final int riskShards = 2;
            final int meShards = 2;
            CountDownLatch group0CallbackDone = new CountDownLatch(5);
            AtomicReference<TwoStepFlowProcessor[]> riskProcsRef = new AtomicReference<>();
            AtomicLong[] r1Counts = {new AtomicLong(), new AtomicLong()};
            AtomicLong[] r2Counts = {new AtomicLong(), new AtomicLong()};
            AtomicInteger[] groupCompletions = {new AtomicInteger(), new AtomicInteger()};
            AtomicInteger[] riskShutdowns = {new AtomicInteger(), new AtomicInteger()};
            AtomicLong resultsCount = new AtomicLong();

            try (Revelator r = Revelator.create(1024, (inbound, config) -> {
                LongColumn[] r1Cols = {LongColumn.forRing(config, 2), LongColumn.forRing(config, 2)};
                LongColumn[] meCols = {LongColumn.forRing(config, 2), LongColumn.forRing(config, 2)};

                // Journal
                SimpleFlowProcessor journal = new SimpleFlowProcessor(
                        (SimpleOrdinalMessageHandler) (b, i, n, t, pos, id, k, ord) -> {},
                        inbound, config);

                // TwoStep Risk processors (created first so ME can depend on getStep1Fence())
                TwoStepFlowProcessor[] risks = new TwoStepFlowProcessor[riskShards];
                IFence[] r1Fences = new IFence[riskShards];
                for (int rs = 0; rs < riskShards; rs++) {
                    final int shard = rs;
                    final LongColumn myR1Col = r1Cols[shard];
                    TwoStepMessageHandler riskHandler = new TwoStepMessageHandler() {
                        private long currentGroup = Long.MIN_VALUE;
                        private long lastSettledGroup = Long.MIN_VALUE;
                        private long lastR1Ordinal = -1;
                        private long lastR2Ordinal = -1;
                        private boolean justCrossedBoundary = false;

                        @Override
                        public boolean isStep2Boundary(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                            long group = b.get(i);
                            if (currentGroup == Long.MIN_VALUE) {
                                currentGroup = group;
                                justCrossedBoundary = false;
                                return false;
                            }
                            if (group != currentGroup) {
                                currentGroup = group;
                                justCrossedBoundary = true;
                                return true;
                            }
                            justCrossedBoundary = false;
                            return false;
                        }

                        @Override
                        public boolean handleStep1(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                            long group = b.get(i);
                            long uid = b.get(i + 1);
                            // R1 must never enter group g+1 before R2 has settled everything in earlier groups
                            if (group > 0) {
                                assertEquals("R1 entered group " + group + " before R2 settled " + (group - 1),
                                        group - 1, lastSettledGroup);
                                if (justCrossedBoundary) {
                                    assertEquals("R2 must have settled every frame before boundary",
                                            lastR1Ordinal, lastR2Ordinal);
                                }
                            }
                            lastR1Ordinal = ord;
                            if ((uid & (riskShards - 1)) == shard) {
                                myR1Col.set(ord, uid * 7L + group);
                                r1Counts[shard].incrementAndGet();
                            }
                            return false;
                        }

                        @Override
                        public void handleStep2(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                            long group = b.get(i);
                            long uid = b.get(i + 1);
                            int symShard = (int) (id & (meShards - 1));
                            // Verify ME's output is visible and intact during R2
                            assertEquals((uid * 7L + group) * 10L + symShard, meCols[symShard].get(ord));
                            lastSettledGroup = group;
                            lastR2Ordinal = ord;
                            if ((uid & (riskShards - 1)) == shard) {
                                r2Counts[shard].incrementAndGet();
                            }
                        }

                        @Override
                        public void onStep2GroupComplete() {
                            groupCompletions[shard].incrementAndGet();
                        }

                        @Override
                        public void onShutdown() {
                            assertEquals(lastR1Ordinal, lastR2Ordinal);
                            riskShutdowns[shard].incrementAndGet();
                        }
                    };
                    risks[rs] = new TwoStepFlowProcessor(riskHandler, inbound, config);
                    r1Fences[rs] = risks[rs].getStep1Fence();
                }
                riskProcsRef.set(risks);

                // Matching Engines depend on all R1 step-1 fences
                AggregatingMinFence allR1 = new AggregatingMinFence(r1Fences);
                SimpleFlowProcessor[] mes = new SimpleFlowProcessor[meShards];
                IFence[] meFences = new IFence[meShards];
                for (int ms = 0; ms < meShards; ms++) {
                    final int symShard = ms;
                    final LongColumn myMeCol = meCols[symShard];
                    mes[ms] = new SimpleFlowProcessor(
                            (SimpleOrdinalMessageHandler) (b, i, n, t, pos, id, k, ord) -> {
                                if ((id & (meShards - 1)) == symShard) {
                                    long uid = b.get(i + 1);
                                    int riskShard = (int) (uid & (riskShards - 1));
                                    long r1Val = r1Cols[riskShard].get(ord);
                                    myMeCol.set(ord, r1Val * 10L + symShard);
                                }
                            }, allR1, config);
                    meFences[ms] = mes[ms].getReleasingFence();
                }

                // Wire step-2 dependency of each TwoStepRisk processor to all ME fences
                AggregatingMinFence allMe = new AggregatingMinFence(meFences);
                for (TwoStepFlowProcessor risk : risks) {
                    risk.setStep2InboundFence(allMe);
                }

                // Results handler waits for ME + Journal (NOT R2!)
                IFence[] resultsDeps = new IFence[meShards + 1];
                System.arraycopy(meFences, 0, resultsDeps, 0, meShards);
                resultsDeps[meShards] = journal.getReleasingFence();
                SimpleFlowProcessor results = new SimpleFlowProcessor(
                        (SimpleOrdinalMessageHandler) (b, i, n, t, pos, id, k, ord) -> {
                            long group = b.get(i);
                            long uid = b.get(i + 1);
                            int symShard = (int) (id & (meShards - 1));
                            assertEquals((uid * 7L + group) * 10L + symShard, meCols[symShard].get(ord));
                            resultsCount.incrementAndGet();
                            if (group == 0) {
                                group0CallbackDone.countDown();
                            }
                        }, new AggregatingMinFence(resultsDeps), config);

                // Gating fence covers all R2 releasing fences + Results (transitively covering J and ME)
                List<IFlowProcessor> allProcs = new ArrayList<>();
                allProcs.add(journal);
                allProcs.addAll(List.of(risks));
                allProcs.addAll(List.of(mes));
                allProcs.add(results);

                IFence[] gating = new IFence[riskShards + 1];
                for (int rs = 0; rs < riskShards; rs++) {
                    gating[rs] = risks[rs].getReleasingFence();
                }
                gating[riskShards] = results.getReleasingFence();
                return new IFlowProcessorsFactory.ProcessorsChain(allProcs, new AggregatingMinFence(gating));
            }, Thread::new, mode, layout, WaitStrategy.BACKOFF)) {
                r.start();

                // Group 0: 5 commands. Callback must complete while R2 releasing fence is still at -1 (unsettled)!
                for (int seq = 0; seq < 5; seq++) {
                    long p = r.claimSingleMessage(2, 0, seq, (byte) 1);
                    r.writeLongData(p, 0, 0L);   // group 0
                    r.writeLongData(p, 1, seq);  // uid
                    r.publish(p + 2);
                }
                assertTrue("group 0 callbacks must finish before group 1 arrives",
                        group0CallbackDone.await(2, TimeUnit.SECONDS));
                for (TwoStepFlowProcessor risk : riskProcsRef.get()) {
                    assertTrue("step1 fence must have advanced", risk.getStep1Fence().getVolatile() > 0);
                    assertEquals("R2 releasing fence must remain behind open group 0",
                            -1L, risk.getReleasingFence().getVolatile());
                }

                // Publish 1000 more variable-size commands across groups of 1..8 messages (keeping groups well below ring size)
                int total = 1005;
                long group = 1;
                int inGroup = 0;
                int groupLimit = 1;
                for (int seq = 5; seq < total; seq++) {
                    int size = 2 + (seq % 11);
                    long p = r.claimSingleMessage(size, 0, seq, (byte) 1);
                    r.writeLongData(p, 0, group);
                    r.writeLongData(p, 1, seq);
                    r.publish(p + size);
                    if (++inGroup == groupLimit) {
                        group++;
                        inGroup = 0;
                        groupLimit = 1 + (int) (group % 8);
                    }
                }
            }

            assertEquals(1005L, resultsCount.get());
            assertEquals(1005L, r1Counts[0].get() + r1Counts[1].get());
            assertEquals(r1Counts[0].get(), r2Counts[0].get());
            assertEquals(r1Counts[1].get(), r2Counts[1].get());
            assertEquals(1, riskShutdowns[0].get());
            assertEquals(1, riskShutdowns[1].get());
            assertTrue(groupCompletions[0].get() > 100);
            assertEquals(groupCompletions[0].get(), groupCompletions[1].get());
        }
    }

    @Test(timeout = 5000)
    public void forcePublishStep1AdvancesFenceMidBatch() throws Exception {
        CountDownLatch meSawFirst = new CountDownLatch(1);
        CountDownLatch releaseStep1Second = new CountDownLatch(1);
        AtomicInteger r2Handled = new AtomicInteger();

        try (Revelator r = Revelator.create(1024, (inbound, config) -> {
            TwoStepFlowProcessor risk = new TwoStepFlowProcessor(new TwoStepMessageHandler() {
                @Override
                public boolean isStep2Boundary(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                    return false;
                }

                @Override
                public boolean handleStep1(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                    if (ord == 0) {
                        return true; // force-publish step1Fence immediately (like PERSIST_STATE_MATCHING)
                    }
                    // Block on ord==1 inside the same batch until ME proves it already saw ord==0!
                    try {
                        assertTrue("ME did not observe force-published frame 0",
                                meSawFirst.await(2, TimeUnit.SECONDS));
                        releaseStep1Second.await(2, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return false;
                }

                @Override
                public void handleStep2(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                    r2Handled.incrementAndGet();
                }
            }, inbound, config);

            SimpleFlowProcessor me = new SimpleFlowProcessor((SimpleOrdinalMessageHandler) (b, i, n, t, pos, id, k, ord) -> {
                if (ord == 0) {
                    meSawFirst.countDown();
                }
            }, risk.getStep1Fence(), config);

            risk.setStep2InboundFence(me.getReleasingFence());
            return new IFlowProcessorsFactory.ProcessorsChain(List.of(risk, me), risk.getReleasingFence());
        }, Thread::new, WaitStrategy.BACKOFF)) {
            r.start();
            // Publish BOTH frames in a single batch!
            long p0 = r.claimSingleMessage(1, 0, 0, (byte) 1);
            long p1 = r.claimSingleMessage(1, 0, 1, (byte) 1);
            r.publish(p1 + 1);
            assertTrue("ME must see frame 0 while R1 is still in the same batch",
                    meSawFirst.await(2, TimeUnit.SECONDS));
            releaseStep1Second.countDown();
        }
        assertEquals(2, r2Handled.get());
    }

    @Test(timeout = 10000)
    public void twoStepWithShardedFenceInStep2() {
        final int meShards = 2;
        AtomicLong r2Verified = new AtomicLong();

        try (Revelator r = Revelator.create(1024, (inbound, config) -> {
            LongColumn[] meCols = {LongColumn.forRing(config, 2), LongColumn.forRing(config, 2)};
            AtomicReference<ShardedFence> meShardedRef = new AtomicReference<>();

            // Leave step2InboundFence null: handleStep2 waits conditionally via ShardedFence
            TwoStepFlowProcessor risk = new TwoStepFlowProcessor(new TwoStepMessageHandler() {
                private long currentGroup = Long.MIN_VALUE;

                @Override
                public boolean isStep2Boundary(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                    long g = b.get(i);
                    if (currentGroup == Long.MIN_VALUE) {
                        currentGroup = g;
                        return false;
                    }
                    if (g != currentGroup) {
                        currentGroup = g;
                        return true;
                    }
                    return false;
                }

                @Override
                public boolean handleStep1(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                    return false;
                }

                @Override
                public void handleStep2(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                    long symbol = b.get(i + 1);
                    long frameEnd = pos + Revelator.MSG_HEADER_SIZE + n;
                    if (!meShardedRef.get().awaitForId(symbol, frameEnd)) {
                        return;
                    }
                    int shard = (int) (symbol & (meShards - 1));
                    assertEquals(ord * 100L + shard, meCols[shard].get(ord));
                    r2Verified.incrementAndGet();
                }
            }, inbound, config);

            List<IFlowProcessor> mes = new ArrayList<>();
            for (int ms = 0; ms < meShards; ms++) {
                final int shard = ms;
                mes.add(new SimpleFlowProcessor((SimpleOrdinalMessageHandler) (b, i, n, t, pos, id, k, ord) -> {
                    long symbol = b.get(i + 1);
                    if ((symbol & (meShards - 1)) == shard) {
                        meCols[shard].set(ord, ord * 100L + shard);
                    }
                }, risk.getStep1Fence(), config));
            }
            meShardedRef.set(ShardedFence.createFromProcessors(mes, sym -> (int) (sym & (meShards - 1)), config));

            List<IFlowProcessor> all = new ArrayList<>();
            all.add(risk);
            all.addAll(mes);
            // Include both risk releasingFence and all ME fences in gating fence
            IFence[] gating = new IFence[meShards + 1];
            gating[0] = risk.getReleasingFence();
            for (int ms = 0; ms < meShards; ms++) {
                gating[ms + 1] = mes.get(ms).getReleasingFence();
            }
            return new IFlowProcessorsFactory.ProcessorsChain(all, new AggregatingMinFence(gating));
        }, Thread::new, WaitStrategy.BACKOFF)) {
            r.start();
            for (int seq = 0; seq < 600; seq++) {
                long p = r.claimSingleMessage(2, 0, seq, (byte) 1);
                r.writeLongData(p, 0, seq / 4); // groups of 4
                r.writeLongData(p, 1, seq);     // symbol
                r.publish(p + 2);
            }
        }
        assertEquals(600L, r2Verified.get());
    }

    @Test(timeout = 5000)
    public void step2FailureStopsRuntimeWithoutAdvancingReleasingFence() throws Exception {
        AtomicReference<TwoStepFlowProcessor> riskRef = new AtomicReference<>();
        Revelator r = Revelator.create(1024, (inbound, config) -> {
            TwoStepFlowProcessor risk = new TwoStepFlowProcessor(new TwoStepMessageHandler() {
                private long group = Long.MIN_VALUE;

                @Override
                public boolean isStep2Boundary(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                    long g = b.get(i);
                    if (group == Long.MIN_VALUE) {
                        group = g;
                        return false;
                    }
                    if (g != group) {
                        group = g;
                        return true;
                    }
                    return false;
                }

                @Override
                public boolean handleStep1(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                    return false;
                }

                @Override
                public void handleStep2(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                    throw new IllegalStateException("settlement crash");
                }
            }, inbound, config);
            riskRef.set(risk);
            SimpleFlowProcessor me = new SimpleFlowProcessor((b, i, n, t, pos, id, k) -> {}, risk.getStep1Fence(), config);
            risk.setStep2InboundFence(me.getReleasingFence());
            return new IFlowProcessorsFactory.ProcessorsChain(List.of(risk, me), risk.getReleasingFence());
        }, Thread::new, WaitStrategy.BACKOFF);

        CompletableFuture<Void> term = r.terminationFuture();
        r.start();
        long p0 = r.claimSingleMessage(1, 0, 0, (byte) 1);
        r.writeLongData(p0, 0, 0L);
        r.publish(p0 + 1);
        long p1 = r.claimSingleMessage(1, 0, 1, (byte) 1);
        r.writeLongData(p1, 0, 1L);
        r.publish(p1 + 1);

        try {
            term.get(2, TimeUnit.SECONDS);
            fail("expected settlement crash");
        } catch (ExecutionException expected) {
        }
        assertEquals(Revelator.State.FAILED, r.state());
        assertEquals(-1L, riskRef.get().getReleasingFence().getVolatile());
    }

    /**
     * Regression for interrupted drain during STOPPING: if a TwoStep risk thread is interrupted while R2 is waiting
     * for matching during graceful shutdown, stopAsync() must fail rather than reporting TERMINATED with R2 unfinished.
     */
    @Test(timeout = 5000)
    public void interruptedRiskDuringShutdownFailsStopAsync() throws Exception {
        CountDownLatch meBlocked = new CountDownLatch(1);
        CountDownLatch releaseMe = new CountDownLatch(1);
        AtomicReference<Thread> riskThreadRef = new AtomicReference<>();
        AtomicReference<TwoStepFlowProcessor> riskRef = new AtomicReference<>();
        AtomicInteger r2Handled = new AtomicInteger();

        Revelator r = Revelator.create(1024, (inbound, config) -> {
            TwoStepFlowProcessor risk = new TwoStepFlowProcessor(new TwoStepMessageHandler() {
                @Override
                public boolean isStep2Boundary(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                    return false;
                }

                @Override
                public boolean handleStep1(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                    riskThreadRef.set(Thread.currentThread());
                    return false;
                }

                @Override
                public void handleStep2(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                    r2Handled.incrementAndGet();
                }
            }, inbound, config);
            riskRef.set(risk);

            SimpleFlowProcessor me = new SimpleFlowProcessor((b, i, n, t, pos, id, k) -> {
                meBlocked.countDown();
                try {
                    releaseMe.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, risk.getStep1Fence(), config);
            risk.setStep2InboundFence(me.getReleasingFence());
            return new IFlowProcessorsFactory.ProcessorsChain(List.of(risk, me), risk.getReleasingFence());
        }, Thread::new, WaitStrategy.BLOCKING);

        r.start();
        long p = r.claimSingleMessage(1, 0, 0, (byte) 1);
        r.writeLongData(p, 0, 1L);
        r.publish(p + 1);
        assertTrue(meBlocked.await(2, TimeUnit.SECONDS));

        CompletableFuture<Void> stopping = r.stopAsync(java.time.Duration.ofSeconds(5));
        // Wait briefly so TwoStep sees the poison pill and enters drainStep2 waiting on ME
        Thread.sleep(30);
        riskThreadRef.get().interrupt();
        riskThreadRef.get().join(2000);
        releaseMe.countDown();

        try {
            stopping.get(2, TimeUnit.SECONDS);
            fail("stopAsync must fail when risk thread is interrupted before R2 drains");
        } catch (ExecutionException expected) {
        }
        assertEquals(Revelator.State.FAILED, r.state());
        assertEquals(0, r2Handled.get());
        assertEquals(-1L, riskRef.get().getReleasingFence().getVolatile());
    }

    @Test(timeout = 5000)
    public void oversizedGroupFailsFastInsteadOfDeadlocking() throws Exception {
        Revelator r = Revelator.create(1024, (inbound, config) -> {
            TwoStepFlowProcessor risk = new TwoStepFlowProcessor(new TwoStepMessageHandler() {
                @Override
                public boolean isStep2Boundary(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                    return false; // never closes group!
                }

                @Override
                public boolean handleStep1(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                    return false;
                }

                @Override
                public void handleStep2(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                }
            }, inbound, config);
            SimpleFlowProcessor me = new SimpleFlowProcessor((b, i, n, t, pos, id, k) -> {}, risk.getStep1Fence(), config);
            risk.setStep2InboundFence(me.getReleasingFence());
            return new IFlowProcessorsFactory.ProcessorsChain(List.of(risk, me), risk.getReleasingFence());
        }, Thread::new, WaitStrategy.BLOCKING);

        CompletableFuture<Void> term = r.terminationFuture();
        r.start();
        // Publish >512 longs in a single group on a 1024-long ring (default maxGroupLongs = 512)
        try {
            for (int i = 0; i < 60; i++) {
                long p = r.claimSingleMessage(12, 0, i, (byte) 1);
                r.publish(p + 12);
            }
        } catch (IllegalStateException expectedWhenConsumerFails) {
        }

        try {
            term.get(2, TimeUnit.SECONDS);
            fail("expected fail-fast on oversized group");
        } catch (ExecutionException expected) {
            assertTrue("unexpected failure message: " + expected.getCause(),
                    expected.getCause().getMessage().contains("maxGroupLongs"));
        }
        assertEquals(Revelator.State.FAILED, r.state());
    }

    /**
     * Exact repro for wrap padding pushing an open TwoStep group past maxGroupLongs:
     * on a 1024-long ring, frames of 256, 500, and 400 longs (each in its own group) force wrap padding after 756
     * (pending = 1024 - 256 = 768 > 512) while the publisher waits for R2 to publish the 3rd frame.
     */
    @Test(timeout = 5000)
    public void wrapPaddingExceedingMaxGroupLongsFailsFast() throws Exception {
        Revelator r = Revelator.create(1024, (inbound, config) -> {
            TwoStepFlowProcessor risk = new TwoStepFlowProcessor(new TwoStepMessageHandler() {
                private long currentGroup = Long.MIN_VALUE;

                @Override
                public boolean isStep2Boundary(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                    long g = b.get(i);
                    if (currentGroup == Long.MIN_VALUE) {
                        currentGroup = g;
                        return false;
                    }
                    if (g != currentGroup) {
                        currentGroup = g;
                        return true;
                    }
                    return false;
                }

                @Override
                public boolean handleStep1(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                    return false;
                }

                @Override
                public void handleStep2(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                }
            }, inbound, config);
            SimpleFlowProcessor me = new SimpleFlowProcessor((b, i, n, t, pos, id, k) -> {}, risk.getStep1Fence(), config);
            risk.setStep2InboundFence(me.getReleasingFence());
            return new IFlowProcessorsFactory.ProcessorsChain(List.of(risk, me), risk.getReleasingFence());
        }, Thread::new, WaitStrategy.BLOCKING);

        CompletableFuture<Void> term = r.terminationFuture();
        r.start();
        // Frame 0: 256 longs (payload 252), group 0
        long p0 = r.claimSingleMessage(252, 0, 0, (byte) 1);
        r.writeLongData(p0, 0, 0L);
        r.publish(p0 + 252);
        // Frame 1: 500 longs (payload 496), group 1 -> R2 drains frame 0 to 256, R1 reaches 756
        long p1 = r.claimSingleMessage(496, 0, 1, (byte) 1);
        r.writeLongData(p1, 0, 1L);
        r.publish(p1 + 496);
        // Frame 2: 400 longs (payload 396), group 2 -> publisher pads 756..1024 and waits for R2 >= 400;
        // TwoStep must fail fast on the wrap padding instead of deadlocking
        try {
            long p2 = r.claimSingleMessage(396, 0, 2, (byte) 1);
            r.writeLongData(p2, 0, 2L);
            r.publish(p2 + 396);
        } catch (IllegalStateException expectedWhenConsumerFails) {
        }

        try {
            term.get(2, TimeUnit.SECONDS);
            fail("expected fail-fast on wrap padding");
        } catch (ExecutionException expected) {
            assertTrue("unexpected failure message: " + expected.getCause(),
                    expected.getCause().getMessage().contains("maxGroupLongs"));
        }
        assertEquals(Revelator.State.FAILED, r.state());
    }

    /**
     * Verifies Revelator's publisher-side TwoStep deadlock detection in both CURSOR and HEADER_COMMIT even when
     * maxGroupLongs does not trigger on its own (e.g. maxGroupLongs=900 with 256/500/400, or default 512 with
     * 300/300/300/700).
     */
    @Test(timeout = 10000)
    public void publisherDetectsTwoStepDeadlockForLargeNextBoundaryFrame() throws Exception {
        int[][] cases = {
                {900, 256, 500, 400},
                {512, 300, 300, 300, 700}
        };
        for (Revelator.PublicationMode mode : Revelator.PublicationMode.values()) {
            for (int[] spec : cases) {
                int maxGroup = spec[0];
                Revelator r = Revelator.create(1024, (inbound, config) -> {
                    TwoStepFlowProcessor risk = new TwoStepFlowProcessor(new TwoStepMessageHandler() {
                        private long currentGroup = Long.MIN_VALUE;

                        @Override
                        public boolean isStep2Boundary(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                            long g = b.get(i);
                            if (currentGroup == Long.MIN_VALUE) {
                                currentGroup = g;
                                return false;
                            }
                            if (g != currentGroup) {
                                currentGroup = g;
                                return true;
                            }
                            return false;
                        }

                        @Override
                        public boolean handleStep1(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                            return false;
                        }

                        @Override
                        public void handleStep2(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                        }
                    }, inbound, null, config, 4096, maxGroup);
                    SimpleFlowProcessor me = new SimpleFlowProcessor((b, i, n, t, pos, id, k) -> {}, risk.getStep1Fence(), config);
                    risk.setStep2InboundFence(me.getReleasingFence());
                    return new IFlowProcessorsFactory.ProcessorsChain(List.of(risk, me), risk.getReleasingFence());
                }, Thread::new, mode, FrameLayout.packed(), WaitStrategy.BLOCKING);

                CompletableFuture<Void> term = r.terminationFuture();
                r.start();
                boolean failed = false;
                try {
                    for (int idx = 1; idx < spec.length; idx++) {
                        int payload = spec[idx] - Revelator.MSG_HEADER_SIZE;
                        long p = r.claimSingleMessage(payload, 0, idx, (byte) 1);
                        r.writeLongData(p, 0, idx);
                        r.publish(p + payload);
                    }
                } catch (IllegalStateException expected) {
                    failed = true;
                }
                assertTrue("expected deadlock detection for mode=" + mode + " maxGroup=" + maxGroup, failed);
                try {
                    term.get(2, TimeUnit.SECONDS);
                    fail("expected FAILED termination");
                } catch (ExecutionException expected) {
                }
                assertEquals(Revelator.State.FAILED, r.state());
            }
        }
    }

    @Test(timeout = 5000)
    public void wrappedTwoStepProcessorStillDetectsDeadlock() throws Exception {
        Revelator r = Revelator.create(1024, (inbound, config) -> {
            TwoStepFlowProcessor risk = new TwoStepFlowProcessor(new TwoStepMessageHandler() {
                private long currentGroup = Long.MIN_VALUE;

                @Override
                public boolean isStep2Boundary(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                    long g = b.get(i);
                    if (currentGroup == Long.MIN_VALUE) {
                        currentGroup = g;
                        return false;
                    }
                    if (g != currentGroup) {
                        currentGroup = g;
                        return true;
                    }
                    return false;
                }

                @Override
                public boolean handleStep1(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                    return false;
                }

                @Override
                public void handleStep2(Ring b, int i, int n, long t, long pos, long id, byte type, long ord) {
                }
            }, inbound, null, config, 4096, 900);
            SimpleFlowProcessor me = new SimpleFlowProcessor((b, i, n, t, pos, id, k) -> {}, risk.getStep1Fence(), config);
            risk.setStep2InboundFence(me.getReleasingFence());

            // Wrap TwoStepFlowProcessor in a plain IFlowProcessor decorator
            IFlowProcessor wrappedRisk = new IFlowProcessor() {
                @Override
                public void run() {
                    risk.run();
                }

                @Override
                public SingleWriterFence getReleasingFence() {
                    return risk.getReleasingFence();
                }
            };
            return new IFlowProcessorsFactory.ProcessorsChain(List.of(wrappedRisk, me), wrappedRisk.getReleasingFence());
        }, Thread::new, WaitStrategy.BLOCKING);

        CompletableFuture<Void> term = r.terminationFuture();
        r.start();
        boolean failed = false;
        int[] sizes = {256, 500, 400};
        try {
            for (int idx = 0; idx < sizes.length; idx++) {
                int payload = sizes[idx] - Revelator.MSG_HEADER_SIZE;
                long p = r.claimSingleMessage(payload, 0, idx, (byte) 1);
                r.writeLongData(p, 0, idx);
                r.publish(p + payload);
            }
        } catch (IllegalStateException expected) {
            failed = true;
        }
        assertTrue("expected deadlock detection through decorator", failed);
        try {
            term.get(2, TimeUnit.SECONDS);
            fail("expected FAILED");
        } catch (ExecutionException expected) {
        }
        assertEquals(Revelator.State.FAILED, r.state());
    }
}
