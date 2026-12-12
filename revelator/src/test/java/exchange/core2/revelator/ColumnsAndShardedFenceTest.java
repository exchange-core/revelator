package exchange.core2.revelator;

import exchange.core2.revelator.buffers.IntColumn;
import exchange.core2.revelator.buffers.LongColumn;
import exchange.core2.revelator.buffers.ObjectColumn;
import exchange.core2.revelator.fences.AggregatingMinFence;
import exchange.core2.revelator.fences.IFence;
import exchange.core2.revelator.fences.ShardedFence;
import exchange.core2.revelator.fences.SingleWriterFence;
import exchange.core2.revelator.processors.IFlowProcessor;
import exchange.core2.revelator.processors.IFlowProcessorsFactory;
import exchange.core2.revelator.processors.simple.SimpleFlowProcessor;
import exchange.core2.revelator.processors.simple.SimpleOrdinalMessageHandler;
import org.junit.Test;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class ColumnsAndShardedFenceTest {

    @Test
    public void columnSizingCoversAllLayoutsAndLinePhases() {
        Ring buf = Ring.of(MemorySegment.ofArray(new long[1024]));

        // Packed: 1024 / 4 = 256 max live frames for 0-long payload; 1024 / 16 = 64 for 12-long payload
        RevelatorConfig packed = new RevelatorConfig(1023, 1024, buf, FrameLayout.packed());
        assertEquals(256, LongColumn.forRing(packed).capacity());
        assertEquals(64, IntColumn.forRing(packed, 12).capacity());
        assertEquals(128, ObjectColumn.forRing(packed, 10).capacity());

        // Line-aligned(0) has align=4, so lap-0 unaligned start fits 129 zero-payload frames -> must round up to 256!
        for (int phase = 0; phase < 8; phase++) {
            RevelatorConfig aligned = new RevelatorConfig(1023, 1024, buf, FrameLayout.lineAligned(phase));
            int cap0 = LongColumn.forRing(aligned, 0).capacity();
            assertTrue("phase=" + phase + " cap=" + cap0 + " must hold >= 129 live frames", cap0 >= 129);
            assertEquals(256, cap0);
            assertEquals(64, LongColumn.forRing(aligned, 12).capacity());
        }
    }

    @Test(timeout = 10000)
    public void lineAlignedZeroPhaseMaxLiveFramesDoNotCollideInDenseColumn() throws Exception {
        // Fill 129 zero-payload frames before consumer releases anything (exact worst case for linePhase=0)
        CountDownLatch allowStage2 = new CountDownLatch(1);
        CountDownLatch stage1SawAll129 = new CountDownLatch(129);
        AtomicLong verified = new AtomicLong();

        try (Revelator r = Revelator.create(1024, (inbound, config) -> {
            LongColumn col = LongColumn.forRing(config, 0);
            SimpleFlowProcessor s1 = new SimpleFlowProcessor(
                    (SimpleOrdinalMessageHandler) (b, i, n, t, pos, id, k, ord) -> {
                        col.set(ord, id);
                        stage1SawAll129.countDown();
                    }, inbound, config);
            SimpleFlowProcessor s2 = new SimpleFlowProcessor(
                    (SimpleOrdinalMessageHandler) (b, i, n, t, pos, id, k, ord) -> {
                        if (ord == 0) {
                            try {
                                allowStage2.await(5, TimeUnit.SECONDS);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                return;
                            }
                        }
                        assertEquals(id, col.get(ord));
                        verified.incrementAndGet();
                    }, s1.getReleasingFence(), config);
            return new IFlowProcessorsFactory.ProcessorsChain(List.of(s1, s2), s2.getReleasingFence());
        }, Thread::new, Revelator.PublicationMode.CURSOR, FrameLayout.lineAligned(0), WaitStrategy.BACKOFF)) {
            r.start();
            // Publish 129 zero-payload frames while s2 is stalled at ordinal 0
            long end = 0;
            for (int i = 0; i < 129; i++) {
                long p = r.claimSingleMessage(0, 0, 1000L + i, (byte) 1);
                end = p;
            }
            r.publish(end);
            assertTrue("stage 1 must process all 129 frames while stage 2 holds frame 0",
                    stage1SawAll129.await(2, TimeUnit.SECONDS));
            allowStage2.countDown();
            // Continue past several wraps
            for (int i = 129; i < 1000; i++) {
                long p = r.claimSingleMessage(0, 0, 1000L + i, (byte) 1);
                r.publish(p);
            }
        }
        assertEquals(1000L, verified.get());
    }

    @Test(timeout = 10000)
    public void denseColumnsRoundTripAndClearWithoutRace() {
        AtomicLong checked = new AtomicLong();
        try (Revelator r = Revelator.create(1024, (inbound, config) -> {
            LongColumn longs = LongColumn.forRing(config, 1);
            IntColumn ints = IntColumn.forRing(config, 1);
            ObjectColumn<String> objects = ObjectColumn.forRing(config, 1);

            SimpleFlowProcessor writer = new SimpleFlowProcessor(
                    (SimpleOrdinalMessageHandler) (b, i, n, t, pos, id, k, ord) -> {
                        long v = b.get(i);
                        longs.set(ord, v * 3L);
                        ints.set(ord, (int) (v & 0x7FFF));
                        objects.set(ord, "msg-" + v);
                    }, inbound, config);
            SimpleFlowProcessor reader = new SimpleFlowProcessor(
                    (SimpleOrdinalMessageHandler) (b, i, n, t, pos, id, k, ord) -> {
                        long v = b.get(i);
                        assertEquals(v * 3L, longs.get(ord));
                        assertEquals((int) (v & 0x7FFF), ints.get(ord));
                        assertEquals("msg-" + v, objects.getAndClear(ord));
                        assertNull(objects.get(ord));
                        checked.incrementAndGet();
                    }, writer.getReleasingFence(), config);
            return new IFlowProcessorsFactory.ProcessorsChain(List.of(writer, reader), reader.getReleasingFence());
        }, Thread::new, WaitStrategy.BACKOFF)) {
            r.start();
            for (int j = 0; j < 10_000; j++) {
                int size = 1 + (j % 23);
                long p = r.claimSingleMessage(size, 0, j, (byte) 1);
                r.writeLongData(p, 0, j);
                r.publish(p + size);
            }
        }
        assertEquals(10_000L, checked.get());
    }

    @Test(timeout = 10000)
    public void shardedFenceConditionalJoinAndGlobalBarrier() {
        final int numShards = 4;
        final byte TYPE_SHARDED = 1;
        final byte TYPE_GLOBAL = 2;
        AtomicLong joined = new AtomicLong();

        try (Revelator r = Revelator.create(1024, (inbound, config) -> {
            LongColumn[] shardColumns = new LongColumn[numShards];
            List<IFlowProcessor> shards = new ArrayList<>(numShards);
            for (int s = 0; s < numShards; s++) {
                final int shardId = s;
                final LongColumn col = LongColumn.forRing(config, 1);
                shardColumns[s] = col;
                shards.add(new SimpleFlowProcessor(
                        (SimpleOrdinalMessageHandler) (b, i, n, t, pos, id, type, ord) -> {
                            long key = b.get(i);
                            if (type == TYPE_GLOBAL || (key & (numShards - 1)) == shardId) {
                                col.set(ord, key * 10L + shardId);
                            }
                        }, inbound, config));
            }

            ShardedFence shardedFence = ShardedFence.createFromProcessors(
                    shards, key -> (int) (key & (numShards - 1)), config.getWaitStrategy());

            SimpleFlowProcessor join = new SimpleFlowProcessor(
                    (SimpleOrdinalMessageHandler) (b, i, n, t, pos, id, type, ord) -> {
                        long key = b.get(i);
                        long frameEnd = pos + Revelator.MSG_HEADER_SIZE + n;
                        if (type == TYPE_GLOBAL) {
                            assertTrue(shardedFence.awaitAll(frameEnd));
                            for (int s = 0; s < numShards; s++) {
                                assertEquals(key * 10L + s, shardColumns[s].get(ord));
                            }
                        } else {
                            int owner = (int) (key & (numShards - 1));
                            assertTrue(shardedFence.awaitForId(key, frameEnd));
                            assertEquals(key * 10L + owner, shardColumns[owner].get(ord));
                        }
                        joined.incrementAndGet();
                    }, inbound, config);

            List<IFlowProcessor> all = new ArrayList<>(shards);
            all.add(join);
            IFence[] gating = all.stream().map(IFlowProcessor::getReleasingFence).toArray(IFence[]::new);
            return new IFlowProcessorsFactory.ProcessorsChain(all, new AggregatingMinFence(gating));
        }, Thread::new, WaitStrategy.BACKOFF)) {
            r.start();
            for (int j = 0; j < 4000; j++) {
                byte type = (j % 50 == 0) ? TYPE_GLOBAL : TYPE_SHARDED;
                long p = r.claimSingleMessage(1, 0, j, type);
                r.writeLongData(p, 0, j);
                r.publish(p + 1);
            }
        }
        assertEquals(4000L, joined.get());
    }

    @Test(timeout = 5000)
    public void shardedFenceCachesReadsAndRespectsInterruption() throws Exception {
        AtomicInteger acquireCalls = new AtomicInteger();
        SingleWriterFence backing = new SingleWriterFence();
        IFence countingFence = new IFence() {
            @Override
            public long getAcquire(long lastKnown) {
                acquireCalls.incrementAndGet();
                return backing.getAcquire(lastKnown);
            }

            @Override
            public long getVolatile() {
                return backing.getVolatile();
            }

            @Override
            public long getOpaque() {
                return backing.getOpaque();
            }
        };

        ShardedFence sf = ShardedFence.create(new IFence[]{countingFence}, id -> 0, WaitStrategy.BACKOFF);
        assertFalse(sf.isReadyForId(0, 10));
        assertEquals(1, acquireCalls.get());

        backing.setRelease(100);
        assertTrue(sf.isReadyForId(0, 10));
        assertEquals(2, acquireCalls.get());
        // Cached hit: must NOT call getAcquire again
        assertTrue(sf.isReadyForId(0, 50));
        assertTrue(sf.awaitForId(0, 100));
        assertTrue(sf.isAllReady(100));
        assertEquals(2, acquireCalls.get());

        // Blocking wait must return false when interrupted
        AtomicBoolean awaitResult = new AtomicBoolean(true);
        CountDownLatch waiting = new CountDownLatch(1);
        Thread waiter = new Thread(() -> {
            waiting.countDown();
            awaitResult.set(sf.awaitForId(0, 200));
        });
        waiter.start();
        assertTrue(waiting.await(1, TimeUnit.SECONDS));
        Thread.sleep(20);
        waiter.interrupt();
        waiter.join(2000);
        assertFalse(waiter.isAlive());
        assertFalse(awaitResult.get());
    }
}
