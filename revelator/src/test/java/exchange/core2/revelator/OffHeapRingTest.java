package exchange.core2.revelator;

import exchange.core2.revelator.processors.IFlowProcessorsFactory;
import exchange.core2.revelator.processors.ProcessorsFactories;
import org.junit.Test;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * A ring in memory the caller provides: the same messages come out as from a ring on the heap, and memory a ring
 * cannot live in is refused.
 */
public class OffHeapRingTest {

    @Test(timeout = 10000)
    public void offHeapRingInEveryModeAndLayout() {
        for (Revelator.PublicationMode mode : Revelator.PublicationMode.values()) {
            for (FrameLayout layout : List.of(FrameLayout.packed(), FrameLayout.lineAligned(0))) {
                try (Arena arena = Arena.ofShared()) {
                    final MemorySegment ring = arena.allocate(2048 * 8, 64);
                    ring.fill((byte) 0x5A); // what the memory held before does not matter
                    final long[] seen = {0};
                    try (Revelator r = Revelator.create(ring, ProcessorsFactories.single((b, i, n, t, p, id, k) -> {
                        assertEquals(seen[0], b.get(i));
                        for (int j = 1; j < n; j++) {
                            assertEquals(b.get(i) ^ j, b.get(i + j));
                        }
                        assertEquals(seen[0], id);
                        seen[0]++;
                    }), Thread::new, mode, layout)) {
                        r.start();
                        for (int v = 0; v < 10000; v++) {
                            final int n = 1 + (v * 97) % 500;
                            final long p = r.claimSingleMessage(n, 0, v, (byte) 1);
                            for (int j = 0; j < n; j++) {
                                r.writeLongData(p, j, j == 0 ? v : v ^ j);
                            }
                            r.publish(p + n);
                        }
                    }
                    assertEquals(mode + " " + layout, 10000, seen[0]);
                }
            }
        }
    }

    @Test
    public void memoryARingCannotLiveInIsRefused() {
        try (Arena arena = Arena.ofShared()) {
            final MemorySegment aligned = arena.allocate(4096 * 8, 64);
            assertRefused(aligned.asSlice(0, 1000 * 8), "power of two");
            assertRefused(aligned.asSlice(0, 512 * 8), "power of two");
            assertRefused(aligned.asSlice(4, 1024 * 8), "aligned to 8 bytes");
            assertRefused(aligned.asSlice(0, 1024 * 8).asReadOnly(), "writable");
            // the same memory as it is: taken
            Revelator.create(aligned.asSlice(0, 1024 * 8), nothing(), Thread::new,
                    Revelator.PublicationMode.CURSOR, FrameLayout.packed()).close();
        }
        assertRefused(MemorySegment.ofArray(new byte[1024 * 8]), "aligned to 8 bytes");
        // on the heap only a whole long[]: the ring reads the array itself
        assertRefused(MemorySegment.ofArray(new long[2048]).asSlice(0, 1024 * 8), "whole long[]");
        assertRefused(MemorySegment.ofArray(new long[2048]).asSlice(1024 * 8, 1024 * 8), "whole long[]");
    }

    /**
     * The processors are other threads than the one that creates the ring: a confined segment would fail the first of
     * them on its first read, and the ring with it
     */
    @Test
    public void aSegmentOnlyOneThreadMayAccessIsRefused() {
        try (Arena arena = Arena.ofConfined()) {
            assertRefused(arena.allocate(1024 * 8, 64), "accessible from any thread");
        }
        final Arena closed = Arena.ofShared();
        final MemorySegment ring = closed.allocate(1024 * 8, 64);
        closed.close();
        assertRefused(ring, "alive");
    }

    /**
     * writeLongData from an array copies through Ring.copyFrom: what it writes comes out, and a range outside the
     * array or the ring throws as System.arraycopy did on a long[] ring
     */
    @Test(timeout = 10000)
    public void bulkWriteOffHeapAndItsBounds() {
        try (Arena arena = Arena.ofShared()) {
            final MemorySegment memory = arena.allocate(1024 * 8, 64);
            final long[] src = new long[64];
            for (int j = 0; j < src.length; j++) {
                src[j] = 1000L + j;
            }
            final long[] seen = {0};
            try (Revelator r = Revelator.create(memory, ProcessorsFactories.single((b, i, n, t, p, id, k) -> {
                for (int j = 0; j < n; j++) {
                    assertEquals(1000L + 3 + j, b.get(i + j));
                }
                seen[0]++;
            }), Thread::new, Revelator.PublicationMode.CURSOR, FrameLayout.packed())) {
                r.start();
                for (int v = 0; v < 100; v++) {
                    final long p = r.claimSingleMessage(40, 0, v, (byte) 1);
                    r.writeLongData(p, 0, src, 3, 40);
                    r.publish(p + 40);
                }
                final long p = r.claimSingleMessage(8, 0, 100, (byte) 1);
                assertThrows(IndexOutOfBoundsException.class, () -> r.writeLongData(p, 0, src, 60, 8));
                assertThrows(IndexOutOfBoundsException.class, () -> r.writeLongData(p, 2000, src, 0, 8));
                r.writeLongData(p, 0, src, 3, 8);
                r.publish(p + 8);
            }
            assertEquals(101, seen[0]);
        }
    }

    private static IFlowProcessorsFactory nothing() {
        return ProcessorsFactories.single((b, i, n, t, p, id, k) -> {
        });
    }

    private static void assertRefused(final MemorySegment ring, final String why) {
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> Revelator.create(ring,
                nothing(), Thread::new, Revelator.PublicationMode.CURSOR, FrameLayout.packed()));
        assertTrue(ex.getMessage(), ex.getMessage().contains(why));
    }
}
