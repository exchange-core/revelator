package exchange.core2.revelator;

import org.agrona.BitUtil;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.VarHandle;

/**
 * The longs of the ring, read and written through the FFM API: a {@link VarHandle} of {@link ValueLayout#JAVA_LONG}
 * over the segment, memory off the heap or a long[] on it. Every access is checked as FFM checks it (bounds, and that
 * the segment is still alive), so no JVM option is needed and memory freed while a processor reads it throws instead of
 * crashing the JVM. The ring still has to outlive the processors.
 */
public final class Ring {

    /** coordinates (MemorySegment, long offset in bytes); aligned: every element is at a multiple of 8 */
    private static final VarHandle LONG = ValueLayout.JAVA_LONG.varHandle();

    private final MemorySegment segment;
    private final int size;

    private Ring(final MemorySegment segment, final int size) {
        this.segment = segment;
        this.size = size;
    }

    /**
     * @param segment a power of two of longs, 1024..2^30, aligned to 8 bytes and writable: memory off the heap, or a
     *                long[] on it. The processors are threads of their own, so not of a confined arena
     */
    public static Ring of(final MemorySegment segment) {
        final long longs = segment.byteSize() >>> 3;
        if (longs < 1024 || longs > 1 << 30 || !BitUtil.isPowerOfTwo(longs) || (segment.byteSize() & 7) != 0) {
            throw new IllegalArgumentException("ring must be a power of two of longs, 1024..2^30: " + segment.byteSize() + " bytes");
        }
        // a heap segment has to be over a long[]: JAVA_LONG is aligned to 8, which a segment over another array is not
        if ((segment.address() & 7) != 0 || segment.isReadOnly()
                || (!segment.isNative() && !(segment.heapBase().orElse(null) instanceof long[]))) {
            throw new IllegalArgumentException("ring must be writable and aligned to 8 bytes: " + segment);
        }
        // accepted, a confined segment fails the first processor on its first read (WrongThreadException). A thread
        // never started cannot be the owner of anything: if it may access the segment, so may every processor
        if (!segment.scope().isAlive() || !segment.isAccessibleBy(Thread.ofVirtual().unstarted(() -> { }))) {
            throw new IllegalArgumentException("ring must be alive and accessible from any thread, not of a confined arena: "
                    + segment);
        }
        return new Ring(segment, (int) longs);
    }

    public long get(final int index) {
        return (long) LONG.get(segment, (long) index << 3);
    }

    public void set(final int index, final long value) {
        LONG.set(segment, (long) index << 3, value);
    }

    public long getAcquire(final int index) {
        return (long) LONG.getAcquire(segment, (long) index << 3);
    }

    public void setRelease(final int index, final long value) {
        LONG.setRelease(segment, (long) index << 3, value);
    }

    /**
     * Copies length longs of src from srcOffset to the ring from index on. Both ranges are checked.
     */
    public void copyFrom(final int index, final long[] src, final int srcOffset, final int length) {
        MemorySegment.copy(src, srcOffset, segment, ValueLayout.JAVA_LONG, (long) index << 3, length);
    }

    /**
     * @return longs in the ring
     */
    public int size() {
        return size;
    }

    /**
     * @return the memory of the ring as a segment, for code that reads it its own way (an SBE decoder over the
     * address, for example)
     */
    public MemorySegment segment() {
        return segment;
    }
}
