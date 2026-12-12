package exchange.core2.revelator;

import org.agrona.BitUtil;
import org.agrona.UnsafeApi;

import java.lang.foreign.MemorySegment;
import java.util.Objects;

/**
 * The longs of the ring, read and written through Unsafe: a base object (the long[] on the heap, null off the heap) and
 * the address of element 0. Nothing is checked on the way: Revelator keeps its indexes inside the ring, and a handler
 * has to stay inside the message it is given. Unsafe needs --add-opens java.base/jdk.internal.misc=ALL-UNNAMED.
 * <p>
 * Memory the caller gives is not watched either: a ring over memory freed while a processor reads it crashes the JVM
 * instead of throwing. It has to outlive the processors.
 */
public final class Ring {

    private static final long LONG_ARRAY_BASE = UnsafeApi.arrayBaseOffset(long[].class);

    private final Object base;
    private final long address;
    private final int size;
    private final MemorySegment segment;

    private Ring(final Object base, final long address, final int size, final MemorySegment segment) {
        this.base = base;
        this.address = address;
        this.size = size;
        this.segment = segment;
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
        // a heap segment has to be over a long[]: on any other array a long cannot be accessed as one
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
        final int size = (int) longs;
        if (segment.isNative()) {
            return new Ring(null, segment.address(), size, segment);
        }
        // on the heap address() is where the segment starts in its array
        return new Ring(segment.heapBase().orElseThrow(), LONG_ARRAY_BASE + segment.address(), size, segment);
    }

    public long get(final int index) {
        return UnsafeApi.getLong(base, address + ((long) index << 3));
    }

    public void set(final int index, final long value) {
        UnsafeApi.putLong(base, address + ((long) index << 3), value);
    }

    public long getAcquire(final int index) {
        return UnsafeApi.getLongAcquire(base, address + ((long) index << 3));
    }

    public void setRelease(final int index, final long value) {
        UnsafeApi.putLongRelease(base, address + ((long) index << 3), value);
    }

    /**
     * Copies length longs of src from srcOffset to the ring from index on. Both ranges are checked: a bulk copy is
     * rare enough to afford it, and it is what System.arraycopy did on the long[] ring.
     */
    public void copyFrom(final int index, final long[] src, final int srcOffset, final int length) {
        Objects.checkFromIndexSize(srcOffset, length, src.length);
        Objects.checkFromIndexSize(index, length, size);
        UnsafeApi.copyMemory(src, LONG_ARRAY_BASE + ((long) srcOffset << 3),
                base, address + ((long) index << 3), (long) length << 3);
    }

    /**
     * @return longs in the ring
     */
    public int size() {
        return size;
    }

    /**
     * @return the same memory as a segment, for code that reads it its own way (an SBE decoder over the address, for
     * example); it is checked on every access, this class is not
     */
    public MemorySegment segment() {
        return segment;
    }
}
