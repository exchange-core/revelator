package exchange.core2.revelator;

import org.agrona.BitUtil;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Objects;

/**
 * The longs of the ring.
 * <p>
 * Off the heap, through the FFM API without the checks it can be spared: one segment over all memory,
 * {@code MemorySegment.NULL.reinterpret(Long.MAX_VALUE)}, held in a static final field, at the address of the ring: the
 * JIT sees a constant segment of the global arena, so there is no liveness check, and the bounds are
 * 0..Long.MAX_VALUE. Plain reads and writes are JAVA_LONG_UNALIGNED, with no alignment check (the ring is aligned to 8
 * bytes anyway, Ring.of checks it); acquire and release need an aligned layout. Nothing checks that an index is inside
 * the ring, and memory freed while a processor reads it is not noticed, as with Unsafe: the ring has to outlive the
 * processors. reinterpret is a restricted method, so this needs --enable-native-access (no --add-opens).
 * <p>
 * On the heap, the long[] itself: plain array access and an array element VarHandle, the code of a ring that is a
 * long[] (0.6), with no FFM on the path. A heap ring has to be a whole long[], not a slice of one.
 * <p>
 * Only the kind of ring a JVM creates gets loaded, so the JIT sees one implementation and calls it directly.
 */
public abstract sealed class Ring permits Ring.Native, Ring.Heap {

    final int size;
    final MemorySegment segment;

    private Ring(final MemorySegment segment, final int size) {
        this.segment = segment;
        this.size = size;
    }

    /**
     * @param segment a power of two of longs, 1024..2^30, aligned to 8 bytes and writable: memory off the heap, or a
     *                whole long[] on it. The processors are threads of their own, so not of a confined arena
     */
    public static Ring of(final MemorySegment segment) {
        final long longs = segment.byteSize() >>> 3;
        if (longs < 1024 || longs > 1 << 30 || !BitUtil.isPowerOfTwo(longs) || (segment.byteSize() & 7) != 0) {
            throw new IllegalArgumentException("ring must be a power of two of longs, 1024..2^30: " + segment.byteSize() + " bytes");
        }
        // a heap segment has to be over a long[]: acquire and release need longs aligned to 8, which another array is not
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
        if (segment.isNative()) {
            return new Native(segment, (int) longs);
        }
        // on the heap address() is the offset of the segment in its array
        final long[] array = (long[]) segment.heapBase().orElseThrow();
        if (segment.address() != 0 || array.length != longs) {
            throw new IllegalArgumentException("ring on the heap must be a whole long[], not a slice: " + segment);
        }
        return new Heap(segment, array);
    }

    public abstract long get(int index);

    public abstract void set(int index, long value);

    public abstract long getAcquire(int index);

    public abstract void setRelease(int index, long value);

    /**
     * Copies length longs of src from srcOffset to the ring from index on. Both ranges are checked.
     */
    public abstract void copyFrom(int index, long[] src, int srcOffset, int length);

    /**
     * @return longs in the ring
     */
    public final int size() {
        return size;
    }

    /**
     * @return the memory of the ring as a segment, for code that reads it its own way (an SBE decoder over the
     * address, for example)
     */
    public final MemorySegment segment() {
        return segment;
    }

    static final class Native extends Ring {

        /** all memory, for absolute addresses: the global arena, never closed */
        private static final MemorySegment ALL = MemorySegment.NULL.reinterpret(Long.MAX_VALUE);

        /** acquire and release need natural alignment: coordinates (MemorySegment, long offset) */
        private static final VarHandle ATOMIC = ValueLayout.JAVA_LONG.varHandle();

        private static final ValueLayout.OfLong PLAIN = ValueLayout.JAVA_LONG_UNALIGNED;

        private final long address;

        private Native(final MemorySegment segment, final int size) {
            super(segment, size);
            this.address = segment.address();
        }

        @Override
        public long get(final int index) {
            return ALL.get(PLAIN, address + ((long) index << 3));
        }

        @Override
        public void set(final int index, final long value) {
            ALL.set(PLAIN, address + ((long) index << 3), value);
        }

        @Override
        public long getAcquire(final int index) {
            return (long) ATOMIC.getAcquire(ALL, address + ((long) index << 3));
        }

        @Override
        public void setRelease(final int index, final long value) {
            ATOMIC.setRelease(ALL, address + ((long) index << 3), value);
        }

        @Override
        public void copyFrom(final int index, final long[] src, final int srcOffset, final int length) {
            Objects.checkFromIndexSize(index, length, size);
            MemorySegment.copy(src, srcOffset, ALL, PLAIN, address + ((long) index << 3), length);
        }
    }

    static final class Heap extends Ring {

        private static final VarHandle LONGS = MethodHandles.arrayElementVarHandle(long[].class);

        private final long[] array;

        private Heap(final MemorySegment segment, final long[] array) {
            super(segment, array.length);
            this.array = array;
        }

        @Override
        public long get(final int index) {
            return array[index];
        }

        @Override
        public void set(final int index, final long value) {
            array[index] = value;
        }

        @Override
        public long getAcquire(final int index) {
            return (long) LONGS.getAcquire(array, index);
        }

        @Override
        public void setRelease(final int index, final long value) {
            LONGS.setRelease(array, index, value);
        }

        @Override
        public void copyFrom(final int index, final long[] src, final int srcOffset, final int length) {
            System.arraycopy(src, srcOffset, array, index, length);
        }
    }
}
