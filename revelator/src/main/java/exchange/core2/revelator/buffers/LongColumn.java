package exchange.core2.revelator.buffers;

import exchange.core2.revelator.RevelatorConfig;

import java.util.Objects;

abstract class LongColumnFields extends ColumnLhsPad {
    final long[] values;
    final int mask;

    LongColumnFields(final int capacity) {
        this.values = new long[capacity];
        this.mask = capacity - 1;
    }
}

/**
 * Dense single-writer ring column of {@code long} values indexed by a frame's 0-based {@code frameOrdinal}.
 * <p>
 * Safe to reuse without an extra fence as long as {@link #capacity()} covers the maximum number of simultaneously
 * live frames in the input ring and every reader of this column is included in the runtime's releasing fence.
 */
public final class LongColumn extends LongColumnFields {

    long p17, p18, p19, p20, p21, p22, p23, p24, p25, p26, p27, p28, p29, p30, p31, p32;

    public static LongColumn create(final int capacity) {
        return new LongColumn(ColumnSizing.requirePowerOfTwoCapacity(capacity));
    }

    /**
     * Creates a column sized for the worst-case number of live frames in {@code config} (assuming 0-long payloads).
     */
    public static LongColumn forRing(final RevelatorConfig config) {
        return forRing(config, 0);
    }

    /**
     * Creates a column sized for {@code config} when every data frame carries at least {@code minPayloadLongs} words.
     */
    public static LongColumn forRing(final RevelatorConfig config, final int minPayloadLongs) {
        return new LongColumn(ColumnSizing.capacityForRing(Objects.requireNonNull(config), minPayloadLongs));
    }

    private LongColumn(final int capacity) {
        super(capacity);
    }

    public int capacity() {
        return values.length;
    }

    public long get(final long frameOrdinal) {
        return values[(int) frameOrdinal & mask];
    }

    public void set(final long frameOrdinal, final long value) {
        values[(int) frameOrdinal & mask] = value;
    }
}
