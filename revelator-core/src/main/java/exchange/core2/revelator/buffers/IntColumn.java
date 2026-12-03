package exchange.core2.revelator.buffers;

import exchange.core2.revelator.RevelatorConfig;

import java.util.Objects;

/**
 * Dense single-writer ring column of {@code int} values indexed by a frame's 0-based {@code frameOrdinal}.
 * <p>
 * Safe to reuse without an extra fence as long as {@link #capacity()} covers the maximum number of simultaneously
 * live frames in the input ring and every reader of this column is included in the runtime's releasing fence.
 */
public final class IntColumn {

    private final int[] values;
    private final int mask;

    public static IntColumn create(final int capacity) {
        return new IntColumn(ColumnSizing.requirePowerOfTwoCapacity(capacity));
    }

    /**
     * Creates a column sized for the worst-case number of live frames in {@code config} (assuming 0-long payloads).
     */
    public static IntColumn forRing(final RevelatorConfig config) {
        return forRing(config, 0);
    }

    /**
     * Creates a column sized for {@code config} when every data frame carries at least {@code minPayloadLongs} words.
     */
    public static IntColumn forRing(final RevelatorConfig config, final int minPayloadLongs) {
        return new IntColumn(ColumnSizing.capacityForRing(Objects.requireNonNull(config), minPayloadLongs));
    }

    private IntColumn(final int capacity) {
        this.values = new int[capacity];
        this.mask = capacity - 1;
    }

    public int capacity() {
        return values.length;
    }

    public int get(final long frameOrdinal) {
        return values[(int) frameOrdinal & mask];
    }

    public void set(final long frameOrdinal, final int value) {
        values[(int) frameOrdinal & mask] = value;
    }
}
