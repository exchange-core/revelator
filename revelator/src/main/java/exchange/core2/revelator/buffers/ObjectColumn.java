package exchange.core2.revelator.buffers;

import exchange.core2.revelator.RevelatorConfig;

import java.util.Objects;

abstract class ObjectColumnFields extends ColumnLhsPad {
    final Object[] values;
    final int mask;

    ObjectColumnFields(final int capacity) {
        this.values = new Object[capacity];
        this.mask = capacity - 1;
    }
}

/**
 * Dense single-writer ring column of object references indexed by a frame's 0-based {@code frameOrdinal}.
 * <p>
 * References remain live until overwritten or cleared. When a column has a single final consumer, that consumer may
 * call {@link #getAndClear(long)} or {@link #clear(long)} to avoid retaining large payloads between laps. When
 * multiple stages read the same slot concurrently, readers must only call {@link #get(long)} and let the single
 * writer overwrite (or {@code set(ordinal, null)}) on reuse once all readers have advanced past the previous lap.
 */
public final class ObjectColumn<T> extends ObjectColumnFields {

    long p17, p18, p19, p20, p21, p22, p23, p24, p25, p26, p27, p28, p29, p30, p31, p32;

    public static <T> ObjectColumn<T> create(final int capacity) {
        return new ObjectColumn<>(ColumnSizing.requirePowerOfTwoCapacity(capacity));
    }

    /**
     * Creates a column sized for the worst-case number of live frames in {@code config} (assuming 0-long payloads).
     */
    public static <T> ObjectColumn<T> forRing(final RevelatorConfig config) {
        return forRing(config, 0);
    }

    /**
     * Creates a column sized for {@code config} when every data frame carries at least {@code minPayloadLongs} words.
     */
    public static <T> ObjectColumn<T> forRing(final RevelatorConfig config, final int minPayloadLongs) {
        return new ObjectColumn<>(ColumnSizing.capacityForRing(Objects.requireNonNull(config), minPayloadLongs));
    }

    private ObjectColumn(final int capacity) {
        super(capacity);
    }

    public int capacity() {
        return values.length;
    }

    @SuppressWarnings("unchecked")
    public T get(final long frameOrdinal) {
        return (T) values[(int) frameOrdinal & mask];
    }

    public void set(final long frameOrdinal, final T value) {
        values[(int) frameOrdinal & mask] = value;
    }

    /**
     * Clears the slot to {@code null}. Safe only when called by the writer before reuse or by the sole/last reader
     * after all concurrent readers have finished with this ordinal.
     */
    public void clear(final long frameOrdinal) {
        values[(int) frameOrdinal & mask] = null;
    }

    /**
     * Reads the slot and clears it to {@code null}. Safe only when this caller is the sole/last reader of this slot.
     */
    @SuppressWarnings("unchecked")
    public T getAndClear(final long frameOrdinal) {
        final int idx = (int) frameOrdinal & mask;
        final T value = (T) values[idx];
        values[idx] = null;
        return value;
    }
}
