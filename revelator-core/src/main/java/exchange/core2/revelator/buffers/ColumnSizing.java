package exchange.core2.revelator.buffers;

import exchange.core2.revelator.FrameLayout;
import exchange.core2.revelator.Revelator;
import exchange.core2.revelator.RevelatorConfig;
import org.agrona.BitUtil;

final class ColumnSizing {

    private ColumnSizing() {
    }

    static int requirePowerOfTwoCapacity(final int capacity) {
        if (capacity <= 0 || !BitUtil.isPowerOfTwo(capacity)) {
            throw new IllegalArgumentException("column capacity must be a positive power of two: " + capacity);
        }
        return capacity;
    }

    /**
     * Computes a power-of-two column capacity guaranteed to cover the maximum number of data frames that can be
     * simultaneously live in the ring for the given layout and minimum payload size (including wrap and lap-0
     * unaligned start).
     */
    static int capacityForRing(final RevelatorConfig config, final int minPayloadLongs) {
        if (minPayloadLongs < 0) {
            throw new IllegalArgumentException("minPayloadLongs must be non-negative: " + minPayloadLongs);
        }
        final int bufferSize = config.getBufferSize();
        final FrameLayout layout = config.getFrameLayout();
        final long fullSize = (long) Revelator.MSG_HEADER_SIZE + minPayloadLongs;
        if (fullSize >= bufferSize) {
            throw new IllegalArgumentException("min frame size " + fullSize + " must be smaller than ring " + bufferSize);
        }
        final long stride = layout.isAligned() ? ((fullSize + 7L) & ~7L) : fullSize;
        final long maxLive = bufferSize >= 2L * fullSize
                ? 2L + (bufferSize - 2L * fullSize) / stride
                : 1L;
        if (maxLive > (1 << 30)) {
            throw new IllegalArgumentException("required column capacity exceeds 2^30: " + maxLive);
        }
        return BitUtil.findNextPositivePowerOfTwo((int) maxLive);
    }
}
