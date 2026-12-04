package exchange.core2.revelator.buffers;

/**
 * 128 bytes of padding in front of the fields of a column, as in SingleWriterFence. Every stage reads these fields on
 * every message, and nobody writes them, but a column is small: next to it in the heap there may be an object another
 * thread writes all the time, such as the scratch message of a stage. Which one is there depends on the last GC.
 */
abstract class ColumnLhsPad {
    // fills the gap after the object header, so no field of a subclass gets there
    int p00;
    long p01, p02, p03, p04, p05, p06, p07, p08, p09, p10, p11, p12, p13, p14, p15, p16;
}
