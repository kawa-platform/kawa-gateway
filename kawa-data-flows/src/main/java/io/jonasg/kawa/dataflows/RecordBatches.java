package io.jonasg.kawa.dataflows;

import org.apache.kafka.common.record.internal.BaseRecords;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.jspecify.annotations.Nullable;

import java.nio.ByteBuffer;

/// Reads the headers of v2 record batches in place, without decompressing or iterating their records.
public final class RecordBatches {

    /// The base offset and batch length fields, which the batch length does not count.
    private static final int LOG_OVERHEAD = 12;
    private static final int MAGIC_OFFSET = 16;
    private static final int ATTRIBUTES_OFFSET = 21;
    private static final int HEADER_SIZE = 61;
    private static final int CONTROL_FLAG = 0x20;

    private RecordBatches() {
    }

    /// Whether `records` holds a batch of data records. A batch that is cut off at the end is ignored, and so are
    /// control batches (transaction markers).
    public static boolean hasRecords(@Nullable BaseRecords records) {
        if (!(records instanceof MemoryRecords memoryRecords)) {
            return false;
        }
        ByteBuffer buffer = memoryRecords.buffer();
        int position = buffer.position();
        int limit = buffer.limit();
        while (limit - position >= HEADER_SIZE) {
            int size = LOG_OVERHEAD + buffer.getInt(position + 8);
            if (size < HEADER_SIZE || size > limit - position) {
                break;
            }
            if (buffer.get(position + MAGIC_OFFSET) == 2 && (buffer.getShort(position + ATTRIBUTES_OFFSET) & CONTROL_FLAG) == 0) {
                return true;
            }
            position += size;
        }
        return false;
    }
}
