package io.jonasg.kawa.dataflows;

import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.record.internal.ControlRecordType;
import org.apache.kafka.common.record.internal.EndTransactionMarker;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.SimpleRecord;

import java.util.stream.IntStream;

/// Object Mother for record batches.
final class Records {

    private Records() {
    }

    /// The control batch a broker writes to a partition when a transaction commits.
    static MemoryRecords commitMarker() {
        return MemoryRecords.withEndTransactionMarker(0L, 0L, 0, 7L, (short) 0,
                new EndTransactionMarker(ControlRecordType.COMMIT, 0));
    }

    static MemoryRecords of(int count) {
        return MemoryRecords.withRecords(Compression.NONE,
                IntStream.range(0, count)
                        .mapToObj(i -> new SimpleRecord(("value-" + i).getBytes()))
                        .toArray(SimpleRecord[]::new));
    }
}
