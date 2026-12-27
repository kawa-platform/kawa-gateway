package io.jonasg.kawa.dataflows;

import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.SimpleRecord;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;

class RecordBatchesTest {

    /// The size of a v2 batch header; the (possibly compressed) records follow it.
    private static final int BATCH_HEADER_BYTES = 61;

    @Test
    void findsRecordsInABatch() {
        // when / then
        assertThat(RecordBatches.hasRecords(Records.of(3))).isTrue();
    }

    @Test
    void readsTheBatchHeaderWithoutDecompressingTheRecords() {
        // given: a compressed batch whose payload is garbage, so decompressing or iterating it fails
        MemoryRecords records = MemoryRecords.withRecords(Compression.gzip().build(),
                new SimpleRecord("a".getBytes()), new SimpleRecord("b".getBytes()), new SimpleRecord("c".getBytes()));
        ByteBuffer corrupted = records.buffer().duplicate();
        for (int i = BATCH_HEADER_BYTES; i < corrupted.limit(); i++) {
            corrupted.put(i, (byte) 0x55);
        }

        // when / then
        assertThat(RecordBatches.hasRecords(MemoryRecords.readableRecords(corrupted))).isTrue();
    }

    @Test
    void findsTheCompleteBatchBeforeOneThatIsCutOff() {
        // given: a fetch response may end in a partial batch, which the consumer discards
        MemoryRecords records = concat(Records.of(3), Records.of(4));
        ByteBuffer truncated = records.buffer().duplicate();
        truncated.limit(truncated.limit() - 5);

        // when / then
        assertThat(RecordBatches.hasRecords(MemoryRecords.readableRecords(truncated.slice()))).isTrue();
    }

    @Test
    void findsNoRecordsInABatchThatIsCutOff() {
        // given
        ByteBuffer truncated = Records.of(3).buffer().duplicate();
        truncated.limit(truncated.limit() - 5);

        // when / then
        assertThat(RecordBatches.hasRecords(MemoryRecords.readableRecords(truncated.slice()))).isFalse();
    }

    @Test
    void findsRecordsAfterAControlBatch() {
        // when / then
        assertThat(RecordBatches.hasRecords(concat(Records.commitMarker(), Records.of(2)))).isTrue();
    }

    @Test
    void findsNoRecordsInControlBatchesOnly() {
        // when / then
        assertThat(RecordBatches.hasRecords(concat(Records.commitMarker(), Records.commitMarker()))).isFalse();
    }

    @Test
    void findsNoRecordsInEmptyRecords() {
        // when / then
        assertThat(RecordBatches.hasRecords(MemoryRecords.EMPTY)).isFalse();
        assertThat(RecordBatches.hasRecords(null)).isFalse();
    }

    private static MemoryRecords concat(MemoryRecords first, MemoryRecords second) {
        ByteBuffer buffer = ByteBuffer.allocate(first.sizeInBytes() + second.sizeInBytes());
        buffer.put(first.buffer().duplicate()).put(second.buffer().duplicate()).flip();
        return MemoryRecords.readableRecords(buffer);
    }
}
