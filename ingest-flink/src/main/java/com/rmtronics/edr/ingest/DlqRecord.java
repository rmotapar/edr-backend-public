package com.rmtronics.edr.ingest;

import java.time.Instant;

/**
 * One row of {@code edr.dlq_events}. Partition and offset are kept because they are the
 * only way to answer the question an on-call engineer actually asks — "is this one bad
 * sensor or one bad hour of one topic partition" — and because they make a targeted
 * replay possible without re-reading the whole topic.
 */
public record DlqRecord(Instant receivedAt, String error, byte[] raw, int kafkaPartition, long kafkaOffset) {

    /**
     * The raw array is stored by reference rather than copied: it is the buffer the Kafka
     * deserializer already allocated for this record and nothing else holds it, so copying
     * would double the allocation cost of the failure path for no safety gained.
     */
    public static DlqRecord from(RawEvent source, String error, Instant receivedAt) {
        return new DlqRecord(receivedAt, error, source.payload, source.partition, source.offset);
    }
}
