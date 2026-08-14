package com.rmtronics.edr.ingest;

import java.io.Serializable;

/**
 * A Kafka record as it arrived, carried through the job unparsed. The bytes are never
 * re-encoded on the way to the dead-letter table, so a replay from {@code edr.dlq_events}
 * feeds the pipeline exactly what the sensor emitted — including whatever made it
 * unparseable in the first place.
 *
 * <p>Written as a mutable POJO with a no-arg constructor on purpose: that is what Flink's
 * type extractor needs to pick the PojoSerializer instead of falling back to Kryo for
 * every record on the hot path.
 */
public final class RawEvent implements Serializable {

    private static final long serialVersionUID = 1L;

    public byte[] payload;
    public int partition;
    public long offset;

    public RawEvent() {
    }

    public RawEvent(byte[] payload, int partition, long offset) {
        this.payload = payload;
        this.partition = partition;
        this.offset = offset;
    }
}
