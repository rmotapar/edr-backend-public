package com.rmtronics.edr.ingest;

import com.rmtronics.edr.common.Fields;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;

import static com.rmtronics.edr.ingest.Wire.CUSTOMER;
import static com.rmtronics.edr.ingest.Wire.EVENT_ID;
import static com.rmtronics.edr.ingest.Wire.INGESTED_AT;
import static com.rmtronics.edr.ingest.Wire.SENSOR;
import static com.rmtronics.edr.ingest.Wire.VERSION;
import static com.rmtronics.edr.ingest.Wire.event;
import static com.rmtronics.edr.ingest.Wire.reject;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The other half of the contract: what cannot be written, and what is kept when it cannot.
 * Every case here is a record that would otherwise either crash the job or vanish; the point
 * of the dead-letter table is that it does neither, and that the bytes it keeps are good
 * enough to replay once the cause is fixed.
 */
class DeadLetterRoutingTest {

    @ParameterizedTest
    @ValueSource(strings = {
            Fields.CUSTOMER_ID, Fields.EVENT_UNIQUE_ID, Fields.EVENT_NAME,
            Fields.EVENT_TIMESTAMP, Fields.SENSOR_ID, Fields.SENSOR_VERSION})
    void missingMetadataFieldIsDeadLettered(String field) {
        String error = reject(without(field));

        assertTrue(error.contains(field), () -> "error should name the field at fault, got: " + error);
    }

    @Test
    void unknownEventNameIsDeadLettered() {
        // an unknown field is absorbed into extras; an unknown event_name cannot be, because
        // event_class is derived from it and event_class is a partition column
        String error = reject(event("ProcessInjected", "{}"));

        assertTrue(error.contains("ProcessInjected"), error);
    }

    @Test
    void unparseableTimestampIsDeadLettered() {
        String error = reject(event("SensorStart", "{}")
                .replace("2026-08-01T12:00:00+0000", "last tuesday"));

        assertTrue(error.contains("event_timestamp"), error);
    }

    @Test
    void malformedJsonIsDeadLettered() {
        String error = reject(event("SensorStart", "{}").substring(0, 60));

        assertTrue(error.startsWith("malformed JSON"), error);
    }

    @Test
    void emptyPayloadIsDeadLettered() {
        // a Kafka tombstone still has an offset, and the offset is evidence
        NormalizeResult tombstone = EventNormalizer.normalize((byte[]) null, INGESTED_AT);

        assertEquals("empty payload", reject(""));
        assertEquals("empty payload", assertInstanceOf(NormalizeResult.Rejected.class, tombstone).error());
    }

    @Test
    void payloadWithoutMetadataIsDeadLettered() {
        assertTrue(reject("{\"event_data\": {\"process_id\": 1}}").contains("metadata"));
    }

    @Test
    void nonObjectPayloadIsDeadLettered() {
        assertTrue(reject("[1, 2, 3]").contains("not a JSON object"));
    }

    @Test
    void deadLetterCarriesTheOriginalBytesAndItsKafkaCoordinates() {
        // deliberately unparseable *and* not valid UTF-8-clean JSON, so this is a payload no
        // amount of re-serialising from a parsed tree could reproduce
        byte[] payload = "{\"metadata\": {\"customer_id\": \"💥\", ".getBytes(StandardCharsets.UTF_8);
        String error = ((NormalizeResult.Rejected) EventNormalizer.normalize(payload, INGESTED_AT)).error();

        DlqRecord dlq = DlqRecord.from(new RawEvent(payload, 7, 918_273L), error, INGESTED_AT);

        assertArrayEquals(payload, dlq.raw());
        assertEquals(7, dlq.kafkaPartition());
        assertEquals(918_273L, dlq.kafkaOffset());
        assertEquals(INGESTED_AT, dlq.receivedAt());
        assertEquals(error, dlq.error());
    }

    /** The full metadata block minus one field, which is what a partially-upgraded sensor emits. */
    private static String without(String field) {
        String json = event("SensorStart", "{}");
        String value = switch (field) {
            case Fields.CUSTOMER_ID -> CUSTOMER;
            case Fields.EVENT_UNIQUE_ID -> EVENT_ID;
            case Fields.EVENT_NAME -> "SensorStart";
            case Fields.EVENT_TIMESTAMP -> "2026-08-01T12:00:00+0000";
            case Fields.SENSOR_ID -> SENSOR;
            default -> VERSION;
        };
        return json.replace("\"%s\": \"%s\"".formatted(field, value), "\"unrelated\": \"x\"");
    }
}
