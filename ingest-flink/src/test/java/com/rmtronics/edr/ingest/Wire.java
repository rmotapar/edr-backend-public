package com.rmtronics.edr.ingest;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * Wire-format fixtures, written as the JSON text a sensor actually puts on the topic rather
 * than as a builder — the normalizer's whole job is reading that text, so a test that never
 * shows it is testing the wrong thing.
 */
final class Wire {

    static final String CUSTOMER = "013521DD-0000-4000-8000-000000000001";
    static final String SENSOR = "4ABE5832-0000-4000-8000-000000000001";
    static final String EVENT_ID = "6D1E9A70-0000-4000-8000-000000000001";
    static final String VERSION = "7.14.2";
    static final Instant INGESTED_AT = Instant.parse("2026-08-05T09:30:00Z");

    /** Metadata as the assignment spells it, including the basic-format "+0000" offset. */
    static String metadata() {
        return """
                {"customer_id": "%s",
                 "event_unique_id": "%s",
                 "event_name": "%s",
                 "event_timestamp": "2026-08-01T12:00:00+0000",
                 "sensor_id": "%s",
                 "sensor_version": "%s"}""";
    }

    static String event(String eventName, String eventData) {
        String metadata = metadata().formatted(CUSTOMER, EVENT_ID, eventName, SENSOR, VERSION);
        return "{\"metadata\": " + metadata + ", \"event_data\": " + eventData + "}";
    }

    static NormalizedEvent accept(String json) {
        NormalizeResult result = EventNormalizer.normalize(json, INGESTED_AT);
        return assertInstanceOf(NormalizeResult.Accepted.class, result).event();
    }

    static String reject(String json) {
        NormalizeResult result = EventNormalizer.normalize(json, INGESTED_AT);
        return assertInstanceOf(NormalizeResult.Rejected.class, result).error();
    }

    private Wire() {
    }
}
