package com.rmtronics.edr.ingest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rmtronics.edr.common.EventName;
import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.common.Timestamps;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * Wire JSON to a typed row, or to a reason it cannot become one. This is the whole of the
 * ingest job's judgement, and it is a pure static function of (bytes, clock) so the tests
 * that matter run in milliseconds against no cluster at all.
 *
 * <p><b>Unknown fields are preserved, not dropped.</b> Every JSON field this class does not
 * recognise — a new key at the top level, inside {@code metadata}, or inside
 * {@code event_data} — lands in the {@code extras} map. A sensor fleet upgrades over
 * months, so the day a new sensor version starts emitting {@code file_hash} is months
 * before the day the typed column exists; without extras that window is permanent data
 * loss, and with it the backfill is a single {@code UPDATE ... SET file_hash =
 * extras['file_hash']} once the column lands. Extras keys are the bare field names, matching
 * the flat typed schema, so promoting one to a column is a rename-free copy.
 *
 * <p>Recognition is positional: {@code customer_id} is a known field, but a
 * {@code customer_id} appearing under {@code event_data} is not where the contract puts it,
 * so it goes to extras rather than being silently read into the typed column or silently
 * discarded.
 */
public final class EventNormalizer {

    private static final String METADATA = "metadata";
    private static final String EVENT_DATA = "event_data";

    // ObjectMapper is thread-safe once configured and expensive to build; one per JVM.
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static NormalizeResult normalize(byte[] payload, Instant ingestedAt) {
        if (payload == null || payload.length == 0) {
            // Kafka tombstones and empty records: nothing to parse, but the offset is still
            // evidence, so it goes to the DLQ rather than being dropped on the floor
            return new NormalizeResult.Rejected("empty payload");
        }
        JsonNode root;
        try {
            root = MAPPER.readTree(payload);
        } catch (Exception e) {
            return new NormalizeResult.Rejected("malformed JSON: " + e.getMessage());
        }
        return normalize(root, ingestedAt);
    }

    /** Convenience overload for tests and for replaying a DLQ row, whose payload is text. */
    public static NormalizeResult normalize(String payload, Instant ingestedAt) {
        return normalize(payload == null ? null : payload.getBytes(StandardCharsets.UTF_8), ingestedAt);
    }

    private static NormalizeResult normalize(JsonNode root, Instant ingestedAt) {
        if (root == null || !root.isObject()) {
            return new NormalizeResult.Rejected("payload is not a JSON object");
        }
        JsonNode metadata = root.get(METADATA);
        if (metadata == null || !metadata.isObject()) {
            return new NormalizeResult.Rejected("metadata object is missing");
        }

        Map<String, String> extras = new LinkedHashMap<>();
        collectUnknown(root, Set.of(METADATA, EVENT_DATA), extras);
        collectUnknown(metadata, Fields.METADATA, extras);

        // Metadata is required in full. The Iceberg schema leaves sensor_version nullable,
        // but the wire contract does not: a sensor emitting half its metadata is a sensor
        // worth seeing in the DLQ, not a silently degraded row in the events table.
        for (String required : new String[]{
                Fields.CUSTOMER_ID, Fields.EVENT_UNIQUE_ID, Fields.EVENT_NAME,
                Fields.EVENT_TIMESTAMP, Fields.SENSOR_ID, Fields.SENSOR_VERSION}) {
            if (text(metadata, required) == null) {
                return new NormalizeResult.Rejected("metadata." + required + " is missing or blank");
            }
        }

        String rawName = text(metadata, Fields.EVENT_NAME);
        EventName eventName = EventName.parseOrNull(rawName);
        if (eventName == null) {
            // An unknown name means we cannot derive event_class, and event_class is a
            // partition column — so unlike an unknown field, this one cannot be absorbed.
            return new NormalizeResult.Rejected("unknown event_name: " + rawName);
        }

        String rawTimestamp = text(metadata, Fields.EVENT_TIMESTAMP);
        Instant eventTimestamp;
        try {
            eventTimestamp = Timestamps.parse(rawTimestamp);
        } catch (RuntimeException e) {
            // The other partition column. Same reasoning: unplaceable in time, unwritable.
            return new NormalizeResult.Rejected("unparseable event_timestamp: " + rawTimestamp);
        }

        JsonNode eventData = root.get(EVENT_DATA);
        if (eventData != null && eventData.isObject()) {
            collectUnknown(eventData, Fields.EVENT_DATA, extras);
        } else if (eventData != null && !eventData.isNull()) {
            // structurally wrong, but the event's identity, name and time are all intact —
            // keeping the row and parking the payload beats dead-lettering a valid event
            extras.put(EVENT_DATA, eventData.toString());
            eventData = null;
        }

        return new NormalizeResult.Accepted(new NormalizedEvent(
                text(metadata, Fields.CUSTOMER_ID),
                text(metadata, Fields.EVENT_UNIQUE_ID),
                eventName.name(),
                eventName.eventClass().name(),
                eventTimestamp,
                text(metadata, Fields.SENSOR_ID),
                text(metadata, Fields.SENSOR_VERSION),
                longOrExtra(eventData, Fields.PROCESS_ID, extras),
                instantOrExtra(eventData, Fields.PROCESS_START_TIME, extras),
                longOrExtra(eventData, Fields.PARENT_PROCESS_ID, extras),
                text(eventData, Fields.EXECUTABLE_FILE_NAME),
                text(eventData, Fields.COMMAND_LINE),
                text(eventData, Fields.TARGET_FILE),
                text(eventData, Fields.SOURCE_IP_V4),
                intOrExtra(eventData, Fields.SOURCE_PORT, extras),
                text(eventData, Fields.DESTINATION_IP_V4),
                intOrExtra(eventData, Fields.DESTINATION_PORT, extras),
                extras,
                ingestedAt));
    }

    /** Every child of {@code node} whose name is not in {@code known}, stringified into extras. */
    private static void collectUnknown(JsonNode node, Set<String> known, Map<String, String> extras) {
        node.properties().forEach(entry -> {
            if (!known.contains(entry.getKey()) && !entry.getValue().isNull()) {
                extras.put(entry.getKey(), stringify(entry.getValue()));
            }
        });
    }

    /** Scalars keep their own text; objects and arrays keep their compact JSON. */
    private static String stringify(JsonNode value) {
        return value.isValueNode() ? value.asText() : value.toString();
    }

    private static String text(JsonNode node, String field) {
        if (node == null) {
            return null;
        }
        JsonNode value = node.get(field);
        if (value == null || value.isNull()) {
            return null;
        }
        String text = value.isValueNode() ? value.asText() : value.toString();
        return text.isBlank() ? null : text;
    }

    /**
     * A malformed optional field costs that field, never the event. The bad value is parked
     * in extras with its original text, so nothing is lost and the row stays queryable —
     * dead-lettering a whole ProcessStart because one port was "n/a" would throw away the
     * process lineage a rule needs.
     */
    private static Long longOrExtra(JsonNode eventData, String field, Map<String, String> extras) {
        String raw = text(eventData, field);
        if (raw == null) {
            return null;
        }
        try {
            return Long.valueOf(raw.trim());
        } catch (NumberFormatException e) {
            extras.put(field, raw);
            return null;
        }
    }

    private static Integer intOrExtra(JsonNode eventData, String field, Map<String, String> extras) {
        String raw = text(eventData, field);
        if (raw == null) {
            return null;
        }
        try {
            return Integer.valueOf(raw.trim());
        } catch (NumberFormatException e) {
            extras.put(field, raw);
            return null;
        }
    }

    private static Instant instantOrExtra(JsonNode eventData, String field, Map<String, String> extras) {
        String raw = text(eventData, field);
        if (raw == null) {
            return null;
        }
        try {
            return Timestamps.parse(raw);
        } catch (RuntimeException e) {
            extras.put(field, raw);
            return null;
        }
    }

    private EventNormalizer() {
    }
}
