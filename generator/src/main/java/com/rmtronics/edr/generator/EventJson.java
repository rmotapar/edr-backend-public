package com.rmtronics.edr.generator;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.rmtronics.edr.common.EventClass;
import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.common.Timestamps;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * The wire format, and the only place that knows it. Two objects — metadata and
 * event_data — and event_data is written by walking the field list for the event's
 * <em>class</em>, never by dumping whatever the event happens to carry. That makes
 * "a FileCreate never ships process_id" a structural property of the serialiser rather
 * than a convention every call site has to remember.
 *
 * <p>One instance per producing thread: it reuses a byte buffer, which is worth roughly
 * an allocation per event at 500M events/day.
 */
final class EventJson {

    private static final JsonFactory FACTORY = new JsonFactory();

    private static final List<String> METADATA_ORDER = List.of(
            Fields.CUSTOMER_ID, Fields.EVENT_UNIQUE_ID, Fields.EVENT_NAME,
            Fields.EVENT_TIMESTAMP, Fields.SENSOR_ID, Fields.SENSOR_VERSION);

    private static final Map<EventClass, List<String>> EVENT_DATA_ORDER = Map.of(
            EventClass.process, List.of(Fields.PROCESS_ID, Fields.PROCESS_START_TIME, Fields.PARENT_PROCESS_ID,
                    Fields.EXECUTABLE_FILE_NAME, Fields.COMMAND_LINE),
            EventClass.file, List.of(Fields.TARGET_FILE),
            EventClass.network, List.of(Fields.SOURCE_IP_V4, Fields.SOURCE_PORT,
                    Fields.DESTINATION_IP_V4, Fields.DESTINATION_PORT),
            EventClass.sensor, List.of());

    /** Exact cost of the padding wrapper, so --target-event-bytes lands on the number and not near it. */
    private static final int FILLER_OVERHEAD = ",\"extras\":{\"filler\":\"\"}".length();

    /** No character in it needs JSON escaping, so a filler of length n costs exactly n bytes. */
    private static final char[] FILLER_ALPHABET =
            "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_".toCharArray();

    private final ByteArrayOutputStream buffer = new ByteArrayOutputStream(2048);
    private final int targetBytes;

    EventJson(int targetBytes) {
        this.targetBytes = targetBytes;
    }

    static List<String> eventDataFields(EventClass eventClass) {
        return EVENT_DATA_ORDER.get(eventClass);
    }

    byte[] serialize(GeneratedEvent event) {
        byte[] lean = write(event, null);
        if (targetBytes <= 0) {
            return lean;
        }
        int filler = targetBytes - lean.length - FILLER_OVERHEAD;
        if (filler <= 0) {
            return lean;
        }
        return write(event, filler(event.eventUniqueId(), filler));
    }

    private byte[] write(GeneratedEvent event, String filler) {
        buffer.reset();
        try (JsonGenerator json = FACTORY.createGenerator(buffer)) {
            json.writeStartObject();
            json.writeObjectFieldStart("metadata");
            for (String field : METADATA_ORDER) {
                writeField(json, field, event.values().get(field));
            }
            json.writeEndObject();
            // the key is always present even when empty (sensor events), so the normaliser
            // and any schema validator see one envelope shape rather than two
            json.writeObjectFieldStart("event_data");
            for (String field : eventDataFields(event.name().eventClass())) {
                Object value = event.values().get(field);
                if (value != null) {
                    writeField(json, field, value);
                }
            }
            json.writeEndObject();
            if (filler != null) {
                // padding rides outside event_data: the schema's event_data is closed, and
                // the events table already has an `extras` map for exactly this traffic
                json.writeObjectFieldStart("extras");
                json.writeStringField("filler", filler);
                json.writeEndObject();
            }
            json.writeEndObject();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return buffer.toByteArray();
    }

    private static void writeField(JsonGenerator json, String field, Object value) throws IOException {
        switch (value) {
            case null -> json.writeNullField(field);
            case Instant instant -> json.writeStringField(field, Timestamps.format(instant));
            case Long number -> json.writeNumberField(field, number);
            case Integer number -> json.writeNumberField(field, number);
            default -> json.writeStringField(field, String.valueOf(value));
        }
    }

    /**
     * Pseudo-random, not a repeated character: the flag exists to move <em>bytes on the
     * wire</em>, and the producer compresses. A run of 'x' would shrink to nothing and
     * the byte-rate burst it is meant to create would never happen.
     */
    private static String filler(String eventId, int length) {
        long state = Uuids.mix(eventId.hashCode());
        char[] out = new char[length];
        int i = 0;
        while (i < length) {
            // ten characters per 64-bit draw, six bits each: at a 10 KiB target this is the
            // difference between the padding costing more than the event and it costing nothing
            state = Uuids.mix(state);
            for (int shift = 0; shift <= 54 && i < length; shift += 6) {
                out[i++] = FILLER_ALPHABET[(int) (state >>> shift) & 63];
            }
        }
        return new String(out);
    }
}
