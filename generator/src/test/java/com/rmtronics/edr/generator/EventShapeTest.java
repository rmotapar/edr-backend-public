package com.rmtronics.edr.generator;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rmtronics.edr.common.EventClass;
import com.rmtronics.edr.common.EventName;
import com.rmtronics.edr.common.Fields;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Conformance to the wire schema. Every failure here is a 100% dead-letter rate in production. */
class EventShapeTest {

    /** Verbatim from the assignment schema: UPPERCASE, version 4, variant 8/9/A/B. */
    private static final Pattern UUID = Pattern.compile(
            "^[0-9A-F]{8}-[0-9A-F]{4}-[4][0-9A-F]{3}-[89AB][0-9A-F]{3}-[0-9A-F]{12}$");

    private static final Pattern SENSOR_VERSION = Pattern.compile("^[0-9]+\\.[0-9]+\\.[0-9]+$");

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void everyIdentifierMatchesTheSchemaRegex() {
        TestCorpus.Corpus corpus = TestCorpus.generate();
        Set<String> eventIds = new HashSet<>();

        for (JsonNode event : parse(corpus)) {
            JsonNode metadata = event.get("metadata");
            for (String field : List.of(Fields.CUSTOMER_ID, Fields.SENSOR_ID, Fields.EVENT_UNIQUE_ID)) {
                String value = metadata.get(field).asText();
                assertTrue(UUID.matcher(value).matches(), field + " '" + value + "' is not a schema UUID");
            }
            assertTrue(SENSOR_VERSION.matcher(metadata.get(Fields.SENSOR_VERSION).asText()).matches());
            assertTrue(eventIds.add(metadata.get(Fields.EVENT_UNIQUE_ID).asText()), "duplicate event_unique_id");
        }
        assertEquals(corpus.events().size(), eventIds.size());
    }

    @Test
    void eventDataCarriesOnlyItsOwnClassesFields() {
        for (JsonNode event : parse(TestCorpus.generate())) {
            JsonNode metadata = event.get("metadata");
            assertEquals(Fields.METADATA, keys(metadata), "metadata is fixed by the schema");

            EventName name = EventName.parseOrNull(metadata.get(Fields.EVENT_NAME).asText());
            Set<String> allowed = Set.copyOf(EventJson.eventDataFields(name.eventClass()));
            Set<String> present = keys(event.get("event_data"));
            assertTrue(allowed.containsAll(present),
                    name + " carries " + present + ", which is not a subset of " + allowed);
            if (name.eventClass() == EventClass.sensor) {
                assertTrue(present.isEmpty(), "sensor events carry no event_data");
            }
        }
    }

    @Test
    void leanEventsAreAboutFourHundredBytes() {
        List<byte[]> serialized = TestCorpus.serialize(TestCorpus.generate());
        double average = serialized.stream().mapToInt(bytes -> bytes.length).average().orElseThrow();
        assertTrue(average > 250 && average < 600, "average lean event was " + average + " bytes");
    }

    @Test
    void targetEventBytesMovesTheAverageToTheTarget() {
        // used for short byte-rate bursts: the same event count, an order of magnitude
        // more bytes, which is how the ingest path's throughput limit gets located
        int target = 10_240;
        List<byte[]> serialized = TestCorpus.serialize(
                TestCorpus.generate("--target-event-bytes=" + target, "--sensors=40"));

        double average = serialized.stream().mapToInt(bytes -> bytes.length).average().orElseThrow();
        assertTrue(Math.abs(average - target) < target * 0.01,
                "average padded event was " + average + " bytes, wanted ~" + target);
    }

    @Test
    void paddingRidesOutsideEventDataSoTheSchemaStaysClosed() {
        JsonNode event = parse(TestCorpus.generate("--target-event-bytes=10240", "--sensors=40")).get(0);
        assertTrue(event.has("extras"), "filler belongs in the events table's extras map");
        assertTrue(event.get("extras").get("filler").asText().length() > 8_000);
        assertTrue(Fields.EVENT_DATA.containsAll(keys(event.get("event_data"))));
    }

    private static Set<String> keys(JsonNode node) {
        Set<String> out = new HashSet<>();
        node.fieldNames().forEachRemaining(out::add);
        return out;
    }

    private static List<JsonNode> parse(TestCorpus.Corpus corpus) {
        try {
            List<JsonNode> out = new java.util.ArrayList<>();
            for (byte[] bytes : TestCorpus.serialize(corpus)) {
                out.add(MAPPER.readTree(bytes));
            }
            return out;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
