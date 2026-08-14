package com.rmtronics.edr.ingest;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;

import static com.rmtronics.edr.ingest.Wire.CUSTOMER;
import static com.rmtronics.edr.ingest.Wire.EVENT_ID;
import static com.rmtronics.edr.ingest.Wire.INGESTED_AT;
import static com.rmtronics.edr.ingest.Wire.SENSOR;
import static com.rmtronics.edr.ingest.Wire.VERSION;
import static com.rmtronics.edr.ingest.Wire.accept;
import static com.rmtronics.edr.ingest.Wire.event;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The typed half of the contract: what a valid event becomes. Two properties are load-bearing
 * beyond "the fields land in the right columns" — that an event only ever populates its own
 * class's columns (so a rule reading {@code target_file} on a network event gets null, not
 * someone else's value), and that nothing on the wire is ever silently discarded.
 */
class EventNormalizerTest {

    @Test
    void mapsMetadataAndProcessFieldsToTypedColumns() {
        NormalizedEvent e = accept(event("ProcessStart", """
                {"process_id": 4242,
                 "process_start_time": "2026-08-01T11:59:58Z",
                 "parent_process_id": 812,
                 "executable_file_name": "C:\\\\Windows\\\\System32\\\\cmd.exe",
                 "command_line": "cmd.exe /c whoami"}"""));

        assertEquals(CUSTOMER, e.customerId());
        assertEquals(EVENT_ID, e.eventUniqueId());
        assertEquals("ProcessStart", e.eventName());
        assertEquals("process", e.eventClass());
        assertEquals(Instant.parse("2026-08-01T12:00:00Z"), e.eventTimestamp());
        assertEquals(SENSOR, e.sensorId());
        assertEquals(VERSION, e.sensorVersion());
        assertEquals(4242L, e.processId());
        assertEquals(Instant.parse("2026-08-01T11:59:58Z"), e.processStartTime());
        assertEquals(812L, e.parentProcessId());
        assertEquals("C:\\Windows\\System32\\cmd.exe", e.executableFileName());
        assertEquals("cmd.exe /c whoami", e.commandLine());
        assertEquals(INGESTED_AT, e.ingestedAt());
        assertTrue(e.extras().isEmpty(), "nothing unknown was on the wire");
    }

    @Test
    void fileEventPopulatesOnlyFileColumns() {
        NormalizedEvent e = accept(event("FileDelete", """
                {"target_file": "C:\\\\Users\\\\rmoore\\\\report.xlsx:Zone.Identifier"}"""));

        assertEquals("file", e.eventClass());
        assertEquals("C:\\Users\\rmoore\\report.xlsx:Zone.Identifier", e.targetFile());
        assertNull(e.processId());
        assertNull(e.executableFileName());
        assertNull(e.sourceIpV4());
        assertNull(e.destinationPort());
    }

    @Test
    void networkEventPopulatesOnlyNetworkColumns() {
        NormalizedEvent e = accept(event("NetworkConnectOut", """
                {"source_ip_v4": "10.4.2.19",
                 "source_port": 51314,
                 "destination_ip_v4": "185.199.108.153",
                 "destination_port": 443}"""));

        assertEquals("network", e.eventClass());
        assertEquals("10.4.2.19", e.sourceIpV4());
        assertEquals(51314, e.sourcePort());
        assertEquals("185.199.108.153", e.destinationIpV4());
        assertEquals(443, e.destinationPort());
        assertNull(e.targetFile());
        assertNull(e.processId());
        assertNull(e.commandLine());
    }

    @Test
    void sensorEventCarriesNoEventDataAtAll() {
        NormalizedEvent e = accept(event("SensorHeartbeat", "{}"));

        assertEquals("sensor", e.eventClass());
        assertNull(e.processId());
        assertNull(e.targetFile());
        assertNull(e.sourceIpV4());
        assertTrue(e.extras().isEmpty());
    }

    @Test
    void unknownEventDataFieldSurvivesInExtras() {
        NormalizedEvent e = accept(event("FileCreate", """
                {"target_file": "C:\\\\temp\\\\x.dll",
                 "file_hash_sha256": "e3b0c44298fc1c149afbf4c8996fb924",
                 "file_size_bytes": 8192}"""));

        assertEquals("C:\\temp\\x.dll", e.targetFile());
        assertEquals(
                Map.of("file_hash_sha256", "e3b0c44298fc1c149afbf4c8996fb924", "file_size_bytes", "8192"),
                e.extras());
    }

    @Test
    void unknownMetadataFieldSurvivesInExtras() {
        String json = event("SensorStart", "{}").replace(
                "\"sensor_version\": \"" + VERSION + "\"",
                "\"sensor_version\": \"" + VERSION + "\", \"sensor_platform\": \"windows\"");

        assertEquals(Map.of("sensor_platform", "windows"), accept(json).extras());
    }

    @Test
    void unknownTopLevelFieldSurvivesInExtrasAsCompactJson() {
        String json = event("SensorStart", "{}")
                .replace("{\"metadata\"", "{\"cloud\": {\"region\": \"eu-west-1\"}, \"metadata\"");

        assertEquals(Map.of("cloud", "{\"region\":\"eu-west-1\"}"), accept(json).extras());
    }

    @Test
    void knownFieldInTheWrongSectionSurvivesInExtras() {
        // customer_id is a metadata field; under event_data it is neither read into the typed
        // column nor dropped, because "recognised" means recognised where the contract puts it
        NormalizedEvent e = accept(event("ProcessEnd", """
                {"process_id": 7, "customer_id": "wrong-place"}"""));

        assertEquals(CUSTOMER, e.customerId());
        assertEquals(Map.of("customer_id", "wrong-place"), e.extras());
    }

    @Test
    void malformedOptionalFieldCostsTheFieldNotTheEvent() {
        NormalizedEvent e = accept(event("NetworkConnectIn", """
                {"source_ip_v4": "10.4.2.19", "source_port": "n/a"}"""));

        assertNull(e.sourcePort());
        assertEquals("10.4.2.19", e.sourceIpV4());
        assertEquals(Map.of("source_port", "n/a"), e.extras());
    }

    @Test
    void acceptsBothTimestampOffsetForms() {
        String basic = event("SensorStart", "{}");
        String extended = basic.replace("2026-08-01T12:00:00+0000", "2026-08-01T12:00:00Z");

        assertEquals(accept(basic).eventTimestamp(), accept(extended).eventTimestamp());
    }

    @Test
    void missingEventDataObjectIsNotAnError() {
        String json = "{\"metadata\": "
                + Wire.metadata().formatted(CUSTOMER, EVENT_ID, "SensorStart", SENSOR, VERSION) + "}";

        assertEquals("sensor", accept(json).eventClass());
    }
}
