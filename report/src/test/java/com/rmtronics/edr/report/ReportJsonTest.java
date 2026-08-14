package com.rmtronics.edr.report;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The JSON is a published contract — a customer's SIEM parses it — so these assertions
 * are on field names and nesting, not on the Java records behind them. A rename that does
 * not break compilation must still break this test.
 */
class ReportJsonTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static List<String> keys(JsonNode node) {
        List<String> names = new ArrayList<>();
        node.properties().forEach(entry -> names.add(entry.getKey()));
        return names;
    }

    @Test
    void hasTheDocumentedShape() {
        ObjectNode json = ReportJson.toNode(Fixtures.report(List.of(
                Fixtures.detection("d1", "R-0003", "critical", Instant.parse("2026-08-01T04:00:00Z")),
                Fixtures.detection("d2", "R-0002", "high", Instant.parse("2026-08-01T03:00:00Z")),
                Fixtures.detection("d3", "R-0002", "high", Instant.parse("2026-08-01T02:00:00Z")))));

        assertEquals(List.of("customer_id", "report_date", "generated_at", "data_complete_through",
                "pipeline_status", "ruleset_version", "summary", "detections"), keys(json));

        assertEquals("cust-a", json.get("customer_id").asText());
        assertEquals("2026-08-01", json.get("report_date").asText());
        assertEquals("2026-08-02T04:31:55Z", json.get("generated_at").asText());
        assertEquals("2026-08-02T00:14:00Z", json.get("data_complete_through").asText());
        assertEquals("COMPLETE", json.get("pipeline_status").asText());
        assertEquals(Fixtures.RULESET, json.get("ruleset_version").asText());

        JsonNode summary = json.get("summary");
        assertEquals(List.of("total_detections", "by_severity", "sensors_reporting",
                "sensors_silent_gt_24h"), keys(summary));
        assertEquals(3, summary.get("total_detections").asInt());
        assertEquals(1, summary.get("by_severity").get("critical").asInt());
        assertEquals(2, summary.get("by_severity").get("high").asInt());
        assertEquals(48211, summary.get("sensors_reporting").asInt());
        assertEquals(37, summary.get("sensors_silent_gt_24h").asInt());

        assertEquals(3, json.get("detections").size());
    }

    @Test
    void everyDetectionCarriesItsFullRecordAndPerStepTimeline() {
        ObjectNode json = ReportJson.toNode(Fixtures.report(List.of(
                Fixtures.detection("d1", "R-0002", "high", Instant.parse("2026-08-01T03:00:00Z")))));

        JsonNode detection = json.get("detections").get(0);
        assertEquals(List.of("detection_id", "rule_id", "rule_version", "severity", "sensor_id",
                        "anchor_event_id", "summary", "detected_at", "run_id", "snapshot_id",
                        "matched_events"),
                keys(detection));
        assertEquals("d1", detection.get("detection_id").asText());
        assertEquals("R-0002", detection.get("rule_id").asText());
        assertEquals(3, detection.get("rule_version").asInt());
        assertEquals("high", detection.get("severity").asText());
        assertEquals("sensor-1", detection.get("sensor_id").asText());
        assertEquals("evt-anchor", detection.get("anchor_event_id").asText());
        assertEquals("2026-08-01T03:00:00Z", detection.get("detected_at").asText());
        assertEquals(7788990011223344L, detection.get("snapshot_id").asLong());

        JsonNode steps = detection.get("matched_events");
        assertEquals(2, steps.size());
        assertEquals(List.of("step", "event_unique_id", "ts"), keys(steps.get(0)));
        assertEquals("svchost", steps.get(0).get("step").asText());
        assertEquals("evt-1", steps.get(0).get("event_unique_id").asText());
        assertEquals("2026-08-01T02:11:04Z", steps.get(0).get("ts").asText());
        assertEquals("evt-2", steps.get(1).get("event_unique_id").asText());
    }

    @Test
    void zeroDetectionReportHasAnEmptyArrayNotAMissingKey() {
        ObjectNode json = ReportJson.toNode(Fixtures.report(List.of()));

        assertTrue(json.get("detections").isArray());
        assertEquals(0, json.get("detections").size());
        assertEquals(0, json.get("summary").get("total_detections").asInt());
        assertTrue(json.get("summary").get("by_severity").isObject());
        assertEquals(0, json.get("summary").get("by_severity").size());
        assertEquals("COMPLETE", json.get("pipeline_status").asText());
        assertFalse(json.has("pipeline_status_reason"));
    }

    @Test
    void partialReportsCarryTheirReasonInline() {
        CustomerReport report = ReportAssembler.assemble(
                Fixtures.CUSTOMER, Fixtures.REPORT_DATE, Fixtures.GENERATED_AT, Fixtures.lateRun(),
                new SensorHealth(Fixtures.CUSTOMER, 10, 2), List.of());

        ObjectNode json = ReportJson.toNode(report);

        assertEquals("PARTIAL", json.get("pipeline_status").asText());
        assertTrue(json.get("pipeline_status_reason").asText().contains("complete only through"));
        // the reason sits next to the status, where a consumer reading the header finds it
        assertEquals(List.of("customer_id", "report_date", "generated_at", "data_complete_through",
                        "pipeline_status", "pipeline_status_reason", "ruleset_version", "summary",
                        "detections"),
                keys(json));
    }

    @Test
    void serialisationIsStableAcrossRunsOfIdenticalData() throws Exception {
        List<DetectionRow> rows = List.of(
                Fixtures.detection("d1", "R-0003", "critical", Instant.parse("2026-08-01T04:00:00Z")),
                Fixtures.detection("d2", "R-0002", "high", Instant.parse("2026-08-01T03:00:00Z")));

        assertEquals(ReportJson.toJson(Fixtures.report(rows)), ReportJson.toJson(Fixtures.report(rows)));
        // and it is still valid JSON once pretty-printed
        JsonNode reparsed = MAPPER.readTree(ReportJson.toJson(Fixtures.report(rows)));
        assertEquals(2, reparsed.get("detections").size());
    }

    @Test
    void neverEmitsTheShadowFlagOrARedundantCustomerId() {
        ObjectNode json = ReportJson.toNode(Fixtures.report(List.of(
                Fixtures.detection("d1", "R-0002", "high", Instant.parse("2026-08-01T03:00:00Z")))));

        JsonNode detection = json.get("detections").get(0);
        assertFalse(detection.has("shadow"));
        assertFalse(detection.has("customer_id"));
    }
}
