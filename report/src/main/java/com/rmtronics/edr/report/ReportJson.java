package com.rmtronics.edr.report;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.rmtronics.edr.common.Timestamps;

import java.nio.charset.StandardCharsets;

/**
 * The canonical, machine-readable rendering — this is the artifact a customer's SIEM
 * ingests, so its shape is a contract.
 *
 * <p>Built node by node rather than by reflecting over the records: the field names here
 * are the published API and must not silently follow a Java rename, and the insertion
 * order of an ObjectNode is its serialisation order, which makes two runs over identical
 * data byte-identical.
 *
 * <p>Two fields are deliberately absent from every detection. {@code shadow}, because
 * only non-shadow detections are ever in the list and repeating a constant false invites
 * a consumer to depend on it; and {@code customer_id}, because it is a property of the
 * report, and one authoritative copy cannot contradict itself.
 */
public final class ReportJson {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static ObjectNode toNode(CustomerReport report) {
        ObjectNode root = MAPPER.createObjectNode();
        root.put("customer_id", report.customerId());
        root.put("report_date", report.reportDate().toString());
        root.put("generated_at", Timestamps.format(report.generatedAt()));
        putInstant(root, "data_complete_through", report.dataCompleteThrough());
        root.put("pipeline_status", report.pipelineStatus().name());
        if (report.pipelineStatusReason() != null) {
            root.put("pipeline_status_reason", report.pipelineStatusReason());
        }
        root.put("ruleset_version", report.rulesetVersion());

        ObjectNode summary = root.putObject("summary");
        summary.put("total_detections", report.summary().totalDetections());
        ObjectNode bySeverity = summary.putObject("by_severity");
        report.summary().bySeverity().forEach(bySeverity::put);
        summary.put("sensors_reporting", report.summary().sensorsReporting());
        summary.put("sensors_silent_gt_24h", report.summary().sensorsSilentGt24h());

        ArrayNode detections = root.putArray("detections");
        for (DetectionRow row : report.detections()) {
            detections.add(detectionNode(row));
        }
        return root;
    }

    static ObjectNode detectionNode(DetectionRow row) {
        ObjectNode node = MAPPER.createObjectNode();
        node.put("detection_id", row.detectionId());
        node.put("rule_id", row.ruleId());
        node.put("rule_version", row.ruleVersion());
        node.put("severity", Severities.normalise(row.severity()));
        node.put("sensor_id", row.sensorId());
        node.put("anchor_event_id", row.anchorEventId());
        node.put("summary", row.summary());
        putInstant(node, "detected_at", row.detectedAt());
        node.put("run_id", row.runId());
        if (row.snapshotId() == null) {
            node.putNull("snapshot_id");
        } else {
            node.put("snapshot_id", row.snapshotId());
        }

        // The per-step timeline is the whole point of shipping the full record: an analyst
        // takes these ids straight to the events table for surrounding context.
        ArrayNode matched = node.putArray("matched_events");
        for (DetectionRow.MatchedEvent event : row.matchedEvents()) {
            ObjectNode step = matched.addObject();
            step.put("step", event.step());
            step.put("event_unique_id", event.eventUniqueId());
            putInstant(step, "ts", event.timestamp());
        }
        return node;
    }

    /** Pretty-printed: these are read by humans during an incident as often as by machines. */
    public static String toJson(CustomerReport report) {
        try {
            return MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(toNode(report)) + "\n";
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalStateException("report JSON could not be serialised", e);
        }
    }

    public static byte[] toBytes(CustomerReport report) {
        return toJson(report).getBytes(StandardCharsets.UTF_8);
    }

    private static void putInstant(ObjectNode node, String field, java.time.Instant value) {
        if (value == null) {
            node.putNull(field);
        } else {
            node.put(field, Timestamps.format(value));
        }
    }

    private ReportJson() {
    }
}
