package com.rmtronics.edr.rules.engine;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * One detection. Identity is the triple (rule_id, sensor_id, anchor_event_id), and
 * detection_id is derived from it rather than random — so a re-run produces byte-identical
 * ids, which is what makes the anti-join and the overlapping 72h windows of consecutive
 * daily runs safe.
 */
public record DetectionRecord(
        String detectionId,
        String ruleId,
        int ruleVersion,
        String severity,
        boolean shadow,
        String customerId,
        String sensorId,
        String anchorEventId,
        List<MatchedEvent> matchedEvents,
        String summary) {

    public static DetectionRecord of(
            String ruleId, int ruleVersion, String severity, boolean shadow,
            String customerId, String sensorId, String anchorEventId,
            List<MatchedEvent> matchedEvents, String summary) {
        return new DetectionRecord(
                deterministicId(ruleId, sensorId, anchorEventId),
                ruleId, ruleVersion, severity, shadow, customerId, sensorId, anchorEventId,
                List.copyOf(matchedEvents), summary);
    }

    /** The dedup key, and the reason a re-run is free of duplicates. */
    public String identity() {
        return ruleId + "|" + sensorId + "|" + anchorEventId;
    }

    static String deterministicId(String ruleId, String sensorId, String anchorEventId) {
        String identity = ruleId + "|" + sensorId + "|" + anchorEventId;
        return UUID.nameUUIDFromBytes(identity.getBytes(StandardCharsets.UTF_8)).toString();
    }

    /** Full identifiers, so an analyst can pull surrounding context from the lakehouse. */
    public record MatchedEvent(String step, String eventUniqueId, Instant timestamp) {
    }
}
