package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.rules.engine.DetectionRecord;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;

import java.io.Serializable;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;

/**
 * Builds the rows this job writes, positionally against the two tables' DDL order.
 *
 * <p>Positional, not by name, because {@code IcebergSink} takes {@code RowData} and
 * {@code RowData} has no names — the mapping to columns is the table's own field order, which
 * is why {@link com.rmtronics.edr.common.Tables} is the single source of that order and why
 * these constructors read like the {@code CREATE TABLE}.
 *
 * <p>Every value that identifies the run — {@code run_id}, {@code snapshot_id},
 * {@code report_date}, {@code detected_at} — is fixed at construction rather than read per
 * row. {@code detected_at} in particular is the run's start and not each row's wall clock:
 * one run, one answer, and a re-run cannot produce cosmetically different rows for the same
 * finding.
 */
final class DetectionRows implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String runId;
    private final Long snapshotId;
    private final int reportDate;
    /**
     * Held as an {@link Instant}, not as the {@link TimestampData} it becomes: this object is
     * Java-serialised into the job graph and {@code TimestampData} is not serialisable, so
     * caching the converted form would fail at submit rather than at compile.
     */
    private final Instant detectedAt;

    DetectionRows(String runId, Long snapshotId, LocalDate reportDate, Instant detectedAt) {
        this.runId = runId;
        this.snapshotId = snapshotId;
        // Flink carries DATE as days since epoch in an int column, not as a temporal object
        this.reportDate = (int) reportDate.toEpochDay();
        this.detectedAt = detectedAt;
    }

    /** Streaming ctor: no snapshot to pin and no run-scoped clock — see streamingDetection. */
    DetectionRows(String runId) {
        this(runId, null, LocalDate.EPOCH, Instant.EPOCH);
    }

    /** Column order is {@link com.rmtronics.edr.common.Tables#CREATE_DETECTIONS}. */
    RowData detection(DetectionRecord detection) {
        return row(detection, reportDate, detectedAt);
    }

    /**
     * Streaming variant of {@link #detection}: a continuous job has no run-scoped clock, so
     * each row stamps its own, and report_date derives from it — a detection found at 00:03
     * UTC files under the day it was found. This is a deliberate semantic difference from
     * the batch rows, stated in docs/STREAMING-VS-BATCH.md.
     */
    RowData streamingDetection(DetectionRecord detection, Instant detectedAt) {
        return row(detection,
                (int) LocalDate.ofInstant(detectedAt, ZoneOffset.UTC).toEpochDay(),
                detectedAt);
    }

    private RowData row(DetectionRecord detection, int reportDateDays, Instant detectedAt) {
        List<DetectionRecord.MatchedEvent> events = detection.matchedEvents();
        GenericRowData[] matched = new GenericRowData[events.size()];
        for (int i = 0; i < events.size(); i++) {
            DetectionRecord.MatchedEvent event = events.get(i);
            GenericRowData row = new GenericRowData(3);
            row.setField(0, string(event.step()));
            row.setField(1, string(event.eventUniqueId()));
            row.setField(2, TimestampData.fromInstant(event.timestamp()));
            matched[i] = row;
        }

        GenericRowData row = new GenericRowData(14);
        row.setField(0, string(detection.detectionId()));
        row.setField(1, string(detection.ruleId()));
        row.setField(2, detection.ruleVersion());
        row.setField(3, string(detection.severity()));
        row.setField(4, detection.shadow());
        row.setField(5, string(detection.customerId()));
        row.setField(6, string(detection.sensorId()));
        row.setField(7, string(detection.anchorEventId()));
        row.setField(8, new GenericArrayData(matched));
        row.setField(9, string(detection.summary()));
        row.setField(10, string(runId));
        row.setField(11, snapshotId);
        row.setField(12, reportDateDays);
        row.setField(13, TimestampData.fromInstant(detectedAt));
        return row;
    }

    private static StringData string(String value) {
        return value == null ? null : StringData.fromString(value);
    }
}
