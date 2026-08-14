package com.rmtronics.edr.report;

import com.rmtronics.edr.common.EventName;
import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.common.Tables;
import com.rmtronics.edr.common.Timestamps;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The only class that knows about Spark. Everything it returns is a plain record, which
 * is what lets report assembly — the part with the customer-visible judgements in it — be
 * unit-tested without a cluster.
 *
 * <p>Every read is pinned to the snapshot the detection run used, via Iceberg time
 * travel. Without that pin the report would be assembled from whatever the table looks
 * like now, so a re-run days later could produce different numbers from the same run_id
 * and the audit trail would be decorative. With it, the report is reproducible: same run,
 * same snapshot, same output, forever.
 */
public final class LakehouseReader {

    /**
     * How far back to look for a sensor's last heartbeat before declaring it unknown
     * rather than silent. Seven days: long enough that a machine off for a long weekend
     * is still counted as part of the fleet, short enough that decommissioned sensors
     * age out instead of inflating the blind-spot number forever.
     */
    private static final Duration ROSTER_LOOKBACK = Duration.ofDays(7);

    private static final Duration SILENCE_THRESHOLD = Duration.ofHours(24);

    private final SparkSession spark;
    private final ReportOptions options;

    public LakehouseReader(SparkSession spark, ReportOptions options) {
        this.spark = spark;
        this.options = options;
    }

    /**
     * The run this report describes: the one named on the command line, or the latest for
     * the date. Latest by finished_at rather than by insertion order, because a retried
     * run and the run it replaced both carry the same report_date.
     */
    public RunMetadata resolveRun() {
        String filter = options.runId() == null ? "" : " AND run_id = " + literal(options.runId());

        List<Row> rows = spark.sql("""
                SELECT run_id, ruleset_version, snapshot_id, status
                FROM %s
                WHERE report_date = %s%s
                ORDER BY finished_at DESC NULLS LAST, started_at DESC NULLS LAST
                LIMIT 1
                """.formatted(options.table(Tables.RULE_RUNS), dateLiteral(options.reportDate()), filter))
                .collectAsList();

        if (rows.isEmpty()) {
            // No audit row is not a reason to skip the day: reports still ship, marked
            // PARTIAL, because silence from the reporting job is indistinguishable from
            // "you are safe" and that is the failure mode this whole design is against.
            return RunMetadata.missing(options.runId());
        }
        Row row = rows.get(0);
        Long snapshotId = asLong(cell(row, "snapshot_id"));
        return new RunMetadata(
                asString(cell(row, "run_id")),
                asString(cell(row, "ruleset_version")),
                snapshotId,
                asString(cell(row, "status")),
                watermark(snapshotId));
    }

    /**
     * How far the data is trusted to be complete: the newest event timestamp present at
     * the pinned snapshot. If the table already holds events stamped after midnight, then
     * everything inside the day has landed; if the newest event is 22:40, the last 80
     * minutes of the day were still in flight and the report must say so.
     *
     * <p>Bounded below by the window start so the scan touches a couple of day-partitions
     * instead of the whole 90-day table.
     */
    private Instant watermark(Long snapshotId) {
        List<Row> rows = spark.sql("""
                SELECT MAX(%s) AS watermark FROM %s WHERE %s >= %s
                """.formatted(Fields.EVENT_TIMESTAMP, eventsTable(snapshotId), Fields.EVENT_TIMESTAMP,
                        instantLiteral(options.windowStart())))
                .collectAsList();
        return rows.isEmpty() ? null : asInstant(cell(rows.get(0), "watermark"));
    }

    /**
     * Sensor coverage per customer, and — as a side effect that matters — the customer
     * set itself. The customers to report on are the customers who sent us events, not
     * the customers who happen to have detections: deriving the set from detections would
     * mean a quiet customer silently receives nothing, which is the one outcome a daily
     * report exists to prevent.
     */
    public Map<String, SensorHealth> sensorHealth(Long snapshotId) {
        Map<String, Long> reporting = new LinkedHashMap<>();
        for (Row row : spark.sql("""
                SELECT %s AS customer_id, COUNT(DISTINCT %s) AS sensors
                FROM %s
                WHERE %s >= %s AND %s < %s
                GROUP BY %s
                """.formatted(Fields.CUSTOMER_ID, Fields.SENSOR_ID, eventsTable(snapshotId),
                        Fields.EVENT_TIMESTAMP, instantLiteral(options.windowStart()),
                        Fields.EVENT_TIMESTAMP, instantLiteral(options.windowEnd()),
                        Fields.CUSTOMER_ID))
                .collectAsList()) {
            reporting.put(asString(cell(row, "customer_id")), asLongOrZero(cell(row, "sensors")));
        }

        Map<String, Long> silent = silentSensors(snapshotId);

        Map<String, SensorHealth> health = new LinkedHashMap<>();
        reporting.forEach((customer, sensors) ->
                health.put(customer, new SensorHealth(customer, sensors, silent.getOrDefault(customer, 0L))));
        // A customer whose whole fleet went silent sends nothing in the window and would
        // otherwise vanish from the report set on exactly the day they most need telling.
        silent.forEach((customer, count) ->
                health.computeIfAbsent(customer, c -> new SensorHealth(c, 0, count)));
        return health;
    }

    /**
     * Sensors that identified themselves within the roster window but produced no
     * heartbeat in the last 24 hours. SensorStart counts as well as SensorHeartbeat: a
     * machine that booted, reported once and died is exactly the blind spot being looked
     * for.
     */
    private Map<String, Long> silentSensors(Long snapshotId) {
        Instant windowEnd = options.windowEnd();
        Map<String, Long> silent = new LinkedHashMap<>();
        for (Row row : spark.sql("""
                SELECT customer_id, COUNT(*) AS silent FROM (
                  SELECT %s AS customer_id, %s AS sensor_id, MAX(%s) AS last_beat
                  FROM %s
                  WHERE %s IN ('%s', '%s')
                    AND %s >= %s AND %s < %s
                  GROUP BY %s, %s) heartbeats
                WHERE last_beat < %s
                GROUP BY customer_id
                """.formatted(Fields.CUSTOMER_ID, Fields.SENSOR_ID, Fields.EVENT_TIMESTAMP,
                        eventsTable(snapshotId),
                        Fields.EVENT_NAME, EventName.SensorHeartbeat, EventName.SensorStart,
                        Fields.EVENT_TIMESTAMP, instantLiteral(windowEnd.minus(ROSTER_LOOKBACK)),
                        Fields.EVENT_TIMESTAMP, instantLiteral(windowEnd),
                        Fields.CUSTOMER_ID, Fields.SENSOR_ID,
                        instantLiteral(windowEnd.minus(SILENCE_THRESHOLD))))
                .collectAsList()) {
            silent.put(asString(cell(row, "customer_id")), asLongOrZero(cell(row, "silent")));
        }
        return silent;
    }

    /**
     * Reportable detections for the day. {@code shadow} is filtered in SQL so the scan
     * prunes, and again in the assembler so no future query edit can leak one — shadow
     * rules exist to be soaked in production without a customer ever seeing them.
     * A NULL shadow flag means "not marked as shadow", i.e. live: marking is opt-in, and
     * dropping a real detection over a missing flag would be the worse error.
     */
    public List<DetectionRow> detections(String runId) {
        String filter = runId == null ? "" : " AND run_id = " + literal(runId);

        List<DetectionRow> detections = new ArrayList<>();
        for (Row row : spark.sql("""
                SELECT detection_id, rule_id, rule_version, severity, shadow, customer_id,
                       sensor_id, anchor_event_id, matched_events, summary, run_id,
                       snapshot_id, detected_at
                FROM %s
                WHERE report_date = %s AND COALESCE(shadow, false) = false%s
                """.formatted(options.table(Tables.DETECTIONS), dateLiteral(options.reportDate()), filter))
                .collectAsList()) {
            detections.add(toDetection(row));
        }
        return detections;
    }

    private static DetectionRow toDetection(Row row) {
        List<DetectionRow.MatchedEvent> matched = new ArrayList<>();
        Object rawMatched = cell(row, "matched_events");
        if (rawMatched != null) {
            List<Row> steps = row.getList(row.fieldIndex("matched_events"));
            for (Row step : steps) {
                matched.add(new DetectionRow.MatchedEvent(
                        asString(cell(step, "step")),
                        asString(cell(step, "event_unique_id")),
                        asInstant(cell(step, "ts"))));
            }
        }
        return new DetectionRow(
                asString(cell(row, "detection_id")),
                asString(cell(row, "rule_id")),
                (int) asLongOrZero(cell(row, "rule_version")),
                asString(cell(row, "severity")),
                Boolean.TRUE.equals(cell(row, "shadow")),
                asString(cell(row, "customer_id")),
                asString(cell(row, "sensor_id")),
                asString(cell(row, "anchor_event_id")),
                matched,
                asString(cell(row, "summary")),
                asString(cell(row, "run_id")),
                asLong(cell(row, "snapshot_id")),
                asInstant(cell(row, "detected_at")));
    }

    private String eventsTable(Long snapshotId) {
        String table = options.table(Tables.EVENTS);
        // Not a bind parameter: time travel is part of the relation, parsed before planning.
        // The value is a BIGINT read back out of our own audit table, never user input.
        return snapshotId == null ? table : table + " VERSION AS OF " + snapshotId;
    }

    private static Object cell(Row row, String name) {
        return row.getAs(name);
    }

    private static String asString(Object value) {
        return value == null ? null : value.toString();
    }

    private static Long asLong(Object value) {
        return value instanceof Number number ? number.longValue() : null;
    }

    private static long asLongOrZero(Object value) {
        Long parsed = asLong(value);
        return parsed == null ? 0L : parsed;
    }

    /**
     * Iceberg {@code timestamp} and {@code timestamptz} surface as different Java types
     * depending on the Spark timestamp mode in force, and the DDL for these tables is
     * read by more than one engine. Accepting all four shapes costs six lines and removes
     * a whole class of "worked in the test, ClassCastException in the cluster".
     */
    private static Instant asInstant(Object value) {
        return switch (value) {
            case null -> null;
            case Instant instant -> instant;
            case Timestamp timestamp -> timestamp.toInstant();
            case LocalDateTime local -> local.toInstant(ZoneOffset.UTC);
            case OffsetDateTime offset -> offset.toInstant();
            case String text -> Timestamps.parse(text);
            default -> throw new IllegalArgumentException(
                    "unsupported timestamp type " + value.getClass().getName());
        };
    }

    /**
     * Literals rather than Spark's named parameters: the `sql(text, args)` binding does not
     * reach these plans under Spark 4.1 and fails with UNBOUND_SQL_PARAMETER at analysis
     * (hit live 2026-08-06). Both inputs are CLI arguments already validated — an ISO date
     * parsed into LocalDate, and a run id — and the quote-doubling below keeps the escape
     * hatch closed regardless.
     */
    private static String dateLiteral(java.time.LocalDate date) {
        return "DATE '" + date + "'";
    }

    private static String instantLiteral(java.time.Instant instant) {
        return "TIMESTAMP '" + java.time.format.DateTimeFormatter
                .ofPattern("yyyy-MM-dd HH:mm:ss")
                .withZone(java.time.ZoneOffset.UTC)
                .format(instant) + "'";
    }

    private static String literal(String value) {
        return "'" + value.replace("'", "''") + "'";
    }
}
