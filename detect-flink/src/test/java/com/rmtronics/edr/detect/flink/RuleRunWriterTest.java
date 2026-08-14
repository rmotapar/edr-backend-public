package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.detect.core.Ruleset;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The audit row, written against a real Iceberg table.
 *
 * <p>A {@link HadoopTables} table on a temp directory is a genuine Iceberg table — real
 * schema, real partition spec, real Parquet, real append commit — so this exercises the
 * whole write rather than asserting about a record that was never serialised. That matters
 * here more than usual: the implementation this replaced was a Flink job that <i>silently
 * wrote nothing</i>, and a test that stopped at "the record has the right fields" would have
 * passed for it too.
 */
class RuleRunWriterTest {

    private static final Instant STARTED_AT = Instant.parse("2026-08-06T04:00:00Z");
    private static final Instant FINISHED_AT = Instant.parse("2026-08-06T04:01:30Z");
    private static final LocalDate REPORT_DATE = LocalDate.of(2026, 8, 5);

    private Table table(Path dir) {
        return new HadoopTables(new Configuration()).create(
                DetectionsTable.RULE_RUNS_SCHEMA,
                // partitioned exactly as Tables.CREATE_RULE_RUNS declares it
                PartitionSpec.builderFor(DetectionsTable.RULE_RUNS_SCHEMA).identity("report_date").build(),
                dir.resolve("rule_runs").toString());
    }

    private static List<Record> readBack(Table table) {
        List<Record> rows = new ArrayList<>();
        try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
            records.forEach(rows::add);
        } catch (Exception e) {
            throw new IllegalStateException("could not read the table back", e);
        }
        return rows;
    }

    private static Record write(Table table, String status, Ruleset ruleset) throws Exception {
        // the shape of this engine's first cluster run: every chain it derived had already
        // been reported by Spark, so nothing was written and 571 were deduped
        RuleRunWriter.append(table, RuleRunWriter.record(
                table.schema(), "detect-flink-2026-08-05", REPORT_DATE, STARTED_AT, FINISHED_AT,
                status, 42L, ruleset, 91_062_263L, 0L, 0L, 1_204L, 571L));
        List<Record> rows = readBack(table);
        assertEquals(1, rows.size());
        return rows.get(0);
    }

    @Test
    void commitsTheRowAndReadsItBackIntact(@TempDir Path dir) throws Exception {
        Table table = table(dir);
        Ruleset ruleset = Ruleset.compile(Path.of("..", "rules"), 10_000);

        Record row = write(table, "success", ruleset);

        assertEquals("detect-flink-2026-08-05", row.getField("run_id"));
        assertEquals(REPORT_DATE, row.getField("report_date"));
        assertEquals("success", row.getField("status"));
        assertEquals(42L, row.getField("snapshot_id"));
        assertEquals(ruleset.version(), row.getField("ruleset_version"));
        assertEquals(91_062_263L, row.getField("events_scanned"));
        assertEquals(0L, row.getField("detections_written"));
        assertEquals(0L, row.getField("partials_dropped"));
        assertEquals(1_204L, row.getField("events_duplicates_dropped"));
        // the number the whole column exists for: 0 written is not 0 found, and without this
        // the two are indistinguishable in the table
        assertEquals(571L, row.getField("detections_deduped"));
    }

    /** timestamptz round-trips as an instant, not as a wall-clock time in some local zone. */
    @Test
    void keepsTimestampsAtTheirUtcInstant(@TempDir Path dir) throws Exception {
        Record row = write(table(dir), "success", Ruleset.compile(Path.of("..", "rules"), 10_000));

        assertEquals(STARTED_AT, ((OffsetDateTime) row.getField("started_at")).toInstant());
        assertEquals(FINISHED_AT, ((OffsetDateTime) row.getField("finished_at")).toInstant());
    }

    @Test
    void carriesOneAuditEntryPerRuleIncludingQuarantinedOnes(@TempDir Path dir) throws Exception {
        Ruleset ruleset = Ruleset.compile(Path.of("..", "rules"), 10_000);

        Record row = write(table(dir), "success", ruleset);

        @SuppressWarnings("unchecked")
        List<Record> rules = (List<Record>) row.getField("rules");
        assertEquals(ruleset.audit().size(), rules.size());
        assertTrue(rules.stream().anyMatch(r -> "R-0001".equals(r.getField("rule_id"))), rules.toString());
    }

    /**
     * The property the whole class exists for: a run that died before it could compile a
     * ruleset still files a row. A failed run that leaves no trace is indistinguishable from
     * a run that never happened.
     */
    @Test
    void writesAnAuditRowForARunThatFailedBeforeCompilingRules(@TempDir Path dir) throws Exception {
        Table table = table(dir);

        RuleRunWriter.append(table, RuleRunWriter.record(
                table.schema(), "detect-flink-2026-08-05", REPORT_DATE, STARTED_AT, FINISHED_AT,
                "failed", null, null, 0L, 0L, 0L, 0L, null));

        Record row = readBack(table).get(0);
        assertEquals("failed", row.getField("status"));
        assertEquals("uncompiled", row.getField("ruleset_version"));
        assertNull(row.getField("snapshot_id"));
        assertEquals(List.of(), row.getField("rules"));
        // null, not 0. The run never reached the anti-join, and a 0 here would claim it
        // checked and found nothing already reported — a plausible number that is a lie.
        assertNull(row.getField("detections_deduped"));
    }

    /** Two attempts of one run_id leave two rows, matching what the Spark job records. */
    @Test
    void appendsRatherThanReplacingOnASecondAttempt(@TempDir Path dir) throws Exception {
        Table table = table(dir);
        Ruleset ruleset = Ruleset.compile(Path.of("..", "rules"), 10_000);

        for (int attempt = 0; attempt < 2; attempt++) {
            RuleRunWriter.append(table, RuleRunWriter.record(
                    table.schema(), "detect-flink-2026-08-05", REPORT_DATE, STARTED_AT, FINISHED_AT,
                    "success", 42L, ruleset, 1L, 0L, 0L, 0L, 0L));
        }

        assertEquals(2, readBack(table).size());
    }

    /** report_date is the partition key, so the row must land in its own partition. */
    @Test
    void landsInTheReportDatePartition(@TempDir Path dir) throws Exception {
        Table table = table(dir);
        write(table, "success", Ruleset.compile(Path.of("..", "rules"), 10_000));

        table.newScan().planFiles().forEach(task ->
                assertEquals((int) REPORT_DATE.toEpochDay(), task.file().partition().get(0, Integer.class)));
    }
}
