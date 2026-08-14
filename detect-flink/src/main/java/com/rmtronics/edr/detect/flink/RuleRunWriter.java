package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.detect.core.Ruleset;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.encryption.EncryptionKeyMetadata;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Writes the one {@code edr.rule_runs} row through Iceberg directly, not as a Flink job.
 *
 * <p>The obvious implementation — build a one-element {@code DataStream} and sink it — was the
 * first one, and it silently did nothing. Application mode runs {@code main} inside the
 * JobManager, and a <b>second</b> job submitted from the same {@code main} is treated as a
 * recovery of the first: the log reads {@code Job ... was recovered successfully} immediately
 * followed by {@code Application completed SUCCESSFULLY}, the audit row is never written, and
 * nothing anywhere reports an error. Observed live 2026-08-07 on a run that was otherwise
 * completely successful, which is the worst way to discover that an audit trail is missing.
 *
 * <p>Writing through the catalog instead is both correct and simpler than the job it replaces.
 * It is one row: a single Parquet file and an append commit, costing one HTTP round trip. It
 * needs no cluster, which is what lets it run on the failure path — a failed run must still
 * record that it failed, and by then there is no dataflow left to write with. And it removes
 * the two-submissions-per-logical-run wart that the design flagged as its ugliest part.
 *
 * <p>The Spark job appends one row per attempt rather than upserting, and this matches that:
 * two attempts of the same {@code run_id} leave two rows, which is the honest record of what
 * happened.
 */
final class RuleRunWriter {

    /**
     * Builds the audit row against the table's live schema.
     *
     * <p>Against the live schema, and therefore against a table that must already carry every
     * column named below. {@code edr.rule_runs} predates
     * {@code events_duplicates_dropped}/{@code detections_deduped}, so a cluster whose table
     * has not been through {@code Tables.ADDITIONS} fails here — loudly, at the audit write,
     * which is the right place for it. Run the Spark job once with {@code --bootstrap-ddl}, or
     * issue the two {@code ALTER}s by hand, before this engine writes.
     *
     * @param ruleset           null when the run failed before the rules could be compiled —
     *                          the row is still written, because a failed run that leaves no
     *                          trace is indistinguishable from a run that never happened
     * @param detectionsDeduped null when the run never reached the anti-join
     */
    static Record record(Schema schema, String runId, LocalDate reportDate, Instant startedAt,
                         Instant finishedAt, String status, Long snapshotId, Ruleset ruleset,
                         long eventsScanned, long detectionsWritten, long partialsDropped,
                         long duplicatesDropped, Long detectionsDeduped) {
        Types.StructType ruleStruct = schema.findField("rules").type().asListType()
                .elementType().asStructType();
        List<Record> rules = new ArrayList<>();
        if (ruleset != null) {
            for (Ruleset.RuleAudit audit : ruleset.audit()) {
                Record rule = GenericRecord.create(ruleStruct);
                rule.setField("rule_id", audit.ruleId());
                rule.setField("rule_version", audit.ruleVersion());
                rule.setField("status", audit.status());
                rules.add(rule);
            }
        }

        Record row = GenericRecord.create(schema);
        row.setField("run_id", runId);
        row.setField("report_date", reportDate);
        row.setField("started_at", timestamp(schema, "started_at", startedAt));
        row.setField("finished_at", timestamp(schema, "finished_at", finishedAt));
        row.setField("status", status);
        row.setField("snapshot_id", snapshotId);
        row.setField("ruleset_version", ruleset == null ? "uncompiled" : ruleset.version());
        row.setField("rules", rules);
        row.setField("events_scanned", eventsScanned);
        row.setField("detections_written", detectionsWritten);
        row.setField("partials_dropped", partialsDropped);
        row.setField("events_duplicates_dropped", duplicatesDropped);
        row.setField("detections_deduped", detectionsDeduped);
        return row;
    }

    /**
     * Iceberg's generic record type for a timestamp depends on whether the column carries a
     * zone: {@code OffsetDateTime} for {@code timestamptz}, {@code LocalDateTime} otherwise.
     * Read from the schema rather than assumed — the DDL says {@code TIMESTAMP} but the tables
     * are created by Spark, whose {@code TIMESTAMP} maps to {@code timestamptz}, and guessing
     * that wrong is what broke {@code RowDataFields} on the first cluster run.
     */
    private static Object timestamp(Schema schema, String field, Instant value) {
        Type type = schema.findField(field).type();
        return ((Types.TimestampType) type).shouldAdjustToUTC()
                ? value.atOffset(ZoneOffset.UTC)
                : LocalDateTime.ofInstant(value, ZoneOffset.UTC);
    }

    /** Writes one Parquet file into the row's partition and appends it in a single commit. */
    static void append(Table table, Record record) throws IOException {
        PartitionKey partition = new PartitionKey(table.spec(), table.schema());
        // wrapped, not passed straight in: PartitionKey reads INTERNAL representations — a
        // date is an int of days since the epoch — while a GenericRecord holds the Java type
        // (LocalDate). Handing it the record directly fails with "Not an instance of
        // java.lang.Integer: 2026-08-05", which names the value but not the reason.
        partition.partition(new InternalRecordWrapper(table.schema().asStruct()).wrap(record));

        // random, not derived from run_id: the Spark job appends a row per attempt too, and a
        // deterministic name would make a legitimate second attempt collide with the first
        String name = FileFormat.PARQUET.addExtension(UUID.randomUUID().toString());
        OutputFile file = table.io()
                .newOutputFile(table.locationProvider().newDataLocation(table.spec(), partition, name));

        DataWriter<Record> writer = new GenericAppenderFactory(table.schema(), table.spec())
                .newDataWriter(
                        EncryptedFiles.encryptedOutput(file, EncryptionKeyMetadata.EMPTY),
                        FileFormat.PARQUET,
                        partition);
        try {
            writer.write(record);
        } finally {
            writer.close();
        }
        // after close, not inside a try-with-resources: toDataFile needs the footer written
        // and the metrics finalised, and rejects an unclosed writer outright
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private RuleRunWriter() {
    }
}
