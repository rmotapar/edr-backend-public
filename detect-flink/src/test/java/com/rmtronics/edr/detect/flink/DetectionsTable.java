package com.rmtronics.edr.detect.flink;

import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.Schema;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.types.Types;

/**
 * {@code edr.detections} and {@code edr.rule_runs} as Iceberg sees them, mirroring
 * {@link com.rmtronics.edr.common.Tables}. Spelled out rather than derived so a test row that
 * no longer fits the table fails here instead of at the first live write.
 */
final class DetectionsTable {

    static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "detection_id", Types.StringType.get()),
            Types.NestedField.required(2, "rule_id", Types.StringType.get()),
            Types.NestedField.optional(3, "rule_version", Types.IntegerType.get()),
            Types.NestedField.optional(4, "severity", Types.StringType.get()),
            Types.NestedField.optional(5, "shadow", Types.BooleanType.get()),
            Types.NestedField.required(6, "customer_id", Types.StringType.get()),
            Types.NestedField.required(7, "sensor_id", Types.StringType.get()),
            Types.NestedField.required(8, "anchor_event_id", Types.StringType.get()),
            Types.NestedField.optional(9, "matched_events", Types.ListType.ofOptional(20,
                    Types.StructType.of(
                            Types.NestedField.optional(21, "step", Types.StringType.get()),
                            Types.NestedField.optional(22, "event_unique_id", Types.StringType.get()),
                            Types.NestedField.optional(23, "ts", Types.TimestampType.withZone())))),
            Types.NestedField.optional(10, "summary", Types.StringType.get()),
            Types.NestedField.optional(11, "run_id", Types.StringType.get()),
            Types.NestedField.optional(12, "snapshot_id", Types.LongType.get()),
            Types.NestedField.required(13, "report_date", Types.DateType.get()),
            Types.NestedField.optional(14, "detected_at", Types.TimestampType.withZone()));

    static final RowType ROW_TYPE = FlinkSchemaUtil.convert(SCHEMA);

    static final Schema RULE_RUNS_SCHEMA = new Schema(
            Types.NestedField.required(1, "run_id", Types.StringType.get()),
            Types.NestedField.required(2, "report_date", Types.DateType.get()),
            Types.NestedField.optional(3, "started_at", Types.TimestampType.withZone()),
            Types.NestedField.optional(4, "finished_at", Types.TimestampType.withZone()),
            Types.NestedField.optional(5, "status", Types.StringType.get()),
            Types.NestedField.optional(6, "snapshot_id", Types.LongType.get()),
            Types.NestedField.optional(7, "ruleset_version", Types.StringType.get()),
            Types.NestedField.optional(8, "rules", Types.ListType.ofOptional(20,
                    Types.StructType.of(
                            Types.NestedField.optional(21, "rule_id", Types.StringType.get()),
                            Types.NestedField.optional(22, "rule_version", Types.IntegerType.get()),
                            Types.NestedField.optional(23, "status", Types.StringType.get())))),
            Types.NestedField.optional(9, "events_scanned", Types.LongType.get()),
            Types.NestedField.optional(10, "detections_written", Types.LongType.get()),
            Types.NestedField.optional(11, "partials_dropped", Types.LongType.get()),
            Types.NestedField.optional(12, "events_duplicates_dropped", Types.LongType.get()),
            Types.NestedField.optional(13, "detections_deduped", Types.LongType.get()));

    static final RowType RULE_RUNS_ROW_TYPE = FlinkSchemaUtil.convert(RULE_RUNS_SCHEMA);

    private DetectionsTable() {
    }
}
