package com.rmtronics.edr.detect;

import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

/**
 * Spark-side mirrors of the two tables this job writes, in the column order
 * {@link com.rmtronics.edr.common.Tables} declares them.
 *
 * <p>Nullability is copied from the DDL on purpose. A v2 append refuses to write a
 * nullable column into a {@code NOT NULL} one, so declaring it here turns "the engine
 * emitted a detection with no sensor_id" into a write-time failure instead of a NULL
 * nobody notices until the report is wrong.
 */
public final class Schemas {

    public static final StructType MATCHED_EVENT = DataTypes.createStructType(new StructField[]{
            DataTypes.createStructField("step", DataTypes.StringType, true),
            DataTypes.createStructField("event_unique_id", DataTypes.StringType, true),
            DataTypes.createStructField("ts", DataTypes.TimestampType, true),
    });

    public static final StructType DETECTIONS = DataTypes.createStructType(new StructField[]{
            DataTypes.createStructField("detection_id", DataTypes.StringType, false),
            DataTypes.createStructField("rule_id", DataTypes.StringType, false),
            DataTypes.createStructField("rule_version", DataTypes.IntegerType, true),
            DataTypes.createStructField("severity", DataTypes.StringType, true),
            DataTypes.createStructField("shadow", DataTypes.BooleanType, true),
            DataTypes.createStructField("customer_id", DataTypes.StringType, false),
            DataTypes.createStructField("sensor_id", DataTypes.StringType, false),
            DataTypes.createStructField("anchor_event_id", DataTypes.StringType, false),
            DataTypes.createStructField("matched_events",
                    DataTypes.createArrayType(MATCHED_EVENT, true), true),
            DataTypes.createStructField("summary", DataTypes.StringType, true),
            DataTypes.createStructField("run_id", DataTypes.StringType, true),
            DataTypes.createStructField("snapshot_id", DataTypes.LongType, true),
            DataTypes.createStructField("report_date", DataTypes.DateType, false),
            DataTypes.createStructField("detected_at", DataTypes.TimestampType, true),
    });

    public static final StructType RULE_AUDIT = DataTypes.createStructType(new StructField[]{
            DataTypes.createStructField("rule_id", DataTypes.StringType, true),
            DataTypes.createStructField("rule_version", DataTypes.IntegerType, true),
            DataTypes.createStructField("status", DataTypes.StringType, true),
    });

    public static final StructType RULE_RUNS = DataTypes.createStructType(new StructField[]{
            DataTypes.createStructField("run_id", DataTypes.StringType, false),
            DataTypes.createStructField("report_date", DataTypes.DateType, false),
            DataTypes.createStructField("started_at", DataTypes.TimestampType, true),
            DataTypes.createStructField("finished_at", DataTypes.TimestampType, true),
            DataTypes.createStructField("status", DataTypes.StringType, true),
            DataTypes.createStructField("snapshot_id", DataTypes.LongType, true),
            DataTypes.createStructField("ruleset_version", DataTypes.StringType, true),
            DataTypes.createStructField("rules", DataTypes.createArrayType(RULE_AUDIT, true), true),
            DataTypes.createStructField("events_scanned", DataTypes.LongType, true),
            DataTypes.createStructField("detections_written", DataTypes.LongType, true),
            DataTypes.createStructField("partials_dropped", DataTypes.LongType, true),
            DataTypes.createStructField("events_duplicates_dropped", DataTypes.LongType, true),
            DataTypes.createStructField("detections_deduped", DataTypes.LongType, true),
    });

    private Schemas() {
    }
}
