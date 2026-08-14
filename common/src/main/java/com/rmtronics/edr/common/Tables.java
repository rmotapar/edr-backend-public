package com.rmtronics.edr.common;

/**
 * The Iceberg table contract shared by ingest, detection and reporting. Kept here rather
 * than in each job so the three cannot drift.
 *
 * <p><b>Deviation from architecture §4.1, stated deliberately:</b> the design puts the
 * per-class payload in a typed struct; these tables flatten it into nullable top-level
 * columns. The prototype gains a simpler Flink writer, and loses nothing it is meant to
 * demonstrate — partition pruning by (day, event_class) and column pruning by rule
 * reference behave identically either way, because a struct is a namespacing choice, not
 * a storage-layout one.
 */
public final class Tables {

    public static final String NAMESPACE = "edr";
    public static final String EVENTS = NAMESPACE + ".events";
    public static final String DETECTIONS = NAMESPACE + ".detections";
    /**
     * The streaming job's twin of {@link #DETECTIONS}: same schema, same partitioning,
     * separate table so the nightly batch path and its anti-join stay untouched.
     * Deliberately NO CREATE here — the streaming job clones the live detections table's
     * schema and spec at startup, because a second copy of the DDL is exactly the drift
     * this class exists to prevent.
     */
    public static final String DETECTIONS_STREAM = NAMESPACE + ".detections_stream";
    public static final String DLQ = NAMESPACE + ".dlq_events";
    public static final String RULE_RUNS = NAMESPACE + ".rule_runs";
    public static final String SPARK_RUNS = NAMESPACE + ".spark_runs";

    /**
     * Partitioned by day and class so the daily run touches exactly three day-partitions
     * and only the classes its rules reference; day-91 retention is then a metadata-only
     * partition drop. Sorted by (customer_id, sensor_id, event_timestamp) because min/max
     * statistics prune only the columns a sort clusters — leading keys prune, trailing
     * keys do not.
     */
    public static final String CREATE_EVENTS = """
            CREATE TABLE IF NOT EXISTS %s (
              customer_id          STRING  NOT NULL,
              event_unique_id      STRING  NOT NULL,
              event_name           STRING  NOT NULL,
              event_class          STRING  NOT NULL,
              event_timestamp      TIMESTAMP NOT NULL,
              sensor_id            STRING  NOT NULL,
              sensor_version       STRING,
              process_id           BIGINT,
              process_start_time   TIMESTAMP,
              parent_process_id    BIGINT,
              executable_file_name STRING,
              command_line         STRING,
              target_file          STRING,
              source_ip_v4         STRING,
              source_port          INT,
              destination_ip_v4    STRING,
              destination_port     INT,
              extras               MAP<STRING, STRING>,
              ingested_at          TIMESTAMP)
            USING iceberg
            PARTITIONED BY (days(event_timestamp), event_class)
            TBLPROPERTIES (
              'write.format.default' = 'parquet',
              'write.parquet.compression-codec' = 'zstd',
              'write.target-file-size-bytes' = '536870912',
              'format-version' = '2')
            """.formatted(EVENTS);

    /**
     * Applied after creation, for the nightly sort-rewrite to compact against.
     *
     * <p>{@code LOCALLY} is load-bearing, not decoration. The bare {@code WRITE ORDERED BY}
     * form commits {@code write.distribution-mode=range} alongside the sort order — the
     * Spark extension derives the mode from the clause, and only {@code LOCALLY} leaves it
     * untouched. Both engines then read that property: the Flink ingest sink turned it into
     * a range shuffle plus a statistics operator on the per-event hot path, which is the
     * unexplained {@code range_shuffle_events} stage in {@code docs/INGEST-THROUGHPUT.md}.
     * Clustering belongs to the rewrite, which pays for it once a night over whole files,
     * not to the streaming writer, which would pay for it on every event forever.
     */
    public static final String SORT_EVENTS =
            "ALTER TABLE " + EVENTS + " WRITE LOCALLY ORDERED BY customer_id, sensor_id, event_timestamp";

    /**
     * Repairs a table an earlier bare {@code WRITE ORDERED BY} already set to range. Fixing
     * {@link #SORT_EVENTS} alone cannot: {@code LOCALLY} means "leave the distribution mode
     * unchanged", so it preserves the very property it stopped setting. Must run after
     * {@code SORT_EVENTS}, which would otherwise overwrite it.
     */
    public static final String UNDISTRIBUTE_EVENTS =
            "ALTER TABLE " + EVENTS + " SET TBLPROPERTIES ('write.distribution-mode' = 'none')";

    /** Byte-exact originals of anything that failed validation — the raw tier's replacement. */
    public static final String CREATE_DLQ = """
            CREATE TABLE IF NOT EXISTS %s (
              received_at     TIMESTAMP NOT NULL,
              error           STRING,
              raw             STRING,
              kafka_partition INT,
              kafka_offset    BIGINT)
            USING iceberg
            PARTITIONED BY (days(received_at))
            TBLPROPERTIES ('write.format.default' = 'parquet', 'format-version' = '2')
            """.formatted(DLQ);

    /**
     * matched_events carries full event identifiers so an analyst can pull surrounding
     * context from the lakehouse; run_id, snapshot_id and rule_version make every
     * detection reproducible.
     */
    public static final String CREATE_DETECTIONS = """
            CREATE TABLE IF NOT EXISTS %s (
              detection_id    STRING NOT NULL,
              rule_id         STRING NOT NULL,
              rule_version    INT,
              severity        STRING,
              shadow          BOOLEAN,
              customer_id     STRING NOT NULL,
              sensor_id       STRING NOT NULL,
              anchor_event_id STRING NOT NULL,
              matched_events  ARRAY<STRUCT<step: STRING, event_unique_id: STRING, ts: TIMESTAMP>>,
              summary         STRING,
              run_id          STRING,
              snapshot_id     BIGINT,
              report_date     DATE NOT NULL,
              detected_at     TIMESTAMP)
            USING iceberg
            PARTITIONED BY (report_date)
            TBLPROPERTIES ('write.format.default' = 'parquet', 'format-version' = '2')
            """.formatted(DETECTIONS);

    /** The audit trail: which rule versions and which table snapshot produced every report. */
    public static final String CREATE_RULE_RUNS = """
            CREATE TABLE IF NOT EXISTS %s (
              run_id             STRING NOT NULL,
              report_date        DATE NOT NULL,
              started_at         TIMESTAMP,
              finished_at        TIMESTAMP,
              status             STRING,
              snapshot_id        BIGINT,
              ruleset_version    STRING,
              rules              ARRAY<STRUCT<rule_id: STRING, rule_version: INT, status: STRING>>,
              events_scanned     BIGINT,
              detections_written BIGINT,
              partials_dropped   BIGINT,
              -- What the run discarded, and at which of the two layers it discards. Declared
              -- at the END rather than beside the counts they belong with, because ADD COLUMN
              -- appends: slotting them inline would leave a table evolved by ADDITIONS with a
              -- different column order from a freshly created one, for two shapes of the same
              -- logical table. Nothing here reads by position -- Spark's v2 append resolves by
              -- name and Iceberg's setField is by name -- so order is cosmetic, and one shape
              -- is worth more than a tidy grouping.
              --
              -- Both are null, never 0, for runs that predate the columns and for a run that
              -- died before it could learn the number. Same reasoning as the scan_* columns
              -- below: a zero would make every ratio built on it wrong in a believable
              -- direction.
              events_duplicates_dropped BIGINT,
              detections_deduped        BIGINT)
            USING iceberg
            PARTITIONED BY (report_date)
            TBLPROPERTIES ('write.format.default' = 'parquet', 'format-version' = '2')
            """.formatted(RULE_RUNS);

    /**
     * What a run <em>cost</em>, as opposed to what it concluded. Kept separate from
     * {@link #CREATE_RULE_RUNS} on purpose: that table is detection-specific — it carries
     * the ruleset version, the rules audit and the detection count — and the report and
     * maintenance jobs have no place in it. Engine telemetry and business audit also have
     * different readers, so mixing them would dilute the table that answers "what did we
     * conclude, from which snapshot". They join on {@code run_id}.
     *
     * <p>{@code engine} is here so {@code detect-flink} can write to the same table later
     * without a schema fork. Times are milliseconds throughout; the two quantities Spark
     * reports in nanoseconds are converted at the source, in {@code RunMetricsListener}.
     */
    public static final String CREATE_SPARK_RUNS = """
            CREATE TABLE IF NOT EXISTS %s (
              run_id                 STRING NOT NULL,
              app_name               STRING NOT NULL,
              app_id                 STRING,
              engine                 STRING,
              started_at             TIMESTAMP,
              finished_at            TIMESTAMP,
              status                 STRING,
              total_cores            INT,
              peak_executors         INT,
              executors_added        BIGINT,
              executors_removed      BIGINT,
              tasks_total            BIGINT,
              tasks_failed           BIGINT,
              stages_total           INT,
              stages_failed          BIGINT,
              task_duration_p50_ms   BIGINT,
              task_duration_p95_ms   BIGINT,
              task_duration_max_ms   BIGINT,
              executor_run_time_ms   BIGINT,
              executor_cpu_time_ms   BIGINT,
              jvm_gc_time_ms         BIGINT,
              shuffle_write_bytes    BIGINT,
              shuffle_write_records  BIGINT,
              shuffle_write_time_ms  BIGINT,
              shuffle_local_bytes    BIGINT,
              shuffle_remote_bytes   BIGINT,
              shuffle_fetch_wait_ms  BIGINT,
              memory_spilled_bytes   BIGINT,
              disk_spilled_bytes     BIGINT,
              input_bytes_read       BIGINT,
              input_records_read     BIGINT,
              output_bytes_written   BIGINT,
              output_records_written BIGINT,
              -- Pruning: what the scan opened against what the table holds, read from the
              -- .files metadata table. See ScanFootprint for why neither Spark's task
              -- metrics nor Iceberg's MetricsReporter can supply this. Null, never 0.
              scan_files_read        BIGINT,
              scan_bytes_read        BIGINT,
              scan_files_total       BIGINT,
              scan_bytes_total       BIGINT)
            USING iceberg
            PARTITIONED BY (days(started_at))
            TBLPROPERTIES ('write.format.default' = 'parquet', 'format-version' = '2')
            """.formatted(SPARK_RUNS);

    /**
     * Every table this system owns, for callers that need to rewrite table names rather
     * than statements — {@code DetectionJob.qualify} is the one that matters, because it
     * is what keeps a write from following a stray session default into the wrong region.
     *
     * <p>It exists as a list rather than as a literal at each call site because the
     * literal is exactly what went wrong: {@code spark_runs} was added to
     * {@link #ALL_DDL} and not to the hardcoded rewrite list, so its DDL was issued
     * unqualified. It only appeared to work because the primary catalog happens to be the
     * session default. Add a table here and every rewriter picks it up.
     */
    public static final String[] ALL = {
            EVENTS, DLQ, DETECTIONS, RULE_RUNS, SPARK_RUNS
    };

    public static final String[] ALL_DDL = {
            CREATE_EVENTS, SORT_EVENTS, UNDISTRIBUTE_EVENTS,
            CREATE_DLQ, CREATE_DETECTIONS, CREATE_RULE_RUNS, CREATE_SPARK_RUNS
    };

    /**
     * A column added to a table that already shipped, and the statement that adds it.
     *
     * @param column the column to test for before issuing {@code ddl} — {@code ADD COLUMN} is
     *               the one statement in this contract that is not idempotent, so the caller
     *               guards it rather than swallowing the error it would otherwise throw
     */
    public record Addition(String table, String column, String ddl) {
    }

    /**
     * Columns that {@link #ALL_DDL} creates on a fresh table and that an existing table needs
     * altering into. Kept OUT of {@code ALL_DDL} deliberately: every statement in that array
     * is idempotent — {@code IF NOT EXISTS}, {@code SET TBLPROPERTIES}, {@code WRITE LOCALLY
     * ORDERED BY} — and {@code --bootstrap-ddl} is documented as the DR-restore path, which
     * runs against tables that already exist. An {@code ADD COLUMN} in there would fail the
     * second bootstrap and take the restore with it.
     *
     * <p>One statement per column rather than one {@code ADD COLUMNS} for both, so the guard
     * is per column: a table that somehow acquired one and not the other still converges.
     */
    public static final Addition[] ADDITIONS = {
            new Addition(RULE_RUNS, "events_duplicates_dropped",
                    "ALTER TABLE " + RULE_RUNS + " ADD COLUMN events_duplicates_dropped BIGINT"),
            new Addition(RULE_RUNS, "detections_deduped",
                    "ALTER TABLE " + RULE_RUNS + " ADD COLUMN detections_deduped BIGINT"),
            // The pruning footprint. These were added to the live table by hand while this
            // mechanism was being written in parallel; listing them here is what makes the
            // change reproducible on any OTHER existing catalog rather than only on the one
            // that happened to get the manual ALTER.
            new Addition(SPARK_RUNS, "scan_files_read",
                    "ALTER TABLE " + SPARK_RUNS + " ADD COLUMN scan_files_read BIGINT"),
            new Addition(SPARK_RUNS, "scan_bytes_read",
                    "ALTER TABLE " + SPARK_RUNS + " ADD COLUMN scan_bytes_read BIGINT"),
            new Addition(SPARK_RUNS, "scan_files_total",
                    "ALTER TABLE " + SPARK_RUNS + " ADD COLUMN scan_files_total BIGINT"),
            new Addition(SPARK_RUNS, "scan_bytes_total",
                    "ALTER TABLE " + SPARK_RUNS + " ADD COLUMN scan_bytes_total BIGINT"),
    };

    private Tables() {
    }
}
