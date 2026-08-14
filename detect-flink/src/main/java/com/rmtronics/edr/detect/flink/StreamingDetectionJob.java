package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.detect.core.Ruleset;
import com.rmtronics.edr.detect.core.ScanProjection;
import com.rmtronics.edr.flink.RestCatalogLoader;
import com.rmtronics.edr.ingest.NormalizedEvent;
import com.rmtronics.edr.ingest.RawEvent;
import com.rmtronics.edr.ingest.RawEventDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.DistributionMode;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.IcebergSink;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Locale;

/**
 * The always-on twin of {@link DetectionJob}: the same rules over the same wire events,
 * evaluated as each event arrives rather than once a day, appending to
 * {@code edr.detections_stream}. A separate table so the nightly batch path, its
 * anti-join and its rehearsed demo stay byte-for-byte untouched; {@code detection_id}
 * stays derived from the finding, so the two tables remain row-comparable — the whole
 * streaming-vs-batch comparison rests on that (docs/STREAMING-VS-BATCH.md).
 *
 * <p>Latency has two stages, stated honestly: the detection METRIC fires within seconds of
 * the completing event, while the table ROW lands on the next checkpoint, because the
 * Iceberg sink commits on checkpoints — the same freshness/small-files trade the ingest
 * job documents at length.
 *
 * <p>Unlike the batch job there is no rule_runs row: a continuous job has no "run" to
 * audit. Its liveness story is the Prometheus metrics, which the batch job cannot have
 * (a ~60 s job is under-sampled at a 30 s scrape) — that asymmetry is itself a finding.
 */
public final class StreamingDetectionJob {

    private static final Logger LOG = LoggerFactory.getLogger(StreamingDetectionJob.class);

    public static void main(String[] args) throws Exception {
        StreamConfig config = StreamConfig.from(args);

        // compiled on the JobManager, shipped Serializable inside the operators — the same
        // compile-once-ship-the-text contract Ruleset documents for the batch engines
        Ruleset ruleset = Ruleset.compile(config.rulesDir(), config.maxPartials());
        if (ruleset.activeRules().isEmpty()) {
            throw new IllegalStateException("no executable rules compiled from " + config.rulesDir()
                    + " — refusing to stream against an empty ruleset");
        }
        ScanProjection projection = ScanProjection.forRules(ruleset.activeRules());
        LOG.info("streaming ruleset {}: {} rules, event_class filter {}",
                ruleset.version(), ruleset.activeRules().size(), projection.eventClasses());

        CatalogLoader catalog = new RestCatalogLoader(config.catalogName(), config.catalog().properties());
        TableLoader streamTable = ensureStreamTable(catalog, config);
        RowType detectionsRowType = rowTypeOf(streamTable);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        if (config.parallelism() > 0) {
            env.setParallelism(config.parallelism());
        }
        env.enableCheckpointing(config.checkpointInterval().toMillis(), CheckpointingMode.EXACTLY_ONCE);
        CheckpointConfig checkpoints = env.getCheckpointConfig();
        checkpoints.setMaxConcurrentCheckpoints(1);
        checkpoints.setMinPauseBetweenCheckpoints(config.checkpointInterval().toMillis() / 2);
        checkpoints.setCheckpointTimeout(config.checkpointInterval().toMillis() * 2);
        checkpoints.setExternalizedCheckpointRetention(ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);

        DataStream<RowData> detections = env
                .fromSource(kafkaSource(config), WatermarkStrategy.noWatermarks(), "kafka:" + config.topic())
                .uid("kafka-source")
                .flatMap(new StreamParse(projection.eventClasses()))
                .name("parse-filter")
                .uid("parse-filter")
                // keyBy, NOT partitionCustom: the batch job's ban is about keyed
                // mapPartition buffering whole keys. A KeyedProcessFunction buffers
                // nothing and needs the keyed context for its timers.
                .keyBy(new SensorKey(), Types.STRING)
                .process(
                        new StreamingDetectFunction(ruleset, new DetectionRows(config.runId()), config.idleTtl()),
                        InternalTypeInfo.of(detectionsRowType))
                .name("fused-detection-streaming")
                .uid("fused-detection-streaming");

        IcebergSink.forRowData(detections)
                .tableLoader(streamTable)
                .uidSuffix("detections-stream")
                // pinned for the same reason as ingest: a table ALTER must not quietly
                // add a shuffle to this job
                .distributionMode(DistributionMode.NONE)
                .append();

        env.execute("edr-detect-stream");
    }

    /** Named class, not a lambda: KeySelector resolves through TypeExtractor (see ScanOrder). */
    static final class SensorKey implements KeySelector<NormalizedEvent, String> {

        private static final long serialVersionUID = 1L;

        @Override
        public String getKey(NormalizedEvent event) {
            return event.sensorId();
        }
    }

    private static KafkaSource<RawEvent> kafkaSource(StreamConfig config) {
        return KafkaSource.<RawEvent>builder()
                .setBootstrapServers(config.bootstrapServers())
                .setTopics(config.topic())
                .setGroupId(config.groupId())
                .setStartingOffsets(offsets(config.startingOffsets()))
                .setDeserializer(new RawEventDeserializationSchema())
                .build();
    }

    // duplicated from IngestJob (private there), same @SuppressWarnings rationale:
    // OffsetResetStrategy is deprecated but still the only type committedOffsets accepts
    @SuppressWarnings("deprecation")
    private static OffsetsInitializer offsets(String startingOffsets) {
        return switch (startingOffsets.trim().toLowerCase(Locale.ROOT)) {
            case "earliest" -> OffsetsInitializer.earliest();
            case "latest" -> OffsetsInitializer.latest();
            case "committed" -> OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST);
            default -> throw new IllegalArgumentException(
                    "--starting-offsets must be earliest, latest or committed, got " + startingOffsets);
        };
    }

    /**
     * Creates the stream table on first start by cloning the live detections table's
     * schema and partition spec — never from a second copy of the DDL, which is exactly
     * the drift {@link com.rmtronics.edr.common.Tables} exists to prevent, and this job
     * has no SQL surface to run the existing one.
     */
    private static TableLoader ensureStreamTable(CatalogLoader catalogLoader, StreamConfig config) {
        Catalog catalog = catalogLoader.loadCatalog();
        TableIdentifier streamId = TableIdentifier.parse(config.streamTable());
        if (!catalog.tableExists(streamId)) {
            Table template = catalog.loadTable(TableIdentifier.parse(config.detectionsTable()));
            try {
                catalog.createTable(streamId, template.schema(), template.spec());
                LOG.info("created {} from {}'s schema and spec", streamId, config.detectionsTable());
            } catch (AlreadyExistsException raced) {
                // two JobManager starts racing the same create; either copy is correct
            }
        }
        return TableLoader.fromCatalog(catalogLoader, streamId);
    }

    private static RowType rowTypeOf(TableLoader table) throws Exception {
        // a clone, so the loader handed to the sink is still untouched and gets opened on
        // the TaskManagers rather than carrying this client's connection into the job graph
        try (TableLoader probe = table.clone()) {
            probe.open();
            return FlinkSchemaUtil.convert(probe.loadTable().schema());
        }
    }

    private StreamingDetectionJob() {
    }
}
