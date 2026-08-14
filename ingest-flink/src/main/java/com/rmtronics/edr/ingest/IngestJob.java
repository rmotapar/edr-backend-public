package com.rmtronics.edr.ingest;

import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.flink.RestCatalogLoader;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.OutputTag;
import org.apache.iceberg.DistributionMode;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.IcebergSink;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

import java.util.Locale;

/**
 * Kafka to Iceberg: the streaming half of the EDR backend.
 *
 * <p>Topology — source, one classify step, an OPTIONAL dedup step, two sinks:
 * <pre>
 *   kafka(edr-events) --raw--&gt; normalize --+--valid--&gt; [dedup] --&gt; iceberg edr.events
 *                                          \--invalid--------------&gt; iceberg edr.dlq_events
 * </pre>
 *
 * <p>Both sinks commit on checkpoint, which is the entire reason checkpointing is configured
 * here rather than left to the cluster: the checkpoint interval <i>is</i> the Iceberg commit
 * interval, so it sets the visibility latency of the table and the size of the files written
 * into it. Five minutes is a deliberate trade — a shorter interval buys fresher data and pays
 * in small files that the daily compaction then has to clean up, and this table is read by a
 * daily detection pass, not by an analyst watching a dashboard.
 */
public final class IngestJob {

    public static void main(String[] args) throws Exception {
        IngestConfig config = IngestConfig.from(args);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        if (config.parallelism() > 0) {
            env.setParallelism(config.parallelism());
        }
        env.enableCheckpointing(config.checkpointInterval().toMillis(), CheckpointingMode.EXACTLY_ONCE);
        CheckpointConfig checkpoints = env.getCheckpointConfig();
        checkpoints.setMaxConcurrentCheckpoints(1);
        // a commit must not still be running when the next one starts, and a checkpoint that
        // takes longer than its own interval means the sink is behind, not that it is stuck
        checkpoints.setMinPauseBetweenCheckpoints(config.checkpointInterval().toMillis() / 2);
        checkpoints.setCheckpointTimeout(config.checkpointInterval().toMillis() * 2);
        // the DR story starts here: a retained checkpoint is what a cancelled job restarts
        // from without re-reading the topic from the beginning
        checkpoints.setExternalizedCheckpointRetention(ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);

        CatalogLoader catalog = new RestCatalogLoader(config.catalogName(), config.catalogProperties());
        TableLoader eventsTable = TableLoader.fromCatalog(catalog, TableIdentifier.parse(config.eventsTable()));
        TableLoader dlqTable = TableLoader.fromCatalog(catalog, TableIdentifier.parse(config.dlqTable()));

        // Read the live schemas at submit time: the row mappers place values by column name
        // against whatever the table actually looks like now. The cost is that submission
        // fails if the catalog is unreachable — which is the correct failure, since a job
        // that cannot see the catalog cannot commit to it either.
        RowType eventsRowType = rowTypeOf(eventsTable);
        RowType dlqRowType = rowTypeOf(dlqTable);

        OutputTag<RowData> deadLetters = new OutputTag<>("dead-letters", InternalTypeInfo.of(dlqRowType));

        SingleOutputStreamOperator<RowData> normalized = env
                .fromSource(kafkaSource(config), WatermarkStrategy.noWatermarks(), "kafka:" + config.topic())
                .uid("kafka-source")
                .process(
                        new NormalizeFunction(
                                new EventRowMapper(eventsRowType),
                                new DlqRowMapper(dlqRowType),
                                deadLetters),
                        InternalTypeInfo.of(eventsRowType))
                .name("normalize")
                .uid("normalize");

        // The keyBy is the only network shuffle in the ingest path: event_unique_id is a
        // uniformly random UUID, so enabling this ships every event across the wire and
        // through a state read/write. Skipping it leaves parse, validate and write entirely
        // partition-local. Correctness is unaffected either way — see IngestConfig.
        DataStream<RowData> toWrite = normalized;
        if (config.dedup()) {
            toWrite = normalized
                    .keyBy(new DedupFilter.UniqueId(eventsRowType.getFieldIndex(Fields.EVENT_UNIQUE_ID)))
                    .filter(new DedupFilter(config.dedupTtl()))
                    // minutes, not hours: toHours() on a 5-minute TTL rendered as "dedup-0h"
                    .name("dedup-" + config.dedupTtl().toMinutes() + "m")
                    .uid("dedup");
        }

        sink(toWrite, eventsTable, config, "events");
        sink(normalized.getSideOutput(deadLetters), dlqTable, config, "dlq");

        env.execute("edr-ingest");
    }

    private static KafkaSource<RawEvent> kafkaSource(IngestConfig config) {
        return KafkaSource.<RawEvent>builder()
                .setBootstrapServers(config.bootstrapServers())
                .setTopics(config.topic())
                .setGroupId(config.groupId())
                .setStartingOffsets(offsets(config.startingOffsets()))
                .setDeserializer(new RawEventDeserializationSchema())
                .build();
    }

    /**
     * {@code committed} resumes the consumer group and falls back to earliest, which is what
     * a redeploy wants; {@code earliest} and {@code latest} are the two overrides worth having
     * — a backfill and a "start clean from now" demo.
     */
    // OffsetResetStrategy is deprecated as of Kafka 4.2, but it is still the only type the
    // connector's committedOffsets(..) overload accepts, and the no-arg overload fails a
    // first deployment outright (it resets to NONE, which throws when nothing is committed)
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

    private static void sink(DataStream<RowData> rows, TableLoader table, IngestConfig config, String suffix) {
        IcebergSink.Builder builder = IcebergSink.forRowData(rows)
                .tableLoader(table)
                // uidSuffix, not a generated id: it is what lets a savepoint taken by this
                // job be restored into the next version of it
                .uidSuffix(suffix)
                // pinned at the sink, which outranks the table property, because the ingest
                // path must not silently acquire a network shuffle when someone runs an
                // ALTER: a bare WRITE ORDERED BY commits write.distribution-mode=range, and
                // the sink reads it. Ordering the events is the nightly rewrite's job.
                .distributionMode(DistributionMode.NONE);
        if (config.writeParallelism() > 0) {
            builder.writeParallelism(config.writeParallelism());
        }
        builder.append();
    }

    private static RowType rowTypeOf(TableLoader table) throws Exception {
        // a clone, so the loader handed to the sink is still untouched and gets opened on the
        // TaskManagers rather than carrying this client's connection into the job graph
        try (TableLoader probe = table.clone()) {
            probe.open();
            return FlinkSchemaUtil.convert(probe.loadTable().schema());
        }
    }

    private IngestJob() {
    }
}
