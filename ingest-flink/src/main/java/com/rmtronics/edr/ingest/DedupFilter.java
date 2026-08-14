package com.rmtronics.edr.ingest;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFilterFunction;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.table.data.RowData;

import java.time.Duration;

/**
 * Drops an {@code event_unique_id} that this operator has already seen inside the TTL window.
 *
 * <p><b>Best-effort, and the honesty matters more than the mechanism.</b> This absorbs the
 * common case — a producer that retried, or a source that replayed a few thousand offsets
 * after a restart — for the price of one boolean per id. It does not make ingest
 * exactly-once, and nothing downstream is allowed to assume it did: on a failure the
 * operator restores from the last checkpoint, re-reads the same Kafka offsets, and any id
 * whose state landed after that checkpoint is forgotten and written twice. The table's
 * contract is therefore <b>at-least-once</b>, and the detection query deduplicates exactly
 * (by {@code event_unique_id}, and again by the deterministic detection id) because that is
 * where correctness can actually be guaranteed cheaply — over a bounded, immutable snapshot
 * rather than over an unbounded stream.
 *
 * <p>The TTL bounds the state instead of the window bounding the correctness, and it is
 * deliberately SHORT — 5 minutes, not the 24h the architecture document specifies. The
 * duplicates this operator actually sees are producer retries, which arrive seconds apart;
 * a 24h horizon pays for that in state proportional to a full day of ingest. Measured at
 * ~47 bytes per remembered id, 24h costs roughly 590 GB of RocksDB per cell at full scale
 * (12.5 B events/day/cell) against about 2 GB at 5 minutes. Since correctness never rested
 * here — the detection query deduplicates exactly — the long horizon bought state, not
 * safety. The cost of the shorter window is that a wide upstream replay lands duplicate
 * rows in the table; they are removed by the detection query, but the event-conservation
 * audit will show landed &gt; ingress, which is the signal to look upstream rather than a
 * fault in this job. Keying by {@code event_unique_id}
 * costs a full network shuffle — the ids are uniformly random, so nothing else would
 * distribute — which is the real price of this operator and the reason it is worth stating
 * as optional.
 */
final class DedupFilter extends RichFilterFunction<RowData> {

    private static final long serialVersionUID = 1L;

    private final Duration ttl;

    private transient ValueState<Boolean> seen;
    private transient Counter duplicates;

    DedupFilter(Duration ttl) {
        this.ttl = ttl;
    }

    @Override
    public void open(OpenContext openContext) {
        StateTtlConfig ttlConfig = StateTtlConfig.newBuilder(ttl)
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                // both cleanup strategies are declared because the state backend is a
                // deployment choice, not a code one, and only the matching one is applied
                .cleanupIncrementally(1_000, false)
                .cleanupInRocksdbCompactFilter(10_000)
                .build();
        ValueStateDescriptor<Boolean> descriptor =
                new ValueStateDescriptor<>("seen-event-unique-id", Types.BOOLEAN);
        descriptor.enableTimeToLive(ttlConfig);
        seen = getRuntimeContext().getState(descriptor);
        duplicates = getRuntimeContext().getMetricGroup().counter("eventsDeduplicated");
    }

    @Override
    public boolean filter(RowData row) throws Exception {
        if (seen.value() != null) {
            duplicates.inc();
            return false;
        }
        seen.update(Boolean.TRUE);
        return true;
    }

    /**
     * The keying this filter's state depends on, kept next to it so the two cannot be wired
     * up independently and disagree. A named class rather than a lambda because Flink's type
     * extractor reads the key type off the generic signature, which a lambda erases.
     *
     * <p>Reads the column unguarded: only validated events reach this operator, and
     * {@code event_unique_id} is one of the six metadata fields whose absence is what sends
     * a record to the dead-letter table instead of here.
     */
    static final class UniqueId implements KeySelector<RowData, String> {

        private static final long serialVersionUID = 1L;

        private final int column;

        UniqueId(int column) {
            this.column = column;
        }

        @Override
        public String getKey(RowData row) {
            return row.getString(column).toString();
        }
    }
}
