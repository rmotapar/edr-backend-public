package com.rmtronics.edr.ingest;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.Instant;

/**
 * The fork in the road: validated events out the main output, everything else out the
 * side output to {@code edr.dlq_events}.
 *
 * <p>A side output rather than a second sink call on a filtered stream, because it keeps
 * both decisions inside one operator — the record is classified exactly once, and there is
 * no way to write a predicate here and its negation there and have them drift.
 */
final class NormalizeFunction extends ProcessFunction<RawEvent, RowData> {

    private static final long serialVersionUID = 1L;

    private final EventRowMapper events;
    private final DlqRowMapper deadLetters;
    private final OutputTag<RowData> dlqTag;

    private transient Counter accepted;
    private transient Counter deadLettered;

    NormalizeFunction(EventRowMapper events, DlqRowMapper deadLetters, OutputTag<RowData> dlqTag) {
        this.events = events;
        this.deadLetters = deadLetters;
        this.dlqTag = dlqTag;
    }

    @Override
    public void open(OpenContext openContext) {
        // the DLQ rate is the single most useful ingest alarm: it goes non-zero the moment a
        // sensor version ships a schema this job does not understand
        accepted = getRuntimeContext().getMetricGroup().counter("eventsAccepted");
        deadLettered = getRuntimeContext().getMetricGroup().counter("eventsDeadLettered");
    }

    @Override
    public void processElement(RawEvent raw, Context ctx, Collector<RowData> out) {
        Instant now = Instant.now();
        try {
            switch (EventNormalizer.normalize(raw.payload, now)) {
                case NormalizeResult.Accepted a -> {
                    out.collect(events.toRowData(a.event()));
                    accepted.inc();
                }
                case NormalizeResult.Rejected r -> deadLetter(ctx, raw, r.error(), now);
            }
        } catch (RuntimeException e) {
            // The normalizer is total by construction, so this branch should be unreachable.
            // It exists because the property we actually promise is stronger than "the
            // normalizer is careful": no single record can take the job down. An unreachable
            // catch is cheaper than an unplanned restart loop at 3am.
            deadLetter(ctx, raw, "unexpected " + e.getClass().getSimpleName() + ": " + e.getMessage(), now);
        }
    }

    private void deadLetter(Context ctx, RawEvent raw, String error, Instant now) {
        ctx.output(dlqTag, deadLetters.toRowData(DlqRecord.from(raw, error, now)));
        deadLettered.inc();
    }
}
