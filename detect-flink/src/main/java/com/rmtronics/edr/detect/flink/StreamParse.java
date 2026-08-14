package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.ingest.EventNormalizer;
import com.rmtronics.edr.ingest.NormalizeResult;
import com.rmtronics.edr.ingest.NormalizedEvent;
import com.rmtronics.edr.ingest.RawEvent;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * The same judgement ingest applies, minus the dead-letter path: a record ingest would
 * reject is counted and dropped here, because the DLQ table already keeps the evidence
 * and this job's only obligation is to detect. The event-class filter is the streaming
 * equivalent of the batch scan's partition pruning — derived from the ruleset, so a rule
 * needing a new class widens it without anyone maintaining a list.
 */
final class StreamParse extends RichFlatMapFunction<RawEvent, NormalizedEvent> {

    private static final long serialVersionUID = 1L;

    @SuppressWarnings("serial") // HashSet is Serializable; only the interface type is not
    private final Set<String> eventClasses;

    private transient Counter accepted;
    private transient Counter rejected;
    private transient Counter filtered;

    StreamParse(List<String> eventClasses) {
        this.eventClasses = new HashSet<>(eventClasses);
    }

    @Override
    public void open(OpenContext context) {
        MetricGroup metrics = getRuntimeContext().getMetricGroup();
        accepted = metrics.counter("streamEventsAccepted");
        rejected = metrics.counter("streamEventsRejected");
        filtered = metrics.counter("streamEventsFiltered");
    }

    @Override
    public void flatMap(RawEvent raw, Collector<NormalizedEvent> out) {
        if (!(EventNormalizer.normalize(raw.payload, Instant.now())
                instanceof NormalizeResult.Accepted(NormalizedEvent event))) {
            rejected.inc();
            return;
        }
        if (!eventClasses.contains(event.eventClass())) {
            filtered.inc();
            return;
        }
        accepted.inc();
        out.collect(event);
    }
}
