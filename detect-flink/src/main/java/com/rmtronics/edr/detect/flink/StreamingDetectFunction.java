package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.detect.core.Ruleset;
import com.rmtronics.edr.ingest.NormalizedEvent;
import com.rmtronics.edr.rules.dsl.Rule;
import com.rmtronics.edr.rules.engine.DetectionRecord;
import com.rmtronics.edr.rules.engine.FusedDetector;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.Histogram;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.metrics.DescriptiveStatisticsHistogram;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The fused pass, held open: one {@link FusedDetector.Session} per sensor, fed events as
 * they arrive. Per-sensor order is inherited, not established — the generator keys Kafka
 * records by sensor_id and emits each sensor's events in timestamp order, and both the
 * Kafka source and the keyBy preserve per-key order — so this function never sorts and
 * never waits.
 *
 * <p>Sessions live on the operator heap, NOT in Flink managed state — deliberately.
 * Checkpointing them means writing serializers for partials and their bound events; that
 * is the real cost of productionizing streaming detection, and this prototype's job is to
 * measure that cost, not to pay it. The consequence is stated where it bites: a restart
 * begins with empty machines, losing in-flight partials (a chain straddling the restart is
 * missed). Kafka offsets and Iceberg commits remain exactly-once via checkpoints.
 *
 * <p>Memory is bounded by two prunes: {@code advance} expires overdue partials on every
 * event, and the processing-time sweep below expires them on idle sensors, then evicts
 * sessions that are empty and idle past the TTL. {@code trackedSensors} and
 * {@code livePartials} are exported so the bound is observed rather than asserted.
 */
final class StreamingDetectFunction extends KeyedProcessFunction<String, NormalizedEvent, RowData> {

    private static final long serialVersionUID = 1L;

    private static final long SWEEP_INTERVAL_MS = Duration.ofMinutes(10).toMillis();

    private final Ruleset ruleset;
    private final DetectionRows rows;
    private final long idleTtlMs;

    private transient Map<String, SensorState> sensors;
    private transient long livePartials;
    private transient Counter detections;
    private transient Map<String, Counter> detectionsByRule;
    private transient Histogram latencyMs;

    StreamingDetectFunction(Ruleset ruleset, DetectionRows rows, Duration idleTtl) {
        this.ruleset = ruleset;
        this.rows = rows;
        this.idleTtlMs = idleTtl.toMillis();
    }

    @Override
    public void open(OpenContext context) {
        sensors = new HashMap<>();
        livePartials = 0;
        MetricGroup metrics = getRuntimeContext().getMetricGroup();
        detections = metrics.counter("detectionsEmitted");
        detectionsByRule = new HashMap<>();
        for (Rule rule : ruleset.activeRules()) {
            detectionsByRule.put(rule.ruleId(),
                    metrics.addGroup("rule", rule.ruleId()).counter("detections"));
        }
        // wall clock at emit minus the completing event's own timestamp: the number the
        // whole comparison hangs on, so it is measured, not inferred from dashboards
        latencyMs = metrics.histogram("detectionLatencyMs", new DescriptiveStatisticsHistogram(1024));
        metrics.gauge("trackedSensors", (Gauge<Integer>) () -> sensors.size());
        metrics.gauge("livePartials", (Gauge<Long>) () -> livePartials);
    }

    @Override
    public void processElement(NormalizedEvent event, Context ctx, Collector<RowData> out) {
        long now = ctx.timerService().currentProcessingTime();
        SensorState state = sensors.get(ctx.getCurrentKey());
        if (state == null) {
            state = new SensorState(ruleset.detector().newSession());
            sensors.put(ctx.getCurrentKey(), state);
            ctx.timerService().registerProcessingTimeTimer(now + SWEEP_INTERVAL_MS);
        }
        state.lastSeenMs = now;

        int before = state.session.livePartials();
        List<DetectionRecord> found = state.session.advance(new NormalizedEventView(event));
        livePartials += state.session.livePartials() - before;

        for (DetectionRecord detection : found) {
            latencyMs.update(now - event.eventTimestamp().toEpochMilli());
            detections.inc();
            Counter byRule = detectionsByRule.get(detection.ruleId());
            if (byRule != null) {
                byRule.inc();
            }
            out.collect(rows.streamingDetection(detection, Instant.ofEpochMilli(now)));
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<RowData> out) {
        SensorState state = sensors.get(ctx.getCurrentKey());
        if (state == null) {
            return; // evicted, or a timer restored from a checkpoint the heap map wasn't in
        }
        // expire against the wall clock: steady-mode events are stamped at emit time, so
        // processing time and event time agree to within seconds here
        int before = state.session.livePartials();
        state.session.expire(Instant.ofEpochMilli(timestamp));
        livePartials += state.session.livePartials() - before;

        if (state.session.livePartials() == 0 && timestamp - state.lastSeenMs >= idleTtlMs) {
            sensors.remove(ctx.getCurrentKey());
            return;
        }
        ctx.timerService().registerProcessingTimeTimer(timestamp + SWEEP_INTERVAL_MS);
    }

    private static final class SensorState {
        final FusedDetector.Session session;
        long lastSeenMs;

        SensorState(FusedDetector.Session session) {
            this.session = session;
        }
    }
}
