package com.rmtronics.edr.spark;

import org.apache.spark.executor.TaskMetrics;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerExecutorAdded;
import org.apache.spark.scheduler.SparkListenerExecutorRemoved;
import org.apache.spark.scheduler.SparkListenerStageCompleted;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.spark.scheduler.StageInfo;
import org.apache.spark.scheduler.TaskInfo;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Collects what a Spark application cost — tasks, time, shuffle, spill, executors — so it
 * can be written to {@code edr.spark_runs} as one row per run.
 *
 * <p>This exists because {@code edr.rule_runs} answers what a run <em>concluded</em> and
 * nothing answers what it <em>cost</em>. Both OOMKills already documented in
 * {@code dags/spark-apps/edr-detection.yaml} — the 48-partition sort and the too-thin
 * {@code memoryOverhead} — were diagnosed from logs after the fact, because the numbers
 * that would have shown them coming (GC time against task time, disk spill against input)
 * were never recorded anywhere.
 *
 * <p><b>The retry rule, inherited from {@code ScanCounter}.</b> Spark replays failed and
 * speculative task attempts and each attempt reports its own metrics, so anything that
 * simply adds them up is wrong exactly when the run misbehaved — which is when someone is
 * reading it. Every per-task quantity here is therefore keyed by
 * {@code (stageId, taskInfo.index())} and <b>put, never added</b>.
 *
 * <p>It differs from {@code ScanCounter} in one deliberate way: only <b>successful</b>
 * attempts contribute metrics. {@code ScanCounter} keeps the latest attempt of a partition,
 * which is right for a row count, but a speculative attempt that is killed mid-flight
 * reports a short duration and partial shuffle bytes — letting that overwrite the attempt
 * that actually did the work would understate the run. A partition that never succeeds
 * contributes nothing at all, and {@link RunMetrics#tasksFailed()} is what records that it
 * was tried.
 *
 * <p>Failure counts are the exception to the keying rule in the other direction: a failure
 * is an event rather than a state, so every failed attempt increments.
 */
public final class RunMetricsListener extends SparkListener {

    /** One completed task's contribution, replaced wholesale if that partition runs again. */
    private record TaskRecord(
            long durationMs,
            long runTimeMs,
            long cpuTimeMs,
            long gcTimeMs,
            long memorySpilledBytes,
            long diskSpilledBytes,
            long shuffleWriteBytes,
            long shuffleWriteRecords,
            long shuffleWriteTimeMs,
            long shuffleLocalBytes,
            long shuffleRemoteBytes,
            long shuffleFetchWaitMs,
            long inputBytes,
            long inputRecords,
            long outputBytes,
            long outputRecords) {
    }

    /** (stageId, partitionIndex) → the successful attempt of that partition. */
    private final Map<Long, TaskRecord> byPartition = new ConcurrentHashMap<>();
    private final AtomicLong tasksFailed = new AtomicLong();

    private final Set<Integer> stageIds = ConcurrentHashMap.newKeySet();
    private final AtomicLong stagesFailed = new AtomicLong();

    /**
     * Registers itself so {@link SparkRuns#write} can find it.
     *
     * <p>This constructor is how Spark builds the listener when it is named in
     * {@code spark.extraListeners}, and that is the <b>only</b> registration path that
     * sees the executors. Measured live 2026-08-08: three executors registered at
     * 17:24:22 and a post-{@code getOrCreate()} {@code addSparkListener} ran at 17:24:23 —
     * one second too late. Spark does not replay events to a listener that joins the bus
     * afterwards, so {@code peak_executors} and {@code total_cores} both came back 0 while
     * 434 tasks had demonstrably run on three executors.
     */
    public RunMetricsListener() {
        SparkRuns.adopt(this);
    }

    /** executorId → cores, for live executors only; the peaks below are derived from it. */
    private final Map<String, Integer> liveExecutors = new ConcurrentHashMap<>();
    private final AtomicLong executorsAdded = new AtomicLong();
    private final AtomicLong executorsRemoved = new AtomicLong();
    private volatile int peakExecutors;
    private volatile int peakCores;

    @Override
    public void onTaskEnd(SparkListenerTaskEnd taskEnd) {
        TaskInfo info = taskEnd.taskInfo();
        if (info == null) {
            return;
        }
        if (!info.successful()) {
            tasksFailed.incrementAndGet();
            return;
        }
        TaskMetrics m = taskEnd.taskMetrics();
        if (m == null) {
            // a task can complete without metrics if the executor died while reporting;
            // counting it as work done with zero cost would be worse than omitting it
            return;
        }
        long key = (((long) taskEnd.stageId()) << 32) | (info.index() & 0xffffffffL);
        byPartition.put(key, new TaskRecord(
                Math.max(0L, info.finishTime() - info.launchTime()),
                m.executorRunTime(),
                // executorCpuTime and shuffle writeTime are NANOseconds; everything else
                // Spark reports here is already milliseconds
                m.executorCpuTime() / 1_000_000L,
                m.jvmGCTime(),
                m.memoryBytesSpilled(),
                m.diskBytesSpilled(),
                m.shuffleWriteMetrics().bytesWritten(),
                m.shuffleWriteMetrics().recordsWritten(),
                m.shuffleWriteMetrics().writeTime() / 1_000_000L,
                m.shuffleReadMetrics().localBytesRead(),
                m.shuffleReadMetrics().remoteBytesRead(),
                m.shuffleReadMetrics().fetchWaitTime(),
                m.inputMetrics().bytesRead(),
                m.inputMetrics().recordsRead(),
                m.outputMetrics().bytesWritten(),
                m.outputMetrics().recordsWritten()));
    }

    @Override
    public void onStageCompleted(SparkListenerStageCompleted stageCompleted) {
        StageInfo info = stageCompleted.stageInfo();
        if (info == null) {
            return;
        }
        // by stageId, not by attempt: a retried stage is one stage that took two goes
        stageIds.add(info.stageId());
        if (info.failureReason().isDefined()) {
            stagesFailed.incrementAndGet();
        }
    }

    @Override
    public void onExecutorAdded(SparkListenerExecutorAdded executorAdded) {
        executorsAdded.incrementAndGet();
        liveExecutors.put(executorAdded.executorId(), executorAdded.executorInfo().totalCores());
        recordPeaks();
    }

    @Override
    public void onExecutorRemoved(SparkListenerExecutorRemoved executorRemoved) {
        executorsRemoved.incrementAndGet();
        liveExecutors.remove(executorRemoved.executorId());
    }

    private synchronized void recordPeaks() {
        int executors = liveExecutors.size();
        if (executors > peakExecutors) {
            peakExecutors = executors;
        }
        int cores = liveExecutors.values().stream().mapToInt(Integer::intValue).sum();
        if (cores > peakCores) {
            peakCores = cores;
        }
    }

    /**
     * Aggregates everything collected so far. Safe to call while the application is still
     * running — the job calls it just before {@code spark.stop()}, because a listener
     * cannot write to Iceberg from {@code onApplicationEnd}: by then the context is
     * shutting down and no further job can be scheduled.
     */
    public RunMetrics snapshot() {
        List<TaskRecord> tasks = new ArrayList<>(byPartition.values());
        long[] durations = tasks.stream().mapToLong(TaskRecord::durationMs).sorted().toArray();

        return new RunMetrics(
                peakCores,
                peakExecutors,
                executorsAdded.get(),
                executorsRemoved.get(),
                tasks.size(),
                tasksFailed.get(),
                stageIds.size(),
                stagesFailed.get(),
                percentile(durations, 0.50),
                percentile(durations, 0.95),
                durations.length == 0 ? 0L : durations[durations.length - 1],
                sum(tasks, TaskRecord::runTimeMs),
                sum(tasks, TaskRecord::cpuTimeMs),
                sum(tasks, TaskRecord::gcTimeMs),
                sum(tasks, TaskRecord::shuffleWriteBytes),
                sum(tasks, TaskRecord::shuffleWriteRecords),
                sum(tasks, TaskRecord::shuffleWriteTimeMs),
                sum(tasks, TaskRecord::shuffleLocalBytes),
                sum(tasks, TaskRecord::shuffleRemoteBytes),
                sum(tasks, TaskRecord::shuffleFetchWaitMs),
                sum(tasks, TaskRecord::memorySpilledBytes),
                sum(tasks, TaskRecord::diskSpilledBytes),
                sum(tasks, TaskRecord::inputBytes),
                sum(tasks, TaskRecord::inputRecords),
                sum(tasks, TaskRecord::outputBytes),
                sum(tasks, TaskRecord::outputRecords));
    }

    private static long sum(List<TaskRecord> tasks, java.util.function.ToLongFunction<TaskRecord> field) {
        return tasks.stream().mapToLong(field).sum();
    }

    /**
     * Nearest-rank on the sorted durations. Task counts here are in the hundreds, so an
     * exact percentile over the retained values costs nothing and avoids explaining which
     * approximation was used when someone asks why p95 moved.
     */
    private static long percentile(long[] sorted, double fraction) {
        if (sorted.length == 0) {
            return 0L;
        }
        int rank = (int) Math.ceil(fraction * sorted.length);
        return sorted[Math.min(sorted.length, Math.max(1, rank)) - 1];
    }
}
