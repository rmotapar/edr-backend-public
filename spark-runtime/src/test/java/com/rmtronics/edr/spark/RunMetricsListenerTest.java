package com.rmtronics.edr.spark;

import org.apache.spark.executor.InputMetrics;
import org.apache.spark.executor.OutputMetrics;
import org.apache.spark.executor.ShuffleReadMetrics;
import org.apache.spark.executor.ShuffleWriteMetrics;
import org.apache.spark.executor.TaskMetrics;
import org.apache.spark.scheduler.SparkListenerExecutorAdded;
import org.apache.spark.scheduler.SparkListenerExecutorRemoved;
import org.apache.spark.scheduler.SparkListenerStageCompleted;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.spark.scheduler.StageInfo;
import org.apache.spark.scheduler.TaskInfo;
import org.apache.spark.scheduler.cluster.ExecutorInfo;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * The properties that matter are the ones that only break when a run misbehaves: a retried
 * partition must not be counted twice, and a killed speculative attempt must not overwrite
 * the attempt that actually did the work. Both are invisible on a clean run, which is
 * exactly why they need tests rather than a successful job.
 */
class RunMetricsListenerTest {

    private static SparkListenerTaskEnd task(int stageId, int partition, boolean successful,
                                             long durationMs, long runTimeMs, long shuffleBytes) {
        InputMetrics input = Mockito.mock(InputMetrics.class);
        Mockito.when(input.bytesRead()).thenReturn(10L);
        Mockito.when(input.recordsRead()).thenReturn(5L);

        OutputMetrics output = Mockito.mock(OutputMetrics.class);
        Mockito.when(output.bytesWritten()).thenReturn(0L);
        Mockito.when(output.recordsWritten()).thenReturn(0L);

        ShuffleWriteMetrics write = Mockito.mock(ShuffleWriteMetrics.class);
        Mockito.when(write.bytesWritten()).thenReturn(shuffleBytes);
        Mockito.when(write.recordsWritten()).thenReturn(1L);
        Mockito.when(write.writeTime()).thenReturn(3_000_000L); // 3 ms expressed in ns

        ShuffleReadMetrics read = Mockito.mock(ShuffleReadMetrics.class);
        Mockito.when(read.localBytesRead()).thenReturn(1L);
        Mockito.when(read.remoteBytesRead()).thenReturn(2L);
        Mockito.when(read.fetchWaitTime()).thenReturn(4L);

        TaskMetrics metrics = Mockito.mock(TaskMetrics.class);
        Mockito.when(metrics.executorRunTime()).thenReturn(runTimeMs);
        Mockito.when(metrics.executorCpuTime()).thenReturn(7_000_000L); // 7 ms in ns
        Mockito.when(metrics.jvmGCTime()).thenReturn(2L);
        Mockito.when(metrics.memoryBytesSpilled()).thenReturn(100L);
        Mockito.when(metrics.diskBytesSpilled()).thenReturn(50L);
        Mockito.when(metrics.inputMetrics()).thenReturn(input);
        Mockito.when(metrics.outputMetrics()).thenReturn(output);
        Mockito.when(metrics.shuffleWriteMetrics()).thenReturn(write);
        Mockito.when(metrics.shuffleReadMetrics()).thenReturn(read);

        TaskInfo info = Mockito.mock(TaskInfo.class);
        Mockito.when(info.index()).thenReturn(partition);
        Mockito.when(info.successful()).thenReturn(successful);
        Mockito.when(info.launchTime()).thenReturn(1_000L);
        Mockito.when(info.finishTime()).thenReturn(1_000L + durationMs);

        SparkListenerTaskEnd event = Mockito.mock(SparkListenerTaskEnd.class);
        Mockito.when(event.stageId()).thenReturn(stageId);
        Mockito.when(event.taskInfo()).thenReturn(info);
        Mockito.when(event.taskMetrics()).thenReturn(metrics);
        return event;
    }

    private static SparkListenerTaskEnd ok(int stageId, int partition, long durationMs) {
        return task(stageId, partition, true, durationMs, durationMs, 1_000L);
    }

    @Test
    void sumsDistinctPartitions() {
        RunMetricsListener listener = new RunMetricsListener();
        listener.onTaskEnd(ok(1, 0, 100));
        listener.onTaskEnd(ok(1, 1, 200));

        RunMetrics m = listener.snapshot();
        assertEquals(2, m.tasksTotal());
        assertEquals(300, m.executorRunTimeMs());
        assertEquals(2_000, m.shuffleWriteBytes());
    }

    @Test
    void aRetriedPartitionReplacesItsEarlierAttempt() {
        RunMetricsListener listener = new RunMetricsListener();
        listener.onTaskEnd(ok(1, 0, 100));
        listener.onTaskEnd(ok(1, 0, 100)); // same partition, second attempt

        RunMetrics m = listener.snapshot();
        assertEquals(1, m.tasksTotal(), "a retry must not double-count");
        assertEquals(100, m.executorRunTimeMs());
        assertEquals(1_000, m.shuffleWriteBytes());
    }

    @Test
    void aFailedAttemptCountsAsAFailureButContributesNoMetrics() {
        RunMetricsListener listener = new RunMetricsListener();
        listener.onTaskEnd(task(1, 0, false, 5, 5, 999_999L));

        RunMetrics m = listener.snapshot();
        assertEquals(1, m.tasksFailed());
        assertEquals(0, m.tasksTotal(), "a partition that never succeeded did no work");
        assertEquals(0, m.shuffleWriteBytes());
    }

    @Test
    void aKilledSpeculativeAttemptDoesNotOverwriteTheSuccessfulOne() {
        RunMetricsListener listener = new RunMetricsListener();
        listener.onTaskEnd(ok(1, 0, 900));                        // the attempt that did the work
        listener.onTaskEnd(task(1, 0, false, 5, 5, 1L));          // speculation, killed early

        RunMetrics m = listener.snapshot();
        assertEquals(900, m.executorRunTimeMs(), "the killed attempt must not understate the run");
        assertEquals(1, m.tasksFailed());
        assertEquals(1, m.tasksTotal());
    }

    @Test
    void samePartitionIndexInDifferentStagesIsNotConflated() {
        RunMetricsListener listener = new RunMetricsListener();
        listener.onTaskEnd(ok(1, 0, 100));
        listener.onTaskEnd(ok(2, 0, 40));

        assertEquals(2, listener.snapshot().tasksTotal());
    }

    @Test
    void convertsNanosecondMetricsToMilliseconds() {
        RunMetricsListener listener = new RunMetricsListener();
        listener.onTaskEnd(ok(1, 0, 100));

        RunMetrics m = listener.snapshot();
        assertEquals(7, m.executorCpuTimeMs(), "executorCpuTime is reported in nanoseconds");
        assertEquals(3, m.shuffleWriteTimeMs(), "shuffle writeTime is reported in nanoseconds");
        assertEquals(4, m.shuffleFetchWaitMs(), "fetchWaitTime is already milliseconds");
        assertEquals(2, m.jvmGcTimeMs(), "jvmGCTime is already milliseconds");
    }

    @Test
    void percentilesUseNearestRankOverCompletedTasks() {
        RunMetricsListener listener = new RunMetricsListener();
        for (int i = 1; i <= 100; i++) {
            listener.onTaskEnd(ok(1, i, i));
        }

        RunMetrics m = listener.snapshot();
        assertEquals(50, m.taskDurationP50Ms());
        assertEquals(95, m.taskDurationP95Ms());
        assertEquals(100, m.taskDurationMaxMs());
    }

    @Test
    void skewIsVisibleAsTheGapBetweenP50AndMax() {
        // the failure mode a repartition(sensor_id) invites: one hot key, one long task
        RunMetricsListener listener = new RunMetricsListener();
        for (int i = 0; i < 9; i++) {
            listener.onTaskEnd(ok(1, i, 10));
        }
        listener.onTaskEnd(ok(1, 9, 5_000));

        RunMetrics m = listener.snapshot();
        assertEquals(10, m.taskDurationP50Ms());
        assertEquals(5_000, m.taskDurationMaxMs());
    }

    @Test
    void tracksPeakExecutorsAndCoresRatherThanTheFinalCount() {
        RunMetricsListener listener = new RunMetricsListener();
        listener.onExecutorAdded(executorAdded("1", 2));
        listener.onExecutorAdded(executorAdded("2", 2));
        listener.onExecutorAdded(executorAdded("3", 2));
        listener.onExecutorRemoved(executorRemoved("3"));

        RunMetrics m = listener.snapshot();
        assertEquals(3, m.peakExecutors(), "a run that lost an executor still peaked at three");
        assertEquals(6, m.totalCores());
        assertEquals(3, m.executorsAdded());
        assertEquals(1, m.executorsRemoved());
    }

    @Test
    void countsStagesOnceAndRecordsFailures() {
        RunMetricsListener listener = new RunMetricsListener();
        listener.onStageCompleted(stage(1, null));
        listener.onStageCompleted(stage(1, "fetch failed")); // same stage, second attempt
        listener.onStageCompleted(stage(2, null));

        RunMetrics m = listener.snapshot();
        assertEquals(2, m.stagesTotal(), "a retried stage is one stage that took two goes");
        assertEquals(1, m.stagesFailed());
    }

    @Test
    void aFreshListenerRegistersItselfSoSparkExtraListenersCanBuildIt() {
        // spark.extraListeners constructs the class reflectively and hands the instance to
        // nobody; self-registration in the constructor is what makes it reachable later.
        // This is also the ONLY path that sees SparkListenerExecutorAdded: a listener added
        // after getOrCreate() joins the bus once the executors have already registered.
        RunMetricsListener listener = new RunMetricsListener();
        assertSame(listener, SparkRuns.registered());
    }

    @Test
    void startsAtZero() {
        RunMetrics m = new RunMetricsListener().snapshot();
        assertEquals(0, m.tasksTotal());
        assertEquals(0, m.taskDurationP95Ms());
        assertEquals(0, m.peakExecutors());
    }

    private static SparkListenerExecutorAdded executorAdded(String id, int cores) {
        ExecutorInfo info = Mockito.mock(ExecutorInfo.class);
        Mockito.when(info.totalCores()).thenReturn(cores);
        SparkListenerExecutorAdded event = Mockito.mock(SparkListenerExecutorAdded.class);
        Mockito.when(event.executorId()).thenReturn(id);
        Mockito.when(event.executorInfo()).thenReturn(info);
        return event;
    }

    private static SparkListenerExecutorRemoved executorRemoved(String id) {
        SparkListenerExecutorRemoved event = Mockito.mock(SparkListenerExecutorRemoved.class);
        Mockito.when(event.executorId()).thenReturn(id);
        return event;
    }

    private static SparkListenerStageCompleted stage(int stageId, String failureReason) {
        StageInfo info = Mockito.mock(StageInfo.class);
        Mockito.when(info.stageId()).thenReturn(stageId);
        Mockito.when(info.failureReason()).thenReturn(scala.Option.apply(failureReason));
        SparkListenerStageCompleted event = Mockito.mock(SparkListenerStageCompleted.class);
        Mockito.when(event.stageInfo()).thenReturn(info);
        return event;
    }
}
