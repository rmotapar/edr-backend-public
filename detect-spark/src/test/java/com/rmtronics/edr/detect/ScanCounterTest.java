package com.rmtronics.edr.detect;

import org.apache.spark.executor.InputMetrics;
import org.apache.spark.executor.TaskMetrics;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.spark.scheduler.TaskInfo;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The property that matters: a retried partition must not be counted twice. This is the
 * bug the accumulator had, and it only appeared when a run misbehaved.
 */
class ScanCounterTest {

    private static SparkListenerTaskEnd taskEnd(int stageId, int partition, long recordsRead) {
        InputMetrics input = Mockito.mock(InputMetrics.class);
        Mockito.when(input.recordsRead()).thenReturn(recordsRead);
        TaskMetrics metrics = Mockito.mock(TaskMetrics.class);
        Mockito.when(metrics.inputMetrics()).thenReturn(input);
        TaskInfo info = Mockito.mock(TaskInfo.class);
        Mockito.when(info.index()).thenReturn(partition);
        SparkListenerTaskEnd event = Mockito.mock(SparkListenerTaskEnd.class);
        Mockito.when(event.stageId()).thenReturn(stageId);
        Mockito.when(event.taskMetrics()).thenReturn(metrics);
        Mockito.when(event.taskInfo()).thenReturn(info);
        return event;
    }

    @Test
    void sumsDistinctPartitions() {
        ScanCounter counter = new ScanCounter();
        counter.onTaskEnd(taskEnd(1, 0, 100));
        counter.onTaskEnd(taskEnd(1, 1, 250));
        assertEquals(350, counter.rowsRead());
    }

    @Test
    void aRetriedPartitionReplacesItsEarlierAttempt() {
        ScanCounter counter = new ScanCounter();
        counter.onTaskEnd(taskEnd(1, 0, 100));
        counter.onTaskEnd(taskEnd(1, 0, 100)); // same partition, second attempt
        assertEquals(100, counter.rowsRead(), "a retry must not double-count");
    }

    @Test
    void samePartitionIndexInDifferentStagesIsNotConflated() {
        ScanCounter counter = new ScanCounter();
        counter.onTaskEnd(taskEnd(1, 0, 100));
        counter.onTaskEnd(taskEnd(2, 0, 40));
        assertEquals(140, counter.rowsRead());
    }

    @Test
    void ignoresTasksThatReadNoInput() {
        // shuffle and result stages report zero here, so no stage filtering is needed
        ScanCounter counter = new ScanCounter();
        counter.onTaskEnd(taskEnd(1, 0, 100));
        counter.onTaskEnd(taskEnd(3, 0, 0));
        assertEquals(100, counter.rowsRead());
    }

    @Test
    void startsAtZero() {
        assertEquals(0, new ScanCounter().rowsRead());
    }
}
