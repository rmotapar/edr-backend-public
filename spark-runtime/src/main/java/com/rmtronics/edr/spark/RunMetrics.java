package com.rmtronics.edr.spark;

/**
 * What one Spark application cost. Field order matches the {@code edr.spark_runs} column
 * order from {@code total_cores} onwards, so {@link SparkRuns} can build the row without
 * a mapping step that could silently transpose two BIGINTs.
 *
 * @param totalCores      peak concurrent executor cores — the denominator of the
 *                        parallelism-efficiency ratio, taken from what was actually
 *                        allocated rather than from {@code spark.executor.cores}, which
 *                        says what was asked for
 * @param tasksTotal      distinct partitions that completed, not attempts. Units of work.
 * @param tasksFailed     attempts that did not succeed, including speculative kills
 * @param executorRunTimeMs sum of task run time; over {@code wallClock * totalCores} this
 *                        is how much of the cluster the run actually used
 * @param jvmGcTimeMs     over {@code executorRunTimeMs}, the leading indicator of an
 *                        OOMKill — GC climbs before the container dies
 * @param diskSpilledBytes serialized bytes that reached disk, which is what fills
 *                        {@code /var}; {@code memorySpilledBytes} is the deserialized size
 *                        of the same data and is routinely several times larger
 */
public record RunMetrics(
        int totalCores,
        int peakExecutors,
        long executorsAdded,
        long executorsRemoved,
        long tasksTotal,
        long tasksFailed,
        int stagesTotal,
        long stagesFailed,
        long taskDurationP50Ms,
        long taskDurationP95Ms,
        long taskDurationMaxMs,
        long executorRunTimeMs,
        long executorCpuTimeMs,
        long jvmGcTimeMs,
        long shuffleWriteBytes,
        long shuffleWriteRecords,
        long shuffleWriteTimeMs,
        long shuffleLocalBytes,
        long shuffleRemoteBytes,
        long shuffleFetchWaitMs,
        long memorySpilledBytes,
        long diskSpilledBytes,
        long inputBytesRead,
        long inputRecordsRead,
        long outputBytesWritten,
        long outputRecordsWritten) {
}
