package com.rmtronics.edr.spark;

/**
 * What a run's scan actually opened, against what it could have opened.
 *
 * <p>Supplied by the job rather than collected by a listener, because <b>every</b>
 * in-process route to this number is closed:
 *
 * <ul>
 *   <li>{@code TaskMetrics.inputMetrics.bytesRead} is populated only for the Hadoop
 *       file-scan path. Measured live 2026-08-08: a run that read 64,469,557 rows reported
 *       1,118,757 bytes — 0.017 bytes per row.
 *   <li>The plan node's custom scan metrics are declared but never set, which is why the
 *       Spark History Server renders every one of them as {@code N/A}.
 *   <li>Iceberg's own {@code MetricsReporter} would be authoritative, but it cannot be
 *       loaded: the edr jars sit in {@code /opt/spark/jars} on the system classloader while
 *       Iceberg arrives through {@code spark.jars.packages} on a child, so a class in ours
 *       cannot implement an interface in theirs — {@code NoClassDefFoundError:
 *       org/apache/iceberg/metrics/MetricsReporter}, hit live.
 * </ul>
 *
 * <p>So the job reads it from the {@code .files} metadata table instead, through the same
 * SQL surface {@code currentSnapshotId()} already uses. That keeps the dependency on the
 * catalog's SQL contract rather than on Iceberg's Java API, which is the standing choice
 * in this codebase.
 *
 * <p>Fields are boxed and null when unmeasured. Null, never zero: a zero would make the
 * pruning ratio read as "we scanned nothing", which is exactly the failure mode of the
 * metric this replaces.
 *
 * @param filesRead  data files inside the scan's partition predicate
 * @param bytesRead  their total size on disk
 * @param filesTotal every data file in the table at the pinned snapshot
 * @param bytesTotal their total size — {@code bytesRead / bytesTotal} is the pruning ratio
 */
public record ScanFootprint(Long filesRead, Long bytesRead, Long filesTotal, Long bytesTotal) {

    public static final ScanFootprint UNMEASURED = new ScanFootprint(null, null, null, null);
}
