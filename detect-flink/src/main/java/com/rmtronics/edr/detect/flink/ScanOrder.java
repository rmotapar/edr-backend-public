package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.common.Fields;
import org.apache.flink.api.common.functions.Partitioner;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.MathUtils;

/**
 * The run's one shuffle and its one sort, which together are the whole shape of the job.
 *
 * <p>{@link Sensor} hash-partitions by {@code sensor_id}, putting every event of a sensor in
 * one partition; {@link SortKey} then orders each partition locally by
 * {@code (sensor_id, event_timestamp, event_unique_id)}. That is Spark's
 * {@code repartition(sensor_id).sortWithinPartitions(...)}, and everything downstream rides
 * it: grouping is a scan for consecutive sensor ids, dedup is a compare with the previous
 * row, and completeness follows from the hash partitioning because a sensor's whole window is
 * in this partition and no cross-partition merge step exists to get wrong.
 *
 * <p><b>{@code partitionCustom}, not {@code keyBy} — and this is load-bearing.</b> Both give
 * the same hash partitioning, but only the non-keyed path reaches
 * {@code NonKeyedPartitionWindowedStream}, whose {@code mapPartition} is a
 * {@code MapPartitionOperator} feeding the function through a bounded handover queue — a
 * streaming iterator, exactly like Spark's {@code mapPartitions}. A {@code keyBy} would route
 * to {@code KeyedPartitionWindowedStream} instead, whose {@code mapPartition} goes through a
 * window function and materialises each key's records before calling the function. The
 * "simplification" to {@code keyBy} silently trades a streaming pass for a buffering one.
 */
public final class ScanOrder {

    /** Zero-padded width for epoch micros, so lexicographic order is numeric order. */
    private static final int MICROS_DIGITS = 19;

    /**
     * NUL, not a printable separator: the composite orders like the three-part tuple
     * only if the separator sorts below every character a {@code sensor_id} can contain.
     * Written as an octal escape, never as a raw byte — a literal NUL in source is
     * invisible in review and mangled by half the tools that touch the file.
     */
    private static final char SEPARATOR = '\0';

    /** Hash partitioner over sensor_id — the run's only network shuffle. */
    public static final class Sensor implements Partitioner<String> {

        private static final long serialVersionUID = 1L;

        @Override
        public int partition(String sensorId, int numPartitions) {
            // murmur, not String.hashCode: sensor ids are a dense family of near-identical
            // strings ("sensor-000001", "sensor-000002", ...) and Java's string hash barely
            // mixes their low bits, which would pile whole runs of sensors into one partition
            return MathUtils.murmurHash(sensorId.hashCode()) % numPartitions;
        }
    }

    /** Selects sensor_id out of a projected events row, for the shuffle. */
    public static final class SensorId implements KeySelector<RowData, String> {

        private static final long serialVersionUID = 1L;

        private final RowDataFields fields;

        public SensorId(RowDataFields fields) {
            this.fields = fields;
        }

        @Override
        public String getKey(RowData row) {
            return row.getString(fields.required(Fields.SENSOR_ID).position()).toString();
        }
    }

    /**
     * The three-part sort key, as one string.
     *
     * <p>A named class rather than a lambda because {@code sortPartition} resolves the key
     * type through {@code TypeExtractor}, which cannot recover a lambda's erased type
     * argument and fails at graph construction.
     *
     * <p><b>One flattened string rather than a {@code Tuple3}, and this is not a preference.</b>
     * {@code SortPartitionOperator.getSortFieldIndex()} allocates {@code new int[1]} — the
     * sort compares exactly ONE key field. Hand it a composite and Flink accepts the job,
     * runs it, and orders by the tuple's first component only; here that is
     * {@code sensor_id}, so sensors group correctly and their events come out in arbitrary
     * order. No exception, no warning, just sequences that quietly stop matching. Tried and
     * reverted 2026-08-07; {@code DetectionGraphTest#reordersAShuffledCorpusBackIntoPerSensorTimeOrder}
     * is what caught it, because it asserts detections rather than key ordering.
     *
     * <p>So the multi-column ordering has to be flattened into a single comparable value, and
     * the padding and separator below are the cost of that — paid on every record, and written
     * to disk again for every row the sort spills. Spark sorts on the three columns directly.
     * That difference is small in code and real in bytes, and it is the honest answer to
     * "what does the DataStream API cost you here?"
     *
     * <p>{@code event_unique_id} is the third key so that exact duplicates from the
     * at-least-once ingest path land adjacent and {@code EventDedup} costs one string compare
     * and zero memory.
     */
    public static final class SortKey implements KeySelector<RowData, String> {

        private static final long serialVersionUID = 1L;

        private final RowDataFields fields;

        public SortKey(RowDataFields fields) {
            this.fields = fields;
        }

        @Override
        public String getKey(RowData row) {
            RowDataFields.Field sensor = fields.required(Fields.SENSOR_ID);
            RowDataFields.Field timestamp = fields.required(Fields.EVENT_TIMESTAMP);
            RowDataFields.Field unique = fields.required(Fields.EVENT_UNIQUE_ID);

            long micros = EventsScan.micros(
                    row.getTimestamp(timestamp.position(), timestamp.precision()).toInstant());
            // Zero-padding is what makes lexicographic order agree with numeric order, and it
            // only works for non-negative values. event_timestamp is a sensor observation, so
            // a pre-1970 value is corrupt data rather than a case to order correctly — but it
            // would sort FIRST and silently reorder a window, so it is rejected outright.
            if (micros < 0) {
                throw new IllegalStateException(
                        "event_timestamp is before 1970 and cannot be ordered: " + micros + "us");
            }
            StringBuilder key = new StringBuilder(80);
            key.append(row.getString(sensor.position()).toString()).append('\0');
            String digits = Long.toString(micros);
            key.append("0".repeat(MICROS_DIGITS - digits.length())).append(digits).append('\0');
            key.append(row.getString(unique.position()).toString());
            return key.toString();
        }
    }

    private ScanOrder() {
    }
}
