package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.common.Fields;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The shuffle key and the sort key. Everything downstream — grouping by consecutive sensor
 * id, dedup by comparison with the previous row — is only correct because these two are.
 */
class ScanOrderTest {

    private static final Instant T0 = Instant.parse("2026-08-05T09:00:00Z");

    private static final List<String> COLUMNS = List.of(
            Fields.CUSTOMER_ID, Fields.EVENT_UNIQUE_ID, Fields.EVENT_NAME,
            Fields.EVENT_TIMESTAMP, Fields.SENSOR_ID);
    private static final RowType PROJECTED = EventsTable.projected(COLUMNS);
    private static final RowDataFields FIELDS = RowDataFields.of(PROJECTED);

    private static RowData row(String sensorId, Instant at, String eventUniqueId) {
        Map<String, Object> values = new HashMap<>();
        values.put(Fields.CUSTOMER_ID, "cust-1");
        values.put(Fields.SENSOR_ID, sensorId);
        values.put(Fields.EVENT_TIMESTAMP, at);
        values.put(Fields.EVENT_UNIQUE_ID, eventUniqueId);
        values.put(Fields.EVENT_NAME, "FileDelete");
        return EventsTable.row(PROJECTED, values);
    }

    private static String key(String sensorId, Instant at, String eventUniqueId) {
        return new ScanOrder.SortKey(FIELDS).getKey(row(sensorId, at, eventUniqueId));
    }

    @Test
    void ordersBySensorThenTimeThenUniqueId() {
        List<String> keys = new ArrayList<>(List.of(
                key("sensor-b", T0, "evt-1"),
                key("sensor-a", T0.plusSeconds(60), "evt-2"),
                key("sensor-a", T0, "evt-9"),
                key("sensor-a", T0, "evt-1")));
        keys.sort(Comparator.naturalOrder());

        assertEquals(List.of(
                        key("sensor-a", T0, "evt-1"),
                        key("sensor-a", T0, "evt-9"),
                        key("sensor-a", T0.plusSeconds(60), "evt-2"),
                        key("sensor-b", T0, "evt-1")),
                keys);
    }

    /**
     * The key is a string, so time only orders correctly if the digits are zero-padded to a
     * fixed width. Without padding "9:00:00" sorts after "10:00:00" and a sensor's window is
     * silently shuffled — which produces missed sequences, not an error.
     */
    @Test
    void laterTimestampsSortAfterEarlierOnesAcrossDigitWidths() {
        Instant early = Instant.ofEpochSecond(9);
        Instant late = Instant.ofEpochSecond(1_000_000_000L);

        assertTrue(key("sensor-a", early, "evt-1").compareTo(key("sensor-a", late, "evt-1")) < 0);
    }

    /**
     * The separator has to sort below every character a sensor_id can contain, or a longer id
     * that is a prefix of another orders wrongly against it.
     */
    @Test
    void aSensorIdThatPrefixesAnotherStillOrdersBeforeIt() {
        assertTrue(key("sensor-a", T0.plusSeconds(3600), "evt-1")
                .compareTo(key("sensor-ab", T0, "evt-1")) < 0);
    }

    /** Zero-padding only orders non-negative values, so a pre-1970 timestamp is refused outright. */
    @Test
    void refusesATimestampBeforeTheEpochRatherThanMisorderingIt() {
        assertThrows(IllegalStateException.class,
                () -> key("sensor-a", Instant.ofEpochSecond(-1), "evt-1"));
    }

    @Test
    void selectsTheSensorIdAsTheShuffleKey() {
        assertEquals("sensor-a", new ScanOrder.SensorId(FIELDS).getKey(row("sensor-a", T0, "evt-1")));
    }

    /**
     * Sensor ids are a dense family of near-identical strings. String.hashCode barely mixes
     * their low bits, so a modulo over it piles long runs of consecutive sensors into the same
     * partition; murmur is what keeps the one shuffle balanced.
     */
    @Test
    void spreadsConsecutiveSensorIdsAcrossPartitions() {
        ScanOrder.Sensor partitioner = new ScanOrder.Sensor();
        int partitions = 16;
        Set<Integer> used = new HashSet<>();
        int[] counts = new int[partitions];
        for (int i = 0; i < 4096; i++) {
            int partition = partitioner.partition("sensor-%06d".formatted(i), partitions);
            assertTrue(partition >= 0 && partition < partitions, "partition out of range: " + partition);
            used.add(partition);
            counts[partition]++;
        }

        assertEquals(partitions, used.size(), "every partition should receive sensors");
        int ideal = 4096 / partitions;
        for (int count : counts) {
            assertTrue(count > ideal / 2 && count < ideal * 2,
                    "partition skew: " + count + " against an ideal of " + ideal);
        }
    }
}
