package com.rmtronics.edr.detect.core;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The grouping is what lets a partition of billions of rows be processed one sensor at a
 * time, so its edges matter: a boundary read one element early loses a sensor's last
 * event, one element late attributes it to the next sensor.
 */
class SensorWindowsTest {

    /** Elements are "sensor:event", so the grouping key and the payload stay readable. */
    private static final Function<String, String> SENSOR = value -> value.split(":")[0];

    private static SensorWindows<String> windows(String... elements) {
        return new SensorWindows<>(List.of(elements).iterator(), SENSOR);
    }

    private static List<List<String>> drain(SensorWindows<String> windows) {
        List<List<String>> out = new ArrayList<>();
        while (windows.hasNext()) {
            List<String> window = new ArrayList<>();
            windows.next().forEach(window::add);
            out.add(window);
        }
        return out;
    }

    @Test
    void splitsConsecutiveSensors() {
        assertEquals(
                List.of(List.of("a:1", "a:2"), List.of("b:1"), List.of("c:1", "c:2", "c:3")),
                drain(windows("a:1", "a:2", "b:1", "c:1", "c:2", "c:3")));
    }

    @Test
    void singleSensorIsOneWindow() {
        assertEquals(List.of(List.of("a:1", "a:2", "a:3")), drain(windows("a:1", "a:2", "a:3")));
    }

    @Test
    void emptyPartitionYieldsNoWindows() {
        SensorWindows<String> empty = windows();

        assertFalse(empty.hasNext());
        assertEquals(List.of(), drain(empty));
        assertThrows(NoSuchElementException.class, empty::next);
    }

    @Test
    void lastSensorRunsToTheEndOfThePartition() {
        // the straddling case: nothing follows the final sensor to close its window
        assertEquals(List.of(List.of("a:1"), List.of("z:1", "z:2")), drain(windows("a:1", "z:1", "z:2")));
    }

    @Test
    void sensorIdIsExposedForLogging() {
        SensorWindows<String> windows = windows("a:1", "b:1");

        assertEquals("a", windows.next().sensorId());
        assertEquals("b", windows.next().sensorId());
    }

    @Test
    void advancingSkipsWhateverTheCallerDidNotRead() {
        // a detector that stops early must not leave the partition scan misaligned
        SensorWindows<String> windows = windows("a:1", "a:2", "a:3", "b:1");
        SensorWindows.Window<String> first = windows.next();
        assertEquals("a:1", first.iterator().next());

        assertEquals(List.of("b:1"), drain(windows).get(0));
    }

    @Test
    void aWindowStopsProducingOnceItsSuccessorIsRequested() {
        SensorWindows<String> windows = windows("a:1", "a:2", "b:1");
        Iterator<String> first = windows.next().iterator();
        assertTrue(first.hasNext());

        windows.next();

        assertFalse(first.hasNext());
        assertThrows(NoSuchElementException.class, first::next);
    }

    @Test
    void aWindowIsAStreamNotACollection() {
        SensorWindows.Window<String> window = windows("a:1", "a:2").next();
        window.iterator();

        assertThrows(IllegalStateException.class, window::iterator);
    }

    @Test
    void repeatedSensorIdsAreNotRegroupedAcrossAGap() {
        // consecutive-only grouping is correct because the shuffle guarantees a sensor is
        // never split; if that ever broke, this test says what the class actually does
        assertEquals(
                List.of(List.of("a:1"), List.of("b:1"), List.of("a:2")),
                drain(windows("a:1", "b:1", "a:2")));
    }
}
