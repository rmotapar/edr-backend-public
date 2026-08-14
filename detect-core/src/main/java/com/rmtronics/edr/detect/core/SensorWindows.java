package com.rmtronics.edr.detect.core;

import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.function.Function;

/**
 * Splits one already-sorted partition into per-sensor windows without buffering any of it.
 *
 * <p>This is the piece that makes the whole run fit in memory. The single shuffle puts a
 * sensor's whole 72h of events in one partition and the local sort makes them contiguous,
 * so a sensor's window is just a run of consecutive rows — which means it can be handed to
 * the detector as a lazy {@link Iterable} that pulls straight from the partition iterator.
 * Nothing accumulates: the only state alive at any moment is the detector's partial matches
 * for the sensor being processed. A {@code groupByKey} would have given the same grouping
 * and a second shuffle plus a materialised list per sensor.
 *
 * <p>Windows are strictly one-shot and in order. Asking the outer iterator anything closes
 * the window it last handed out and skips whatever the caller left unread, so a detector
 * that stops early can never desynchronise the partition scan. Consume a window fully
 * before advancing — which is what {@code detectForSensor} does.
 *
 * @param <T> element type; parameterised so the grouping can be tested without Spark
 */
public final class SensorWindows<T> implements Iterator<SensorWindows.Window<T>> {

    private final Iterator<T> source;
    private final Function<T, String> sensorIdOf;

    private T pending;
    private boolean hasPending;
    private String currentSensorId;
    private int generation;

    public SensorWindows(Iterator<T> source, Function<T, String> sensorIdOf) {
        this.source = source;
        this.sensorIdOf = sensorIdOf;
    }

    @Override
    public boolean hasNext() {
        skipRemainderOfCurrentWindow();
        return peek() != null;
    }

    @Override
    public Window<T> next() {
        skipRemainderOfCurrentWindow();
        T first = peek();
        if (first == null) {
            throw new NoSuchElementException("no further sensor windows in this partition");
        }
        currentSensorId = sensorIdOf.apply(first);
        generation++;
        return new Window<>(this, currentSensorId, generation);
    }

    private void skipRemainderOfCurrentWindow() {
        if (currentSensorId == null) {
            return;
        }
        while (belongsToCurrentWindow()) {
            take();
        }
        currentSensorId = null;
    }

    private boolean belongsToCurrentWindow() {
        T next = peek();
        return next != null && currentSensorId != null && currentSensorId.equals(sensorIdOf.apply(next));
    }

    /** One element of lookahead, which is all a boundary between two sorted groups needs. */
    private T peek() {
        if (!hasPending) {
            if (!source.hasNext()) {
                return null;
            }
            pending = source.next();
            hasPending = true;
        }
        return pending;
    }

    private T take() {
        T value = peek();
        pending = null;
        hasPending = false;
        return value;
    }

    /** One sensor's contiguous events, consumable exactly once. */
    public static final class Window<T> implements Iterable<T> {

        private final SensorWindows<T> owner;
        private final String sensorId;
        private final int generation;
        private boolean iterated;

        private Window(SensorWindows<T> owner, String sensorId, int generation) {
            this.owner = owner;
            this.sensorId = sensorId;
            this.generation = generation;
        }

        public String sensorId() {
            return sensorId;
        }

        @Override
        public Iterator<T> iterator() {
            if (iterated) {
                throw new IllegalStateException(
                        "sensor window " + sensorId + " is a stream over the partition, not a collection;"
                                + " it can only be iterated once");
            }
            iterated = true;
            return new Iterator<>() {
                @Override
                public boolean hasNext() {
                    return owner.generation == generation && owner.belongsToCurrentWindow();
                }

                @Override
                public T next() {
                    if (!hasNext()) {
                        throw new NoSuchElementException("sensor window " + sensorId + " is exhausted");
                    }
                    return owner.take();
                }
            };
        }
    }
}
