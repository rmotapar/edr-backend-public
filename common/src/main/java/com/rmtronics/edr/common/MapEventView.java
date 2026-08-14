package com.rmtronics.edr.common;

import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * EventView over a flat field map. Used by the generator, by the normalizer once an
 * event is flattened, and by every rules-engine test — so tests exercise the same code
 * path the Spark pass does, not a parallel one.
 */
public final class MapEventView implements EventView {

    private final Map<String, Object> values;
    private final Instant timestamp;

    public MapEventView(Map<String, Object> values) {
        this.values = Collections.unmodifiableMap(new HashMap<>(values));
        Object raw = values.get(Fields.EVENT_TIMESTAMP);
        this.timestamp = switch (raw) {
            case Instant instant -> instant;
            case String text -> Timestamps.parse(text);
            case null -> throw new IllegalArgumentException("event_timestamp is required");
            default -> throw new IllegalArgumentException(
                    "event_timestamp must be Instant or String, got " + raw.getClass());
        };
    }

    @Override
    public String eventName() {
        return (String) values.get(Fields.EVENT_NAME);
    }

    @Override
    public Instant timestamp() {
        return timestamp;
    }

    @Override
    public String eventUniqueId() {
        return (String) values.get(Fields.EVENT_UNIQUE_ID);
    }

    @Override
    public String sensorId() {
        return (String) values.get(Fields.SENSOR_ID);
    }

    @Override
    public String customerId() {
        return (String) values.get(Fields.CUSTOMER_ID);
    }

    @Override
    public Object field(String name) {
        Object value = values.get(name);
        // Integer fields normalise to Long so predicate comparison never has to care
        // whether a test wrote 42 and Spark handed back 42L.
        if (value instanceof Integer i) {
            return i.longValue();
        }
        return value;
    }

    public Map<String, Object> values() {
        return values;
    }
}
