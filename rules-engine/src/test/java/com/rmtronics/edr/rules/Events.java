package com.rmtronics.edr.rules;

import com.rmtronics.edr.common.EventView;
import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.common.MapEventView;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/** Fixture builder so tests read as sequences of events rather than as map literals. */
public final class Events {

    public static final Instant T0 = Instant.parse("2026-08-01T12:00:00Z");
    public static final String CUSTOMER = "013521DD-0000-4000-8000-000000000001";
    public static final String SENSOR = "4ABE5832-0000-4000-8000-000000000001";

    private static final AtomicLong SEQUENCE = new AtomicLong();

    public static Builder at(long secondsAfterT0, String eventName) {
        return new Builder(T0.plusSeconds(secondsAfterT0), eventName);
    }

    public static final class Builder {

        private final Map<String, Object> values = new HashMap<>();

        private Builder(Instant timestamp, String eventName) {
            values.put(Fields.EVENT_TIMESTAMP, timestamp);
            values.put(Fields.EVENT_NAME, eventName);
            values.put(Fields.EVENT_UNIQUE_ID, "evt-" + SEQUENCE.incrementAndGet());
            values.put(Fields.CUSTOMER_ID, CUSTOMER);
            values.put(Fields.SENSOR_ID, SENSOR);
            values.put(Fields.SENSOR_VERSION, "7.14.2");
        }

        public Builder with(String field, Object value) {
            values.put(field, value);
            return this;
        }

        public Builder id(String eventUniqueId) {
            values.put(Fields.EVENT_UNIQUE_ID, eventUniqueId);
            return this;
        }

        public Builder sensor(String sensorId) {
            values.put(Fields.SENSOR_ID, sensorId);
            return this;
        }

        public EventView build() {
            return new MapEventView(values);
        }
    }

    private Events() {
    }
}
