package com.rmtronics.edr.generator;

import com.rmtronics.edr.common.EventName;
import com.rmtronics.edr.common.EventView;
import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.common.MapEventView;

import java.time.Instant;
import java.util.Map;

/**
 * One event before it becomes bytes: a flat field map, exactly the shape
 * {@link MapEventView} wants. Flat rather than pre-nested because the same object has to
 * feed two consumers — the JSON writer, which nests it into metadata/event_data, and the
 * rules engine in tests, which reads it through {@link EventView}. Nesting early would
 * force the test path to unnest, and then the test would be exercising a different
 * event than the broker receives.
 *
 * @param sensorId lifted out of the map because it is the Kafka message key and is read
 *                 on every send
 */
record GeneratedEvent(String sensorId, EventName name, Instant timestamp, Map<String, Object> values) {

    String eventUniqueId() {
        return (String) values.get(Fields.EVENT_UNIQUE_ID);
    }

    EventView asView() {
        return new MapEventView(values);
    }
}
