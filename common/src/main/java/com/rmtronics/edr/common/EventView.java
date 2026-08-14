package com.rmtronics.edr.common;

import java.time.Instant;

/**
 * Read-only field access over one event, and the only thing the rules engine knows about
 * an event. It exists so identical rule logic runs over a plain Map in unit tests, over
 * the normalizer's output in Flink, and over a Spark Row in the detection pass — without
 * the engine depending on Spark or Flink. Every backend implements this; nothing else.
 */
public interface EventView {

    String eventName();

    Instant timestamp();

    String eventUniqueId();

    String sensorId();

    String customerId();

    /**
     * Value of any metadata or event_data field, or null when absent — which is the
     * normal case, since each event only populates its own class's fields.
     * Integers come back as Long, everything else as String.
     */
    Object field(String name);
}
