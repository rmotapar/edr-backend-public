package com.rmtronics.edr.common;

/**
 * Partition dimension alongside the event day. Lower-case because the value is written
 * into partition paths, and a rule referencing at most three event types is why
 * class-level pruning pays.
 */
public enum EventClass {
    process,
    file,
    network,
    sensor
}
