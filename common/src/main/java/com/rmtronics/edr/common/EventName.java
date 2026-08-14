package com.rmtronics.edr.common;

/**
 * The ten event types from the assignment's JSON schema, which is authoritative over
 * its own prose and examples. Each carries the class it partitions into.
 */
public enum EventName {
    SensorStart(EventClass.sensor),
    SensorHeartbeat(EventClass.sensor),
    ProcessStart(EventClass.process),
    ProcessEnd(EventClass.process),
    ProcessHeartbeat(EventClass.process),
    FileCreate(EventClass.file),
    FileModify(EventClass.file),
    FileDelete(EventClass.file),
    NetworkConnectIn(EventClass.network),
    NetworkConnectOut(EventClass.network);

    private final EventClass eventClass;

    EventName(EventClass eventClass) {
        this.eventClass = eventClass;
    }

    public EventClass eventClass() {
        return eventClass;
    }

    /** Null rather than an exception: unknown names are a dead-letter decision, not a crash. */
    public static EventName parseOrNull(String name) {
        if (name == null) {
            return null;
        }
        for (EventName candidate : values()) {
            if (candidate.name().equals(name)) {
                return candidate;
            }
        }
        return null;
    }
}
