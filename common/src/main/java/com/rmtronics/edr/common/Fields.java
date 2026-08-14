package com.rmtronics.edr.common;

import java.util.Set;

/**
 * Field names exactly as the assignment schema spells them. Rules, the normalizer and
 * the Iceberg columns all reference these, so a typo fails in one place instead of
 * silently never matching.
 */
public final class Fields {

    // metadata — required on every event
    public static final String CUSTOMER_ID = "customer_id";
    public static final String EVENT_UNIQUE_ID = "event_unique_id";
    public static final String EVENT_NAME = "event_name";
    public static final String EVENT_TIMESTAMP = "event_timestamp";
    public static final String SENSOR_ID = "sensor_id";
    public static final String SENSOR_VERSION = "sensor_version";

    // event_data — present only on the relevant event class
    public static final String PROCESS_ID = "process_id";
    public static final String PROCESS_START_TIME = "process_start_time";
    public static final String PARENT_PROCESS_ID = "parent_process_id";
    public static final String EXECUTABLE_FILE_NAME = "executable_file_name";
    public static final String COMMAND_LINE = "command_line";
    public static final String TARGET_FILE = "target_file";
    public static final String SOURCE_IP_V4 = "source_ip_v4";
    public static final String SOURCE_PORT = "source_port";
    public static final String DESTINATION_IP_V4 = "destination_ip_v4";
    public static final String DESTINATION_PORT = "destination_port";

    public static final Set<String> METADATA = Set.of(
            CUSTOMER_ID, EVENT_UNIQUE_ID, EVENT_NAME, EVENT_TIMESTAMP, SENSOR_ID, SENSOR_VERSION);

    public static final Set<String> EVENT_DATA = Set.of(
            PROCESS_ID, PROCESS_START_TIME, PARENT_PROCESS_ID, EXECUTABLE_FILE_NAME, COMMAND_LINE,
            TARGET_FILE, SOURCE_IP_V4, SOURCE_PORT, DESTINATION_IP_V4, DESTINATION_PORT);

    /** Integer-typed event_data fields; everything else in EVENT_DATA is a string. */
    public static final Set<String> INTEGER_FIELDS = Set.of(
            PROCESS_ID, PARENT_PROCESS_ID, SOURCE_PORT, DESTINATION_PORT);

    public static boolean isKnown(String field) {
        return METADATA.contains(field) || EVENT_DATA.contains(field);
    }

    private Fields() {
    }
}
