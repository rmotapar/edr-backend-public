package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.common.EventView;
import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.ingest.NormalizedEvent;

import java.time.Instant;

/**
 * {@link EventView} over the normalizer's output — the streaming pass's row adapter, the
 * same seam {@code RowDataEventView} fills for the batch pass. Integer fields normalise
 * to Long, matching {@code MapEventView}, so predicate comparison never cares which
 * backend produced the event; unknown names fall through to {@code extras}, matching how
 * the events table would serve them.
 */
final class NormalizedEventView implements EventView {

    private final NormalizedEvent event;

    NormalizedEventView(NormalizedEvent event) {
        this.event = event;
    }

    @Override
    public String eventName() {
        return event.eventName();
    }

    @Override
    public Instant timestamp() {
        return event.eventTimestamp();
    }

    @Override
    public String eventUniqueId() {
        return event.eventUniqueId();
    }

    @Override
    public String sensorId() {
        return event.sensorId();
    }

    @Override
    public String customerId() {
        return event.customerId();
    }

    @Override
    public Object field(String name) {
        return switch (name) {
            case Fields.CUSTOMER_ID -> event.customerId();
            case Fields.EVENT_UNIQUE_ID -> event.eventUniqueId();
            case Fields.EVENT_NAME -> event.eventName();
            case Fields.EVENT_TIMESTAMP -> event.eventTimestamp();
            case Fields.SENSOR_ID -> event.sensorId();
            case Fields.SENSOR_VERSION -> event.sensorVersion();
            case Fields.PROCESS_ID -> event.processId();
            case Fields.PROCESS_START_TIME -> event.processStartTime();
            case Fields.PARENT_PROCESS_ID -> event.parentProcessId();
            case Fields.EXECUTABLE_FILE_NAME -> event.executableFileName();
            case Fields.COMMAND_LINE -> event.commandLine();
            case Fields.TARGET_FILE -> event.targetFile();
            case Fields.SOURCE_IP_V4 -> event.sourceIpV4();
            case Fields.SOURCE_PORT -> asLong(event.sourcePort());
            case Fields.DESTINATION_IP_V4 -> event.destinationIpV4();
            case Fields.DESTINATION_PORT -> asLong(event.destinationPort());
            default -> event.extras().get(name);
        };
    }

    private static Long asLong(Integer value) {
        return value == null ? null : value.longValue();
    }
}
