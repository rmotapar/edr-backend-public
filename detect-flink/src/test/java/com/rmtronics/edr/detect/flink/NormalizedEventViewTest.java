package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.common.EventView;
import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.ingest.NormalizedEvent;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class NormalizedEventViewTest {

    @Test
    void mapsTypedFieldsExtrasAndIntegerWidening() {
        NormalizedEvent event = new NormalizedEvent(
                "cust-1", "evt-1", "ProcessStart", "process",
                Instant.parse("2026-08-12T00:00:00Z"), "sensor-1", "7.14.2",
                42L, null, 7L, "svchost.exe", "svchost -k netsvcs", null,
                null, 8080, null, null,
                Map.of("file_hash", "abc123"), Instant.parse("2026-08-12T00:00:01Z"));

        EventView view = new NormalizedEventView(event);

        assertEquals("ProcessStart", view.eventName());
        assertEquals("sensor-1", view.sensorId());
        assertEquals(42L, view.field(Fields.PROCESS_ID));
        assertEquals(8080L, view.field(Fields.SOURCE_PORT)); // Integer widens to Long
        assertEquals("abc123", view.field("file_hash"));     // unknown name -> extras
        assertNull(view.field(Fields.DESTINATION_IP_V4));
    }
}
