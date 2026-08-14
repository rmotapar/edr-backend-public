package com.rmtronics.edr.detect.core;

import com.rmtronics.edr.common.EventView;
import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.common.MapEventView;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Dedup is the reason ingest is allowed to run without its own, so it is tested on its own
 * rather than only through whichever engine happens to call it.
 */
class EventDedupTest {

    private static final Instant T0 = Instant.parse("2026-08-05T09:00:00Z");

    private static EventView event(String eventUniqueId, long secondsAfterT0) {
        return new MapEventView(Map.of(
                Fields.EVENT_UNIQUE_ID, eventUniqueId,
                Fields.EVENT_NAME, "FileDelete",
                Fields.EVENT_TIMESTAMP, T0.plusSeconds(secondsAfterT0),
                Fields.SENSOR_ID, "sensor-a",
                Fields.CUSTOMER_ID, "cust-1"));
    }

    private static List<String> deduplicated(AtomicLong dropped, EventView... events) {
        Iterator<EventView> kept = EventDedup.deduplicate(List.of(events).iterator(), dropped::addAndGet);
        List<String> ids = new ArrayList<>();
        kept.forEachRemaining(event -> ids.add(event.eventUniqueId()));
        return ids;
    }

    @Test
    void keepsDistinctEvents() {
        AtomicLong dropped = new AtomicLong();

        assertEquals(List.of("evt-1", "evt-2"), deduplicated(dropped, event("evt-1", 0), event("evt-2", 1)));
        assertEquals(0, dropped.get());
    }

    @Test
    void collapsesRepeatsOfTheSameEvent() {
        AtomicLong dropped = new AtomicLong();

        assertEquals(List.of("evt-1", "evt-2"), deduplicated(dropped,
                event("evt-1", 0), event("evt-1", 0), event("evt-1", 0), event("evt-2", 1)));
        assertEquals(2, dropped.get());
    }

    @Test
    void dedupIsExactOnlyBecauseTheSortMakesCopiesAdjacent() {
        // stated as a test rather than a comment: the same id at two different timestamps
        // is not what an at-least-once retry produces, and this pass does not merge them
        AtomicLong dropped = new AtomicLong();

        assertEquals(List.of("evt-1", "evt-2", "evt-1"),
                deduplicated(dropped, event("evt-1", 0), event("evt-2", 1), event("evt-1", 2)));
        assertEquals(0, dropped.get());
    }

    @Test
    void handlesAnEmptyStream() {
        AtomicLong dropped = new AtomicLong();

        assertTrue(deduplicated(dropped).isEmpty());
        assertEquals(0, dropped.get());
    }
}
