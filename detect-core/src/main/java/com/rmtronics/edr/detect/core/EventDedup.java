package com.rmtronics.edr.detect.core;

import com.rmtronics.edr.common.EventView;

import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.function.LongConsumer;

/**
 * Exact deduplication that rides the scan's existing sort instead of buying its own shuffle.
 *
 * <p>Both detection engines sort by {@code (sensor_id, event_timestamp, event_unique_id)},
 * so exact duplicates from the at-least-once ingest path land adjacent: they are copies of
 * the same event and therefore agree on all three keys. Dedup is then one string compare per
 * row and zero memory. The obvious alternative — a distinct on {@code event_unique_id} — is
 * equally exact and buys a second full shuffle of the corpus to learn something the sort has
 * already said.
 *
 * <p>Lives here rather than in either job because it is the correctness argument that lets
 * ingest run without its own dedup at all (see {@code docs/INGEST-THROUGHPUT.md}); two copies
 * of it that could drift would put that argument on two footings instead of one.
 */
public final class EventDedup {

    /**
     * Drops events whose {@code event_unique_id} repeats the previous event's. Correct only
     * because the sort key ends with {@code event_unique_id} and duplicates are copies —
     * stated plainly because it is the assumption a reviewer should attack first. If ingest
     * ever emitted the same id for two genuinely different events, this collapses them
     * (which is what dedup on that key means) but only when they also share a timestamp.
     *
     * @param onDropped counts what was removed; the number belongs in {@code edr.rule_runs}
     */
    public static Iterator<EventView> deduplicate(Iterator<EventView> source, LongConsumer onDropped) {
        return new Iterator<>() {

            private EventView next;
            private String previousId;

            private boolean advance() {
                while (next == null && source.hasNext()) {
                    EventView candidate = source.next();
                    String id = candidate.eventUniqueId();
                    if (id != null && id.equals(previousId)) {
                        onDropped.accept(1);
                        continue;
                    }
                    previousId = id;
                    next = candidate;
                }
                return next != null;
            }

            @Override
            public boolean hasNext() {
                return advance();
            }

            @Override
            public EventView next() {
                if (!advance()) {
                    throw new NoSuchElementException("event stream exhausted");
                }
                EventView value = next;
                next = null;
                return value;
            }
        };
    }

    private EventDedup() {
    }
}
