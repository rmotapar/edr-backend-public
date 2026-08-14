package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.detect.core.Ruleset;
import com.rmtronics.edr.detect.core.ScanProjection;
import com.rmtronics.edr.detect.core.ScanWindow;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Binder;
import org.apache.iceberg.expressions.Expression;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What the run is allowed to read, and the unit conversion that decides whether it reads anything. */
class EventsScanTest {

    private static final LocalDate REPORT_DATE = LocalDate.of(2026, 8, 5);

    /**
     * Iceberg compares a timestamp column against MICROseconds. Off by 10³ this silently reads
     * an empty window or the whole table rather than failing, which is why the conversion is a
     * named method with a test rather than an inline multiplication.
     */
    @Test
    void convertsInstantsToMicrosecondsNotMillis() {
        assertEquals(0L, EventsScan.micros(Instant.EPOCH));
        assertEquals(1_000_000L, EventsScan.micros(Instant.EPOCH.plusSeconds(1)));
        assertEquals(1_500_000L, EventsScan.micros(Instant.EPOCH.plusMillis(1_500)));
        assertEquals(1_000_123L, EventsScan.micros(Instant.EPOCH.plusSeconds(1).plusNanos(123_000)));
    }

    @Test
    void keepsSubMillisecondPrecision() {
        assertEquals(1_000_001L, EventsScan.micros(Instant.EPOCH.plusSeconds(1).plusNanos(1_000)));
    }

    /**
     * Three filters, and all three have to be partition predicates: a half-open range on the
     * day-partitioned timestamp, and the class list. Together they open three day-partitions
     * out of the ninety the table retains.
     */
    @Test
    void filtersOnTheWindowAndTheClassesTheRulesReference() {
        Ruleset ruleset = Ruleset.compile(Path.of("..", "rules"), 10_000);
        ScanProjection projection = ScanProjection.forRules(ruleset.activeRules());
        ScanWindow window = ScanWindow.forReportDate(REPORT_DATE);

        List<Expression> filters = EventsScan.filters(window, projection);

        assertEquals(3, filters.size());
        String rendered = filters.toString();
        assertTrue(rendered.contains(String.valueOf(EventsScan.micros(window.startInclusive()))),
                rendered);
        assertTrue(rendered.contains(String.valueOf(EventsScan.micros(window.endExclusive()))),
                rendered);
        for (String eventClass : projection.eventClasses()) {
            assertTrue(rendered.contains(eventClass), "missing class " + eventClass + " in " + rendered);
        }
    }

    /**
     * The failure this test exists for: Iceberg binds the expressions handed to
     * {@code filters()} against the <b>projected</b> schema, not the table's. No rule reads
     * {@code event_class}, so {@code ScanProjection} leaves it out — and the run then died at
     * read time with "Cannot find field 'event_class' in struct". Binding here is exactly what
     * the split does, so it reproduces that without a cluster.
     */
    @Test
    void everyFilterBindsAgainstTheSchemaTheScanActuallyProjects() {
        Ruleset ruleset = Ruleset.compile(Path.of("..", "rules"), 10_000);
        ScanProjection projection = ScanProjection.forRules(ruleset.activeRules());
        ScanWindow window = ScanWindow.forReportDate(REPORT_DATE);
        Schema scanSchema = EventsScan.scanSchema(EventsTable.SCHEMA, projection);

        for (Expression filter : EventsScan.filters(window, projection)) {
            // throws ValidationException if the filter names a column the projection dropped
            Binder.bind(scanSchema.asStruct(), filter, true);
        }
    }

    /** event_class is a partition predicate, not a rule field — so the scan must add it. */
    @Test
    void theScanSchemaAddsEventClassThatNoRuleReferences() {
        Ruleset ruleset = Ruleset.compile(Path.of("..", "rules"), 10_000);
        ScanProjection projection = ScanProjection.forRules(ruleset.activeRules());

        assertFalse(projection.columns().contains(EventsScan.EVENT_CLASS),
                "if a rule ever reads event_class this test is obsolete, not the code");
        assertNotNull(EventsScan.scanSchema(EventsTable.SCHEMA, projection)
                .findField(EventsScan.EVENT_CLASS));
    }

    /**
     * The window is half-open and 72h wide: 48h of lookback, because the DSL caps a rule at
     * three steps and each hop at 24h, so a chain completing inside the report day cannot
     * have started earlier.
     */
    @Test
    void readsSeventyTwoHoursEndingAtMidnightAfterTheReportDay() {
        ScanWindow window = ScanWindow.forReportDate(REPORT_DATE);

        assertEquals(72, window.duration().toHours());
        assertEquals(Instant.parse("2026-08-03T00:00:00Z"), window.startInclusive());
        assertEquals(Instant.parse("2026-08-06T00:00:00Z"), window.endExclusive());
    }
}
