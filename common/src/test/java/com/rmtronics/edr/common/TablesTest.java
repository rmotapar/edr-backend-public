package com.rmtronics.edr.common;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Guards the one property of the DDL contract that nothing else can catch: a bare
 * {@code WRITE ORDERED BY} silently commits {@code write.distribution-mode=range}, which
 * both engines then obey. The damage shows up as a range shuffle on the ingest hot path
 * and as nothing at all in any correctness test — the rows written are identical either
 * way. Only reading the statement back can tell the two apart.
 */
class TablesTest {

    @Test
    void sortsLocallySoTheAlterDoesNotAlsoSetRangeDistribution() {
        assertTrue(Tables.SORT_EVENTS.contains("WRITE LOCALLY ORDERED BY"),
                "a bare WRITE ORDERED BY commits write.distribution-mode=range as a side"
                        + " effect, which the Flink ingest sink turns into a shuffle: "
                        + Tables.SORT_EVENTS);
    }

    @Test
    void repairsTheDistributionModeAfterSettingTheSortOrder() {
        List<String> ddl = List.of(Tables.ALL_DDL);

        // LOCALLY leaves the property unchanged rather than clearing it, so a table an
        // earlier bootstrap already set to range needs the explicit reset — and it is only
        // a repair if it runs after the statement that used to set it
        assertTrue(ddl.indexOf(Tables.UNDISTRIBUTE_EVENTS) > ddl.indexOf(Tables.SORT_EVENTS),
                "UNDISTRIBUTE_EVENTS must follow SORT_EVENTS in ALL_DDL");
    }

    @Test
    void bootstrapCreatesEveryTableTheJobsRead() {
        List<String> ddl = List.of(Tables.ALL_DDL);

        assertEquals(
                List.of(Tables.CREATE_EVENTS, Tables.CREATE_DLQ,
                        Tables.CREATE_DETECTIONS, Tables.CREATE_RULE_RUNS,
                        Tables.CREATE_SPARK_RUNS),
                ddl.stream().filter(s -> s.startsWith("CREATE TABLE")).toList());
    }

    /**
     * A fresh table and an evolved one must end up the same table. Adding a column to
     * {@link Tables#ADDITIONS} and forgetting the {@code CREATE} would leave a brand-new
     * environment permanently missing it — and nothing else would notice, because the jobs
     * that write it were never run against a fresh catalog.
     */
    @Test
    void everyAddedColumnAlsoExistsOnAFreshlyCreatedTable() {
        for (Tables.Addition addition : Tables.ADDITIONS) {
            String create = switch (addition.table()) {
                case Tables.RULE_RUNS -> Tables.CREATE_RULE_RUNS;
                case Tables.SPARK_RUNS -> Tables.CREATE_SPARK_RUNS;
                case Tables.DETECTIONS -> Tables.CREATE_DETECTIONS;
                case Tables.EVENTS -> Tables.CREATE_EVENTS;
                case Tables.DLQ -> Tables.CREATE_DLQ;
                default -> throw new AssertionError("no CREATE for " + addition.table());
            };
            assertTrue(create.contains(addition.column()),
                    addition.column() + " is added to " + addition.table()
                            + " but never created, so a fresh environment would not have it");
        }
    }

    /**
     * The guard in the bootstrap tests the column name, so a statement that adds some other
     * column would be skipped forever after the first run — silently, and only on the
     * clusters that already existed.
     */
    @Test
    void eachAdditionAltersTheTableAndColumnItClaims() {
        for (Tables.Addition addition : Tables.ADDITIONS) {
            assertTrue(addition.ddl().contains("ALTER TABLE " + addition.table() + " "),
                    addition.ddl() + " does not alter " + addition.table());
            assertTrue(addition.ddl().contains(" " + addition.column() + " "),
                    addition.ddl() + " does not add " + addition.column());
        }
    }
}
