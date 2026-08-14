package com.rmtronics.edr.report;

import org.junit.jupiter.api.Test;

import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The key layout is the storage-layer half of tenancy isolation — a bucket policy scoped
 * to {@code daily/report_date=*&#47;customer_id=cust-a/*} is only sound if the key is
 * exactly this shape — so it gets pinned rather than assumed.
 */
class ObjectKeysTest {

    private static final LocalDate DATE = LocalDate.parse("2026-08-01");

    @Test
    void layoutIsHivePartitionedByDateThenCustomer() {
        assertEquals("daily/report_date=2026-08-01/customer_id=cust-a/report.json",
                ObjectKeys.json("daily", DATE, "cust-a"));
        assertEquals("daily/report_date=2026-08-01/customer_id=cust-a/report.md",
                ObjectKeys.markdown("daily", DATE, "cust-a"));
    }

    @Test
    void reRunningADateProducesTheSameKey() {
        assertEquals(ObjectKeys.json("daily", DATE, "cust-a"), ObjectKeys.json("daily", DATE, "cust-a"));
    }

    @Test
    void staySafeAgainstSlashesInThePrefixFlag() {
        assertEquals("daily/report_date=2026-08-01/customer_id=cust-a/report.json",
                ObjectKeys.json("/daily/", DATE, "cust-a"));
        assertEquals("report_date=2026-08-01/customer_id=cust-a/report.json",
                ObjectKeys.json("", DATE, "cust-a"));
    }

    @Test
    void nestedPrefixesSurviveIntact() {
        assertEquals("edr/daily/report_date=2026-08-01/customer_id=cust-b/report.json",
                ObjectKeys.json("edr/daily", DATE, "cust-b"));
    }
}
