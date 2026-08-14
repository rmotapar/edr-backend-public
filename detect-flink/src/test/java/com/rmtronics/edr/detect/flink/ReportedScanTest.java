package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.detect.core.ScanWindow;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Binder;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * The right-hand side of the anti-join.
 *
 * <p>The binding test here is the same test {@link EventsScanTest} carries, and it exists
 * twice because the bug it guards happened twice: Iceberg binds {@code filters()} against the
 * <b>projected</b> schema, so a scan that filters on a column it did not project dies at read
 * time rather than at submit. Every new Iceberg source in this job needs this test.
 */
class ReportedScanTest {

    private static final LocalDate REPORT_DATE = LocalDate.of(2026, 8, 6);

    @Test
    void theFilterBindsAgainstTheSchemaTheScanActuallyProjects() {
        Schema scanSchema = ReportedScan.scanSchema(DetectionsTable.SCHEMA);

        // throws ValidationException if report_date is not in the projection
        Binder.bind(scanSchema.asStruct(),
                ReportedScan.filter(ScanWindow.forReportDate(REPORT_DATE)), true);
    }

    @Test
    void projectsTheFilterColumnAlongsideTheIdItIsHereFor() {
        Schema scanSchema = ReportedScan.scanSchema(DetectionsTable.SCHEMA);

        assertNotNull(scanSchema.findField(ReportedScan.DETECTION_ID));
        assertNotNull(scanSchema.findField(ReportedScan.REPORT_DATE));
    }

    /**
     * {@code AntiJoin.AsMarker} reads {@code detection_id} at position 0. Iceberg's
     * {@code Schema.select} returns fields in the table's order, so this holds only while
     * {@code detection_id} precedes {@code report_date} in the DDL — a fact worth pinning
     * rather than assuming, because getting it wrong keys the anti-join on a date.
     */
    @Test
    void detectionIdIsTheFirstProjectedColumn() {
        assertEquals(ReportedScan.DETECTION_ID,
                ReportedScan.scanSchema(DetectionsTable.SCHEMA).columns().get(0).name());
    }

    /**
     * The lookback matches the window overlap exactly: consecutive daily runs overlap by 48h
     * and legitimately re-derive each other's chains.
     */
    @Test
    void looksBackExactlyAsFarAsTheWindowsOverlap() {
        assertEquals(LocalDate.of(2026, 8, 4),
                ScanWindow.forReportDate(REPORT_DATE).earliestOverlappingReportDate());
    }
}
