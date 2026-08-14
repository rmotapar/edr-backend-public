package com.rmtronics.edr.rules;

import com.rmtronics.edr.common.EventView;
import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.rules.dsl.Rule;
import com.rmtronics.edr.rules.dsl.RuleParser;
import com.rmtronics.edr.rules.engine.DetectionRecord;
import com.rmtronics.edr.rules.engine.FusedDetector;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The regression suite for detection logic: synthetic sensors carrying planted true
 * sequences and planted near-misses. A rule change that widens or narrows a match shows
 * up here before it reaches a customer report.
 *
 * <p>The near-misses matter more than the hits. Each one differs from a true positive in
 * exactly one dimension — wrong parent pid, outside the window, internal destination —
 * so a regression cannot pass by accident.
 */
class GoldenDatasetTest {

    private static final Path RULES = Path.of("..", "rules");

    private static FusedDetector detector() {
        return new FusedDetector(RuleParser.parseDirectory(RULES));
    }

    private static List<DetectionRecord> detect(List<EventView> events) {
        return detector().detectForSensor(events).detections();
    }

    // ---- R-0001: single event ----

    @Test
    void detectsZoneIdentifierDeletion() {
        List<DetectionRecord> found = detect(List.of(
                Events.at(0, "FileDelete")
                        .with(Fields.TARGET_FILE, "C:\\Users\\jlee\\Downloads\\invoice.xls:Zone.Identifier")
                        .build()));

        assertEquals(1, found.size());
        assertEquals("R-0001", found.get(0).ruleId());
        assertTrue(found.get(0).summary().contains("invoice.xls"));
    }

    @Test
    void ignoresOrdinaryFileDeletion() {
        assertEquals(List.of(), detect(List.of(
                Events.at(0, "FileDelete")
                        .with(Fields.TARGET_FILE, "C:\\Users\\jlee\\Downloads\\invoice.xls")
                        .build())));
    }

    // ---- R-0003: three-step chain ----

    private static List<EventView> excelChain(long powershellAt, long connectAt, long parentPid, String destination) {
        return List.of(
                Events.at(0, "ProcessStart")
                        .with(Fields.EXECUTABLE_FILE_NAME, "excel.exe")
                        .with(Fields.PROCESS_ID, 4100L)
                        .build(),
                Events.at(powershellAt, "ProcessStart")
                        .with(Fields.EXECUTABLE_FILE_NAME, "powershell.exe")
                        .with(Fields.PROCESS_ID, 4200L)
                        .with(Fields.PARENT_PROCESS_ID, parentPid)
                        .with(Fields.COMMAND_LINE, "powershell.exe -enc SQBFAFgA")
                        .build(),
                Events.at(connectAt, "NetworkConnectOut")
                        .with(Fields.DESTINATION_IP_V4, destination)
                        .with(Fields.DESTINATION_PORT, 443L)
                        .build());
    }

    @Test
    void detectsFullExcelMacroChain() {
        List<DetectionRecord> found = detect(excelChain(90, 120, 4100L, "203.0.113.7"));

        assertEquals(1, found.size());
        DetectionRecord detection = found.get(0);
        assertEquals("R-0003", detection.ruleId());
        assertEquals("critical", detection.severity());
        assertFalse(detection.shadow());
        assertEquals(3, detection.matchedEvents().size());
        assertEquals("excel->powershell->external connect to 203.0.113.7:443", detection.summary());
    }

    @Test
    void nearMissWrongParentProcess() {
        // powershell exists, but was not spawned by the excel process
        assertEquals(List.of(), detect(excelChain(90, 120, 9999L, "203.0.113.7")));
    }

    @Test
    void nearMissInternalDestination() {
        // the chain completes but the connection stays inside RFC1918
        assertEquals(List.of(), detect(excelChain(90, 120, 4100L, "10.4.1.9")));
    }

    @Test
    void nearMissOutsideWindow() {
        // powershell 25 hours after excel — one hour past the rule's 24h hop
        long twentyFiveHours = 25 * 3600;
        assertEquals(List.of(), detect(excelChain(twentyFiveHours, twentyFiveHours + 30, 4100L, "203.0.113.7")));
    }

    @Test
    void windowBoundaryIsInclusive() {
        long twentyFourHours = 24 * 3600;
        assertEquals(1, detect(excelChain(twentyFourHours, twentyFourHours + 30, 4100L, "203.0.113.7")).size());
    }

    // ---- identity and idempotency ----

    @Test
    void oneDetectionPerAnchorEvenWithSeveralCompletions() {
        // one excel, two powershells, two external connects: four chains complete, but
        // they share an anchor, so the customer sees one detection
        List<EventView> events = List.of(
                Events.at(0, "ProcessStart")
                        .with(Fields.EXECUTABLE_FILE_NAME, "excel.exe").with(Fields.PROCESS_ID, 4100L).build(),
                Events.at(10, "ProcessStart")
                        .with(Fields.EXECUTABLE_FILE_NAME, "powershell.exe")
                        .with(Fields.PROCESS_ID, 4200L).with(Fields.PARENT_PROCESS_ID, 4100L).build(),
                Events.at(20, "ProcessStart")
                        .with(Fields.EXECUTABLE_FILE_NAME, "powershell.exe")
                        .with(Fields.PROCESS_ID, 4300L).with(Fields.PARENT_PROCESS_ID, 4100L).build(),
                Events.at(30, "NetworkConnectOut")
                        .with(Fields.DESTINATION_IP_V4, "203.0.113.7").with(Fields.DESTINATION_PORT, 443L).build(),
                Events.at(40, "NetworkConnectOut")
                        .with(Fields.DESTINATION_IP_V4, "198.51.100.2").with(Fields.DESTINATION_PORT, 8443L).build());

        List<DetectionRecord> found = detect(events);
        assertEquals(1, found.size());
        assertEquals("R-0003", found.get(0).ruleId());
    }

    @Test
    void separateAnchorsProduceSeparateDetections() {
        List<EventView> first = excelChain(10, 20, 4100L, "203.0.113.7");
        List<EventView> events = new java.util.ArrayList<>(first);
        events.add(Events.at(1000, "ProcessStart")
                .with(Fields.EXECUTABLE_FILE_NAME, "excel.exe").with(Fields.PROCESS_ID, 5100L).build());
        events.add(Events.at(1010, "ProcessStart")
                .with(Fields.EXECUTABLE_FILE_NAME, "powershell.exe")
                .with(Fields.PROCESS_ID, 5200L).with(Fields.PARENT_PROCESS_ID, 5100L).build());
        events.add(Events.at(1020, "NetworkConnectOut")
                .with(Fields.DESTINATION_IP_V4, "203.0.113.9").with(Fields.DESTINATION_PORT, 443L).build());

        assertEquals(2, detect(events).size());
    }

    @Test
    void detectionIdIsDeterministicAcrossRuns() {
        List<EventView> events = excelChain(90, 120, 4100L, "203.0.113.7");
        // fresh detector, same input — a re-run must produce the identical id, which is
        // what makes the anti-join against previously reported detections work
        assertEquals(detect(events).get(0).detectionId(), detect(events).get(0).detectionId());
    }

    // ---- R-0002: two-step chain ----

    @Test
    void detectsOfficeSpawnedBySvchost() {
        List<DetectionRecord> found = detect(List.of(
                Events.at(0, "ProcessStart")
                        .with(Fields.EXECUTABLE_FILE_NAME, "svchost.exe").with(Fields.PROCESS_ID, 900L).build(),
                Events.at(5, "ProcessStart")
                        .with(Fields.EXECUTABLE_FILE_NAME, "winword.exe")
                        .with(Fields.PROCESS_ID, 4400L).with(Fields.PARENT_PROCESS_ID, 900L).build()));

        assertEquals(1, found.size());
        assertEquals("R-0002", found.get(0).ruleId());
    }

    @Test
    void nearMissNonOfficeChildOfSvchost() {
        assertEquals(List.of(), detect(List.of(
                Events.at(0, "ProcessStart")
                        .with(Fields.EXECUTABLE_FILE_NAME, "svchost.exe").with(Fields.PROCESS_ID, 900L).build(),
                Events.at(5, "ProcessStart")
                        .with(Fields.EXECUTABLE_FILE_NAME, "notepad.exe")
                        .with(Fields.PROCESS_ID, 4400L).with(Fields.PARENT_PROCESS_ID, 900L).build())));
    }

    // ---- the fused property ----

    @Test
    void allRulesEvaluateInOnePassOverTheSameEvents() {
        List<EventView> events = new java.util.ArrayList<>(excelChain(90, 120, 4100L, "203.0.113.7"));
        events.add(Events.at(200, "FileDelete")
                .with(Fields.TARGET_FILE, "C:\\payload.exe:Zone.Identifier").build());

        FusedDetector.Result result = detector().detectForSensor(events);

        assertEquals(2, result.detections().size());
        assertEquals(4, result.eventsExamined());
        assertEquals(0, result.partialsDropped());
        assertEquals(List.of("R-0001", "R-0003"),
                result.detections().stream().map(DetectionRecord::ruleId).sorted().toList());
    }

    @Test
    void registryLoadsEveryShippedRule() {
        List<Rule> rules = RuleParser.parseDirectory(RULES);
        assertEquals(List.of("R-0001", "R-0002", "R-0003"),
                rules.stream().map(Rule::ruleId).sorted().toList());
        assertTrue(rules.stream().allMatch(Rule::reported), "shipped rules should be live");
    }
}
