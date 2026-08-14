package com.rmtronics.edr.detect.core;

import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.rules.dsl.RuleParser;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pins the pruning claim to the rules that are actually shipped. If someone adds a rule
 * that reads {@code command_line} on a network event, this test changes — which is the
 * point: the scan footprint is a consequence of the ruleset, and a visible one.
 */
class ScanProjectionTest {

    private static final Path SHIPPED_RULES = Path.of("..", "rules");

    private static ScanProjection shipped() {
        return ScanProjection.forRules(Ruleset.compile(SHIPPED_RULES, 10_000).activeRules());
    }

    @Test
    void readsOnlyTheEventClassesTheRulesMention() {
        // no shipped rule looks at a sensor event, so a quarter of the table is never opened
        assertEquals(List.of("file", "network", "process"), shipped().eventClasses());
    }

    @Test
    void projectsTheKeyColumnsPlusExactlyWhatTheRulesReference() {
        assertEquals(List.of(
                        // always: shuffle key, sort key, dedup key, detection identity
                        Fields.CUSTOMER_ID,
                        Fields.EVENT_UNIQUE_ID,
                        Fields.EVENT_NAME,
                        Fields.EVENT_TIMESTAMP,
                        Fields.SENSOR_ID,
                        // from predicates, emit.fields and the summary templates
                        Fields.COMMAND_LINE,
                        Fields.DESTINATION_IP_V4,
                        Fields.DESTINATION_PORT,
                        Fields.EXECUTABLE_FILE_NAME,
                        Fields.PARENT_PROCESS_ID,
                        Fields.PROCESS_ID,
                        Fields.TARGET_FILE),
                shipped().columns());
    }

    @Test
    void leavesTheColumnsNobodyAsksForOnDisk() {
        List<String> columns = shipped().columns();

        assertFalse(columns.contains(Fields.SOURCE_IP_V4));
        assertFalse(columns.contains(Fields.SOURCE_PORT));
        assertFalse(columns.contains(Fields.PROCESS_START_TIME));
        assertFalse(columns.contains(Fields.SENSOR_VERSION));
        assertFalse(columns.contains("extras"));
        assertFalse(columns.contains("ingested_at"));
    }

    @Test
    void followsFieldReferencesThroughBooleanStructure() {
        // an or/not/in nest is still a set of column reads, and missing one would be a
        // false negative nobody would ever see
        var rule = RuleParser.parse("""
                rule_id: R-7001
                dsl_version: 1
                steps:
                  - id: e1
                    event: NetworkConnectOut
                    where: >
                      (source_ip_v4 startswith "10." or not (destination_ip_v4 == "0.0.0.0"))
                      and destination_port in [80, 443]
                emit:
                  summary: "x"
                  fields: []
                """);

        ScanProjection projection = ScanProjection.forRules(List.of(rule));

        assertTrue(projection.columns().contains(Fields.SOURCE_IP_V4));
        assertTrue(projection.columns().contains(Fields.DESTINATION_IP_V4));
        assertTrue(projection.columns().contains(Fields.DESTINATION_PORT));
        assertEquals(List.of("network"), projection.eventClasses());
    }

    @Test
    void picksUpFieldsThatOnlyTheSummaryTemplateMentions() {
        // a summary reference is a column read too; forgetting it renders "null" into the
        // analyst's detection text
        var rule = RuleParser.parse("""
                rule_id: R-7002
                dsl_version: 1
                steps:
                  - id: e1
                    event: ProcessStart
                    where: process_id > 0
                emit:
                  summary: "ran {e1.command_line}"
                  fields: []
                """);

        assertTrue(ScanProjection.forRules(List.of(rule)).columns().contains(Fields.COMMAND_LINE));
    }

    @Test
    void keyColumnsAreNeverListedTwice() {
        var rule = RuleParser.parse("""
                rule_id: R-7003
                dsl_version: 1
                steps:
                  - id: e1
                    event: ProcessStart
                    where: sensor_id == "s-1" and customer_id != "c-1"
                emit:
                  summary: "x"
                  fields: []
                """);

        List<String> columns = ScanProjection.forRules(List.of(rule)).columns();

        assertEquals(ScanProjection.KEY_COLUMNS, columns);
    }

    @Test
    void describeIsTheEvidenceLine() {
        String description = shipped().describe(19);

        assertTrue(description.contains("event_class in [file, network, process]"), description);
        assertTrue(description.contains("12 of 19 columns projected"), description);
    }
}
