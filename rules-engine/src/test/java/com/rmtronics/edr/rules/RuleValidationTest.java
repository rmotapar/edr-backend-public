package com.rmtronics.edr.rules;

import com.rmtronics.edr.rules.dsl.RuleParser;
import com.rmtronics.edr.rules.dsl.RuleValidationException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What CI rejects. Every case here is a rule that would otherwise fail at 04:00 inside a
 * detection run over a billion rows; catching them at merge time is the entire argument
 * for a closed grammar.
 */
class RuleValidationTest {

    private static String rule(String steps) {
        return """
                rule_id: R-9999
                dsl_version: 1
                name: test
                title: Test
                severity: high
                status: live
                scope: sensor
                steps:
                %s
                emit:
                  summary: "test"
                  fields: []
                """.formatted(steps);
    }

    private static String message(String steps) {
        return assertThrows(RuleValidationException.class, () -> RuleParser.parse(rule(steps))).getMessage();
    }

    @Test
    void rejectsUnknownField() {
        assertTrue(message("""
                  - id: e1
                    event: ProcessStart
                    where: totally_made_up == "x"
                """).contains("unknown field"));
    }

    @Test
    void rejectsUnknownEventName() {
        assertTrue(message("""
                  - id: e1
                    event: ProcessLaunched
                    where: process_id == 1
                """).contains("unknown event"));
    }

    @Test
    void rejectsForwardStepReference() {
        // e1 cannot depend on a step that has not happened yet
        assertTrue(message("""
                  - id: e1
                    event: ProcessStart
                    where: parent_process_id == e2.process_id
                  - id: e2
                    event: ProcessStart
                    where: process_id > 0
                    within: 1h of e1
                """).contains("not bound before this step"));
    }

    @Test
    void rejectsWindowBeyondTwentyFourHours() {
        assertTrue(message("""
                  - id: e1
                    event: ProcessStart
                    where: process_id > 0
                  - id: e2
                    event: ProcessStart
                    where: process_id > 0
                    within: 25h of e1
                """).contains("exceeds"));
    }

    @Test
    void rejectsMissingWindowOnLaterStep() {
        assertTrue(message("""
                  - id: e1
                    event: ProcessStart
                    where: process_id > 0
                  - id: e2
                    event: ProcessStart
                    where: process_id > 0
                """).contains("need 'within:"));
    }

    @Test
    void rejectsWindowOnFirstStep() {
        assertTrue(message("""
                  - id: e1
                    event: ProcessStart
                    where: process_id > 0
                    within: 1h of e1
                """).contains("first step cannot have 'within'"));
    }

    @Test
    void rejectsMoreThanThreeSteps() {
        StringBuilder steps = new StringBuilder("""
                  - id: e1
                    event: ProcessStart
                    where: process_id > 0
                """);
        for (int i = 2; i <= 4; i++) {
            steps.append("""
                      - id: e%d
                        event: ProcessStart
                        where: process_id > 0
                        within: 1h of e1
                    """.formatted(i));
        }
        assertTrue(message(steps.toString()).contains("1..3 steps"));
    }

    @Test
    void rejectsUnbalancedParentheses() {
        assertTrue(message("""
                  - id: e1
                    event: ProcessStart
                    where: (executable_file_name == "a"
                """).contains("expected ')'"));
    }

    @Test
    void rejectsInvalidRegex() {
        assertTrue(message("""
                  - id: e1
                    event: ProcessStart
                    where: command_line matches "([unclosed"
                """).contains("invalid RE2 pattern"));
    }

    @Test
    void rejectsNonSensorScope() {
        String yaml = """
                rule_id: R-9998
                dsl_version: 1
                scope: customer
                steps:
                  - id: e1
                    event: ProcessStart
                    where: process_id > 0
                emit:
                  summary: "x"
                """;
        assertTrue(assertThrows(RuleValidationException.class, () -> RuleParser.parse(yaml))
                .getMessage().contains("sensor-scoped"));
    }

    @Test
    void rejectsAnchorThatIsNotAStep() {
        String yaml = """
                rule_id: R-9997
                dsl_version: 1
                steps:
                  - id: e1
                    event: ProcessStart
                    where: process_id > 0
                emit:
                  summary: "x"
                deduplication:
                  anchor: e7
                """;
        assertTrue(assertThrows(RuleValidationException.class, () -> RuleParser.parse(yaml))
                .getMessage().contains("anchor"));
    }

    @Test
    void rejectsSummaryReferencingUnknownStep() {
        String yaml = """
                rule_id: R-9996
                dsl_version: 1
                steps:
                  - id: e1
                    event: ProcessStart
                    where: process_id > 0
                emit:
                  summary: "process {e5.process_id}"
                """;
        assertTrue(assertThrows(RuleValidationException.class, () -> RuleParser.parse(yaml))
                .getMessage().contains("unknown step"));
    }

    @Test
    void acceptsTheGrammarItPromises() {
        // every operator the DSL documents, in one predicate
        var parsed = RuleParser.parse(rule("""
                  - id: e1
                    event: ProcessStart
                    where: >
                      (executable_file_name in ["a.exe", "b.exe"] or command_line contains "-enc")
                      and not (executable_file_name startswith "sys")
                      and command_line matches "^[a-z]+"
                      and process_id > 100
                """));
        assertEquals("R-9999", parsed.ruleId());
        assertEquals(1, parsed.steps().size());
    }
}
