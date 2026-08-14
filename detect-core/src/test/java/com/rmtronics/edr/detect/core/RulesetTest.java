package com.rmtronics.edr.detect.core;

import com.rmtronics.edr.rules.dsl.Rule;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Quarantine behaviour is the whole reason this class exists instead of a call to
 * {@code RuleParser.parseDirectory}: one rule merged badly must cost that rule, not the
 * night's report for every customer.
 */
class RulesetTest {

    private static final Path SHIPPED_RULES = Path.of("..", "rules");

    private static final String GOOD = """
            rule_id: R-8001
            version: 3
            dsl_version: 1
            name: good
            title: Good
            severity: low
            status: live
            steps:
              - id: e1
                event: FileDelete
                where: target_file endswith ".exe"
            emit:
              summary: "deleted {e1.target_file}"
              fields: [e1.target_file]
            """;

    private static final String BROKEN = """
            rule_id: R-8002
            dsl_version: 1
            steps:
              - id: e1
                event: FileDelete
                where: totally_made_up == "x"
            emit:
              summary: "no"
            """;

    private static Path write(Path dir, String name, String content) {
        try {
            return Files.writeString(dir.resolve(name), content);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Test
    void compilesTheShippedRegistry() {
        Ruleset ruleset = Ruleset.compile(SHIPPED_RULES, 10_000);

        assertEquals(List.of("R-0001", "R-0002", "R-0003"),
                ruleset.rules().stream().map(Rule::ruleId).toList());
        assertEquals(List.of(), ruleset.quarantined());
    }

    @Test
    void oneBadRuleDoesNotStopTheReport(@TempDir Path dir) {
        write(dir, "good.yaml", GOOD);
        write(dir, "broken.yaml", BROKEN);

        Ruleset ruleset = Ruleset.compile(dir, 10_000);

        assertEquals(List.of("R-8001"), ruleset.rules().stream().map(Rule::ruleId).toList());
        assertEquals(1, ruleset.quarantined().size());
        // the message has to name the file, or nobody can find what stopped running
        assertEquals("broken.yaml", ruleset.quarantined().get(0).source());
        assertTrue(ruleset.quarantined().get(0).message().contains("unknown field"));
    }

    @Test
    void quarantinedRulesStayInTheAuditTrail(@TempDir Path dir) {
        write(dir, "good.yaml", GOOD);
        write(dir, "broken.yaml", BROKEN);

        List<Ruleset.RuleAudit> audit = Ruleset.compile(dir, 10_000).audit();

        assertEquals(List.of(
                        new Ruleset.RuleAudit("R-8001", 3, "live"),
                        new Ruleset.RuleAudit("broken.yaml", 0, "quarantined")),
                audit);
    }

    @Test
    void duplicateRuleIdsAreQuarantinedNotSilentlyMerged(@TempDir Path dir) {
        write(dir, "a.yaml", GOOD);
        write(dir, "b.yaml", GOOD);

        Ruleset ruleset = Ruleset.compile(dir, 10_000);

        assertEquals(1, ruleset.rules().size());
        assertTrue(ruleset.quarantined().get(0).message().contains("duplicate rule_id"));
    }

    @Test
    void disabledRulesCompileButDoNotRun(@TempDir Path dir) {
        write(dir, "off.yaml", GOOD.replace("status: live", "status: disabled"));

        Ruleset ruleset = Ruleset.compile(dir, 10_000);

        assertEquals(1, ruleset.rules().size(), "the audit row still has to list it");
        assertEquals(List.of(), ruleset.activeRules());
    }

    @Test
    void versionIdentifiesWhatExecuted(@TempDir Path first, @TempDir Path second) {
        write(first, "good.yaml", GOOD);
        // same rule, different file name: the ruleset is the same, so the version is too
        write(second, "renamed.yaml", GOOD);

        assertEquals(Ruleset.compile(first, 10_000).version(), Ruleset.compile(second, 10_000).version());
    }

    @Test
    void versionChangesWhenARuleChanges(@TempDir Path first, @TempDir Path second) {
        write(first, "good.yaml", GOOD);
        write(second, "good.yaml", GOOD.replace("endswith \".exe\"", "endswith \".dll\""));

        assertNotEquals(Ruleset.compile(first, 10_000).version(), Ruleset.compile(second, 10_000).version());
    }

    @Test
    void aMissingRulesDirectoryIsADeploymentFaultAndFailsTheRun() {
        assertThrows(UncheckedIOException.class,
                () -> Ruleset.compile(Path.of("/no/such/rules"), 10_000));
    }

    @Test
    void detectorIsCachedSoEachExecutorCompilesOnce() {
        Ruleset ruleset = Ruleset.compile(SHIPPED_RULES, 10_000);

        assertSame(ruleset.detector(), ruleset.detector());
        assertEquals(3, ruleset.detector().rules().size());
    }
}
