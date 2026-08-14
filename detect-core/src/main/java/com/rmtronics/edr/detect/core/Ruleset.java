package com.rmtronics.edr.detect.core;

import com.rmtronics.edr.rules.dsl.Rule;
import com.rmtronics.edr.rules.dsl.RuleParser;
import com.rmtronics.edr.rules.engine.FusedDetector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

/**
 * The compiled ruleset as the run sees it, and the thing that crosses the wire to the
 * executors.
 *
 * <p>Two decisions are load-bearing here.
 *
 * <p><b>Rules travel as text, not as objects.</b> {@link Rule} and {@link com.rmtronics.edr.rules.dsl.Expr}
 * are plain records, not {@code Serializable} — deliberately, since the engine should not
 * owe anything to a particular runtime's closure serializer. So this class ships the YAML
 * and recompiles it once per executor JVM, caching the {@link FusedDetector} in a transient
 * field. A rule is data; shipping the data and compiling at the edge is the honest shape,
 * and it also guarantees driver and executor agree by construction rather than by hope.
 *
 * <p><b>A bad rule is quarantined, never fatal.</b> {@link RuleParser#parseDirectory} fails
 * the whole directory on the first invalid file, which is correct for CI and wrong for
 * 04:00: one mis-merged rule must not cost every customer their report. Each file is parsed
 * on its own, failures are logged loudly by name, and the run continues with the rest —
 * with the quarantined names recorded in {@code edr.rule_runs} so the gap is auditable
 * rather than invisible.
 */
public final class Ruleset implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final Logger LOG = LoggerFactory.getLogger(Ruleset.class);

    // both hold List.copyOf results, which are serializable; only the interface type is not,
    // and declaring the concrete class here would trade a real guarantee for a lint
    @SuppressWarnings("serial")
    private final List<String> sources;
    @SuppressWarnings("serial")
    private final List<Quarantined> quarantined;
    private final String version;
    private final int maxPartials;

    private transient volatile List<Rule> compiled;
    private transient volatile FusedDetector detector;

    private Ruleset(List<String> sources, List<Quarantined> quarantined, String version, int maxPartials) {
        this.sources = List.copyOf(sources);
        this.quarantined = List.copyOf(quarantined);
        this.version = version;
        this.maxPartials = maxPartials;
    }

    /**
     * Reads every {@code .yaml}/{@code .yml} in {@code dir}, keeping the ones that compile.
     *
     * @throws UncheckedIOException if the directory itself cannot be read — that is a
     *                              deployment fault, not a rule fault, and must fail the run
     */
    public static Ruleset compile(Path dir, int maxPartials) {
        List<Path> files = new ArrayList<>();
        try (Stream<Path> listed = Files.list(dir)) {
            listed.filter(path -> path.toString().endsWith(".yaml") || path.toString().endsWith(".yml"))
                    .sorted()
                    .forEach(files::add);
        } catch (IOException e) {
            throw new UncheckedIOException("cannot list rules directory " + dir, e);
        }

        List<Accepted> accepted = new ArrayList<>();
        List<Quarantined> rejected = new ArrayList<>();
        Set<String> ruleIds = new HashSet<>();
        for (Path file : files) {
            String name = String.valueOf(file.getFileName());
            String text;
            try {
                text = Files.readString(file, StandardCharsets.UTF_8);
            } catch (IOException e) {
                rejected.add(quarantine(name, "unreadable: " + e.getMessage()));
                continue;
            }
            try {
                Rule rule = RuleParser.parse(text);
                if (!ruleIds.add(rule.ruleId())) {
                    rejected.add(quarantine(name, "duplicate rule_id " + rule.ruleId()));
                    continue;
                }
                accepted.add(new Accepted(rule.ruleId(), rule.ruleVersion(), text));
            } catch (RuntimeException e) {
                rejected.add(quarantine(name, e.getMessage()));
            }
        }

        accepted.sort(Comparator.comparing(Accepted::ruleId));
        List<String> sources = accepted.stream().map(Accepted::text).toList();
        String version = version(accepted);
        LOG.info("ruleset {} compiled: {} rules, {} quarantined, from {}",
                version, sources.size(), rejected.size(), dir);
        return new Ruleset(sources, rejected, version, maxPartials);
    }

    private static Quarantined quarantine(String source, String message) {
        // ERROR, not WARN: a rule that silently stops running is exactly the kind of gap an
        // EDR backend must never hide, so it has to be loud enough to alert on by itself.
        LOG.error("QUARANTINED RULE {} — it will NOT run in this report: {}", source, message);
        return new Quarantined(source, message);
    }

    /**
     * Identity of what executed, so a detection can be reproduced years later. Hashed over
     * rule id, version and text — not over file names or paths, because renaming a file
     * does not change what the engine did.
     */
    private static String version(List<Accepted> accepted) {
        if (accepted.isEmpty()) {
            return "empty";
        }
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by every JRE", e);
        }
        for (Accepted rule : accepted) {
            digest.update((rule.ruleId() + "@" + rule.version() + "\n").getBytes(StandardCharsets.UTF_8));
            digest.update(rule.text().getBytes(StandardCharsets.UTF_8));
        }
        byte[] hash = digest.digest();
        StringBuilder hex = new StringBuilder(16);
        for (int i = 0; i < 8; i++) {
            hex.append(String.format("%02x", hash[i]));
        }
        return hex.toString();
    }

    /** Every rule that compiled, including {@code disabled} ones — the audit row lists them. */
    public List<Rule> rules() {
        List<Rule> local = compiled;
        if (local == null) {
            synchronized (this) {
                local = compiled;
                if (local == null) {
                    local = sources.stream().map(RuleParser::parse).toList();
                    compiled = local;
                }
            }
        }
        return local;
    }

    /** The rules that will actually be evaluated; {@code disabled} ones are dropped by the engine. */
    public List<Rule> activeRules() {
        return detector().rules();
    }

    /**
     * Compiled once per JVM and shared across the tasks of an executor — safe because
     * {@link FusedDetector#detectForSensor} keeps all mutable state on the stack.
     */
    public FusedDetector detector() {
        FusedDetector local = detector;
        if (local == null) {
            synchronized (this) {
                local = detector;
                if (local == null) {
                    local = new FusedDetector(rules(), maxPartials);
                    detector = local;
                }
            }
        }
        return local;
    }

    public String version() {
        return version;
    }

    public List<Quarantined> quarantined() {
        return quarantined;
    }

    /** One entry per rule for {@code edr.rule_runs.rules} — including what did not run. */
    public List<RuleAudit> audit() {
        List<RuleAudit> out = new ArrayList<>();
        for (Rule rule : rules()) {
            out.add(new RuleAudit(rule.ruleId(), rule.ruleVersion(), rule.status().name()));
        }
        for (Quarantined bad : quarantined) {
            // no rule_id survives a parse failure, so the file name stands in as the identity
            out.add(new RuleAudit(bad.source(), 0, "quarantined"));
        }
        return List.copyOf(out);
    }

    public record Quarantined(String source, String message) implements Serializable {
        private static final long serialVersionUID = 1L;
    }

    public record RuleAudit(String ruleId, int ruleVersion, String status) implements Serializable {
        private static final long serialVersionUID = 1L;
    }

    private record Accepted(String ruleId, int version, String text) {
    }
}
