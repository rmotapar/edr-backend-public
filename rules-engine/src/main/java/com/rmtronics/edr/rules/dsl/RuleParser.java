package com.rmtronics.edr.rules.dsl;

import com.rmtronics.edr.common.EventName;
import com.rmtronics.edr.common.Fields;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * YAML rule text to {@link Rule}. Every constraint the grammar promises is enforced
 * here, which is what makes "add a rule" a config merge rather than a deploy: if this
 * parser accepts a rule, the engine can execute it.
 */
public final class RuleParser {

    private static final Pattern WITHIN = Pattern.compile("^\\s*(\\d+)\\s*([hms])\\s+of\\s+(\\w+)\\s*$");
    private static final Pattern SUMMARY_REF = Pattern.compile("\\{(\\w+)\\.(\\w+)}");
    private static final int MAX_STEPS = 3;

    public static Rule parse(String yaml) {
        Object loaded = newYaml().load(yaml);
        if (!(loaded instanceof Map<?, ?> map)) {
            throw new RuleValidationException("rule must be a YAML mapping");
        }
        return build(map);
    }

    public static Rule parseFile(Path path) {
        try (InputStream in = Files.newInputStream(path)) {
            Object loaded = newYaml().load(in);
            if (!(loaded instanceof Map<?, ?> map)) {
                throw new RuleValidationException(path + ": rule must be a YAML mapping");
            }
            return build(map);
        } catch (IOException e) {
            throw new RuleValidationException("cannot read " + path + ": " + e.getMessage());
        } catch (RuleValidationException e) {
            throw new RuleValidationException(path.getFileName() + ": " + e.getMessage());
        }
    }

    /** Loads a directory of rules — the git-backed registry as the engine sees it. */
    public static List<Rule> parseDirectory(Path dir) {
        List<Rule> rules = new ArrayList<>();
        try (Stream<Path> files = Files.list(dir)) {
            files.filter(p -> p.toString().endsWith(".yaml") || p.toString().endsWith(".yml"))
                    .sorted()
                    .forEach(p -> rules.add(parseFile(p)));
        } catch (IOException e) {
            throw new RuleValidationException("cannot list " + dir + ": " + e.getMessage());
        }
        Set<String> ids = new LinkedHashSet<>();
        for (Rule rule : rules) {
            if (!ids.add(rule.ruleId())) {
                throw new RuleValidationException("duplicate rule_id " + rule.ruleId());
            }
        }
        return List.copyOf(rules);
    }

    private static Yaml newYaml() {
        // SafeConstructor: rule text is data from a git repo, never a channel for
        // arbitrary object construction
        return new Yaml(new SafeConstructor(new LoaderOptions()));
    }

    private static Rule build(Map<?, ?> map) {
        String ruleId = requireString(map, "rule_id");
        int dslVersion = intOr(map, "dsl_version", 1);
        if (dslVersion != 1) {
            throw new RuleValidationException("unsupported dsl_version " + dslVersion);
        }
        String scope = stringOr(map, "scope", "sensor");
        if (!"sensor".equals(scope)) {
            throw new RuleValidationException(
                    "scope '" + scope + "' unsupported — v1 rules are sensor-scoped, which is what"
                            + " lets detection parallelise per sensor with no cross-machine join");
        }

        List<?> rawSteps = requireList(map, "steps");
        if (rawSteps.isEmpty() || rawSteps.size() > MAX_STEPS) {
            throw new RuleValidationException("a rule needs 1.." + MAX_STEPS + " steps, found " + rawSteps.size());
        }

        List<Rule.RuleStep> steps = new ArrayList<>();
        Set<String> bound = new LinkedHashSet<>();
        for (int i = 0; i < rawSteps.size(); i++) {
            if (!(rawSteps.get(i) instanceof Map<?, ?> stepMap)) {
                throw new RuleValidationException("step " + i + " must be a mapping");
            }
            steps.add(buildStep(stepMap, i, bound));
            bound.add(steps.get(i).id());
        }

        String anchor = stringOr(asMap(map.get("deduplication")), "anchor", steps.get(0).id());
        if (bound.stream().noneMatch(anchor::equals)) {
            throw new RuleValidationException("deduplication.anchor '" + anchor + "' is not a step id");
        }

        Rule.Emit emit = buildEmit(asMap(map.get("emit")), bound);

        return new Rule(
                ruleId,
                intOr(map, "version", 1),
                dslVersion,
                stringOr(map, "name", ruleId),
                stringOr(map, "title", ruleId),
                enumOr(map, "severity", Rule.Severity.class, Rule.Severity.medium),
                enumOr(map, "status", Rule.RuleStatus.class, Rule.RuleStatus.shadow),
                List.copyOf(steps),
                emit,
                anchor,
                stringList(map.get("references")));
    }

    private static Rule.RuleStep buildStep(Map<?, ?> stepMap, int index, Set<String> bound) {
        String id = requireString(stepMap, "id");
        if (bound.contains(id)) {
            throw new RuleValidationException("duplicate step id '" + id + "'");
        }
        EventName event = EventName.parseOrNull(requireString(stepMap, "event"));
        if (event == null) {
            throw new RuleValidationException("step '" + id + "': unknown event '"
                    + stepMap.get("event") + "' — not in the schema enum");
        }
        Expr where = PredicateParser.parse(requireString(stepMap, "where"), Set.copyOf(bound));

        Object rawWithin = stepMap.get("within");
        if (index == 0) {
            if (rawWithin != null) {
                throw new RuleValidationException("step '" + id + "': the first step cannot have 'within'");
            }
            return new Rule.RuleStep(id, event, where, null, null);
        }
        if (rawWithin == null) {
            throw new RuleValidationException("step '" + id + "': steps after the first need 'within: <d> of <step>'");
        }
        Matcher matcher = WITHIN.matcher(String.valueOf(rawWithin));
        if (!matcher.matches()) {
            throw new RuleValidationException("step '" + id + "': cannot parse within '" + rawWithin
                    + "' — expected e.g. '24h of e1'");
        }
        long amount = Long.parseLong(matcher.group(1));
        Duration within = switch (matcher.group(2)) {
            case "h" -> Duration.ofHours(amount);
            case "m" -> Duration.ofMinutes(amount);
            default -> Duration.ofSeconds(amount);
        };
        if (within.compareTo(Rule.MAX_WITHIN) > 0) {
            throw new RuleValidationException("step '" + id + "': within " + within
                    + " exceeds the " + Rule.MAX_WITHIN + " cap that bounds the scan window");
        }
        if (within.isZero() || within.isNegative()) {
            throw new RuleValidationException("step '" + id + "': within must be positive");
        }
        String of = matcher.group(3);
        if (!bound.contains(of)) {
            throw new RuleValidationException("step '" + id + "': within refers to '" + of
                    + "', which is not an earlier step");
        }
        return new Rule.RuleStep(id, event, where, within, of);
    }

    private static Rule.Emit buildEmit(Map<?, ?> emitMap, Set<String> bound) {
        if (emitMap == null) {
            throw new RuleValidationException("'emit' is required");
        }
        String summary = requireString(emitMap, "summary");
        Matcher matcher = SUMMARY_REF.matcher(summary);
        while (matcher.find()) {
            checkRef(matcher.group(1), matcher.group(2), bound, "emit.summary");
        }
        List<String> fields = stringList(emitMap.get("fields"));
        for (String field : fields) {
            int dot = field.indexOf('.');
            if (dot < 0) {
                throw new RuleValidationException("emit.fields entry '" + field + "' must be <step>.<field>");
            }
            checkRef(field.substring(0, dot), field.substring(dot + 1), bound, "emit.fields");
        }
        return new Rule.Emit(summary, fields);
    }

    private static void checkRef(String stepId, String field, Set<String> bound, String where) {
        if (!bound.contains(stepId)) {
            throw new RuleValidationException(where + " references unknown step '" + stepId + "'");
        }
        if (!Fields.isKnown(field)) {
            throw new RuleValidationException(where + " references unknown field '" + field + "'");
        }
    }

    // ---- small typed accessors ----

    private static Map<?, ?> asMap(Object value) {
        return value instanceof Map<?, ?> map ? map : null;
    }

    private static String requireString(Map<?, ?> map, String key) {
        Object value = map.get(key);
        if (value == null || String.valueOf(value).isBlank()) {
            throw new RuleValidationException("'" + key + "' is required");
        }
        return String.valueOf(value);
    }

    private static String stringOr(Map<?, ?> map, String key, String fallback) {
        if (map == null) {
            return fallback;
        }
        Object value = map.get(key);
        return value == null ? fallback : String.valueOf(value);
    }

    private static int intOr(Map<?, ?> map, String key, int fallback) {
        Object value = map.get(key);
        if (value == null) {
            return fallback;
        }
        if (value instanceof Number number) {
            return number.intValue();
        }
        throw new RuleValidationException("'" + key + "' must be a number");
    }

    private static <E extends Enum<E>> E enumOr(Map<?, ?> map, String key, Class<E> type, E fallback) {
        Object value = map.get(key);
        if (value == null) {
            return fallback;
        }
        try {
            return Enum.valueOf(type, String.valueOf(value));
        } catch (IllegalArgumentException e) {
            throw new RuleValidationException("'" + key + "' must be one of "
                    + java.util.Arrays.toString(type.getEnumConstants()) + ", found '" + value + "'");
        }
    }

    private static List<?> requireList(Map<?, ?> map, String key) {
        Object value = map.get(key);
        if (!(value instanceof List<?> list)) {
            throw new RuleValidationException("'" + key + "' is required and must be a list");
        }
        return list;
    }

    private static List<String> stringList(Object value) {
        if (value == null) {
            return List.of();
        }
        if (!(value instanceof List<?> list)) {
            throw new RuleValidationException("expected a list, found " + value.getClass().getSimpleName());
        }
        List<String> out = new ArrayList<>();
        for (Object item : list) {
            out.add(String.valueOf(item));
        }
        return List.copyOf(out);
    }

    private RuleParser() {
    }
}
