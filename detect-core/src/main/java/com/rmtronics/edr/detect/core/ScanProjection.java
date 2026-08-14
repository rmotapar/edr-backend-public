package com.rmtronics.edr.detect.core;

import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.rules.dsl.Expr;
import com.rmtronics.edr.rules.dsl.Rule;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * What the scan is allowed to touch, derived from the ruleset rather than configured.
 *
 * <p>This is where the two pruning claims in the design become executable. The rules
 * declare the event types they care about, so the run reads only those
 * {@code event_class} partitions; and the rules' predicates, emitted fields and summary
 * templates name every field they can possibly read, so the run projects only those
 * columns out of Parquet. Both sets shrink when rules are narrow and grow only when
 * someone writes a rule that needs more — nobody maintains a column list by hand, which
 * is the point: a list maintained by hand goes stale and quietly over-reads forever.
 *
 * <p>The derivation is deliberately over-approximate in one direction only: it can name a
 * column a rule would never actually read at runtime (a branch of an {@code or}), never
 * miss one it might. Missing one would turn into a silent false negative.
 */
public record ScanProjection(List<String> columns, List<String> eventClasses) implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Same shape the engine uses; duplicated because {@code FusedDetector}'s copy is private. */
    private static final Pattern SUMMARY_REF = Pattern.compile("\\{(\\w+)\\.(\\w+)}");

    /**
     * Read for every rule regardless of what any predicate says: the shuffle key, the sort
     * key, the dedup key and the identity written into a detection.
     */
    public static final List<String> KEY_COLUMNS = List.of(
            Fields.CUSTOMER_ID,
            Fields.EVENT_UNIQUE_ID,
            Fields.EVENT_NAME,
            Fields.EVENT_TIMESTAMP,
            Fields.SENSOR_ID);

    public ScanProjection {
        columns = List.copyOf(columns);
        eventClasses = List.copyOf(eventClasses);
    }

    public static ScanProjection forRules(List<Rule> rules) {
        Set<String> classes = new TreeSet<>();
        Set<String> fields = new TreeSet<>();
        for (Rule rule : rules) {
            for (Rule.RuleStep step : rule.steps()) {
                classes.add(step.event().eventClass().name());
                collect(step.where(), fields);
            }
            for (String reference : rule.emit().fields()) {
                int dot = reference.indexOf('.');
                if (dot > 0) {
                    add(fields, reference.substring(dot + 1));
                }
            }
            Matcher matcher = SUMMARY_REF.matcher(rule.emit().summary());
            while (matcher.find()) {
                add(fields, matcher.group(2));
            }
        }
        fields.removeAll(KEY_COLUMNS);

        List<String> columns = new ArrayList<>(new LinkedHashSet<>(KEY_COLUMNS));
        columns.addAll(fields);
        return new ScanProjection(columns, List.copyOf(classes));
    }

    private static void collect(Expr expr, Set<String> fields) {
        switch (expr) {
            case Expr.And and -> {
                collect(and.left(), fields);
                collect(and.right(), fields);
            }
            case Expr.Or or -> {
                collect(or.left(), fields);
                collect(or.right(), fields);
            }
            case Expr.Not not -> collect(not.inner(), fields);
            case Expr.Compare compare -> {
                collect(compare.left(), fields);
                collect(compare.right(), fields);
            }
            case Expr.In in -> collect(in.left(), fields);
        }
    }

    private static void collect(Expr.Operand operand, Set<String> fields) {
        switch (operand) {
            case Expr.Operand.FieldRef ref -> add(fields, ref.field());
            // a literal comes from the rule text and reads no column
            case Expr.Operand.Literal ignored -> { }
        }
    }

    private static void add(Set<String> fields, String field) {
        // the parser already rejects unknown fields; this keeps a future DSL addition that
        // is not an events-table column from producing an unresolvable SELECT
        if (Fields.isKnown(field)) {
            fields.add(field);
        }
    }

    /** The evidence line for the pruning claim — logged. */
    public String describe(int totalColumns) {
        return "event_class in " + eventClasses
                + "; " + columns.size() + " of " + totalColumns + " columns projected: " + columns;
    }
}
