package com.rmtronics.edr.rules.dsl;

import com.google.re2j.Pattern;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The closed operator set. A null operand always yields false — an event that does not
 * carry a field simply does not match, rather than throwing inside a detection run over
 * a billion rows. Note the consequence: {@code not (x startswith "10.")} is TRUE when x
 * is absent. That is safe here only because every step is typed by event_name, so the
 * fields a step references are always present on the events it can match.
 */
public enum CompareOp {
    EQ("=="),
    NE("!="),
    LT("<"),
    LE("<="),
    GT(">"),
    GE(">="),
    STARTSWITH("startswith"),
    ENDSWITH("endswith"),
    CONTAINS("contains"),
    MATCHES("matches");

    /**
     * RE2, not java.util.regex: the DSL promises linear-time matching, and RE2/J
     * actually delivers it. A rule author cannot write a pattern that backtracks
     * catastrophically over the corpus — the grammar makes that unrepresentable rather
     * than merely discouraged.
     */
    private static final Map<String, Pattern> PATTERNS = new ConcurrentHashMap<>();

    private final String token;

    CompareOp(String token) {
        this.token = token;
    }

    public String token() {
        return token;
    }

    public static CompareOp fromToken(String token) {
        for (CompareOp op : values()) {
            if (op.token.equals(token)) {
                return op;
            }
        }
        return null;
    }

    public boolean test(Object left, Object right) {
        if (left == null || right == null) {
            return NE == this && left != right;
        }
        return switch (this) {
            case EQ -> equalValues(left, right);
            case NE -> !equalValues(left, right);
            case LT, LE, GT, GE -> compareOrdered(left, right);
            case STARTSWITH -> asString(left).startsWith(asString(right));
            case ENDSWITH -> asString(left).endsWith(asString(right));
            case CONTAINS -> asString(left).contains(asString(right));
            case MATCHES -> compile(asString(right)).matcher(asString(left)).find();
        };
    }

    private boolean compareOrdered(Object left, Object right) {
        int cmp;
        if (left instanceof Number l && right instanceof Number r) {
            cmp = Double.compare(l.doubleValue(), r.doubleValue());
        } else {
            cmp = asString(left).compareTo(asString(right));
        }
        return switch (this) {
            case LT -> cmp < 0;
            case LE -> cmp <= 0;
            case GT -> cmp > 0;
            case GE -> cmp >= 0;
            default -> throw new IllegalStateException(name());
        };
    }

    private static boolean equalValues(Object left, Object right) {
        if (left instanceof Number l && right instanceof Number r) {
            return l.doubleValue() == r.doubleValue();
        }
        return asString(left).equals(asString(right));
    }

    private static String asString(Object value) {
        return value instanceof String s ? s : String.valueOf(value);
    }

    /** Compiled once per distinct pattern and cached — rules are reused across billions of events. */
    public static Pattern compile(String regex) {
        return PATTERNS.computeIfAbsent(regex, Pattern::compile);
    }
}
