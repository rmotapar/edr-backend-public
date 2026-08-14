package com.rmtronics.edr.rules.dsl;

import com.rmtronics.edr.common.Fields;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Recursive-descent parser for the {@code where:} expression language.
 *
 * <pre>
 *   expr       := orExpr
 *   orExpr     := andExpr ('or' andExpr)*
 *   andExpr    := unary ('and' unary)*
 *   unary      := 'not' unary | primary
 *   primary    := '(' expr ')' | comparison
 *   comparison := operand (op operand | 'in' '[' literal (',' literal)* ']')
 *   operand    := IDENT ('.' IDENT)? | STRING | NUMBER
 * </pre>
 *
 * Every parse failure is a {@link RuleValidationException}, which is what lets CI reject
 * a bad rule at merge time instead of at 04:00 during the detection run.
 */
public final class PredicateParser {

    private final List<String> tokens;
    private final Set<String> knownStepIds;
    private final String source;
    private int position;

    private PredicateParser(String source, Set<String> knownStepIds) {
        this.source = source;
        this.tokens = tokenize(source);
        this.knownStepIds = knownStepIds;
    }

    /**
     * @param knownStepIds step ids bound *before* this step; referencing a later step is
     *                     rejected, so a rule cannot depend on the future
     */
    public static Expr parse(String source, Set<String> knownStepIds) {
        PredicateParser parser = new PredicateParser(source, knownStepIds);
        Expr expr = parser.parseOr();
        if (parser.position < parser.tokens.size()) {
            throw parser.error("unexpected trailing input at '" + parser.peek() + "'");
        }
        return expr;
    }

    // ---- grammar ----

    private Expr parseOr() {
        Expr left = parseAnd();
        while ("or".equals(peek())) {
            next();
            left = new Expr.Or(left, parseAnd());
        }
        return left;
    }

    private Expr parseAnd() {
        Expr left = parseUnary();
        while ("and".equals(peek())) {
            next();
            left = new Expr.And(left, parseUnary());
        }
        return left;
    }

    private Expr parseUnary() {
        if ("not".equals(peek())) {
            next();
            return new Expr.Not(parseUnary());
        }
        return parsePrimary();
    }

    private Expr parsePrimary() {
        if ("(".equals(peek())) {
            next();
            Expr inner = parseOr();
            expect(")");
            return inner;
        }
        return parseComparison();
    }

    private Expr parseComparison() {
        Expr.Operand left = parseOperand();
        String token = peek();
        if (token == null) {
            throw error("expected an operator after '" + describe(left) + "'");
        }
        if ("in".equals(token)) {
            next();
            expect("[");
            List<Object> values = new ArrayList<>();
            while (!"]".equals(peek())) {
                values.add(literalValue(next()));
                if (",".equals(peek())) {
                    next();
                }
            }
            expect("]");
            if (values.isEmpty()) {
                throw error("'in' needs at least one value");
            }
            return new Expr.In(left, List.copyOf(values));
        }
        CompareOp op = CompareOp.fromToken(token);
        if (op == null) {
            throw error("unknown operator '" + token + "'");
        }
        next();
        Expr.Operand right = parseOperand();
        if (op == CompareOp.MATCHES) {
            // compile now so a bad regex fails CI, not the run
            if (!(right instanceof Expr.Operand.Literal literal) || !(literal.value() instanceof String pattern)) {
                throw error("'matches' needs a literal string pattern");
            }
            try {
                CompareOp.compile(pattern);
            } catch (RuntimeException e) {
                throw error("invalid RE2 pattern: " + e.getMessage());
            }
        }
        return new Expr.Compare(left, op, right);
    }

    private Expr.Operand parseOperand() {
        String token = next();
        if (token == null) {
            throw error("expected a field or literal");
        }
        if (token.startsWith("\"")) {
            return new Expr.Operand.Literal(unquote(token));
        }
        if (isNumeric(token)) {
            return new Expr.Operand.Literal(Long.parseLong(token));
        }
        String stepId = null;
        String field = token;
        if (".".equals(peek())) {
            next();
            stepId = token;
            field = next();
            if (field == null) {
                throw error("expected a field name after '" + stepId + ".'");
            }
            if (!knownStepIds.contains(stepId)) {
                throw error("step '" + stepId + "' is not bound before this step"
                        + " (bound: " + knownStepIds + ")");
            }
        }
        if (!Fields.isKnown(field)) {
            throw error("unknown field '" + field + "' — not in the event schema");
        }
        return new Expr.Operand.FieldRef(stepId, field);
    }

    // ---- tokenizer ----

    private static List<String> tokenize(String source) {
        List<String> out = new ArrayList<>();
        int i = 0;
        while (i < source.length()) {
            char c = source.charAt(i);
            if (Character.isWhitespace(c)) {
                i++;
            } else if (c == '"') {
                int end = i + 1;
                StringBuilder sb = new StringBuilder("\"");
                while (end < source.length() && source.charAt(end) != '"') {
                    if (source.charAt(end) == '\\' && end + 1 < source.length()) {
                        end++;
                    }
                    sb.append(source.charAt(end));
                    end++;
                }
                if (end >= source.length()) {
                    throw new RuleValidationException("unterminated string in: " + source);
                }
                out.add(sb.toString());
                i = end + 1;
            } else if ("()[],.".indexOf(c) >= 0) {
                out.add(String.valueOf(c));
                i++;
            } else if (c == '=' || c == '!' || c == '<' || c == '>') {
                if (i + 1 < source.length() && source.charAt(i + 1) == '=') {
                    out.add(source.substring(i, i + 2));
                    i += 2;
                } else {
                    out.add(String.valueOf(c));
                    i++;
                }
            } else {
                int end = i;
                while (end < source.length()
                        && !Character.isWhitespace(source.charAt(end))
                        && "()[],.=!<>\"".indexOf(source.charAt(end)) < 0) {
                    end++;
                }
                out.add(source.substring(i, end));
                i = end;
            }
        }
        return out;
    }

    // ---- helpers ----

    private String peek() {
        return position < tokens.size() ? tokens.get(position) : null;
    }

    private String next() {
        return position < tokens.size() ? tokens.get(position++) : null;
    }

    private void expect(String token) {
        if (!token.equals(peek())) {
            throw error("expected '" + token + "' but found '" + peek() + "'");
        }
        next();
    }

    private static Object literalValue(String token) {
        if (token == null) {
            throw new RuleValidationException("expected a literal value");
        }
        if (token.startsWith("\"")) {
            return unquote(token);
        }
        if (isNumeric(token)) {
            return Long.parseLong(token);
        }
        throw new RuleValidationException("expected a literal, found '" + token + "'");
    }

    private static String unquote(String token) {
        return token.substring(1).replace("\\\"", "\"");
    }

    private static boolean isNumeric(String token) {
        if (token.isEmpty()) {
            return false;
        }
        for (int i = 0; i < token.length(); i++) {
            char c = token.charAt(i);
            if (!Character.isDigit(c) && !(i == 0 && c == '-')) {
                return false;
            }
        }
        return true;
    }

    private static String describe(Expr.Operand operand) {
        return operand instanceof Expr.Operand.FieldRef ref
                ? (ref.stepId() == null ? ref.field() : ref.stepId() + "." + ref.field())
                : String.valueOf(((Expr.Operand.Literal) operand).value());
    }

    private RuleValidationException error(String message) {
        return new RuleValidationException(message + " — in: " + source);
    }
}
