package com.rmtronics.edr.rules.dsl;

import com.rmtronics.edr.common.EventView;

import java.util.List;
import java.util.Map;

/**
 * Predicate AST for the rule DSL. Sealed on purpose: the grammar is closed, so CI can
 * validate a rule completely, which is the whole reason adding a rule is a safe
 * zero-downtime config merge rather than a deploy.
 */
public sealed interface Expr {

    /**
     * @param event    the event being tested
     * @param bindings events already bound to earlier steps, keyed by step id
     */
    boolean eval(EventView event, Map<String, EventView> bindings);

    record And(Expr left, Expr right) implements Expr {
        @Override
        public boolean eval(EventView event, Map<String, EventView> bindings) {
            return left.eval(event, bindings) && right.eval(event, bindings);
        }
    }

    record Or(Expr left, Expr right) implements Expr {
        @Override
        public boolean eval(EventView event, Map<String, EventView> bindings) {
            return left.eval(event, bindings) || right.eval(event, bindings);
        }
    }

    record Not(Expr inner) implements Expr {
        @Override
        public boolean eval(EventView event, Map<String, EventView> bindings) {
            return !inner.eval(event, bindings);
        }
    }

    record Compare(Operand left, CompareOp op, Operand right) implements Expr {
        @Override
        public boolean eval(EventView event, Map<String, EventView> bindings) {
            return op.test(left.resolve(event, bindings), right.resolve(event, bindings));
        }
    }

    record In(Operand left, List<Object> values) implements Expr {
        @Override
        public boolean eval(EventView event, Map<String, EventView> bindings) {
            Object actual = left.resolve(event, bindings);
            if (actual == null) {
                return false;
            }
            for (Object candidate : values) {
                if (CompareOp.EQ.test(actual, candidate)) {
                    return true;
                }
            }
            return false;
        }
    }

    /** Operands are either a field of some event or a literal from the rule text. */
    sealed interface Operand {

        Object resolve(EventView event, Map<String, EventView> bindings);

        /**
         * @param stepId null means "a field of the event being tested"; otherwise the
         *               field is read from the event already bound to that step
         */
        record FieldRef(String stepId, String field) implements Operand {
            @Override
            public Object resolve(EventView event, Map<String, EventView> bindings) {
                if (stepId == null) {
                    return event.field(field);
                }
                EventView bound = bindings.get(stepId);
                return bound == null ? null : bound.field(field);
            }
        }

        record Literal(Object value) implements Operand {
            @Override
            public Object resolve(EventView event, Map<String, EventView> bindings) {
                return value;
            }
        }
    }
}
