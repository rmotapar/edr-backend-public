package com.rmtronics.edr.rules.dsl;

/** Thrown for anything CI must reject before a rule can be merged. */
public class RuleValidationException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public RuleValidationException(String message) {
        super(message);
    }
}
