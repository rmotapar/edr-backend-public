package com.rmtronics.edr.report;

/**
 * Fleet coverage for one customer. This is the pair of numbers that separates "we found
 * nothing" from "we saw nothing": a customer with 37 silent sensors has 37 machines this
 * report says nothing about, and they need to know that on the same page as the zero.
 */
public record SensorHealth(String customerId, long sensorsReporting, long sensorsSilentGt24h) {

    public static SensorHealth none(String customerId) {
        return new SensorHealth(customerId, 0, 0);
    }
}
