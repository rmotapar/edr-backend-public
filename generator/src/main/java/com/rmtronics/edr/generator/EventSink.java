package com.rmtronics.edr.generator;

/** Where serialised events go. One implementation talks to Kafka; the other throws them away. */
interface EventSink extends AutoCloseable {

    void send(String key, byte[] value);

    /** Events the broker rejected — a run that reports throughput while silently dropping is worthless. */
    long failures();

    @Override
    void close();

    /**
     * --dry-run. Still serialises, because serialisation is a real part of the cost being
     * measured; only the network is removed.
     */
    static EventSink discarding() {
        return new EventSink() {
            @Override
            public void send(String key, byte[] value) {
            }

            @Override
            public long failures() {
                return 0;
            }

            @Override
            public void close() {
            }
        };
    }
}
