package com.rmtronics.edr.generator;

import java.time.Duration;
import java.util.concurrent.atomic.LongAdder;

/**
 * Periodic throughput report on stdout. Both an instantaneous and a cumulative rate,
 * because they answer different questions: the instantaneous one shows the broker
 * applying back-pressure, the average one is the number that ends up in the write-up.
 */
final class Progress {

    private final LongAdder events;
    private final LongAdder bytes;
    private final Duration interval;
    private final Thread thread;

    private volatile boolean running = true;
    private long startNanos;
    private long lastNanos;
    private long lastEvents;
    private long lastBytes;

    Progress(LongAdder events, LongAdder bytes, Duration interval) {
        this.events = events;
        this.bytes = bytes;
        this.interval = interval;
        this.thread = new Thread(this::loop, "generator-progress");
        this.thread.setDaemon(true);
    }

    void start() {
        startNanos = System.nanoTime();
        lastNanos = startNanos;
        thread.start();
    }

    void stop() {
        running = false;
        thread.interrupt();
        report("done");
    }

    private void loop() {
        while (running) {
            try {
                Thread.sleep(interval.toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (running) {
                report("running");
            }
        }
    }

    private synchronized void report(String state) {
        long now = System.nanoTime();
        long totalEvents = events.sum();
        long totalBytes = bytes.sum();
        double sinceLast = Math.max(1e-9, (now - lastNanos) / 1e9);
        double elapsed = Math.max(1e-9, (now - startNanos) / 1e9);
        System.out.printf(
                "[gen] %-7s events=%,d  rate=%,.0f/s  avg=%,.0f/s  bytes=%,.1f MiB  MiB/s=%,.1f  elapsed=%,.1fs%n",
                state,
                totalEvents,
                (totalEvents - lastEvents) / sinceLast,
                totalEvents / elapsed,
                totalBytes / 1048576d,
                (totalBytes - lastBytes) / sinceLast / 1048576d,
                elapsed);
        lastNanos = now;
        lastEvents = totalEvents;
        lastBytes = totalBytes;
    }
}
