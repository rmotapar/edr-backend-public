package com.rmtronics.edr.generator;

import com.rmtronics.edr.common.EventName;
import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.common.Timestamps;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

/**
 * The ground truth. Every attack chain the three shipped rules are supposed to find is
 * planted here, deliberately and with correct causality, and every one of them is
 * written to the manifest — so a detection run can be scored exactly (these detections,
 * no more, no fewer) instead of approximately ("looks like about the right number").
 *
 * <p>Near-misses are planted alongside, each breaking a true chain in exactly one
 * dimension: wrong parent pid, internal destination instead of external, one hop past
 * the 24h window, a non-Office child, the ADS filename without its colon. Recall is easy
 * to fake — a rule that fires on everything has perfect recall. The near-misses are what
 * make the corpus measure precision.
 *
 * <p><b>One sequence per carrier sensor.</b> This looks like over-caution and is not.
 * R-0003's third step is bound to the first two only by time, so two sequences sharing a
 * sensor can cross-pollinate: the external connection belonging to a true chain would
 * complete a near-miss chain anchored on a different excel.exe, producing a detection
 * nobody planted and breaking the exact-match claim. Carrier sensors additionally run
 * their background noise in {@code quiet} mode for the same reason.
 */
final class PlantedSequences {

    /** Reserved pid space. Benign pids stop below 48,000, so these are unreachable by accident. */
    private static final long PID_ANCHOR = 50_000;
    private static final long PID_CHILD = 50_004;
    /** Never assigned to an emitted process: the parent of a planted anchor, and the wrong parent in near-misses. */
    private static final long PID_UNRELATED = 50_002;

    private static final long ROLE_PLANTED = 0x5555_5555L;

    /** The step gap R-0003's near-miss must exceed; the rule caps every hop at 24h. */
    private static final Duration OVER_WINDOW = Duration.ofHours(25);

    private static final String ADS_FILE = "C:\\Users\\jlee\\Downloads\\Q3-forecast";

    /** Base64 of an IEX download cradle — what a macro dropper's powershell actually looks like. */
    private static final String ENCODED_COMMAND =
            "-nop -w hidden -enc SQBFAFgAIAAoAE4AZQB3AC0ATwBiAGoAZQBjAHQA";

    /** From R-0002's allow-list, so the near-miss "non-Office child" is the only thing that differs. */
    private static final String[] OFFICE = {"winword.exe", "excel.exe", "powerpnt.exe", "outlook.exe", "msaccess.exe"};

    enum Kind {
        R0001_TRUE("R-0001", true),
        R0002_TRUE("R-0002", true),
        R0003_TRUE("R-0003", true),
        /** Deletes a file literally named Zone.Identifier — no ADS colon, so not a Mark-of-the-Web strip. */
        R0001_NEAR_PLAIN_FILE("R-0001", false),
        /** Creates the ADS instead of deleting it: right string, wrong event type. */
        R0001_NEAR_WRONG_EVENT("R-0001", false),
        /** svchost.exe spawns notepad.exe — COM activation of something that is not Office. */
        R0002_NEAR_NON_OFFICE("R-0002", false),
        /** An Office app starts near an svchost.exe, but is not its child. */
        R0002_NEAR_WRONG_PARENT("R-0002", false),
        /** excel.exe, powershell.exe and an external connect all present; the powershell is not excel's child. */
        R0003_NEAR_WRONG_PARENT("R-0003", false),
        /** The full chain, but the connection never leaves 10/8. */
        R0003_NEAR_INTERNAL_DEST("R-0003", false),
        /** The full chain, but powershell starts 25h after excel — one hour past the rule's hop. */
        R0003_NEAR_LATE_CHILD("R-0003", false);

        private final String ruleId;
        private final boolean truePositive;

        Kind(String ruleId, boolean truePositive) {
            this.ruleId = ruleId;
            this.truePositive = truePositive;
        }

        String ruleId() {
            return ruleId;
        }

        boolean truePositive() {
            return truePositive;
        }
    }

    /** A planted chain and the events that realise it, in ascending timestamp order. */
    static final class PlantedSequence {

        private final Kind kind;
        private final int sensorIndex;
        private final String sensorId;
        private final String anchorEventId;
        private final List<GeneratedEvent> events;
        private volatile boolean emitted;

        private PlantedSequence(Kind kind, int sensorIndex, String sensorId, String anchorEventId,
                                List<GeneratedEvent> events) {
            this.kind = kind;
            this.sensorIndex = sensorIndex;
            this.sensorId = sensorId;
            this.anchorEventId = anchorEventId;
            this.events = List.copyOf(events);
        }

        Kind kind() {
            return kind;
        }

        int sensorIndex() {
            return sensorIndex;
        }

        String sensorId() {
            return sensorId;
        }

        String anchorEventId() {
            return anchorEventId;
        }

        List<GeneratedEvent> events() {
            return events;
        }

        /**
         * Set when the last event reaches the sink. A run cut short by --max-events or by
         * the steady-mode duration must not claim a detection whose chain never shipped.
         */
        void markEmitted() {
            emitted = true;
        }

        boolean emitted() {
            return emitted;
        }
    }

    /**
     * @param notes what could not be planted and why — a 10-minute steady run has no room
     *              for a near-miss that needs a 25h gap, and silently dropping it would
     *              quietly weaken the corpus
     */
    record Plan(List<PlantedSequence> sequences, List<String> notes) {

        Map<Integer, PlantedSequence> byCarrier() {
            Map<Integer, PlantedSequence> map = HashMap.newHashMap(sequences.size());
            for (PlantedSequence sequence : sequences) {
                map.put(sequence.sensorIndex(), sequence);
            }
            return map;
        }
    }

    static Plan plan(GeneratorConfig config, Fleet fleet, Instant windowStart, Instant windowEnd) {
        Duration span = Duration.between(windowStart, windowEnd);
        Duration shortHop = cap(Duration.ofMinutes(5), span.dividedBy(20));
        Duration mediumHop = cap(Duration.ofMinutes(20), span.dividedBy(10));

        Map<Kind, Integer> wanted = new LinkedHashMap<>();
        wanted.put(Kind.R0001_TRUE, config.plantedR0001());
        wanted.put(Kind.R0002_TRUE, config.plantedR0002());
        wanted.put(Kind.R0003_TRUE, config.plantedR0003());
        for (Kind kind : Kind.values()) {
            if (!kind.truePositive()) {
                wanted.put(kind, config.nearMisses());
            }
        }

        List<String> notes = new ArrayList<>();
        List<Kind> feasible = new ArrayList<>();
        for (Map.Entry<Kind, Integer> entry : wanted.entrySet()) {
            Duration required = requiredSpan(entry.getKey(), shortHop, mediumHop);
            if (required.compareTo(span) >= 0) {
                if (entry.getValue() > 0) {
                    notes.add("skipping %d x %s: needs a window longer than %s, have %s"
                            .formatted(entry.getValue(), entry.getKey(), required, span));
                }
                continue;
            }
            for (int i = 0; i < entry.getValue(); i++) {
                feasible.add(entry.getKey());
            }
        }

        if (feasible.size() > fleet.sensors()) {
            throw new IllegalArgumentException("%d planted sequences need %d sensors (one carrier each), but --sensors=%d"
                    .formatted(feasible.size(), feasible.size(), fleet.sensors()));
        }

        List<PlantedSequence> sequences = new ArrayList<>(feasible.size());
        int stride = feasible.isEmpty() ? 1 : Math.max(1, fleet.sensors() / feasible.size());
        for (int i = 0; i < feasible.size(); i++) {
            Kind kind = feasible.get(i);
            int sensorIndex = i * stride;
            Random rng = new Random(Uuids.derive(config.seed(), ROLE_PLANTED, (long) kind.ordinal() << 32 | i));
            Duration required = requiredSpan(kind, shortHop, mediumHop);
            // 0.9 leaves the tail of the window clear, so a steady-mode run that stops at
            // exactly --duration still gets the sequence's last event out
            long slack = span.minus(required).toNanos();
            Instant base = windowStart.plusNanos((long) (rng.nextDouble() * slack * 0.9))
                    .truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
            sequences.add(build(fleet, kind, sensorIndex, rng, base, shortHop, mediumHop));
        }
        return new Plan(List.copyOf(sequences), List.copyOf(notes));
    }

    private static Duration requiredSpan(Kind kind, Duration shortHop, Duration mediumHop) {
        return switch (kind) {
            case R0001_TRUE, R0001_NEAR_PLAIN_FILE, R0001_NEAR_WRONG_EVENT -> Duration.ZERO;
            case R0002_TRUE, R0002_NEAR_NON_OFFICE, R0002_NEAR_WRONG_PARENT -> shortHop;
            case R0003_TRUE, R0003_NEAR_WRONG_PARENT, R0003_NEAR_INTERNAL_DEST -> mediumHop.plus(shortHop);
            case R0003_NEAR_LATE_CHILD -> OVER_WINDOW.plus(shortHop);
        };
    }

    private static Duration cap(Duration ceiling, Duration candidate) {
        Duration chosen = candidate.compareTo(ceiling) < 0 ? candidate : ceiling;
        return chosen.toSeconds() < 1 ? Duration.ofSeconds(1) : chosen;
    }

    private static PlantedSequence build(Fleet fleet, Kind kind, int sensorIndex, Random rng,
                                         Instant base, Duration shortHop, Duration mediumHop) {
        Chain chain = new Chain(fleet, sensorIndex, rng);
        switch (kind) {
            case R0001_TRUE -> chain.file(EventName.FileDelete, base, ADS_FILE + ".xlsm:Zone.Identifier");
            case R0001_NEAR_PLAIN_FILE ->
                // a file whose name happens to be Zone.Identifier; the rule wants the ADS suffix
                    chain.file(EventName.FileDelete, base, "C:\\Users\\jlee\\Downloads\\Zone.Identifier");
            case R0001_NEAR_WRONG_EVENT -> chain.file(EventName.FileCreate, base, ADS_FILE + ".xlsm:Zone.Identifier");

            case R0002_TRUE -> {
                chain.processStart(base, "svchost.exe", PID_ANCHOR, PID_UNRELATED, "-k netsvcs -p");
                chain.processStart(base.plus(shortHop), office(rng), PID_CHILD, PID_ANCHOR, "/automation -Embedding");
            }
            case R0002_NEAR_NON_OFFICE -> {
                chain.processStart(base, "svchost.exe", PID_ANCHOR, PID_UNRELATED, "-k netsvcs -p");
                chain.processStart(base.plus(shortHop), "notepad.exe", PID_CHILD, PID_ANCHOR, "C:\\ops\\notes.txt");
            }
            case R0002_NEAR_WRONG_PARENT -> {
                chain.processStart(base, "svchost.exe", PID_ANCHOR, PID_UNRELATED, "-k netsvcs -p");
                chain.processStart(base.plus(shortHop), office(rng), PID_CHILD, PID_UNRELATED, "/automation -Embedding");
            }

            case R0003_TRUE -> {
                chain.processStart(base, "excel.exe", PID_ANCHOR, PID_UNRELATED, "\"" + ADS_FILE + ".xlsm\"");
                chain.processStart(base.plus(mediumHop), "powershell.exe", PID_CHILD, PID_ANCHOR, ENCODED_COMMAND);
                chain.connectOut(base.plus(mediumHop).plus(shortHop), external(rng), 443);
            }
            case R0003_NEAR_WRONG_PARENT -> {
                chain.processStart(base, "excel.exe", PID_ANCHOR, PID_UNRELATED, "\"" + ADS_FILE + ".xlsm\"");
                // spawned by the shell, not by excel — the one dimension that differs
                chain.processStart(base.plus(mediumHop), "powershell.exe", PID_CHILD, PID_UNRELATED, ENCODED_COMMAND);
                chain.connectOut(base.plus(mediumHop).plus(shortHop), external(rng), 443);
            }
            case R0003_NEAR_INTERNAL_DEST -> {
                chain.processStart(base, "excel.exe", PID_ANCHOR, PID_UNRELATED, "\"" + ADS_FILE + ".xlsm\"");
                chain.processStart(base.plus(mediumHop), "powershell.exe", PID_CHILD, PID_ANCHOR, ENCODED_COMMAND);
                chain.connectOut(base.plus(mediumHop).plus(shortHop), "10.20.30.40", 445);
            }
            case R0003_NEAR_LATE_CHILD -> {
                chain.processStart(base, "excel.exe", PID_ANCHOR, PID_UNRELATED, "\"" + ADS_FILE + ".xlsm\"");
                chain.processStart(base.plus(OVER_WINDOW), "powershell.exe", PID_CHILD, PID_ANCHOR, ENCODED_COMMAND);
                chain.connectOut(base.plus(OVER_WINDOW).plus(shortHop), external(rng), 443);
            }
        }
        // every shipped rule anchors on its first step, which is also what the manifest records
        return new PlantedSequence(kind, sensorIndex, chain.sensorId, chain.events.get(0).eventUniqueId(), chain.events);
    }

    private static String office(Random rng) {
        return OFFICE[rng.nextInt(OFFICE.length)];
    }

    private static String external(Random rng) {
        return "203.0.113." + (1 + rng.nextInt(254));
    }

    /** Builds a carrier sensor's planted events with its real fleet identity. */
    private static final class Chain {

        private final Random rng;
        private final String sensorId;
        private final String customerId;
        private final String sensorVersion;
        private final String sourceIp;
        private final List<GeneratedEvent> events = new ArrayList<>(3);

        Chain(Fleet fleet, int sensorIndex, Random rng) {
            this.rng = rng;
            this.sensorId = fleet.sensorId(sensorIndex);
            this.customerId = fleet.customerOfSensor(sensorIndex);
            this.sensorVersion = fleet.sensorVersion(sensorIndex);
            this.sourceIp = "10." + rng.nextInt(64) + "." + rng.nextInt(256) + "." + (1 + rng.nextInt(254));
        }

        void processStart(Instant timestamp, String executable, long pid, long parentPid, String arguments) {
            add(EventName.ProcessStart, timestamp, Map.of(
                    Fields.PROCESS_ID, pid,
                    Fields.PARENT_PROCESS_ID, parentPid,
                    Fields.EXECUTABLE_FILE_NAME, executable,
                    Fields.COMMAND_LINE, "\"C:\\Windows\\System32\\" + executable + "\" " + arguments,
                    Fields.PROCESS_START_TIME, Timestamps.format(timestamp)));
        }

        void file(EventName name, Instant timestamp, String targetFile) {
            add(name, timestamp, Map.of(Fields.TARGET_FILE, targetFile));
        }

        void connectOut(Instant timestamp, String destination, int port) {
            add(EventName.NetworkConnectOut, timestamp, Map.of(
                    Fields.SOURCE_IP_V4, sourceIp,
                    Fields.SOURCE_PORT, (long) (49_152 + rng.nextInt(16_000)),
                    Fields.DESTINATION_IP_V4, destination,
                    Fields.DESTINATION_PORT, (long) port));
        }

        private void add(EventName name, Instant timestamp, Map<String, Object> data) {
            Map<String, Object> values = HashMap.newHashMap(12);
            values.put(Fields.CUSTOMER_ID, customerId);
            values.put(Fields.EVENT_UNIQUE_ID, Uuids.v4(rng));
            values.put(Fields.EVENT_NAME, name.name());
            values.put(Fields.EVENT_TIMESTAMP, timestamp);
            values.put(Fields.SENSOR_ID, sensorId);
            values.put(Fields.SENSOR_VERSION, sensorVersion);
            values.putAll(data);
            events.add(new GeneratedEvent(sensorId, name, timestamp, values));
        }
    }

    private PlantedSequences() {
    }
}
