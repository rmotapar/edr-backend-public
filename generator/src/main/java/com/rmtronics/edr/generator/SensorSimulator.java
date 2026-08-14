package com.rmtronics.edr.generator;

import com.rmtronics.edr.common.EventClass;
import com.rmtronics.edr.common.EventName;
import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.common.Timestamps;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;

/**
 * Background noise for one sensor: everything a machine emits that is not an attack.
 *
 * <p>Its hard obligation is <b>not to accidentally match a rule</b>. The ground-truth
 * manifest claims the planted sequences are the complete set of detections in the
 * corpus, and that claim has to hold by construction, not by luck — one stray benign
 * chain and the verification test becomes a coin flip. Three invariants buy it:
 *
 * <ul>
 *   <li>every benign {@code parent_process_id} is one of this sensor's session-root pids,
 *       which are never handed to an emitted process. So no benign ProcessStart can be
 *       the child of a benign svchost.exe (R-0002) or of a benign excel.exe (R-0003),
 *       no matter what executables the dictionary rolls;</li>
 *   <li>benign file paths never end in {@code :Zone.Identifier} (R-0001);</li>
 *   <li>on a sensor carrying a planted sequence ({@code quiet}), every outbound
 *       connection stays inside 10/8. R-0003's third step is tied to the first two only
 *       by time — <em>any</em> external connection within 24h completes a chain — so a
 *       near-miss carrier has to be quarantined from ordinary internet traffic or the
 *       near-miss silently becomes a true positive.</li>
 * </ul>
 *
 * <p>{@link Random}, not {@code SplittableRandom} or {@code ThreadLocalRandom}: its LCG
 * is specified in the javadoc, so "same seed, same corpus" survives a JDK upgrade. The
 * faster generators make no such promise about their stream.
 *
 * <p>Not thread-safe by design — one instance belongs to one sensor on one shard.
 */
final class SensorSimulator {

    /**
     * Deliberately includes svchost.exe and excel.exe: a corpus where the interesting
     * binaries only ever appear inside attacks would test nothing about precision.
     */
    private static final String[] EXECUTABLES = {
            "chrome.exe", "msedge.exe", "explorer.exe", "svchost.exe", "powershell.exe", "cmd.exe",
            "excel.exe", "winword.exe", "outlook.exe", "teams.exe", "notepad.exe", "taskhostw.exe",
            "wmiprvse.exe", "python.exe", "git.exe", "node.exe", "rundll32.exe", "msbuild.exe",
            "java.exe", "code.exe", "onedrive.exe", "spoolsv.exe", "dllhost.exe", "conhost.exe",
            "searchindexer.exe", "backupagent.exe"
    };

    private static final String[] ARGUMENTS = {
            "--type=renderer --field-trial-handle=1728", "-k netsvcs -p", "/c \"set\"",
            "--no-sandbox --disable-gpu", "-ExecutionPolicy Bypass -File C:\\ops\\inventory.ps1",
            "/embedding", "-Embedding", "--updater", "-service", "/scan /quiet", ""
    };

    private static final String[] USERS = {"jlee", "jdoe", "asmith", "mchen", "svc-backup", "kpatel"};

    private static final String[] DIRECTORIES = {
            "C:\\Users\\%s\\Documents", "C:\\Users\\%s\\Downloads", "C:\\Users\\%s\\AppData\\Local\\Temp",
            "C:\\Users\\%s\\AppData\\Roaming\\Contoso", "C:\\Windows\\Temp", "C:\\Windows\\System32\\config",
            "C:\\ProgramData\\Contoso\\logs", "C:\\Program Files\\Contoso\\bin", "D:\\shares\\finance"
    };

    private static final String[] BASENAMES = {
            "report", "invoice", "ledger", "session", "cache", "update", "telemetry", "index",
            "backup", "audit", "profile", "manifest"
    };

    private static final String[] EXTENSIONS = {
            ".log", ".tmp", ".xlsx", ".docx", ".pdf", ".dll", ".json", ".dat", ".csv", ".bak"
    };

    private static final int[] SERVICE_PORTS = {443, 443, 443, 80, 8443, 53, 22, 3389, 445, 5432, 9092};

    /**
     * TEST-NET-1/2/3 (RFC 5737) and the RFC 6666 discard prefix are reserved for
     * documentation, so a synthetic corpus can never name a real host — worth the
     * discipline for data that ends up in screenshots.
     */
    private static final String[] EXTERNAL_PREFIXES = {"203.0.113.", "198.51.100.", "192.0.2."};

    private static final long ROLE_NOISE = 0x4444_4444L;

    /**
     * Benign pids stay well below the range {@link PlantedSequences} reserves, so a
     * planted parent reference can never be satisfied by an unrelated benign process.
     */
    private static final long BENIGN_PID_FLOOR = 1_000;
    private static final long BENIGN_PID_CEILING = 48_000;

    private final Random rng;
    private final String sensorId;
    private final String customerId;
    private final String sensorVersion;
    private final String sourceIp;
    private final String user;
    private final boolean quiet;

    private final int classProcess;
    private final int classFile;
    private final int classNetwork;
    private final int classTotal;

    /** Session roots (services.exe, explorer.exe and friends) started before the window opened. */
    private final long[] rootPids = new long[4];
    private long pidCursor;

    /** Recent live processes, so ProcessEnd/ProcessHeartbeat refer to a process that actually started. */
    private final long[] recentPids = new long[8];
    private final String[] recentExes = new String[8];
    private int recentCursor;

    SensorSimulator(Fleet fleet, GeneratorConfig config, int sensorIndex, boolean quiet) {
        this.rng = new Random(Uuids.derive(config.seed(), ROLE_NOISE, sensorIndex));
        this.sensorId = fleet.sensorId(sensorIndex);
        this.customerId = fleet.customerOfSensor(sensorIndex);
        this.sensorVersion = fleet.sensorVersion(sensorIndex);
        this.quiet = quiet;
        this.user = USERS[rng.nextInt(USERS.length)];
        this.sourceIp = "10." + rng.nextInt(64) + "." + rng.nextInt(256) + "." + (1 + rng.nextInt(254));
        GeneratorConfig.Mix mix = config.mix();
        this.classProcess = mix.process();
        this.classFile = classProcess + mix.file();
        this.classNetwork = classFile + mix.network();
        this.classTotal = mix.total();
        for (int i = 0; i < rootPids.length; i++) {
            rootPids[i] = 4L + 4L * i;
        }
        this.pidCursor = BENIGN_PID_FLOOR + 4L * rng.nextInt(256);
    }

    String sensorId() {
        return sensorId;
    }

    /** Fractional position of an event inside its time slot — see {@link BackfillSource}. */
    double jitter() {
        return rng.nextDouble();
    }

    GeneratedEvent next(Instant timestamp) {
        EventName name = pickEventName();
        Map<String, Object> values = HashMap.newHashMap(12);
        values.put(Fields.CUSTOMER_ID, customerId);
        values.put(Fields.EVENT_UNIQUE_ID, Uuids.v4(rng));
        values.put(Fields.EVENT_NAME, name.name());
        values.put(Fields.EVENT_TIMESTAMP, timestamp);
        values.put(Fields.SENSOR_ID, sensorId);
        values.put(Fields.SENSOR_VERSION, sensorVersion);
        switch (name.eventClass()) {
            case process -> processData(values, name, timestamp);
            case file -> values.put(Fields.TARGET_FILE, filePath());
            case network -> networkData(values, name);
            case sensor -> { /* SensorStart and SensorHeartbeat carry metadata only */ }
        }
        return new GeneratedEvent(sensorId, name, timestamp, values);
    }

    private EventName pickEventName() {
        int draw = rng.nextInt(classTotal);
        EventClass eventClass = draw < classProcess ? EventClass.process
                : draw < classFile ? EventClass.file
                : draw < classNetwork ? EventClass.network
                : EventClass.sensor;
        int within = rng.nextInt(100);
        return switch (eventClass) {
            case process -> within < 45 ? EventName.ProcessStart
                    : within < 90 ? EventName.ProcessEnd : EventName.ProcessHeartbeat;
            case file -> within < 30 ? EventName.FileCreate
                    : within < 85 ? EventName.FileModify : EventName.FileDelete;
            case network -> within < 70 ? EventName.NetworkConnectOut : EventName.NetworkConnectIn;
            case sensor -> within < 3 ? EventName.SensorStart : EventName.SensorHeartbeat;
        };
    }

    private void processData(Map<String, Object> values, EventName name, Instant timestamp) {
        if (name == EventName.ProcessStart) {
            long pid = nextPid();
            String executable = EXECUTABLES[rng.nextInt(EXECUTABLES.length)];
            remember(pid, executable);
            values.put(Fields.PROCESS_ID, pid);
            // the invariant that keeps benign noise off the rules: a session-root pid is
            // never an emitted process, so no benign parent can be svchost.exe or excel.exe
            values.put(Fields.PARENT_PROCESS_ID, rootPids[rng.nextInt(rootPids.length)]);
            values.put(Fields.EXECUTABLE_FILE_NAME, executable);
            values.put(Fields.COMMAND_LINE, commandLine(executable));
            values.put(Fields.PROCESS_START_TIME, Timestamps.format(timestamp));
            return;
        }
        int slot = rng.nextInt(recentPids.length);
        long pid = recentPids[slot];
        String executable = recentExes[slot];
        if (executable == null) {
            pid = nextPid();
            executable = EXECUTABLES[rng.nextInt(EXECUTABLES.length)];
            remember(pid, executable);
        }
        values.put(Fields.PROCESS_ID, pid);
        values.put(Fields.EXECUTABLE_FILE_NAME, executable);
        values.put(Fields.PROCESS_START_TIME, Timestamps.format(timestamp.minusSeconds(1 + rng.nextInt(7200))));
    }

    private void networkData(Map<String, Object> values, EventName name) {
        int ephemeral = 49_152 + rng.nextInt(16_000);
        int service = SERVICE_PORTS[rng.nextInt(SERVICE_PORTS.length)];
        if (name == EventName.NetworkConnectOut) {
            values.put(Fields.SOURCE_IP_V4, sourceIp);
            values.put(Fields.SOURCE_PORT, (long) ephemeral);
            values.put(Fields.DESTINATION_IP_V4, destination());
            values.put(Fields.DESTINATION_PORT, (long) service);
        } else {
            values.put(Fields.SOURCE_IP_V4, internalPeer());
            values.put(Fields.SOURCE_PORT, (long) ephemeral);
            values.put(Fields.DESTINATION_IP_V4, sourceIp);
            values.put(Fields.DESTINATION_PORT, (long) service);
        }
    }

    /**
     * R-0003 calls anything outside 10/8 external, so that prefix — not the whole of
     * RFC 1918 — is what "internal" means here. The gap is a known weakness of the rule
     * (172.16/12 and 192.168/16 read as external to it), and the generator models the
     * rule's world rather than papering over it.
     */
    private String destination() {
        if (quiet || rng.nextInt(100) < 55) {
            return internalPeer();
        }
        return EXTERNAL_PREFIXES[rng.nextInt(EXTERNAL_PREFIXES.length)] + (1 + rng.nextInt(254));
    }

    private String internalPeer() {
        return "10." + rng.nextInt(64) + "." + rng.nextInt(256) + "." + (1 + rng.nextInt(254));
    }

    private String filePath() {
        String directory = DIRECTORIES[rng.nextInt(DIRECTORIES.length)];
        if (directory.contains("%s")) {
            directory = directory.formatted(user);
        }
        return directory + "\\" + BASENAMES[rng.nextInt(BASENAMES.length)] + "-" + rng.nextInt(100_000)
                + EXTENSIONS[rng.nextInt(EXTENSIONS.length)];
    }

    private String commandLine(String executable) {
        String args = ARGUMENTS[rng.nextInt(ARGUMENTS.length)];
        String path = "C:\\Windows\\System32\\" + executable;
        return args.isEmpty() ? "\"" + path + "\"" : "\"" + path + "\" " + args;
    }

    /** Windows pids are multiples of four; wrapping keeps them clear of the planted range. */
    private long nextPid() {
        pidCursor += 4;
        if (pidCursor >= BENIGN_PID_CEILING) {
            pidCursor = BENIGN_PID_FLOOR;
        }
        return pidCursor;
    }

    private void remember(long pid, String executable) {
        recentPids[recentCursor] = pid;
        recentExes[recentCursor] = executable;
        recentCursor = (recentCursor + 1) % recentPids.length;
    }
}
