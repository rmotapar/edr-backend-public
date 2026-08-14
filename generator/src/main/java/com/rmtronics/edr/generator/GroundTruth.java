package com.rmtronics.edr.generator;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rmtronics.edr.common.Timestamps;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The manifest: what the detection run is supposed to find, written down before it runs.
 *
 * <p>Without it, verification degrades to "we planted about 30 attacks and got about 30
 * detections", which cannot distinguish a correct run from one that missed two chains
 * and invented two others. The identity triple here is the same one
 * {@code DetectionRecord} dedupes on, so scoring is a set comparison and nothing else.
 *
 * <p>Only sequences whose <em>last</em> event actually reached the sink are listed. A run
 * stopped by --max-events or by the end of a steady window leaves chains half-produced,
 * and a half-produced chain is not a missed detection — it was never in the corpus.
 */
final class GroundTruth {

    record Detection(String ruleId, String sensorId, String anchorEventId) {

        /** Same shape as {@code DetectionRecord.identity()}, so the two sets compare directly. */
        String identity() {
            return ruleId + "|" + sensorId + "|" + anchorEventId;
        }
    }

    static List<Detection> detections(List<PlantedSequences.PlantedSequence> planted) {
        List<Detection> out = new ArrayList<>();
        for (PlantedSequences.PlantedSequence sequence : planted) {
            if (sequence.kind().truePositive() && sequence.emitted()) {
                out.add(new Detection(sequence.kind().ruleId(), sequence.sensorId(), sequence.anchorEventId()));
            }
        }
        return List.copyOf(out);
    }

    static void write(Path out, GeneratorConfig config, Instant windowStart, Instant windowEnd,
                      List<PlantedSequences.PlantedSequence> planted) throws IOException {
        Map<String, Object> document = new LinkedHashMap<>();
        document.put("seed", config.seed());
        document.put("mode", config.mode().name());
        document.put("event_time_start", Timestamps.format(windowStart));
        document.put("event_time_end", Timestamps.format(windowEnd));

        List<Map<String, Object>> detections = new ArrayList<>();
        for (Detection detection : detections(planted)) {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("rule_id", detection.ruleId());
            entry.put("sensor_id", detection.sensorId());
            entry.put("anchor_event_id", detection.anchorEventId());
            detections.add(entry);
        }
        document.put("detections", detections);

        // near-misses are recorded separately and never as detections: they are the
        // corpus's precision half, and mixing them into the same list would make the
        // manifest unusable as an assertion
        List<Map<String, Object>> nearMisses = new ArrayList<>();
        for (PlantedSequences.PlantedSequence sequence : planted) {
            if (!sequence.kind().truePositive() && sequence.emitted()) {
                Map<String, Object> entry = new LinkedHashMap<>();
                entry.put("rule_id", sequence.kind().ruleId());
                entry.put("sensor_id", sequence.sensorId());
                entry.put("kind", sequence.kind().name());
                nearMisses.add(entry);
            }
        }
        document.put("near_misses", nearMisses);

        Path parent = out.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(out.toFile(), document);
    }

    private GroundTruth() {
    }
}
