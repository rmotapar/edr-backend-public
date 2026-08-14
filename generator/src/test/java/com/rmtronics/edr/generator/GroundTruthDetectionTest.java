package com.rmtronics.edr.generator;

import com.rmtronics.edr.common.EventView;
import com.rmtronics.edr.rules.dsl.RuleParser;
import com.rmtronics.edr.rules.engine.DetectionRecord;
import com.rmtronics.edr.rules.engine.FusedDetector;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The test the generator exists for. A corpus goes in, the shipped rules run over it in
 * the real engine, and the detections that come out must be <em>exactly</em> the planted
 * ones — same rule, same sensor, same anchor event, nothing extra and nothing missing.
 *
 * <p>An approximate version of this test ("we got about the right number") cannot tell a
 * correct detector from one that missed two chains and hallucinated two others. Set
 * equality can, which is the only reason the ground-truth manifest is worth building.
 */
class GroundTruthDetectionTest {

    private static final Path RULES = Path.of("..", "rules");

    @Test
    void detectionsAreExactlyThePlantedGroundTruth() {
        TestCorpus.Corpus corpus = TestCorpus.generate();

        Set<String> expected = identities(GroundTruth.detections(corpus.plan().sequences()));
        Set<String> found = detect(corpus);

        assertEquals(expected, found);
    }

    @Test
    void everyShippedRuleIsRepresentedInTheGroundTruth() {
        TestCorpus.Corpus corpus = TestCorpus.generate();
        List<GroundTruth.Detection> truth = GroundTruth.detections(corpus.plan().sequences());

        assertEquals(7, truth.size(), "3 x R-0001 + 2 x R-0002 + 2 x R-0003");
        assertEquals(List.of("R-0001", "R-0001", "R-0001", "R-0002", "R-0002", "R-0003", "R-0003"),
                truth.stream().map(GroundTruth.Detection::ruleId).sorted().toList());
    }

    @Test
    void nearMissesArePlantedForEveryFamily() {
        // recall is trivially perfect for a rule that fires on everything; the near-misses
        // are the half of the corpus that measures precision, so their absence is a bug
        TestCorpus.Corpus corpus = TestCorpus.generate();
        Set<PlantedSequences.Kind> planted = new TreeSet<>();
        for (PlantedSequences.PlantedSequence sequence : corpus.plan().sequences()) {
            if (!sequence.kind().truePositive()) {
                planted.add(sequence.kind());
            }
        }
        assertEquals(7, planted.size(), "every near-miss family should fit a 48h window: " + planted);
        assertTrue(corpus.plan().notes().isEmpty(), "nothing should have been skipped: " + corpus.plan().notes());
    }

    @Test
    void backgroundNoiseAloneProducesNoDetections() {
        // the strongest statement about the corpus: with nothing planted, a fleet of
        // ordinary machines — including benign excel.exe, powershell.exe, svchost.exe and
        // real external traffic — must not trip a single rule. If it can, the manifest
        // stops being ground truth and every number derived from it is noise.
        TestCorpus.Corpus corpus = TestCorpus.generate(
                "--planted-r0001=0", "--planted-r0002=0", "--planted-r0003=0", "--near-misses=0",
                "--sensors=300", "--events-per-sensor-per-day=300");

        assertTrue(corpus.events().size() > 150_000, "expected a meaningful amount of noise");
        assertEquals(Set.of(), detect(corpus));
    }

    @Test
    void eachSensorsEventsAreProducedInTimestampOrder() {
        // the detector's contract: partial-match expiry is only correct on ordered input,
        // and the sensor_id message key is what preserves that order through Kafka
        TestCorpus.Corpus corpus = TestCorpus.generate();
        Map<String, java.time.Instant> latest = new LinkedHashMap<>();
        for (GeneratedEvent event : corpus.events()) {
            java.time.Instant previous = latest.put(event.sensorId(), event.timestamp());
            assertFalse(previous != null && event.timestamp().isBefore(previous),
                    "out-of-order event on sensor " + event.sensorId());
        }
    }

    private static Set<String> detect(TestCorpus.Corpus corpus) {
        Map<String, List<EventView>> bySensor = new LinkedHashMap<>();
        for (GeneratedEvent event : corpus.events()) {
            bySensor.computeIfAbsent(event.sensorId(), key -> new ArrayList<>()).add(event.asView());
        }
        bySensor.values().forEach(events -> events.sort(Comparator.comparing(EventView::timestamp)));

        FusedDetector detector = new FusedDetector(RuleParser.parseDirectory(RULES));
        Set<String> found = new TreeSet<>();
        for (List<EventView> events : bySensor.values()) {
            for (DetectionRecord detection : detector.detectForSensor(events).detections()) {
                assertTrue(found.add(detection.identity()), "duplicate detection " + detection.identity());
            }
        }
        return found;
    }

    private static Set<String> identities(List<GroundTruth.Detection> detections) {
        Set<String> out = new TreeSet<>();
        detections.forEach(detection -> out.add(detection.identity()));
        return out;
    }
}
