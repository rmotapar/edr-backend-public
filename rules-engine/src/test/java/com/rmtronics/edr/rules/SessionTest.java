package com.rmtronics.edr.rules;

import com.rmtronics.edr.common.EventView;
import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.rules.dsl.RuleParser;
import com.rmtronics.edr.rules.engine.DetectionRecord;
import com.rmtronics.edr.rules.engine.FusedDetector;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SessionTest {

    private static final String TWO_STEP = """
            rule_id: T-0001
            version: 1
            dsl_version: 1
            name: test-two-step
            title: Test Two Step
            severity: high
            status: live
            scope: sensor
            steps:
              - id: e1
                event: ProcessStart
                where: executable_file_name == "svchost.exe"
              - id: e2
                event: ProcessStart
                where: parent_process_id == e1.process_id
                within: 10m of e1
            emit:
              summary: "chain completed by pid {e2.process_id}"
              fields: [e1.process_id]
            deduplication:
              anchor: e1
            """;

    private static FusedDetector detector() {
        return new FusedDetector(List.of(RuleParser.parse(TWO_STEP)));
    }

    /**
     * A fresh list every call, but each call mints new event_unique_ids — so a test
     * comparing detection ids across two runs must feed both from ONE list.
     */
    private static List<EventView> chain() {
        return List.of(
                Events.at(0, "ProcessStart")
                        .with(Fields.EXECUTABLE_FILE_NAME, "svchost.exe")
                        .with(Fields.PROCESS_ID, 42L).build(),
                Events.at(60, "ProcessStart")
                        .with(Fields.EXECUTABLE_FILE_NAME, "winword.exe")
                        .with(Fields.PROCESS_ID, 43L)
                        .with(Fields.PARENT_PROCESS_ID, 42L).build());
    }

    @Test
    void sessionMatchesBatchDetection() {
        List<EventView> events = chain();
        FusedDetector detector = detector();
        FusedDetector.Result batch = detector.detectForSensor(events);

        FusedDetector.Session session = detector.newSession();
        List<DetectionRecord> streamed = new ArrayList<>();
        for (EventView event : events) {
            streamed.addAll(session.advance(event));
        }

        assertEquals(1, batch.detections().size());
        assertEquals(
                batch.detections().stream().map(DetectionRecord::detectionId).toList(),
                streamed.stream().map(DetectionRecord::detectionId).toList());
        assertEquals(batch.eventsExamined(), session.eventsExamined());
    }

    @Test
    void expireDropsOverduePartialsAndTheChainNeverCompletes() {
        List<EventView> events = chain();
        FusedDetector.Session session = detector().newSession();
        session.advance(events.get(0));
        assertEquals(1, session.livePartials());

        // 11 minutes later: past the 10m window, so the partial is dead weight
        assertEquals(1, session.expire(Events.T0.plusSeconds(11 * 60)));
        assertEquals(0, session.livePartials());

        // the completing event arriving late must find nothing to complete
        assertTrue(session.advance(events.get(1)).isEmpty());
    }

    @Test
    void returnedDetectionsSurviveTheNextAdvance() {
        List<EventView> events = chain();
        FusedDetector.Session session = detector().newSession();
        session.advance(events.get(0));
        List<DetectionRecord> found = session.advance(events.get(1));
        assertEquals(1, found.size());

        session.advance(Events.at(120, "ProcessStart")
                .with(Fields.EXECUTABLE_FILE_NAME, "notepad.exe").build());
        assertEquals(1, found.size()); // the caller's reference must not be mutated
    }
}
