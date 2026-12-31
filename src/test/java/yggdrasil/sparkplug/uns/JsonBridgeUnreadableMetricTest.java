package yggdrasil.sparkplug.uns;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.eclipse.tahu.message.SparkplugBPayloadDecoder;
import org.eclipse.tahu.message.SparkplugBPayloadEncoder;
import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.Metric.MetricBuilder;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Sparkplug 3.0 advises an edge not to repeat the datatype in DATA, and Tahu's decoder then returns null for the metric: its
 * name, alias and value are lost. Such a message must not stop the bridge, nor leave a value LIVE that it may have replaced.
 */
class JsonBridgeUnreadableMetricTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final Map<String, JsonNode> last = new HashMap<>();
    private final JsonBridgeCore core = new JsonBridgeCore("G1");

    private void on(String topic, SparkplugBPayload p) throws Exception {
        seen(core.onMessage(topic, p));
    }

    private void seen(List<Publication> out) throws Exception {
        for (Publication p : out) last.put(p.topic().substring("uns/v1/G1/E1/".length()), JSON.readTree(p.json()));
    }

    private String shown(String name) {
        JsonNode n = last.get(name);
        return n == null ? "nothing" : (n.path("state").asText() + " " + n.path("value").asText() + " " + n.path("staleReason").asText()).trim();
    }

    private long malformed() {
        return last.get("_status/state").path("counters").path("malformedMessages").asLong();
    }

    private static Metric metric(String name, long value) throws Exception {
        return new MetricBuilder(name, MetricDataType.Int64, value).timestamp(null).createMetric();
    }

    /** A null stands for a metric that the decoder could not read. */
    private static SparkplugBPayload payload(long time, long seq, Metric... metrics) {
        return new SparkplugBPayload(new Date(time), Arrays.asList(metrics), seq, null, null);
    }

    private static SparkplugBPayload withoutDatatypes(SparkplugBPayload p) throws Exception {
        return new SparkplugBPayloadDecoder().buildFromByteArray(new SparkplugBPayloadEncoder().getBytes(p, true), null);
    }

    private void born() throws Exception {
        on("spBv1.0/G1/NBIRTH/E1", payload(1000, 0, metric("bdSeq", 0), metric("Rpm", 1)));
        on("spBv1.0/G1/DBIRTH/E1/D1", payload(1001, 1, metric("A", 2), metric("B", 3)));
        on("spBv1.0/G1/DBIRTH/E1/D2", payload(1002, 2, metric("C", 4)));
    }

    @Test void everyTypeOfMessageIsHandledAndCounted() throws Exception {
        assertEquals(java.util.Collections.singletonList(null), withoutDatatypes(payload(2000, 3, metric("A", 5))).getMetrics());   // what Tahu makes of it
        for (String type : List.of("NDATA/E1", "DDATA/E1/D1", "DBIRTH/E1/D1", "NBIRTH/E1")) {
            JsonBridgeUnreadableMetricTest t = new JsonBridgeUnreadableMetricTest();
            t.born();
            t.on("spBv1.0/G1/" + type, withoutDatatypes(payload(2000, type.startsWith("NBIRTH") ? 0 : 3, metric("A", 5))));
            assertEquals(1, t.malformed(), type);
            t.on("spBv1.0/G1/NDATA/E1", payload(2001, type.startsWith("NBIRTH") ? 1 : 4, metric("Rpm", 6)));
            assertEquals("LIVE 6", t.shown("_node/Rpm"), type);
            assertEquals(0, t.last.get("_status/state").path("counters").path("seqGaps").asLong(), type);
        }
    }

    /** An edge whose state the timer cannot go on with shows nothing as current; the other edges go on. */
    @Test void aTimerThatFailsForOneEdgeDoesNotStopTheOthers() throws Exception {
        long[] now = {1000};
        int[] failAt = {-1};
        JsonBridgeCore core = new JsonBridgeCore("G1", () -> {
            if (failAt[0] >= 0 && failAt[0]-- == 0) throw new IllegalStateException("for the test");
            return now[0];
        }, 16, 500);
        Map<String, String> state = new HashMap<>();
        for (String edge : List.of("E1", "E2")) for (Publication p : core.onMessage("spBv1.0/G1/NBIRTH/" + edge, payload(1000, 0, metric("bdSeq", 0), metric("Rpm", 1)))) {
            state.put(p.topic(), JSON.readTree(p.json()).path("state").asText());
        }
        for (String edge : List.of("E1", "E2")) core.onMessage("spBv1.0/G1/NDATA/" + edge, payload(1100, 3, metric("Rpm", 2)));   // 1 and 2 are missing: the timer has something to do
        now[0] += 600;
        failAt[0] = 0;
        for (Publication p : core.tick()) state.put(p.topic(), JSON.readTree(p.json()).path("state").asText());
        List<String> rpm = List.of(state.get("uns/v1/G1/E1/_node/Rpm"), state.get("uns/v1/G1/E2/_node/Rpm"));
        assertTrue(rpm.contains("STALE") && rpm.contains("LIVE"), rpm.toString());   // the one that failed, and the one that went on
    }

    /** Wherever in its work the timer fails: what is LIVE in the topics is what the bridge holds as LIVE, and it is not repeated each time. */
    @Test void whatATimerThatFailedHadChangedIsPublished() throws Exception {
        int failed = 0;
        for (int point = 0; point < 40; point++) {
            long[] now = {10_005};
            int[] failAt = {-1};
            JsonBridgeCore core = new JsonBridgeCore("G1", () -> {
                if (failAt[0] >= 0 && failAt[0]-- == 0) throw new IllegalStateException("for the test");
                return now[0];
            }, 16, 500);
            Map<String, String> state = new HashMap<>();
            List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", payload(10_000, 0, metric("bdSeq", 0), metric("Rpm", 1), metric("Other", 1))));
            now[0] = 10_105;
            out.addAll(core.onMessage("spBv1.0/G1/NDATA/E1", payload(10_100, 3, metric("Rpm", 2))));   // 1 and 2 are missing
            now[0] = 10_700;
            failAt[0] = point;
            out.addAll(core.tick());
            if (failAt[0] < 0) failed++;
            failAt[0] = -1;
            out.addAll(core.tick());
            for (Publication p : out) state.put(p.topic(), JSON.readTree(p.json()).path("state").asText());
            assertEquals("STALE", state.get("uns/v1/G1/E1/_node/Other"), "point " + point);
        }
        assertTrue(failed > 3, "failed " + failed);
    }

    /** What the bridge does not look at cannot make a value old. */
    @Test void aMessageOfAnotherTypeThatCouldNotBeReadChangesNothing() throws Exception {
        born();
        for (String type : List.of("UNKNOWN", "NCMD", "STATE")) assertEquals(List.of(), core.failed("spBv1.0/G1/" + type + "/E1/D1"));
    }

    @Test void aRetainedCertificateWithOneIsHandled() throws Exception {
        born();
        seen(core.disconnected());
        seen(core.reconnected());
        on(JsonBridgeCore.CERTIFICATES + "spBv1.0/G1/NBIRTH/E1", payload(1000, 0, metric("bdSeq", 0), null));
        on(JsonBridgeCore.CERTIFICATES + "spBv1.0/G1/DBIRTH/E1/D1", payload(1001, 1, metric("A", 2), null));
        on("spBv1.0/G1/DDATA/E1/D1", payload(3000, 3, metric("A", 7)));
        assertEquals("LIVE 7", shown("D1/A"));
    }

    /** Which value it carried is not known: any other one of the device may be the old one. */
    @Test void theOtherValuesOfTheDeviceGoStaleAndComeBackWithTheirNextSample() throws Exception {
        born();
        on("spBv1.0/G1/DDATA/E1/D1", payload(2000, 3, metric("A", 5), null));
        assertEquals("LIVE 5", shown("D1/A"));
        assertEquals("STALE 3 MISSING_METADATA", shown("D1/B"));
        assertEquals("LIVE 4", shown("D2/C"));
        assertEquals("LIVE 1", shown("_node/Rpm"));
        on("spBv1.0/G1/DDATA/E1/D1", payload(2001, 4, metric("B", 6)));
        assertEquals("LIVE 6", shown("D1/B"));
        assertEquals("LIVE 5", shown("D1/A"));
    }

    /** The last resort of the wrapper, for an input that no rule foresaw. */
    @Test void afterAMessageThatCouldNotBeHandledNoValueOfItsEdgeIsCurrent() throws Exception {
        born();
        seen(core.failed("spBv1.0/G1/DDATA/E1/D1"));
        for (String name : List.of("_node/Rpm", "D1/A", "D1/B", "D2/C")) assertTrue(shown(name).startsWith("STALE"), name);
        assertEquals(1, malformed());
        assertEquals(List.of(), core.failed("spBv1.0/G1/DDATA/other/D1"));
        on("spBv1.0/G1/DDATA/E1/D1", payload(2000, 3, metric("A", 5)));
        assertEquals("LIVE 5", shown("D1/A"));
    }
}
