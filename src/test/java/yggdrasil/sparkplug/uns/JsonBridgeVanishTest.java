package yggdrasil.sparkplug.uns;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Date;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.eclipse.tahu.message.SparkplugBPayloadDecoder;
import org.eclipse.tahu.message.SparkplugBPayloadEncoder;
import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.Metric.MetricBuilder;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.eclipse.tahu.message.model.SparkplugBPayload.SparkplugBPayloadBuilder;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Metrics and devices that vanish from a new birth: scenario 19 of docs/uns-json-bridge-contract.md §8 and the
 * "새 birth에서 빠진 메트릭 또는 디바이스" rule of §5. A manual clock drives the wait; payloads go through Tahu.
 */
class JsonBridgeVanishTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final long VANISH = 1000;
    private static final String RPM = "uns/v1/G1/E1/_node/Rpm";
    private static final String TEMP = "uns/v1/G1/E1/_node/Temp";
    private static final String LEVEL = "uns/v1/G1/E1/D1/Level";
    private static final String D1_TEMP = "uns/v1/G1/E1/D1/Temp";

    private final long[] now = {0};
    private JsonBridgeCore core = new JsonBridgeCore("G1", () -> now[0], 16, 500, VANISH, Map.of());

    private static SparkplugBPayload wire(long ts, Long seq, Metric... metrics) throws Exception {
        SparkplugBPayloadBuilder b = new SparkplugBPayloadBuilder().setTimestamp(new Date(ts));
        if (seq != null) b.setSeq(seq);
        for (Metric m : metrics) b.addMetric(m);
        byte[] bytes = new SparkplugBPayloadEncoder().getBytes(b.createPayload(), false);
        return new SparkplugBPayloadDecoder().buildFromByteArray(bytes, null);
    }

    private static Metric dbl(String name, double v) throws Exception {
        return new MetricBuilder(name, MetricDataType.Double, v).timestamp(null).createMetric();
    }

    private static Metric bdSeq() throws Exception {
        return new MetricBuilder("bdSeq", MetricDataType.Int64, 0L).timestamp(null).createMetric();
    }

    private List<Publication> nbirth(long ts, Metric... extra) throws Exception {
        Metric[] all = new Metric[extra.length + 1];
        all[0] = bdSeq();
        System.arraycopy(extra, 0, all, 1, extra.length);
        return core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(ts, 0L, all));
    }

    private List<Publication> on(String type, String device, long seq, Metric... metrics) throws Exception {
        return core.onMessage("spBv1.0/G1/" + type + "/E1" + (device == null ? "" : "/" + device), wire(5000, seq, metrics));
    }

    private static JsonNode last(List<Publication> ps, String topic) throws Exception {
        Publication hit = null;
        for (Publication p : ps) if (p.topic().equals(topic)) hit = p;
        assertNotNull(hit, "no publication on " + topic + " in " + ps);
        return hit.json().isEmpty() ? null : JSON.readTree(hit.json());
    }

    private static boolean cleared(List<Publication> ps, String topic) {
        return ps.stream().anyMatch(p -> p.topic().equals(topic) && p.json().isEmpty() && p.retained());
    }

    private static boolean none(List<Publication> ps, String topic) {
        return ps.stream().noneMatch(p -> p.topic().equals(topic));
    }

    @Test void scenario19_metricLeftOutOfANewDbirth_isMarkedStale_thenCleared() throws Exception {
        nbirth(1000);
        on("DBIRTH", "D1", 1, dbl("Temp", 20.0), dbl("Level", 3.0));
        nbirth(2000);
        List<Publication> out = on("DBIRTH", "D1", 1, dbl("Temp", 21.0));
        JsonNode l = last(out, LEVEL);
        assertEquals("STALE", l.get("state").asText());
        assertEquals("NOT_IN_BIRTH", l.get("staleReason").asText());
        assertEquals(3.0, l.get("value").asDouble());
        assertEquals("LIVE", last(out, D1_TEMP).get("state").asText());

        now[0] = VANISH - 1;
        assertTrue(none(core.tick(), LEVEL), "still waiting");
        now[0] = VANISH;
        List<Publication> t = core.tick();
        assertTrue(cleared(t, LEVEL), "empty retained message clears the topic");
        assertTrue(none(t, D1_TEMP));
        now[0] = 3 * VANISH;
        assertTrue(core.tick().isEmpty(), "cleared once");
    }

    @Test void scenario19_earlierGenerationMetricNotRefreshedInTime_isMarkedThenCleared() throws Exception {
        nbirth(1000);
        on("NDATA", null, 1, dbl("Rpm", 10), dbl("Temp", 20));
        nbirth(2000);   // Muninn-like: NBIRTH declares no values; NDATA brings them
        on("NDATA", null, 1, dbl("Rpm", 11));
        now[0] = VANISH - 1;
        assertTrue(core.tick().isEmpty());
        now[0] = VANISH;
        List<Publication> marked = core.tick();
        assertEquals("NOT_IN_BIRTH", last(marked, TEMP).get("staleReason").asText());
        assertTrue(none(marked, RPM), "Rpm was refreshed in the new generation");
        now[0] = 2 * VANISH;
        assertTrue(cleared(core.tick(), TEMP));
    }

    @Test void vanishedMetricThatComesBack_isNotCleared() throws Exception {
        nbirth(1000);
        on("NDATA", null, 1, dbl("Temp", 20));
        nbirth(2000);
        now[0] = VANISH;
        core.tick();
        JsonNode back = last(on("NDATA", null, 1, dbl("Temp", 22)), TEMP);
        assertEquals("LIVE", back.get("state").asText());
        now[0] = 5 * VANISH;
        assertTrue(core.tick().isEmpty(), "brought back before it was cleared");
    }

    @Test void deviceWithoutADbirthInTheNewGeneration_vanishes() throws Exception {
        nbirth(1000);
        on("DBIRTH", "D1", 1, dbl("Level", 3.0));
        nbirth(2000);
        on("NDATA", null, 1, dbl("Rpm", 1));
        now[0] = VANISH;
        assertEquals("NOT_IN_BIRTH", last(core.tick(), LEVEL).get("staleReason").asText());
    }

    @Test void nbirthDeclaringTheMetric_keepsIt() throws Exception {
        nbirth(1000, dbl("Temp", 20));
        nbirth(2000, dbl("Temp", 21));
        now[0] = 5 * VANISH;
        assertTrue(core.tick().isEmpty());
    }

    @Test void offlineEdge_keepsItsValues() throws Exception {
        nbirth(1000);
        on("NDATA", null, 1, dbl("Temp", 20));
        nbirth(2000);
        core.onMessage("spBv1.0/G1/NDEATH/E1", wire(3000, null, bdSeq()));
        now[0] = 5 * VANISH;
        assertTrue(core.tick().isEmpty(), "STALE (NDEATH) says why already; nothing is cleared while offline");
    }

    @Test void blockedEdge_keepsItsDigestMismatchValues() throws Exception {
        byte[] a = "{\"members\":[{\"name\":\"Temp\",\"type\":\"Double\"}]}".getBytes(StandardCharsets.UTF_8);
        String shaA = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(a));
        core = new JsonBridgeCore("G1", () -> now[0], 16, 500, VANISH, Map.of("E1", EdgeProfile.governed(Set.of(shaA), null, null)));
        Metric defA = new MetricBuilder("governed_definition", MetricDataType.Bytes, a).timestamp(null).createMetric();
        Metric defB = new MetricBuilder("governed_definition", MetricDataType.Bytes, "{}".getBytes(StandardCharsets.UTF_8)).timestamp(null).createMetric();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1000, 0L, defA, bdSeq()));
        Metric temp = new MetricBuilder("Temp", MetricDataType.Double, 20.0).properties(new org.eclipse.tahu.message.model.PropertySet.PropertySetBuilder()
                .addProperty("Quality", new org.eclipse.tahu.message.model.PropertyValue<>(org.eclipse.tahu.message.model.PropertyDataType.Int32, 192))
                .addProperty("ua_statuscode", new org.eclipse.tahu.message.model.PropertyValue<>(org.eclipse.tahu.message.model.PropertyDataType.UInt32, 0L))
                .createPropertySet()).timestamp(null).createMetric();
        assertEquals("LIVE", last(on("NDATA", null, 1, temp), TEMP).get("state").asText());
        assertEquals("DIGEST_MISMATCH", last(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, defB, bdSeq())), TEMP).get("staleReason").asText());
        now[0] = 5 * VANISH;
        assertTrue(core.tick().isEmpty(), "values stay STALE (DIGEST_MISMATCH)");
    }

    @Test void vanishMillisMustBePositive() {
        assertThrows(IllegalArgumentException.class, () -> new JsonBridgeCore("G1", () -> 0, 16, 500, 0, Map.of()));
    }
}
