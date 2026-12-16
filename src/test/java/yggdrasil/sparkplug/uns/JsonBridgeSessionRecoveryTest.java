package yggdrasil.sparkplug.uns;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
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
import org.eclipse.tahu.message.model.PropertyDataType;
import org.eclipse.tahu.message.model.PropertySet.PropertySetBuilder;
import org.eclipse.tahu.message.model.PropertyValue;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.eclipse.tahu.message.model.SparkplugBPayload.SparkplugBPayloadBuilder;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Session recovery on a governed edge, on the node path and on a device (the JSON bridge gate's phases 11-14):
 * values of a session that ended with NDEATH stay STALE through the reconnect and the new NBIRTH until a sample of
 * the new session arrives, and a late NDEATH with the earlier bdSeq leaves the new session's values alone.
 * Payloads go through the Tahu encoder and decoder; samples carry Quality, ua_statuscode and ua_server_timestamp as
 * Muninn sends them.
 */
class JsonBridgeSessionRecoveryTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final byte[] DEF = ("{\"templateRef\":\"Line1-Mixer\",\"version\":\"1.0.0\",\"members\":["
            + "{\"name\":\"Rpm\",\"type\":\"Double\"},{\"name\":\"Running\",\"type\":\"Boolean\"}]}").getBytes(StandardCharsets.UTF_8);
    private static final String EDGE = "recipe-edge";
    private static final String DEVICE = "synthetic-site:record-line-a";

    private long now = 1_000_000;
    private final JsonBridgeCore core = new JsonBridgeCore("Line1", () -> now, JsonBridgeCore.Settings.DEFAULTS,
            Map.of(EDGE, EdgeProfile.governed(Set.of(sha256(DEF)), "Line1-Mixer", "1.0.0")));
    private long seq;

    private static String sha256(byte[] b) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(b));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static SparkplugBPayload wire(SparkplugBPayloadBuilder b) throws Exception {
        byte[] bytes = new SparkplugBPayloadEncoder().getBytes(b.createPayload(), false);
        return new SparkplugBPayloadDecoder().buildFromByteArray(bytes, null);
    }

    private static Metric plain(String name, MetricDataType type, Object value) throws Exception {
        return new MetricBuilder(name, type, value).timestamp(null).createMetric();
    }

    private Metric sample(String name, MetricDataType type, Object value) throws Exception {
        return new MetricBuilder(name, type, value).timestamp(new Date(now - 50))
                .properties(new PropertySetBuilder()
                        .addProperty("Quality", new PropertyValue<>(PropertyDataType.Int32, 192))
                        .addProperty("ua_statuscode", new PropertyValue<>(PropertyDataType.UInt32, 0L))
                        .addProperty("ua_server_timestamp", new PropertyValue<>(PropertyDataType.UInt64, BigInteger.valueOf(now - 20)))
                        .createPropertySet())
                .createMetric();
    }

    private List<Publication> nbirth(long bdSeq, String device, double rpm) throws Exception {
        seq = 0;
        List<Publication> out = new ArrayList<>(core.onMessage("spBv1.0/Line1/NBIRTH/" + EDGE,
                wire(new SparkplugBPayloadBuilder().setTimestamp(new Date(now)).setSeq(0L)
                        .addMetric(plain("governed_definition", MetricDataType.Bytes, DEF))
                        .addMetric(plain("bdSeq", MetricDataType.Int64, bdSeq))
                        .addMetric(plain("Node Control/Rebirth", MetricDataType.Boolean, false)))));
        if (device != null) out.addAll(samples("DBIRTH", device, rpm));
        return out;
    }

    private List<Publication> samples(String type, String device, double rpm) throws Exception {
        now += 1000;
        String topic = "spBv1.0/Line1/" + type + "/" + EDGE + (device != null ? "/" + device : "");
        return core.onMessage(topic, wire(new SparkplugBPayloadBuilder().setTimestamp(new Date(now)).setSeq(++seq)
                .addMetric(sample("Rpm", MetricDataType.Double, rpm))
                .addMetric(sample("Running", MetricDataType.Boolean, true))));
    }

    private List<Publication> data(String device, double rpm) throws Exception {
        return samples(device == null ? "NDATA" : "DDATA", device, rpm);
    }

    private List<Publication> ndeath(long bdSeq) throws Exception {
        now += 100;
        return core.onMessage("spBv1.0/Line1/NDEATH/" + EDGE, wire(new SparkplugBPayloadBuilder().setTimestamp(new Date(now))
                .addMetric(plain("bdSeq", MetricDataType.Int64, bdSeq))));
    }

    private static String topic(String device, String member) {
        return "uns/v1/Line1/" + EDGE + "/" + (device == null ? JsonBridgeCore.NODE : device) + "/" + member;
    }

    private static List<JsonNode> on(List<Publication> ps, String topic) throws Exception {
        List<JsonNode> out = new ArrayList<>();
        for (Publication p : ps) if (p.topic().equals(topic)) out.add(JSON.readTree(p.json()));
        return out;
    }

    private static JsonNode status(List<Publication> ps) throws Exception {
        List<JsonNode> s = on(ps, "uns/v1/Line1/" + EDGE + "/_status/state");
        assertFalse(s.isEmpty(), "no _status in " + ps);
        return s.get(s.size() - 1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"node", "device"})
    void oldValuesStayStaleUntilTheNewSession_andALateNdeathLeavesItAlone(String path) throws Exception {
        String device = "device".equals(path) ? DEVICE : null;
        String rpm = topic(device, "Rpm"), running = topic(device, "Running");

        // session 1 (bdSeq 0): values LIVE
        nbirth(0, device, 100.0);
        List<Publication> live = data(device, 101.0);
        String gen1 = on(live, rpm).get(0).get("generation").asText();
        assertEquals("LIVE", on(live, rpm).get(0).get("state").asText());

        // NDEATH of session 1: status offline, values STALE (NDEATH) in generation 1
        List<Publication> death = ndeath(0);
        assertFalse(status(death).get("online").asBoolean());
        for (String t : List.of(rpm, running)) {
            JsonNode v = on(death, t).get(0);
            assertEquals("STALE", v.get("state").asText());
            assertEquals("NDEATH", v.get("staleReason").asText());
            assertEquals(gen1, v.get("generation").asText());
        }

        // reconnect and new NBIRTH (bdSeq 1): online again, new generation; the NBIRTH itself carries no sample,
        // so on the node path nothing republishes the old values LIVE before the first NDATA
        now += 3000;
        List<Publication> birth = core.onMessage("spBv1.0/Line1/NBIRTH/" + EDGE,
                wire(new SparkplugBPayloadBuilder().setTimestamp(new Date(now)).setSeq(0L)
                        .addMetric(plain("governed_definition", MetricDataType.Bytes, DEF))
                        .addMetric(plain("bdSeq", MetricDataType.Int64, 1L))
                        .addMetric(plain("Node Control/Rebirth", MetricDataType.Boolean, false))));
        seq = 0;
        JsonNode s2 = status(birth);
        String gen2 = s2.get("generation").asText();
        assertTrue(s2.get("online").asBoolean());
        assertEquals(1, s2.get("bdSeq").asLong());
        assertNotEquals(gen1, gen2);
        assertTrue(on(birth, rpm).isEmpty() && on(birth, running).isEmpty(), "no value republished by the NBIRTH: " + birth);
        if (device == null) {
            assertTrue(core.tick().stream().noneMatch(p -> p.topic().equals(rpm) || p.topic().equals(running)),
                    "a tick before the first sample republishes nothing");
        }

        // first sample of session 2 (DBIRTH on a device, NDATA on the node): LIVE in generation 2
        List<Publication> fresh = device != null ? samples("DBIRTH", device, 200.0) : data(null, 200.0);
        for (String t : List.of(rpm, running)) {
            JsonNode v = on(fresh, t).get(0);
            assertEquals("LIVE", v.get("state").asText());
            assertEquals(gen2, v.get("generation").asText());
        }
        assertEquals(200.0, on(fresh, rpm).get(0).get("value").asDouble());

        // late NDEATH of session 1 (bdSeq 0): ignored, nothing published
        assertTrue(ndeath(0).isEmpty(), "a late NDEATH of bdSeq 0 must publish nothing");

        // session 2 goes on: LIVE values, status online with bdSeq 1
        List<Publication> after = data(device, 201.0);
        JsonNode v = on(after, rpm).get(0);
        assertEquals("LIVE", v.get("state").asText());
        assertEquals(gen2, v.get("generation").asText());
        assertEquals(201.0, v.get("value").asDouble());
        now += 2000;
        for (Publication p : core.tick()) {
            if (p.topic().endsWith("/_status/state")) {
                JsonNode st = JSON.readTree(p.json());
                assertTrue(st.get("online").asBoolean(), st.toString());
                assertEquals(1, st.get("bdSeq").asLong());
            }
            assertFalse(p.json().contains("\"STALE\""), "nothing goes STALE after the late NDEATH: " + p);
        }
    }
}
