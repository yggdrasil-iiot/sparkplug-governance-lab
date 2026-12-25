package yggdrasil.sparkplug.uns;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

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
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Muninn's joining results (docs/contracts/upstream/q-wire-event-v2.md, a draft): the bridge publishes nothing of
 * such a device (E19), because the last result is not a current value. The payloads are built here from the shared
 * cases with this file's own code and go through the Tahu encoder and decoder as on the wire.
 */
class JsonBridgeJoiningTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Path UPSTREAM = Path.of("docs/contracts/upstream");
    private static final String CERT = JsonBridgeCore.CERTIFICATES;
    private static final String TOOL = "uns/v1/G1/E1/tool/";

    private static final Map<String, MetricDataType> TYPES = Map.of("Int32", MetricDataType.Int32, "Int64", MetricDataType.Int64,
            "UInt32", MetricDataType.UInt32, "UInt64", MetricDataType.UInt64, "Double", MetricDataType.Double,
            "Boolean", MetricDataType.Boolean, "String", MetricDataType.String);

    private final JsonNode cases = JSON.readTree(UPSTREAM.resolve("q-wire-event-v2-cases.json").toFile());
    private long now = 10_000;
    private JsonBridgeCore core = core(JsonBridgeCore.Settings.DEFAULTS, Map.of());

    JsonBridgeJoiningTest() throws Exception { }

    // ---- helpers -------------------------------------------------------------------------------

    private JsonBridgeCore core(JsonBridgeCore.Settings settings, Map<String, EdgeProfile> profiles) {
        return new JsonBridgeCore("G1", () -> now, settings, profiles);
    }

    private static SparkplugBPayload wire(long seq, long ts, List<Metric> metrics) throws Exception {
        SparkplugBPayloadBuilder b = new SparkplugBPayloadBuilder().setTimestamp(new Date(ts)).setSeq(seq);
        metrics.forEach(b::addMetric);
        return new SparkplugBPayloadDecoder().buildFromByteArray(new SparkplugBPayloadEncoder().getBytes(b.createPayload(), false), null);
    }

    private static Object value(String type, JsonNode v) {
        switch (type) {
            case "Int32": return v.intValue();
            case "Int64": case "UInt32": return v.longValue();
            case "UInt64": return new BigInteger(v.asText());
            case "Double": return v.doubleValue();
            case "Boolean": return v.booleanValue();
            default: return v.asText();
        }
    }

    /** The metrics of a shared case. */
    private static List<Metric> metrics(JsonNode message) throws Exception {
        List<Metric> out = new ArrayList<>();
        for (JsonNode m : message) {
            String type = m.get("type").asText();
            PropertySetBuilder props = new PropertySetBuilder();
            for (Map.Entry<String, JsonNode> p : m.path("properties").properties()) {
                String t = p.getValue().get("type").asText();
                props.addProperty(p.getKey(), new PropertyValue<>(PropertyDataType.fromInteger(TYPES.get(t).toIntValue()),
                        value(t, p.getValue().get("value"))));
            }
            out.add(new MetricBuilder(m.get("name").asText(), TYPES.get(type), m.hasNonNull("value") ? value(type, m.get("value")) : null)
                    .timestamp(m.has("timestamp") ? new Date(m.get("timestamp").asLong()) : null)
                    .isHistorical(m.path("is_historical").asBoolean() ? true : null)
                    .properties(props.createPropertySet())
                    .createMetric());
        }
        return out;
    }

    private List<Metric> message(String id) throws Exception {
        for (JsonNode m : cases.get("messages")) if (id.equals(m.get("id").asText())) return metrics(m.get("metrics"));
        throw new IllegalArgumentException(id);
    }

    private static List<Metric> plain(String name, double value) throws Exception {
        return List.of(new MetricBuilder(name, MetricDataType.Double, value).timestamp(null).createMetric());
    }

    private SparkplugBPayload nbirth(long ts) throws Exception {
        return wire(0, ts, List.of(
                new MetricBuilder("governed_definition", MetricDataType.Bytes,
                        cases.get("governed_definition").asText().getBytes(StandardCharsets.UTF_8)).createMetric(),
                new MetricBuilder("bdSeq", MetricDataType.Int64, 0L).createMetric()));
    }

    private List<Publication> send(String type, long seq, List<Metric> metrics) throws Exception {
        return core.onMessage("spBv1.0/G1/" + type + "/E1/tool", wire(seq, 1000 + seq, metrics));
    }

    /** NBIRTH and the DBIRTH of the shared cases. */
    private void born() throws Exception {
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirth(1000));
        assertEquals(List.of(), send("DBIRTH", 1, metrics(cases.get("dbirth"))));
    }

    private static List<Publication> values(List<Publication> ps) {
        return ps.stream().filter(p -> !p.topic().contains("/_status/")).toList();
    }

    // ---- nothing is published ------------------------------------------------------------------

    @Test void theCasesBelongToThePinnedContract() throws Exception {
        for (JsonNode c : JSON.readTree(UPSTREAM.resolve("pins.json").toFile()).get("contracts")) {
            if ("q-wire-event-v2".equals(c.get("name").asText())) {
                assertEquals(c.get("sha256"), cases.get("contract_sha256"));
                return;
            }
        }
        fail("q-wire-event-v2 is not pinned");
    }

    @Test void noMessageOfTheSharedCasesIsPublished_andEachTakesItsSeq() throws Exception {
        born();
        long seq = 2;
        for (JsonNode m : cases.get("messages")) {
            assertEquals(List.of(), send("DDATA", seq++, metrics(m.get("metrics"))), m.get("id").asText());
        }
        assertEquals(80, seq);
        // another device continues the seq: a message above that was not counted would leave a gap here
        assertEquals("uns/v1/G1/E1/mixer/Temp",
                core.onMessage("spBv1.0/G1/DDATA/E1/mixer", wire(seq, 2000, plain("Temp", 1.0))).get(0).topic());
    }

    @Test void aMessageWithoutRecordKindAfterSuchABirthIsNotPublished() throws Exception {
        born();
        assertEquals(List.of(), send("DDATA", 2, plain("Torque", 12.0)));
    }

    @Test void aGovernedEdgeCountsNoRejectedSample() throws Exception {
        String sha = cases.get("definition_sha256").asText();
        core = core(JsonBridgeCore.Settings.DEFAULTS, Map.of("E1", EdgeProfile.governed(java.util.Set.of(sha), null, null)));
        born();
        assertEquals(List.of(), send("DDATA", 2, message("result-complete")));
    }

    @Test void aBlockedEdgeSendsNothingToTheQuarantineTopic() throws Exception {
        core = core(JsonBridgeCore.Settings.DEFAULTS.withQuarantine(true), Map.of("E1", EdgeProfile.governed(java.util.Set.of("00".repeat(32)), null, null)));
        born();
        assertEquals(List.of(), send("DDATA", 2, message("result-complete")));
    }

    // ---- earlier values of the device ----------------------------------------------------------

    @Test void aResultFromADeviceWhoseBirthDidNotSaySoWithdrawsItsValues() throws Exception {
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirth(1000));
        send("DBIRTH", 1, plain("Torque", 1.0));
        core.onMessage("spBv1.0/G1/DBIRTH/E1/mixer", wire(2, 1002, plain("Temp", 1.0)));
        List<Publication> out = send("DDATA", 3, message("result-complete"));
        assertEquals(List.of(TOOL + "Torque"), out.stream().map(Publication::topic).toList());
        assertEquals("NOT_IN_BIRTH", JSON.readTree(out.get(0).json()).get("staleReason").asText());
        assertEquals(List.of(), send("DDATA", 4, plain("Torque", 2.0)));
        now += JsonBridgeCore.DEFAULT_VANISH_MILLIS;
        assertEquals(List.of(Publication.clear(TOOL + "Torque")), core.tick());
    }

    @Test void aBirthWithoutRecordKindMakesItADeviceWithCurrentValuesAgain() throws Exception {
        born();
        assertEquals(TOOL + "Torque", send("DBIRTH", 2, plain("Torque", 1.0)).get(0).topic());
        assertEquals(TOOL + "Torque", send("DDATA", 3, plain("Torque", 2.0)).get(0).topic());
    }

    // ---- bridge restart ------------------------------------------------------------------------

    /** The bridge starts after the births and learns the device from its certificate DBIRTH, in either order. */
    @Test void afterARestartTheCertificateBirthMarksTheDevice() throws Exception {
        for (boolean nbirthFirst : new boolean[] {true, false}) {
            core = core(JsonBridgeCore.Settings.DEFAULTS, Map.of());
            Map<String, String> retained = new HashMap<>();   // an earlier bridge that did not know the contract left this value
            retained.put(TOOL + "Torque", "{\"v\":1,\"value\":12.0,\"datatype\":\"Double\",\"state\":\"LIVE\",\"generation\":\"E1@1000\"}");
            retained.put(core.statusTopic("E1"), "{\"v\":1,\"online\":true,\"generation\":\"E1@1000\",\"bdSeq\":0}");
            core.restore(retained);
            SparkplugBPayload dbirth = wire(1, 1001, metrics(cases.get("dbirth")));
            if (!nbirthFirst) core.onMessage(CERT + "spBv1.0/G1/DBIRTH/E1/tool", dbirth);
            core.onMessage(CERT + "spBv1.0/G1/NBIRTH/E1", nbirth(1000));
            if (nbirthFirst) core.onMessage(CERT + "spBv1.0/G1/DBIRTH/E1/tool", dbirth);
            List<Publication> out = values(send("DDATA", 40, plain("Torque", 13.0)));
            assertEquals(1, out.size());
            JsonNode n = JSON.readTree(out.get(0).json());
            assertEquals(List.of("STALE", "NOT_IN_BIRTH", "12.0"),
                    List.of(n.get("state").asText(), n.get("staleReason").asText(), n.get("value").asText()));
            now += JsonBridgeCore.DEFAULT_VANISH_MILLIS;
            assertTrue(core.tick().contains(Publication.clear(TOOL + "Torque")));
            assertEquals(List.of(), send("DDATA", 41, message("result-complete")));
        }
    }

    @Test void aNewerSessionFoundInTheCertificatesForgetsTheMark() throws Exception {
        born();
        core.reconnected();
        core.onMessage(CERT + "spBv1.0/G1/NBIRTH/E1", nbirth(5000));
        assertEquals(TOOL + "Torque", values(send("DDATA", 7, plain("Torque", 2.0))).get(0).topic());
    }
}
