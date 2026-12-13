package yggdrasil.sparkplug.uns;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Date;
import java.util.HexFormat;
import java.util.List;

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
 * Scenarios of docs/uns-json-bridge-contract.md §8 that the first slice covers (numbers in the test names),
 * plus the slice's own rules. Every payload goes through the Tahu encoder and decoder, as on the wire.
 */
class JsonBridgeCoreTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String G = "G1";
    private final JsonBridgeCore core = new JsonBridgeCore(G);

    // ---- helpers -------------------------------------------------------------------------------

    private static SparkplugBPayload wire(Long seq, long ts, Metric... metrics) throws Exception {
        SparkplugBPayloadBuilder b = new SparkplugBPayloadBuilder().setTimestamp(new Date(ts));
        if (seq != null) b.setSeq(seq);
        for (Metric m : metrics) b.addMetric(m);
        byte[] bytes = new SparkplugBPayloadEncoder().getBytes(b.createPayload(), false);
        return new SparkplugBPayloadDecoder().buildFromByteArray(bytes, null);
    }

    /** No source timestamp on the wire, as Muninn sends it (Tahu's MetricBuilder would otherwise stamp the build time). */
    private static Metric metric(String name, MetricDataType type, Object value) throws Exception {
        return new MetricBuilder(name, type, value).timestamp(null).createMetric();
    }

    private static Metric nbirthDefinition(byte[] def) throws Exception {
        return metric("governed_definition", MetricDataType.Bytes, def);
    }

    private List<Publication> nbirth(String edge, long bdSeq, long ts, Metric... extra) throws Exception {
        Metric[] all = new Metric[extra.length + 3];
        all[0] = nbirthDefinition("def".getBytes(StandardCharsets.UTF_8));
        all[1] = metric("bdSeq", MetricDataType.Int64, bdSeq);
        all[2] = metric("Node Control/Rebirth", MetricDataType.Boolean, false);
        System.arraycopy(extra, 0, all, 3, extra.length);
        return core.onMessage("spBv1.0/" + G + "/NBIRTH/" + edge, wire(0L, ts, all));
    }

    private static JsonNode json(Publication p) throws Exception {
        return JSON.readTree(p.json());
    }

    private static Publication only(List<Publication> ps, String topic) {
        List<Publication> hits = ps.stream().filter(p -> p.topic().equals(topic)).toList();
        assertEquals(1, hits.size(), "publications on " + topic + " in " + ps);
        return hits.get(0);
    }

    // ---- topics and value messages -----------------------------------------------------------

    @Test void scenario1_sameMetricOnTwoDevices_goesToDistinctTopics() throws Exception {
        nbirth("E1", 0, 1000);
        List<Publication> a = core.onMessage("spBv1.0/G1/DBIRTH/E1/site:lineA", wire(1L, 1001, metric("Temp", MetricDataType.Double, 20.5)));
        List<Publication> b = core.onMessage("spBv1.0/G1/DBIRTH/E1/site:lineB", wire(2L, 1002, metric("Temp", MetricDataType.Double, 30.5)));
        assertEquals(20.5, json(only(a, "uns/v1/G1/E1/site:lineA/Temp")).get("value").asDouble());
        assertEquals(30.5, json(only(b, "uns/v1/G1/E1/site:lineB/Temp")).get("value").asDouble());
    }

    @Test void nodeLevelMetrics_useTheNodeDevice_andEverythingIsRetainedQos1() throws Exception {
        nbirth("E1", 0, 1000);
        List<Publication> out = core.onMessage("spBv1.0/G1/NDATA/E1", wire(1L, 1001, metric("Rpm", MetricDataType.Int32, 1500)));
        Publication p = only(out, "uns/v1/G1/E1/_node/Rpm");
        assertTrue(p.retained());
        assertEquals(1, p.qos());
        JsonNode n = json(p);
        assertEquals(1, n.get("v").asInt());
        assertEquals(1500, n.get("value").asInt());
        assertEquals("Int32", n.get("datatype").asText());
        assertEquals("LIVE", n.get("state").asText());
        assertEquals("E1@1000", n.get("generation").asText());
        assertEquals(1, n.get("seq").asInt());
    }

    @Test void sampleMetadata_isPassedThroughUnchanged() throws Exception {
        nbirth("E1", 0, 1000);
        Metric m = new MetricBuilder("Temp", MetricDataType.Double, 21.0)
                .timestamp(new Date(900))
                .properties(new PropertySetBuilder()
                        .addProperty("Quality", new PropertyValue<>(PropertyDataType.Int32, 192))
                        .addProperty("ua_statuscode", new PropertyValue<>(PropertyDataType.UInt32, 0x40920000L))
                        .addProperty("ua_server_timestamp", new PropertyValue<>(PropertyDataType.UInt64, BigInteger.valueOf(950)))
                        .createPropertySet())
                .createMetric();
        JsonNode n = json(only(core.onMessage("spBv1.0/G1/NDATA/E1", wire(1L, 1001, m)), "uns/v1/G1/E1/_node/Temp"));
        assertEquals(900, n.get("sourceTime").asLong());
        assertEquals(950, n.get("serverTime").asLong());
        assertEquals(192, n.get("quality").asInt());
        assertEquals(0x40920000L, n.get("uaStatusCode").asLong());   // Uncertain code under Quality 192 stays visible
    }

    @Test void scenario4_noSourceTimestamp_isOmittedNotFilled() throws Exception {
        nbirth("E1", 0, 1000);
        JsonNode n = json(only(core.onMessage("spBv1.0/G1/NDATA/E1", wire(1L, 1001, metric("Temp", MetricDataType.Double, 21.0))),
                "uns/v1/G1/E1/_node/Temp"));
        assertFalse(n.has("sourceTime"), n.toString());
        assertFalse(n.has("serverTime"));
        assertFalse(n.has("quality"), "generic profile: missing Quality is omitted, never synthesized");
    }

    @Test void controlAndDefinitionMetrics_areNotPublished_butTheDigestIsReported() throws Exception {
        byte[] def = "governed-definition-bytes".getBytes(StandardCharsets.UTF_8);
        List<Publication> out = core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(0L, 1000,
                nbirthDefinition(def), metric("bdSeq", MetricDataType.Int64, 0L),
                metric("Node Control/Rebirth", MetricDataType.Boolean, false)));
        assertEquals(List.of("uns/v1/G1/E1/_status/state"), out.stream().map(Publication::topic).toList());
        String sha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(def));
        JsonNode s = json(out.get(0));
        assertEquals("generic", s.get("profile").asText());
        assertEquals(sha, s.at("/definition/observedSha256").asText());
        assertEquals("UNCONFIGURED", s.at("/definition/result").asText());
        JsonNode v = json(only(core.onMessage("spBv1.0/G1/NDATA/E1", wire(1L, 1001, metric("Rpm", MetricDataType.Int32, 1))),
                "uns/v1/G1/E1/_node/Rpm"));
        assertEquals(sha, v.get("definitionSha256").asText());
    }

    @Test void birthWithoutDefinition_reportsMissing() throws Exception {
        List<Publication> out = core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(0L, 1000, metric("bdSeq", MetricDataType.Int64, 0L)));
        assertEquals("MISSING", json(out.get(0)).at("/definition/result").asText());
    }

    @Test void aliasOnlyData_isResolvedFromTheBirth() throws Exception {
        nbirth("E1", 0, 1000, new MetricBuilder("Temperature", MetricDataType.Double, 20.0).alias(1L).timestamp(null).createMetric());
        Metric aliasOnly = new MetricBuilder(1L, MetricDataType.Double, 21.5).timestamp(null).createMetric();
        JsonNode n = json(only(core.onMessage("spBv1.0/G1/NDATA/E1", wire(1L, 1001, aliasOnly)), "uns/v1/G1/E1/_node/Temperature"));
        assertEquals(21.5, n.get("value").asDouble());
    }

    @Test void historicalBytesAndInvalidNames_areNotPublished_nullIsNull() throws Exception {
        nbirth("E1", 0, 1000);
        List<Publication> out = core.onMessage("spBv1.0/G1/NDATA/E1", wire(1L, 1001,
                new MetricBuilder("Old", MetricDataType.Double, 1.0).isHistorical(true).timestamp(null).createMetric(),
                metric("Blob", MetricDataType.Bytes, new byte[] {1, 2}),
                metric("Bad+Name", MetricDataType.Int32, 1),
                metric("Empty", MetricDataType.Double, null)));
        assertEquals(List.of("uns/v1/G1/E1/_node/Empty"), out.stream().map(Publication::topic).toList());
        assertTrue(json(out.get(0)).get("value").isNull());
    }

    @Test void scenario21_int64Boundary_nanAndSpecialStrings() throws Exception {
        nbirth("E1", 0, 1000);
        List<Publication> out = core.onMessage("spBv1.0/G1/NDATA/E1", wire(1L, 1001,
                metric("Big", MetricDataType.Int64, (1L << 53) + 1),
                metric("Safe", MetricDataType.Int64, 1L << 53),
                metric("NotANumber", MetricDataType.Double, Double.NaN),
                metric("Text", MetricDataType.String, "a\"b\\c\nd\u0001")));
        assertEquals("9007199254740993", json(only(out, "uns/v1/G1/E1/_node/Big")).get("value").asText());
        assertTrue(json(only(out, "uns/v1/G1/E1/_node/Safe")).get("value").isNumber());
        assertEquals("NaN", json(only(out, "uns/v1/G1/E1/_node/NotANumber")).get("value").asText());
        assertEquals("a\"b\\c\nd\u0001", json(only(out, "uns/v1/G1/E1/_node/Text")).get("value").asText());
    }

    // ---- sessions ------------------------------------------------------------------------------

    @Test void scenario5_ndeath_marksStatusOfflineFirst_thenValuesStaleWithLastValue() throws Exception {
        nbirth("E1", 3, 1000);
        core.onMessage("spBv1.0/G1/NDATA/E1", wire(1L, 1001, metric("Rpm", MetricDataType.Int32, 1500)));
        List<Publication> out = core.onMessage("spBv1.0/G1/NDEATH/E1", wire(null, 2000, metric("bdSeq", MetricDataType.Int64, 3L)));
        assertEquals("uns/v1/G1/E1/_status/state", out.get(0).topic(), "_status goes first");
        JsonNode s = json(out.get(0));
        assertFalse(s.get("online").asBoolean());
        assertFalse(s.get("ready").asBoolean());
        JsonNode v = json(only(out, "uns/v1/G1/E1/_node/Rpm"));
        assertEquals("STALE", v.get("state").asText());
        assertEquals("NDEATH", v.get("staleReason").asText());
        assertEquals(1500, v.get("value").asInt());
        assertFalse(v.has("seq"), "a STALE republication was not carried by any DATA");
    }

    @Test void scenario6_dataAfterNdeath_isRejectedUntilTheNextBirth() throws Exception {
        nbirth("E1", 0, 1000);
        core.onMessage("spBv1.0/G1/NDEATH/E1", wire(null, 2000, metric("bdSeq", MetricDataType.Int64, 0L)));
        List<Publication> rejected = core.onMessage("spBv1.0/G1/NDATA/E1", wire(1L, 2001, metric("Rpm", MetricDataType.Int32, 1)));
        assertTrue(rejected.stream().allMatch(p -> p.topic().endsWith("/_status/state")), "no value published: " + rejected);
        nbirth("E1", 1, 3000);
        assertFalse(core.onMessage("spBv1.0/G1/NDATA/E1", wire(1L, 3001, metric("Rpm", MetricDataType.Int32, 2))).isEmpty());
    }

    @Test void dataBeforeAnyBirth_isRejected() throws Exception {
        List<Publication> out = core.onMessage("spBv1.0/G1/NDATA/E1", wire(5L, 1000, metric("Rpm", MetricDataType.Int32, 1)));
        JsonNode st = json(only(out, "uns/v1/G1/E1/_status/state"));
        assertEquals(1, out.size(), "only the status reports it, no value is published");
        assertTrue(st.get("online").isNull(), "the bridge has seen no birth: online unconfirmed");
        assertEquals(1, st.get("counters").get("dataWithoutBirth").asInt());
    }

    @Test void lateWillOfAnEarlierSession_isIgnored() throws Exception {
        nbirth("E1", 4, 1000);
        assertTrue(core.onMessage("spBv1.0/G1/NDEATH/E1", wire(null, 1500, metric("bdSeq", MetricDataType.Int64, 3L))).isEmpty());
        assertFalse(core.onMessage("spBv1.0/G1/NDATA/E1", wire(1L, 1501, metric("Rpm", MetricDataType.Int32, 1))).isEmpty());
    }

    @Test void scenario14_restartRepeatingBdSeq0_opensANewGeneration() throws Exception {
        String first = json(nbirth("E1", 0, 1000).get(0)).get("generation").asText();
        String second = json(nbirth("E1", 0, 5000).get(0)).get("generation").asText();
        assertNotEquals(first, second);
    }

    @Test void scenario20_ddeath_staleOnlyThatDevice_andRejectsItsDataUntilDbirth() throws Exception {
        nbirth("E1", 0, 1000);
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(1L, 1001, metric("Temp", MetricDataType.Double, 1.0)));
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D2", wire(2L, 1002, metric("Temp", MetricDataType.Double, 2.0)));
        List<Publication> out = core.onMessage("spBv1.0/G1/DDEATH/E1/D1", wire(3L, 1003));
        assertEquals(List.of("uns/v1/G1/E1/D1/Temp"), out.stream().map(Publication::topic).toList());
        assertEquals("DDEATH", json(out.get(0)).get("staleReason").asText());
        assertTrue(core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(4L, 1004, metric("Temp", MetricDataType.Double, 3.0))).isEmpty());
        assertFalse(core.onMessage("spBv1.0/G1/DDATA/E1/D2", wire(5L, 1005, metric("Temp", MetricDataType.Double, 4.0))).isEmpty());
        assertFalse(core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(6L, 1006, metric("Temp", MetricDataType.Double, 5.0))).isEmpty());
    }

    @Test void otherGroups_commandsAndReservedDevices_areIgnored() throws Exception {
        nbirth("E1", 0, 1000);
        assertTrue(core.onMessage("spBv1.0/G2/NDATA/E1", wire(1L, 1001, metric("Rpm", MetricDataType.Int32, 1))).isEmpty());
        assertTrue(core.onMessage("spBv1.0/G1/NCMD/E1", wire(null, 1001, metric("Node Control/Rebirth", MetricDataType.Boolean, true))).isEmpty());
        assertTrue(core.onMessage("spBv1.0/G1/DBIRTH/E1/_status", wire(1L, 1001, metric("Temp", MetricDataType.Double, 1.0))).isEmpty());
    }

    // ---- bridge status (scenario 13: the MQTT client sets the offline message as its Will) ---------------

    @Test void scenario13_bridgeStatusTopicAndWillPayload() throws Exception {
        assertEquals("uns/v1/_bridge/b1", JsonBridgeCore.bridgeStatusTopic("b1"));
        assertFalse(JSON.readTree(JsonBridgeCore.bridgeStatusJson(false)).get("online").asBoolean());
        assertTrue(JSON.readTree(JsonBridgeCore.bridgeStatusJson(true)).get("online").asBoolean());
    }
}
