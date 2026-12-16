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
 * Consumer side of Muninn's Q-wire v1 contract (docs/contracts/upstream/q-wire.md, pinned in pins.json): an
 * explicit missing reading is a metric with is_null and a String property missing_reason (W1, W2). The bridge
 * writes value null and missing_reason next to it, never a normal value for it. The payloads are built here from
 * the contract text, not taken from Muninn, and go through the Tahu encoder and decoder as on the wire.
 */
class JsonBridgeQWireTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    /** The missing reasons table of Q-wire v1. */
    private static final List<String> REASONS = List.of("read-failed", "read-timeout", "status-absent", "value-absent", "type-mismatch");
    private static final byte[] DEF = "def".getBytes(StandardCharsets.UTF_8);
    private final JsonBridgeCore core = new JsonBridgeCore("G1");

    // ---- helpers -------------------------------------------------------------------------------

    private static SparkplugBPayload wire(Long seq, long ts, Metric... metrics) throws Exception {
        SparkplugBPayloadBuilder b = new SparkplugBPayloadBuilder().setTimestamp(new Date(ts));
        if (seq != null) b.setSeq(seq);
        for (Metric m : metrics) b.addMetric(m);
        byte[] bytes = new SparkplugBPayloadEncoder().getBytes(b.createPayload(), false);
        return new SparkplugBPayloadDecoder().buildFromByteArray(bytes, null);
    }

    private static Metric metric(String name, MetricDataType type, Object value) throws Exception {
        return new MetricBuilder(name, type, value).timestamp(null).createMetric();
    }

    /** W1 and W2: declared name and type, is_null, no value, property missing_reason; nothing else (W3). */
    private static Metric missing(String name, MetricDataType type, String reason) throws Exception {
        Metric m = new MetricBuilder(name, type, null).timestamp(null)
                .properties(new PropertySetBuilder()
                        .addProperty("missing_reason", new PropertyValue<>(PropertyDataType.String, reason))
                        .createPropertySet())
                .createMetric();
        assertTrue(m.getIsNull(), "test payload must carry is_null");
        return m;
    }

    private void nbirth(Metric... extra) throws Exception {
        Metric[] all = new Metric[extra.length + 2];
        all[0] = metric("governed_definition", MetricDataType.Bytes, DEF);
        all[1] = metric("bdSeq", MetricDataType.Int64, 0L);
        System.arraycopy(extra, 0, all, 2, extra.length);
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(0L, 1000, all));
    }

    private static String sha() throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(DEF));
    }

    private static Publication only(List<Publication> ps, String topic) {
        List<Publication> hits = ps.stream().filter(p -> p.topic().equals(topic)).toList();
        assertEquals(1, hits.size(), "publications on " + topic + " in " + ps);
        return hits.get(0);
    }

    private static JsonNode json(Publication p) throws Exception {
        return JSON.readTree(p.json());
    }

    // ---- missing metrics -----------------------------------------------------------------------

    @Test void everyContractReason_onNdata_isWrittenNextToANullValue() throws Exception {
        nbirth();
        long seq = 1;
        for (String reason : REASONS) {
            Publication p = only(core.onMessage("spBv1.0/G1/NDATA/E1", wire(seq, 1000 + seq, missing("Temp", MetricDataType.Double, reason))),
                    "uns/v1/G1/E1/_node/Temp");
            assertEquals("{\"v\":1,\"value\":null,\"missing_reason\":\"" + reason + "\",\"datatype\":\"Double\",\"state\":\"LIVE\","
                    + "\"generation\":\"E1@1000\",\"seq\":" + seq + ",\"definitionSha256\":\"" + sha() + "\"}", p.json());
            seq++;
        }
    }

    @Test void badReadWithoutValue_keepsStatusAndTimes_w4() throws Exception {
        nbirth();
        Metric m = new MetricBuilder("Running", MetricDataType.Boolean, null)
                .timestamp(new Date(900))
                .properties(new PropertySetBuilder()
                        .addProperty("missing_reason", new PropertyValue<>(PropertyDataType.String, "value-absent"))
                        .addProperty("Quality", new PropertyValue<>(PropertyDataType.Int32, 0))
                        .addProperty("ua_statuscode", new PropertyValue<>(PropertyDataType.UInt32, 0x80000000L))
                        .addProperty("ua_server_timestamp", new PropertyValue<>(PropertyDataType.UInt64, BigInteger.valueOf(950)))
                        .createPropertySet())
                .createMetric();
        Publication p = only(core.onMessage("spBv1.0/G1/NDATA/E1", wire(1L, 1001, m)), "uns/v1/G1/E1/_node/Running");
        assertEquals("{\"v\":1,\"value\":null,\"missing_reason\":\"value-absent\",\"datatype\":\"Boolean\",\"sourceTime\":900,"
                + "\"serverTime\":950,\"quality\":0,\"uaStatusCode\":2147483648,\"state\":\"LIVE\",\"generation\":\"E1@1000\","
                + "\"seq\":1,\"definitionSha256\":\"" + sha() + "\"}", p.json());
    }

    @Test void unknownReason_isStillMissing_andTheRawStringIsKept() throws Exception {
        nbirth();
        JsonNode n = json(only(core.onMessage("spBv1.0/G1/NDATA/E1", wire(1L, 1001, missing("Temp", MetricDataType.Double, "Probe Lost/2"))),
                "uns/v1/G1/E1/_node/Temp"));
        assertTrue(n.get("value").isNull());
        assertEquals("Probe Lost/2", n.get("missing_reason").asText());
    }

    @Test void nullWithoutReason_isNullWithoutMissingReason_asInV0() throws Exception {
        nbirth();
        Publication p = only(core.onMessage("spBv1.0/G1/NDATA/E1", wire(1L, 1001, metric("Temp", MetricDataType.Double, null))),
                "uns/v1/G1/E1/_node/Temp");
        assertEquals("{\"v\":1,\"value\":null,\"datatype\":\"Double\",\"state\":\"LIVE\",\"generation\":\"E1@1000\",\"seq\":1,"
                + "\"definitionSha256\":\"" + sha() + "\"}", p.json());
    }

    @Test void reasonOnAMetricWithAValue_failsClosed_noValueIsWritten() throws Exception {
        nbirth();
        Metric m = new MetricBuilder("Temp", MetricDataType.Double, 21.5).timestamp(null)
                .properties(new PropertySetBuilder()
                        .addProperty("missing_reason", new PropertyValue<>(PropertyDataType.String, "read-timeout"))
                        .createPropertySet())
                .createMetric();
        assertFalse(m.getIsNull());
        JsonNode n = json(only(core.onMessage("spBv1.0/G1/NDATA/E1", wire(1L, 1001, m)), "uns/v1/G1/E1/_node/Temp"));
        assertTrue(n.get("value").isNull(), "a W2 violation must not reach consumers as a normal value: " + n);
        assertEquals("read-timeout", n.get("missing_reason").asText());
    }

    // ---- normal and Bad-with-value metrics: output unchanged -----------------------------------

    @Test void normalMetric_hasNoMissingReason_andTheSameBytesAsBefore() throws Exception {
        nbirth();
        Metric m = new MetricBuilder("Temp", MetricDataType.Double, 21.0)
                .timestamp(new Date(900))
                .properties(new PropertySetBuilder()
                        .addProperty("Quality", new PropertyValue<>(PropertyDataType.Int32, 192))
                        .addProperty("ua_statuscode", new PropertyValue<>(PropertyDataType.UInt32, 0L))
                        .addProperty("ua_server_timestamp", new PropertyValue<>(PropertyDataType.UInt64, BigInteger.valueOf(950)))
                        .createPropertySet())
                .createMetric();
        Publication p = only(core.onMessage("spBv1.0/G1/NDATA/E1", wire(1L, 1001, m)), "uns/v1/G1/E1/_node/Temp");
        assertEquals("{\"v\":1,\"value\":21.0,\"datatype\":\"Double\",\"sourceTime\":900,\"serverTime\":950,\"quality\":192,"
                + "\"uaStatusCode\":0,\"state\":\"LIVE\",\"generation\":\"E1@1000\",\"seq\":1,\"definitionSha256\":\"" + sha() + "\"}", p.json());
    }

    @Test void badWithValue_keepsItsValue_andHasNoMissingReason() throws Exception {
        nbirth();
        Metric m = new MetricBuilder("Temp", MetricDataType.Double, 7.5)
                .timestamp(new Date(900))
                .properties(new PropertySetBuilder()
                        .addProperty("Quality", new PropertyValue<>(PropertyDataType.Int32, 0))
                        .addProperty("ua_statuscode", new PropertyValue<>(PropertyDataType.UInt32, 0x80000000L))
                        .createPropertySet())
                .createMetric();
        Publication p = only(core.onMessage("spBv1.0/G1/NDATA/E1", wire(1L, 1001, m)), "uns/v1/G1/E1/_node/Temp");
        assertEquals("{\"v\":1,\"value\":7.5,\"datatype\":\"Double\",\"sourceTime\":900,\"quality\":0,\"uaStatusCode\":2147483648,"
                + "\"state\":\"LIVE\",\"generation\":\"E1@1000\",\"seq\":1,\"definitionSha256\":\"" + sha() + "\"}", p.json());
    }

    // ---- W5 sequence and the device path ------------------------------------------------------

    @Test void normalThenMissingThenNormal_onOneKey_w5() throws Exception {
        nbirth(metric("Rpm", MetricDataType.Int32, 1500));
        String topic = "uns/v1/G1/E1/_node/Rpm";
        JsonNode a = json(only(core.onMessage("spBv1.0/G1/NDATA/E1", wire(1L, 1001, metric("Rpm", MetricDataType.Int32, 1510))), topic));
        JsonNode b = json(only(core.onMessage("spBv1.0/G1/NDATA/E1", wire(2L, 1002, missing("Rpm", MetricDataType.Int32, "read-failed"))), topic));
        JsonNode c = json(only(core.onMessage("spBv1.0/G1/NDATA/E1", wire(3L, 1003, metric("Rpm", MetricDataType.Int32, 1520))), topic));
        assertEquals(1510, a.get("value").asInt());
        assertFalse(a.has("missing_reason"));
        assertTrue(b.get("value").isNull(), "the previous value must not be carried on: " + b);
        assertEquals("read-failed", b.get("missing_reason").asText());
        assertEquals("LIVE", b.get("state").asText());
        assertEquals(1520, c.get("value").asInt());
        assertFalse(c.has("missing_reason"), "a new reading clears the reason: " + c);
    }

    @Test void deviceBirthAndDdata_carryTheReason_andDdeathKeepsItStale() throws Exception {
        nbirth();
        String topic = "uns/v1/G1/E1/site:lineA/Temp";
        JsonNode born = json(only(core.onMessage("spBv1.0/G1/DBIRTH/E1/site:lineA",
                wire(1L, 1001, missing("Temp", MetricDataType.Double, "read-timeout"))), topic));   // W7
        assertTrue(born.get("value").isNull());
        assertEquals("read-timeout", born.get("missing_reason").asText());
        assertEquals("Double", born.get("datatype").asText());

        JsonNode data = json(only(core.onMessage("spBv1.0/G1/DDATA/E1/site:lineA",
                wire(2L, 1002, missing("Temp", MetricDataType.Double, "type-mismatch"))), topic));
        assertTrue(data.get("value").isNull());
        assertEquals("type-mismatch", data.get("missing_reason").asText());
        assertEquals(2, data.get("seq").asInt());

        JsonNode stale = json(only(core.onMessage("spBv1.0/G1/DDEATH/E1/site:lineA", wire(3L, 1003)), topic));
        assertEquals("STALE", stale.get("state").asText());
        assertTrue(stale.get("value").isNull());
        assertEquals("type-mismatch", stale.get("missing_reason").asText());
    }
}
