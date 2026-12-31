package yggdrasil.sparkplug.uns;

import static org.junit.jupiter.api.Assertions.*;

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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * W22 of Q-wire v2 (docs/contracts/upstream/q-wire-v2.md): no value of a malformed numbered DDATA is published, the
 * message is counted in {@code malformedMessages}, and its seq still counts. Every payload goes through the Tahu
 * encoder and decoder.
 */
class JsonBridgeMalformedDdataTest {

    private static final String STREAM = "11111111-2222-3333-4444-555555555555";
    private static final byte[] DEF = "{\"members\":[{\"name\":\"A\",\"type\":\"Double\"},{\"name\":\"B\",\"type\":\"Double\"}]}"
            .getBytes(StandardCharsets.UTF_8);
    private static final String A = "uns/v1/G1/E1/D1/A", B = "uns/v1/G1/E1/D1/B", STATUS = "uns/v1/G1/E1/_status/state";

    private JsonBridgeCore core;

    @BeforeEach void born() throws Exception {
        born(new JsonBridgeCore("G1"));
    }

    private void born(JsonBridgeCore c) throws Exception {
        core = c;
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(0, new MetricBuilder("governed_definition", MetricDataType.Bytes, DEF).timestamp(null).createMetric()));
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(1, metric("A", 1.0, false), metric("B", 1.0, false)));
    }

    private static String sha(byte[] b) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(b));
    }

    private static SparkplugBPayload wire(long seq, Metric... metrics) throws Exception {
        SparkplugBPayloadBuilder b = new SparkplugBPayloadBuilder().setTimestamp(new Date(1000)).setSeq(seq);
        for (Metric m : metrics) b.addMetric(m);
        return new SparkplugBPayloadDecoder().buildFromByteArray(new SparkplugBPayloadEncoder().getBytes(b.createPayload(), false), null);
    }

    /** @param fields name, type, value of each v2 property */
    private static Metric metric(String name, double value, boolean historical, Object... fields) throws Exception {
        PropertySetBuilder p = new PropertySetBuilder()
                .addProperty("Quality", new PropertyValue<>(PropertyDataType.Int32, 192))
                .addProperty("ua_statuscode", new PropertyValue<>(PropertyDataType.UInt32, 0L));
        for (int i = 0; i < fields.length; i += 3) {
            p.addProperty((String) fields[i], new PropertyValue<>((PropertyDataType) fields[i + 1], fields[i + 2]));
        }
        MetricBuilder b = new MetricBuilder(name, MetricDataType.Double, value).properties(p.createPropertySet()).timestamp(new Date(900));
        return (historical ? b.isHistorical(true) : b).createMetric();
    }

    private static Metric live(String name, Object stream, Object seq) throws Exception {
        List<Object> f = new ArrayList<>();
        if (stream != null) f.addAll(List.of("sample_stream", PropertyDataType.String, stream));
        if (seq != null) f.addAll(List.of("sample_seq", PropertyDataType.Int64, seq));
        return metric(name, 2.0, false, f.toArray());
    }

    private static Metric replayed(String name, String sha) throws Exception {
        List<Object> f = new ArrayList<>(List.of("sample_stream", PropertyDataType.String, STREAM, "sample_seq", PropertyDataType.Int64, 3L));
        if (sha != null) f.addAll(List.of("definition_sha256", PropertyDataType.String, sha));
        return metric(name, 2.0, true, f.toArray());
    }

    private static List<String> topics(List<Publication> ps) {
        return ps.stream().map(Publication::topic).toList();
    }

    private static long malformed(Publication status) throws Exception {
        JsonNode n = new ObjectMapper().readTree(status.json());
        assertEquals(0, n.path("counters").path("rejectedSamples").asLong());
        assertTrue(n.path("counters").has("malformedMessages"), "no malformedMessages counter");
        return n.path("counters").path("malformedMessages").asLong();
    }

    /** The message publishes only a {@code _status} with one more malformed message, and the next seq is accepted. */
    private void refused(Metric... metrics) throws Exception {
        born();
        List<Publication> out = core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(2, metrics));
        assertEquals(List.of(STATUS), topics(out));
        assertEquals(1, malformed(out.get(0)));
        assertEquals(List.of(A, B), topics(core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(3, live("A", STREAM, 4L), live("B", STREAM, 4L)))));
    }

    @Test void aWellFormedMessageIsPublished() throws Exception {
        assertEquals(List.of(A, B), topics(core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(2, live("A", STREAM, 0L), live("B", STREAM, 0L)))));
        assertEquals(List.of(A, B), topics(core.onMessage("spBv1.0/G1/DDATA/E1/D1",
                wire(3, live("A", STREAM, (1L << 53) - 1), live("B", STREAM, (1L << 53) - 1)))));
    }

    @Test void aWellFormedReplayPublishesNothingAndIsNotCounted() throws Exception {
        assertEquals(List.of(), core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(2, replayed("A", sha(DEF)), replayed("B", sha(DEF)))));
    }

    @Test void theSampleNumberMustBeOnEveryMetricAndTheSame() throws Exception {
        refused(live("A", STREAM, 3L), live("B", STREAM, null));
        refused(live("A", STREAM, 3L), live("B", null, 3L));
        refused(live("A", STREAM, 3L), live("B", null, null));
        refused(live("A", STREAM, 3L), live("B", STREAM, 4L));
        refused(live("A", STREAM, 3L), live("B", STREAM.replace('1', '9'), 3L));
    }

    @Test void theSampleNumberMustHaveItsTypeAndRange() throws Exception {
        refused(live("A", STREAM, -1L), live("B", STREAM, -1L));
        refused(live("A", STREAM, 1L << 53), live("B", STREAM, 1L << 53));
        refused(live("A", "not-a-uuid", 3L), live("B", "not-a-uuid", 3L));
        Object[] wrongSeq = {"sample_stream", PropertyDataType.String, STREAM, "sample_seq", PropertyDataType.String, "3"};
        refused(metric("A", 2.0, false, wrongSeq), metric("B", 2.0, false, wrongSeq));
        Object[] wrongStream = {"sample_stream", PropertyDataType.Int64, 1L, "sample_seq", PropertyDataType.Int64, 3L};
        refused(metric("A", 2.0, false, wrongStream), metric("B", 2.0, false, wrongStream));
    }

    @Test void aMessageIsLiveOrReplayedNotBoth() throws Exception {
        refused(replayed("A", sha(DEF)), live("B", STREAM, 3L));
        refused(live("A", STREAM, 3L), replayed("B", sha(DEF)));
    }

    @Test void aReplayNamesTheDefinitionOfTheSession() throws Exception {
        refused(replayed("A", null), replayed("B", null));
        refused(replayed("A", sha(DEF)), replayed("B", null));
        refused(replayed("A", "0".repeat(64)), replayed("B", "0".repeat(64)));
    }

    @Test void anyV2FieldAloneMakesTheMessageNumbered() throws Exception {
        refused(metric("A", 2.0, false, "sampled_at", PropertyDataType.UInt64, java.math.BigInteger.TEN));
        refused(metric("A", 2.0, false, "definition_sha256", PropertyDataType.String, sha(DEF)));
    }

    /** Plain Sparkplug may mix the two; without a sample number only a governed edge is held to Q-wire. */
    @Test void isHistoricalWithoutANumberIsMalformedOnAGovernedEdgeOnly() throws Exception {
        Metric[] mixed = {metric("A", 2.0, true), metric("B", 2.0, false)};
        assertEquals(List.of(B), topics(core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(2, mixed))));
        born(new JsonBridgeCore("G1", Map.of("E1", EdgeProfile.governed(Set.of(sha(DEF)), "line1", "1.0.0"))));
        List<Publication> out = core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(2, mixed));
        assertEquals(List.of(STATUS), topics(out));
        assertEquals(1, malformed(out.get(0)));
    }

    @Test void nodeDataAndMessagesWithoutAV2FieldAreNotJudged() throws Exception {
        assertEquals(List.of("uns/v1/G1/E1/_node/A"), topics(core.onMessage("spBv1.0/G1/NDATA/E1", wire(2, live("A", STREAM, null)))));
        assertEquals(List.of(A), topics(core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(3, metric("A", 2.0, false)))));
    }

    @Test void aMalformedMessageOfABlockedEdgeIsCountedAndNotQuarantined() throws Exception {
        for (boolean quarantine : new boolean[] {true, false}) {
            born(new JsonBridgeCore("G1", () -> 0L, JsonBridgeCore.Settings.DEFAULTS.withQuarantine(quarantine),
                    Map.of("E1", EdgeProfile.governed(Set.of("0".repeat(64)), "line1", "1.0.0"))));
            List<Publication> out = core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(2, live("A", STREAM, 3L), live("B", STREAM, 4L)));
            assertEquals(List.of(STATUS), topics(out));
            assertEquals(1, malformed(out.get(0)));
        }
    }

    /** A device whose birth says it sends joining results is not judged, whatever the quarantine setting is. */
    @Test void aBlockedDeviceOfJoiningResultsIsNotCounted() throws Exception {
        for (boolean quarantine : new boolean[] {true, false}) {
            born(new JsonBridgeCore("G1", () -> 0L, JsonBridgeCore.Settings.DEFAULTS.withQuarantine(quarantine),
                    Map.of("E1", EdgeProfile.governed(Set.of("0".repeat(64)), "line1", "1.0.0"))));
            core.onMessage("spBv1.0/G1/DBIRTH/E1/D2", wire(2, metric("A", 1.0, false, "record_kind", PropertyDataType.String, "declaration")));
            assertEquals(List.of(), core.onMessage("spBv1.0/G1/DDATA/E1/D2", wire(3, live("A", STREAM, 3L), live("B", STREAM, 4L))));
        }
    }

    /** The same when only its DATA says so. */
    @Test void aBlockedDeviceThatStartsToSendJoiningResultsIsNotCounted() throws Exception {
        Object[] joining = {"sample_stream", PropertyDataType.String, STREAM, "sample_seq", PropertyDataType.Int64, 2L,
                "record_kind", PropertyDataType.String, "joining-result"};
        for (boolean quarantine : new boolean[] {true, false}) {
            born(new JsonBridgeCore("G1", () -> 0L, JsonBridgeCore.Settings.DEFAULTS.withQuarantine(quarantine),
                    Map.of("E1", EdgeProfile.governed(Set.of("0".repeat(64)), "line1", "1.0.0"))));
            core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(2, metric("A", 1.0, false, joining)));
            assertEquals(List.of(), core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(3, live("A", STREAM, 3L), live("B", STREAM, 4L))));
        }
    }

    /** It neither withdraws the values of the device nor marks it as a device of joining results. */
    @Test void aMalformedMessageWithARecordKindChangesNothing() throws Exception {
        refused(metric("A", 2.0, false, "sample_stream", PropertyDataType.String, STREAM, "sample_seq", PropertyDataType.Int64, 3L,
                "record_kind", PropertyDataType.String, "joining-result"), live("B", STREAM, 4L));
    }

    @Test void aDdataWithoutADeviceIsJudgedToo() throws Exception {
        assertEquals(List.of(STATUS), topics(core.onMessage("spBv1.0/G1/DDATA/E1", wire(2, live("A", STREAM, 3L), live("B", STREAM, 4L)))));
    }

    @Test void aMalformedMessageThatWaitedInTheWindowIsCountedOnce() throws Exception {
        assertEquals(List.of(), core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(3, live("A", STREAM, 4L), live("B", STREAM, 5L))));
        List<Publication> out = core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(2, live("A", STREAM, 3L), live("B", STREAM, 3L)));
        assertEquals(List.of(A, B, STATUS), topics(out));
        assertEquals(1, malformed(out.get(2)));
    }

    @Test void theCountIsKeptAtABirthAndAtARestart() throws Exception {
        String status = core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(2, live("A", STREAM, null))).get(0).json();
        assertEquals(1, malformed(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(0)).get(0)));
        assertEquals(1, malformed(new JsonBridgeCore("G1").restore(Map.of(STATUS, status)).get(0)));
    }
}
