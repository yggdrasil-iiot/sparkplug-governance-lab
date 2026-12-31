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

    private long sent = 5000;   // the time in the messages after a birth

    private List<Publication> on(String type, String device, long seq, Metric... metrics) throws Exception {
        return core.onMessage("spBv1.0/G1/" + type + "/E1" + (device == null ? "" : "/" + device), wire(sent, seq, metrics));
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
        sent = 1001;
        on("NDATA", null, 1, dbl("Temp", 20));
        nbirth(2000);
        sent = 2001;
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

    private List<Publication> certificate(String type, long ts, long seq, Metric... metrics) throws Exception {
        return core.onMessage("$sparkplug/certificates/spBv1.0/G1/" + type, wire(ts, seq, metrics));
    }

    /** Level is left out of a DBIRTH the bridge only knows from its certificate. */
    private void levelLeftOutWhileAway() throws Exception {
        nbirth(1000);
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(1100, 1L, dbl("Temp", 20.0), dbl("Level", 3.0)));
        core.reconnected();
        certificate("NBIRTH/E1", 1000, 0, bdSeq());
        certificate("DBIRTH/E1/D1", 1400, 3, dbl("Temp", 20.0));
        on("DDATA", "D1", 4, dbl("Temp", 21.0));
    }

    @Test void aNameACertificateBringsBack_isNotCleared() throws Exception {
        for (long back : new long[] {VANISH / 2, VANISH + VANISH / 2}) {   // before it is marked, and after
            now[0] = 0;
            core = new JsonBridgeCore("G1", () -> now[0], 16, 500, VANISH, Map.of());
            levelLeftOutWhileAway();
            now[0] = back;
            core.tick();
            core.reconnected();
            certificate("NBIRTH/E1", 1000, 0, bdSeq());
            List<Publication> out = certificate("DBIRTH/E1/D1", 6000, 5, dbl("Temp", 20.0), dbl("Level", 3.0));
            if (back > VANISH) assertEquals("BRIDGE_RESTART", last(out, LEVEL).get("staleReason").asText());
            now[0] = 4 * VANISH;   // the device itself sends nothing
            assertTrue(none(core.tick(), LEVEL));
            core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(7000, 6L, dbl("Temp", 22.0)));
            now[0] = 9 * VANISH;
            assertTrue(none(core.tick(), LEVEL));
        }
    }

    @Test void aNameALiveDbirthBringsBackWithoutMetadata_isNotCleared() throws Exception {
        core = new JsonBridgeCore("G1", () -> now[0], 16, 500, VANISH, Map.of("E1", governedA()));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1000, 0L, definition(A), bdSeq()));
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(1100, 1L, good("Temp"), good("Level")));
        on("DBIRTH", "D1", 2, good("Temp"));
        assertEquals("BRIDGE_RESTART", last(on("DBIRTH", "D1", 3, good("Temp"), dbl("Level", 9.0)), LEVEL).get("staleReason").asText());
        now[0] = 5 * VANISH;
        assertTrue(none(core.tick(), LEVEL));
    }

    @Test void aNameABlockedGenerationBringsBack_isNotCleared() throws Exception {
        core = new JsonBridgeCore("G1", () -> now[0], 16, 500, VANISH, Map.of("E1", governedA()));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1000, 0L, definition(A), bdSeq(), good("Rpm")));
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(1100, 1L, good("Temp"), good("Level")));
        on("DBIRTH", "D1", 2, good("Temp"));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(6000, 0L, definition("{}".getBytes(StandardCharsets.UTF_8)), bdSeq()));
        List<Publication> out = core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(6001, 1L, good("Temp"), good("Level")));
        assertEquals("DIGEST_MISMATCH", last(out, LEVEL).get("staleReason").asText());
        now[0] = 5 * VANISH;
        assertTrue(core.tick().isEmpty());
    }

    @Test void nothingIsClearedWhileMessagesWaitForAGap() throws Exception {
        nbirth(1000);
        on("DBIRTH", "D1", 1, dbl("Temp", 20.0), dbl("Level", 3.0));
        on("DBIRTH", "D1", 2, dbl("Temp", 20.0));
        now[0] = VANISH - 100;
        on("DBIRTH", "D1", 4, dbl("Temp", 20.0), dbl("Level", 4.0));   // 3 is lost
        now[0] = VANISH;
        assertTrue(none(core.tick(), LEVEL));
        now[0] = VANISH + 500;
        assertEquals(4.0, last(core.tick(), LEVEL).get("value").asDouble());
    }

    @Test void aMarkedValueRestoredAtTheStart_isStillCleared() throws Exception {
        levelLeftOutWhileAway();
        now[0] = VANISH;
        String level = core.tick().stream().filter(p -> p.topic().equals(LEVEL)).findFirst().get().json();
        core = new JsonBridgeCore("G1", () -> now[0], 16, 500, VANISH, Map.of());
        core.restore(Map.of(LEVEL, level));
        now[0] = 2 * VANISH - 1;
        assertTrue(none(core.tick(), LEVEL));
        now[0] = 2 * VANISH;
        assertTrue(cleared(core.tick(), LEVEL));
    }

    private static final byte[] A = "{\"members\":[{\"name\":\"Temp\",\"type\":\"Double\"}]}".getBytes(StandardCharsets.UTF_8);

    private static EdgeProfile governedA() throws Exception {
        return EdgeProfile.governed(Set.of(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(A))), null, null);
    }

    private static Metric definition(byte[] bytes) throws Exception {
        return new MetricBuilder("governed_definition", MetricDataType.Bytes, bytes).timestamp(null).createMetric();
    }

    private static Metric good(String name) throws Exception {
        return new MetricBuilder(name, MetricDataType.Double, 7.0).properties(new org.eclipse.tahu.message.model.PropertySet.PropertySetBuilder()
                .addProperty("Quality", new org.eclipse.tahu.message.model.PropertyValue<>(org.eclipse.tahu.message.model.PropertyDataType.Int32, 192))
                .addProperty("ua_statuscode", new org.eclipse.tahu.message.model.PropertyValue<>(org.eclipse.tahu.message.model.PropertyDataType.UInt32, 0L))
                .createPropertySet()).timestamp(null).createMetric();
    }

    /** The certificates of a new generation name every value, but only Rpm changes: the others are STALE, not gone. */
    @Test void namesInTheCertificatesOfANewGeneration_areNotCleared() throws Exception {
        for (boolean nbirthFirst : new boolean[] {true, false}) {
            now[0] = 0;
            core = new JsonBridgeCore("G1", () -> now[0], 16, 500, VANISH, Map.of());
            nbirth(1000, dbl("Rpm", 1), dbl("Temp", 2));
            on("DBIRTH", "D1", 1, dbl("Level", 3.0), dbl("Temp", 20.0));
            core.reconnected();
            if (!nbirthFirst) certificate("DBIRTH/E1/D1", 6001, 1, dbl("Level", 3.0));
            certificate("NBIRTH/E1", 6000, 0, bdSeq(), dbl("Rpm", 1), dbl("Temp", 2));
            if (nbirthFirst) certificate("DBIRTH/E1/D1", 6001, 1, dbl("Level", 3.0));
            core.onMessage("spBv1.0/G1/NDATA/E1", wire(6100, 2L, dbl("Rpm", 5)));
            now[0] = VANISH;
            List<Publication> marked = core.tick();
            assertTrue(none(marked, LEVEL));
            assertTrue(none(marked, TEMP));
            assertEquals("NOT_IN_BIRTH", last(marked, D1_TEMP).get("staleReason").asText());
            now[0] = 3 * VANISH;
            assertTrue(none(core.tick(), LEVEL));
        }
    }

    @Test void aNodeNameABlockedNbirthBringsBack_isNotCleared() throws Exception {
        core = new JsonBridgeCore("G1", () -> now[0], 16, 500, VANISH, Map.of("E1", governedA()));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1000, 0L, definition(A), bdSeq(), good("Temp")));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, definition(A), bdSeq()));
        now[0] = VANISH;
        assertEquals("NOT_IN_BIRTH", last(core.tick(), TEMP).get("staleReason").asText());
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(6000, 0L, definition("{}".getBytes(StandardCharsets.UTF_8)), bdSeq(), good("Temp")));
        now[0] = 5 * VANISH;
        assertTrue(core.tick().isEmpty());
    }

    @Test void aNodeNameAnNbirthBringsBackWithoutMetadata_isNotCleared() throws Exception {
        core = new JsonBridgeCore("G1", () -> now[0], 16, 500, VANISH, Map.of("E1", governedA()));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1000, 0L, definition(A), bdSeq(), good("Temp")));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, definition(A), bdSeq()));
        now[0] = VANISH;
        core.tick();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(6000, 0L, definition(A), bdSeq(), dbl("Temp", 9.0)));
        now[0] = 5 * VANISH;
        assertTrue(none(core.tick(), TEMP));
    }

    @Test void aNameALateDbirthBringsBack_isNotCleared() throws Exception {
        levelLeftOutWhileAway();
        now[0] = VANISH;
        core.tick();
        core.reconnected();
        certificate("NBIRTH/E1", 1000, 0, bdSeq());
        core.onMessage("spBv1.0/G1/NDATA/E1", wire(6100, 10L, dbl("Rpm", 5)));
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(6099, 9L, dbl("Temp", 20.0), dbl("Level", 3.0)));   // overtaken
        now[0] = 5 * VANISH;
        assertTrue(none(core.tick(), LEVEL));
    }

    @Test void aDeviceOfJoiningResultsBornAgain_isStillCleared() throws Exception {
        nbirth(1000);
        on("DBIRTH", "D1", 1, dbl("Level", 3.0));
        Metric result = new MetricBuilder("Level", MetricDataType.Double, 1.0).properties(new org.eclipse.tahu.message.model.PropertySet.PropertySetBuilder()
                .addProperty("record_kind", new org.eclipse.tahu.message.model.PropertyValue<>(org.eclipse.tahu.message.model.PropertyDataType.String, "joining_result"))
                .createPropertySet()).timestamp(null).createMetric();
        on("DBIRTH", "D1", 2, result);
        now[0] = VANISH / 2;
        on("DBIRTH", "D1", 3, result);
        now[0] = VANISH;
        assertTrue(cleared(core.tick(), LEVEL));
    }

    private List<Publication> live(String topic, long ts, long seq, Metric... metrics) throws Exception {
        return core.onMessage("spBv1.0/G1/" + topic, wire(ts, seq, metrics));
    }

    /** Two DBIRTH certificates, each followed by DATA: only what the last one leaves out vanishes. */
    @Test void aNameOnlyTheLastOfTwoCertificatesHas_isNotCleared() throws Exception {
        for (boolean silent : new boolean[] {false, true}) {   // no DATA after the last one
            now[0] = 0;
            core = new JsonBridgeCore("G1", () -> now[0], 16, 500, VANISH, Map.of());
            nbirth(1000);
            live("DBIRTH/E1/D1", 1100, 1, dbl("Temp", 20.0), dbl("Level", 3.0));
            core.reconnected();
            certificate("NBIRTH/E1", 1000, 0, bdSeq());
            certificate("DBIRTH/E1/D1", 1400, 10, dbl("Temp", 20.0));
            certificate("DBIRTH/E1/D1", 1600, 12, dbl("Temp", 20.0), dbl("Level", 3.0));
            live("DDATA/E1/D1", 1500, 11, dbl("Temp", 21.0));
            if (!silent) live("DDATA/E1/D1", 1700, 13, dbl("Temp", 22.0));
            now[0] = 500;
            core.tick();
            now[0] = 500 + VANISH;
            assertTrue(none(core.tick(), LEVEL));
            now[0] = 5 * VANISH;
            assertTrue(none(core.tick(), LEVEL));
        }
    }

    @Test void aNameBornWithATypeThatCannotBePublished_isNotLeftLive() throws Exception {
        nbirth(1000, dbl("Temp", 10.0));
        Metric set = new MetricBuilder("Temp", MetricDataType.DataSet, new org.eclipse.tahu.message.model.DataSet.DataSetBuilder(1)
                .addColumnNames(List.of("a")).addTypes(List.of(org.eclipse.tahu.message.model.DataSetDataType.Int32)).createDataSet()).timestamp(null).createMetric();
        JsonNode t = last(nbirth(2000, set), TEMP);
        assertEquals("STALE BRIDGE_RESTART", t.get("state").asText() + " " + t.get("staleReason").asText());
        now[0] = 5 * VANISH;
        assertTrue(none(core.tick(), TEMP));
    }

    @Test void aNameALiveDbirthBringsBackDuringTheWait_isNotCleared() throws Exception {
        levelLeftOutWhileAway();
        now[0] = VANISH;
        core.tick();
        core.reconnected();
        assertEquals("BRIDGE_RESTART", last(live("DBIRTH/E1/D1", 6000, 5, dbl("Temp", 20.0), dbl("Level", 3.0)), LEVEL).get("staleReason").asText());
        now[0] = 5 * VANISH;
        assertTrue(none(core.tick(), LEVEL));
    }

    @Test void aNameADbirthBeforeTheSessionBringsBack_isNotCleared() throws Exception {
        nbirth(1000);
        live("DBIRTH/E1/D1", 1100, 1, dbl("Temp", 20.0), dbl("Level", 3.0));
        core.reconnected();
        certificate("NBIRTH/E1", 9000, 0, bdSeq());
        certificate("DBIRTH/E1/D1", 9001, 1, dbl("Temp", 20.0));
        live("DDATA/E1/D1", 9002, 2, dbl("Temp", 21.0));
        now[0] = VANISH;
        assertEquals("NOT_IN_BIRTH", last(core.tick(), LEVEL).get("staleReason").asText());
        live("DBIRTH/E1/D1", 5000, 3, dbl("Temp", 20.0), dbl("Level", 3.0));   // the clock was set back: known 5 s later
        now[0] = 3 * VANISH;
        assertTrue(none(core.tick(), LEVEL));
    }

    /** One late message of the session before, then silence. */
    @Test void aLateMessageOfTheSessionBefore_doesNotStopTheGapOrTheClearing() throws Exception {
        nbirth(1000);
        core.reconnected();
        certificate("NBIRTH/E1", 9000, 0, bdSeq());
        live("DBIRTH/E1/D1", 9001, 1, dbl("Temp", 20.0), dbl("Level", 3.0));
        live("DBIRTH/E1/D1", 9002, 2, dbl("Temp", 20.0));
        live("DDATA/E1/D1", 9004, 4, dbl("Temp", 24.0));   // 3 is lost
        live("NDATA/E1", 1500, 1, dbl("Rpm", 1.0));
        now[0] = JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        List<Publication> out = core.tick();
        assertEquals("24.0 LIVE", last(out, D1_TEMP).get("value").asDouble() + " " + last(out, D1_TEMP).get("state").asText());   // the late one says nothing of it
        assertTrue(cleared(out, LEVEL));
        assertEquals("LIVE", last(live("DDATA/E1/D1", 9005, 5, dbl("Temp", 25.0)), D1_TEMP).get("state").asText());
    }

    /** The device died before its DBIRTH certificate came: born and dead in this session, it still named the value. */
    @Test void aNameTheCertificateOfADeadDeviceHas_isNotCleared() throws Exception {
        for (boolean nbirthFirst : new boolean[] {true, false}) {
            now[0] = 0;
            core = new JsonBridgeCore("G1", () -> now[0], 16, 500, VANISH, Map.of());
            nbirth(1000);
            live("DBIRTH/E1/D1", 1100, 1, dbl("Level", 3.0));
            core.reconnected();
            if (nbirthFirst) certificate("NBIRTH/E1", 6000, 0, bdSeq());
            live("DDEATH/E1/D1", 6200, 5);
            certificate("DBIRTH/E1/D1", 6100, 1, dbl("Level", 3.0));
            if (!nbirthFirst) certificate("NBIRTH/E1", 6000, 0, bdSeq());
            live("NDATA/E1", 6300, 6, dbl("Rpm", 1.0));
            now[0] = VANISH;
            assertTrue(none(core.tick(), LEVEL));
            now[0] = 3 * VANISH;
            assertTrue(none(core.tick(), LEVEL));
        }
    }

    @Test void aNameOnlyTheCertificateOfTheSessionBeforeHas_isStillCleared() throws Exception {
        for (boolean nbirthFirst : new boolean[] {true, false}) {
            now[0] = 0;
            core = new JsonBridgeCore("G1", () -> now[0], 16, 500, VANISH, Map.of());
            nbirth(1000);
            live("DBIRTH/E1/D1", 1100, 1, dbl("Level", 3.0));
            core.reconnected();
            if (nbirthFirst) certificate("NBIRTH/E1", 6000, 0, bdSeq());
            live("DDEATH/E1/D1", 6200, 5);
            certificate("DBIRTH/E1/D1", 1100, 1, dbl("Level", 3.0));
            if (!nbirthFirst) certificate("NBIRTH/E1", 6000, 0, bdSeq());
            live("NDATA/E1", 6300, 6, dbl("Rpm", 1.0));
            now[0] = VANISH;
            assertEquals("NOT_IN_BIRTH", last(core.tick(), LEVEL).get("staleReason").asText());
            now[0] = 3 * VANISH;
            assertTrue(cleared(core.tick(), LEVEL));
        }
    }

    /** The NBIRTH is lost, so the DBIRTH after it looks like a duplicate. */
    @Test void aNameADroppedNewerDbirthBringsBack_isNotCleared() throws Exception {
        nbirth(1000);
        live("DBIRTH/E1/D1", 1100, 1, dbl("Temp", 20.0), dbl("Level", 3.0));
        live("DBIRTH/E1/D1", 1200, 2, dbl("Temp", 20.0));
        live("DBIRTH/E1/D1", 2100, 1, dbl("Temp", 20.0), dbl("Level", 3.0));
        now[0] = 3 * VANISH;
        assertTrue(none(core.tick(), LEVEL));
    }

    /** Its seq starts again far behind: the edge may have restarted, and the certificates are slow. */
    @Test void aNameADbirthOfASuspectedRestartBringsBack_isNotCleared() throws Exception {
        nbirth(1000);
        live("DBIRTH/E1/D1", 1100, 1, dbl("Temp", 20.0), dbl("Level", 3.0));
        live("DBIRTH/E1/D1", 1200, 2, dbl("Temp", 20.0));
        for (int seq = 3; seq < 30; seq++) live("DDATA/E1/D1", 1200 + seq, seq, dbl("Temp", seq));
        live("DBIRTH/E1/D1", 2100, 1, dbl("Temp", 20.0), dbl("Level", 3.0));
        now[0] = 3 * VANISH;
        assertTrue(none(core.tick(), LEVEL));
    }

    @Test void aNameOnlyALateDbirthOfTheSessionBeforeHas_isStillCleared() throws Exception {
        nbirth(1000);
        core.reconnected();
        certificate("NBIRTH/E1", 9000, 0, bdSeq());
        live("DBIRTH/E1/D1", 9001, 1, dbl("Temp", 20.0), dbl("Level", 3.0));
        live("DBIRTH/E1/D1", 9002, 2, dbl("Temp", 20.0));
        live("DBIRTH/E1/D1", 1500, 1, dbl("Level", 2.0));
        now[0] = 2 * VANISH;
        assertTrue(none(core.tick(), LEVEL));   // nothing tells yet whether the edge's clock was set back
        live("DDATA/E1/D1", 9003, 3, dbl("Temp", 21.0));
        assertTrue(cleared(core.tick(), LEVEL));
    }

    @Test void aNameTheNextCertificateHas_isNotClearedWhenAliasesChange() throws Exception {
        Metric other = new MetricBuilder("Other", MetricDataType.Double, 1.0).alias(1L).timestamp(null).createMetric();
        nbirth(1000);
        live("DBIRTH/E1/D1", 1100, 1, dbl("Temp", 20.0), dbl("Level", 3.0));
        core.reconnected();
        certificate("NBIRTH/E1", 1000, 0, bdSeq());
        live("DDATA/E1/D1", 1500, 11, dbl("Temp", 21.0));
        certificate("DBIRTH/E1/D1", 1400, 10, dbl("Temp", 20.0), other);
        certificate("DBIRTH/E1/D1", 1700, 13, dbl("Temp", 20.0), other, dbl("Level", 3.0));
        assertTrue(none(live("DDATA/E1/D1", 1600, 12, dbl("Temp", 22.0)), LEVEL));
        live("DDATA/E1/D1", 1800, 14, dbl("Temp", 23.0));   // the live DBIRTH, 13, is lost
        for (now[0] = 500; now[0] < 4 * VANISH; now[0] += VANISH) assertTrue(none(core.tick(), LEVEL));
    }

    /** The DDEATH overtook the DBIRTH by more than the window. */
    @Test void aNameADbirthAfterItsDdeathBringsBack_isNotCleared() throws Exception {
        for (boolean known : new boolean[] {true, false}) {   // whether the session is known from its certificate
            now[0] = 0;
            core = new JsonBridgeCore("G1", () -> now[0], 16, 500, VANISH, Map.of());
            nbirth(1000);
            live("DBIRTH/E1/D1", 1100, 1, dbl("Temp", 20.0), dbl("Level", 3.0));
            if (known) {
                core.reconnected();
                certificate("NBIRTH/E1", 1000, 0, bdSeq());
            }
            live("DBIRTH/E1/D1", 1200, 2, dbl("Temp", 20.0));
            live("DDEATH/E1/D1", 1400, 4);
            now[0] = 500;
            core.tick();
            live("DBIRTH/E1/D1", 1300, 3, dbl("Temp", 20.0), dbl("Level", 3.0));
            now[0] = 3 * VANISH;
            assertTrue(none(core.tick(), LEVEL));
        }
    }

    /** Only the last certificate is sent after a reconnect, so the one of the live DBIRTH before it never comes. */
    @Test void aNameTheCertificateAfterALiveDbirthHas_isNotCleared() throws Exception {
        nbirth(1000);
        live("DBIRTH/E1/D1", 1100, 1, dbl("Temp", 20.0), dbl("Level", 3.0));
        core.reconnected();
        certificate("NBIRTH/E1", 1000, 0, bdSeq());
        live("DBIRTH/E1/D1", 1200, 6, dbl("Temp", 20.0));
        certificate("DBIRTH/E1/D1", 1300, 7, dbl("Temp", 20.0), dbl("Level", 3.0));
        now[0] = 3 * VANISH;
        assertTrue(none(core.tick(), LEVEL));
    }

    /** The live DBIRTH is late or lost, its certificate is here. */
    @Test void aNameOnlyTheCertificateOfALiveSessionHas_isNotCleared() throws Exception {
        nbirth(1000);
        live("DBIRTH/E1/D1", 1100, 1, dbl("Temp", 20.0), dbl("Level", 3.0));
        live("DBIRTH/E1/D1", 1200, 2, dbl("Temp", 20.0));
        certificate("DBIRTH/E1/D1", 1300, 3, dbl("Temp", 20.0), dbl("Level", 3.0));
        now[0] = 3 * VANISH;
        assertTrue(none(core.tick(), LEVEL));
    }

    @Test void aNameTheLateDbirthLeavesOutToo_isCleared() throws Exception {
        nbirth(1000);
        core.reconnected();
        certificate("NBIRTH/E1", 9000, 0, bdSeq());
        live("DBIRTH/E1/D1", 9001, 1, dbl("Temp", 20.0), dbl("Level", 3.0));
        live("DBIRTH/E1/D1", 9002, 2, dbl("Temp", 20.0));
        live("DBIRTH/E1/D1", 1500, 1, dbl("Temp", 2.0));
        now[0] = 2 * VANISH;
        assertTrue(cleared(core.tick(), LEVEL));
    }

    @Test void aCertificateOfTheSessionBefore_doesNotKeepAValue() throws Exception {
        nbirth(1000);
        live("DBIRTH/E1/D1", 1100, 1, dbl("Level", 3.0));
        nbirth(2000);
        certificate("DBIRTH/E1/D1", 1100, 1, dbl("Level", 3.0));
        now[0] = VANISH;
        core.tick();
        now[0] = 3 * VANISH;
        assertTrue(cleared(core.tick(), LEVEL));
    }

    @Test void aDroppedSample_doesNotKeepAValue() throws Exception {
        nbirth(1000);
        live("DBIRTH/E1/D1", 1100, 1, dbl("Temp", 20.0), dbl("Level", 3.0));
        live("DBIRTH/E1/D1", 1200, 2, dbl("Temp", 20.0));
        live("DDATA/E1/D1", 1300, 1, dbl("Level", 4.0));   // only a birth names values
        now[0] = 3 * VANISH;
        assertTrue(cleared(core.tick(), LEVEL));
    }

    /** No aliases, so only the names tell that the late DBIRTH differs from the certificate before it. */
    @Test void aNameAnOvertakenDbirthLeavesOut_isCleared() throws Exception {
        nbirth(1000);
        live("DBIRTH/E1/D1", 1100, 1, dbl("Level", 3.0));
        nbirth(2000);
        core.reconnected();
        certificate("NBIRTH/E1", 2000, 0, bdSeq());
        certificate("DBIRTH/E1/D1", 2100, 1, dbl("Level", 4.0));
        live("DDATA/E1/D1", 2400, 4, dbl("Temp", 21.0));   // overtakes the DBIRTH
        live("DBIRTH/E1/D1", 2300, 3, dbl("Temp", 20.0));
        certificate("DBIRTH/E1/D1", 2300, 3, dbl("Temp", 20.0));
        live("DDATA/E1/D1", 2500, 5, dbl("Temp", 22.0));
        now[0] = VANISH;
        List<Publication> out = new java.util.ArrayList<>(core.tick());
        now[0] = 3 * VANISH;
        out.addAll(core.tick());
        assertTrue(cleared(out, LEVEL));
    }

    @Test void aNameOnlyAnOlderDbirthHas_isStillCleared() throws Exception {
        nbirth(1000);
        live("DBIRTH/E1/D1", 1100, 1, dbl("Temp", 20.0), dbl("Level", 3.0));
        live("DBIRTH/E1/D1", 1200, 2, dbl("Temp", 20.0));
        live("DBIRTH/E1/D1", 1100, 1, dbl("Temp", 20.0), dbl("Level", 3.0));   // again
        now[0] = 3 * VANISH;
        assertTrue(cleared(core.tick(), LEVEL));
    }

    @Test void blockedEdge_keepsItsDigestMismatchValues() throws Exception {
        byte[] a = "{\"members\":[{\"name\":\"Temp\",\"type\":\"Double\"}]}".getBytes(StandardCharsets.UTF_8);
        String shaA = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(a));
        core = new JsonBridgeCore("G1", () -> now[0], 16, 500, VANISH, Map.of("E1", EdgeProfile.governed(Set.of(shaA), null, null)));
        Metric defA = new MetricBuilder("governed_definition", MetricDataType.Bytes, a).timestamp(null).createMetric();
        Metric defB = new MetricBuilder("governed_definition", MetricDataType.Bytes, "{}".getBytes(StandardCharsets.UTF_8)).timestamp(null).createMetric();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1000, 0L, defA, bdSeq()));
        sent = 1001;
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
