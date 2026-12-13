package yggdrasil.sparkplug.uns;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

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
 * Recovery of the bridge core from aware certificates: scenarios 9 to 12 of docs/uns-json-bridge-contract.md §8
 * (seq reset without a birth, bridge restart, an earlier session's DBIRTH certificate, restart after NDEATH)
 * and the broker reconnect rule of §5. Every payload goes through the Tahu encoder and decoder.
 */
class JsonBridgeRecoveryTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String RPM = "uns/v1/G1/E1/_node/Rpm";
    private static final String TEMP = "uns/v1/G1/E1/D1/Temp";
    private static final String STATUS = "uns/v1/G1/E1/_status/state";
    private static final String CERT_NBIRTH = "$sparkplug/certificates/spBv1.0/G1/NBIRTH/E1";
    private static final String CERT_DBIRTH = "$sparkplug/certificates/spBv1.0/G1/DBIRTH/E1/D1";

    private final long[] now = {0};
    private final JsonBridgeCore core = new JsonBridgeCore("G1", () -> now[0], 16, 500);

    private static SparkplugBPayload wire(long timestamp, Long seq, Metric... metrics) throws Exception {
        SparkplugBPayloadBuilder b = new SparkplugBPayloadBuilder().setTimestamp(new Date(timestamp));
        if (seq != null) b.setSeq(seq);
        for (Metric m : metrics) b.addMetric(m);
        byte[] bytes = new SparkplugBPayloadEncoder().getBytes(b.createPayload(), false);
        return new SparkplugBPayloadDecoder().buildFromByteArray(bytes, null);
    }

    private static Metric rpm(int v) throws Exception {
        return new MetricBuilder("Rpm", MetricDataType.Int32, v).timestamp(null).createMetric();
    }

    private static Metric temp(double v) throws Exception {
        return new MetricBuilder("Temp", MetricDataType.Double, v).timestamp(null).createMetric();
    }

    private static Metric aliasedTemp(double v) throws Exception {
        return new MetricBuilder("Temp", MetricDataType.Double, v).alias(7L).timestamp(null).createMetric();
    }

    private static Metric aliasOnly(double v) throws Exception {
        return new MetricBuilder(7L, MetricDataType.Double, v).timestamp(null).createMetric();
    }

    private static Metric bdSeq(long v) throws Exception {
        return new MetricBuilder("bdSeq", MetricDataType.Int64, v).timestamp(null).createMetric();
    }

    private static SparkplugBPayload nbirthPayload(long timestamp) throws Exception {
        return wire(timestamp, 0L, bdSeq(0));
    }

    private List<Publication> ndata(long seq, Metric... metrics) throws Exception {
        return core.onMessage("spBv1.0/G1/NDATA/E1", wire(5000, seq, metrics));
    }

    private static JsonNode last(List<Publication> ps, String topic) throws Exception {
        Publication hit = null;
        for (Publication p : ps) if (p.topic().equals(topic)) hit = p;
        assertNotNull(hit, "no publication on " + topic + " in " + ps);
        return JSON.readTree(hit.json());
    }

    private static boolean none(List<Publication> ps, String topic) {
        return ps.stream().noneMatch(p -> p.topic().equals(topic));
    }

    // ---- scenario 9: seq reset without a birth ------------------------------------------------

    private void liveSessionUpToSeq(int last) throws Exception {
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        for (int s = 1; s <= last; s++) ndata(s, rpm(s));
    }

    @Test void scenario9_seqZeroFarFromTheWindow_marksTheEdgeStaleAndRequestsItsCertificates() throws Exception {
        liveSessionUpToSeq(40);
        List<Publication> out = ndata(0, rpm(999));

        assertEquals(STATUS, out.get(0).topic(), "_status goes first");
        JsonNode st = last(out, STATUS);
        assertFalse(st.get("ready").asBoolean());
        assertTrue(st.get("online").asBoolean(), "live traffic is still arriving");
        assertEquals(1, st.get("counters").get("seqGaps").asInt());
        JsonNode r = last(out, RPM);
        assertEquals("STALE", r.get("state").asText());
        assertEquals("SEQ_GAP", r.get("staleReason").asText());
        assertEquals(40, r.get("value").asInt(), "the suspicious message itself is not applied");
        assertEquals(List.of("$sparkplug/certificates/spBv1.0/G1/NBIRTH/E1", "$sparkplug/certificates/spBv1.0/G1/DBIRTH/E1/+"),
                core.drainCertificateRequests());
        assertTrue(core.drainCertificateRequests().isEmpty(), "requested once");
        assertTrue(ndata(1, rpm(1)).isEmpty(), "DATA is dropped until the certificate arrives");
    }

    @Test void scenario9_newerCertificateNbirth_opensANewGeneration_andTheNextDataSetsTheSeqBaseline() throws Exception {
        liveSessionUpToSeq(40);
        ndata(1, rpm(999));   // the restarted edge's stream; its NBIRTH (seq 0) was lost
        List<Publication> cert = core.onMessage(CERT_NBIRTH, nbirthPayload(2000));
        JsonNode st = last(cert, STATUS);
        assertEquals("E1@2000", st.get("generation").asText());
        assertFalse(st.get("ready").asBoolean(), "values stay STALE until new DATA");
        assertTrue(none(cert, RPM), "a certificate carries generation information only");

        List<Publication> out = ndata(5, rpm(55));
        JsonNode r = last(out, RPM);
        assertEquals("LIVE", r.get("state").asText());
        assertEquals("E1@2000", r.get("generation").asText());
        assertEquals(List.of(66), rpmValues(ndata(6, rpm(66))), "seq 6 follows the baseline 5");
    }

    @Test void scenario9_certificateOfTheSameGeneration_keepsIt_andResumesAtTheNextData() throws Exception {
        liveSessionUpToSeq(40);
        ndata(20, rpm(999));   // 21 behind, outside the window: suspected reset
        JsonNode st = last(core.onMessage(CERT_NBIRTH, nbirthPayload(1000)), STATUS);
        assertEquals("E1@1000", st.get("generation").asText());
        JsonNode r = last(ndata(21, rpm(21)), RPM);
        assertEquals("LIVE", r.get("state").asText());
        assertEquals("E1@1000", r.get("generation").asText());
        assertEquals(List.of(22), rpmValues(ndata(22, rpm(22))), "seq continues from the new baseline");
    }

    @Test void seqResetSuspicion_leavesReorderingAndWrapAlone() throws Exception {
        liveSessionUpToSeq(40);
        assertTrue(ndata(30, rpm(30)).isEmpty(), "11 behind: inside the window, a late duplicate");
        assertTrue(core.drainCertificateRequests().isEmpty());
        liveSessionUpToSeq(250);
        assertTrue(ndata(1, rpm(1)).isEmpty(), "1 after 250 is ahead inside the window (wrap): waits");
        assertTrue(core.drainCertificateRequests().isEmpty());
    }

    @Test void liveNbirth_whileWaitingForTheCertificate_endsTheRecovery() throws Exception {
        liveSessionUpToSeq(40);
        ndata(0, rpm(0));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(3000));
        assertTrue(core.onMessage(CERT_NBIRTH, nbirthPayload(2000)).isEmpty(), "certificates are ignored once a live birth arrived");
        assertEquals("E1@3000", last(ndata(1, rpm(1)), RPM).get("generation").asText());
    }

    // ---- scenario 10: bridge restart ----------------------------------------------------------

    private static Map<String, String> retainedOutput() {
        Map<String, String> r = new LinkedHashMap<>();
        r.put(RPM, "{\"v\":1,\"value\":40,\"datatype\":\"Int32\",\"state\":\"LIVE\",\"generation\":\"E1@1000\",\"seq\":40}");
        r.put(TEMP, "{\"v\":1,\"value\":5.0,\"datatype\":\"Double\",\"state\":\"STALE\",\"staleReason\":\"DDEATH\",\"generation\":\"E1@1000\"}");
        r.put(STATUS, "{\"v\":1,\"profile\":\"generic\",\"online\":true,\"ready\":true,\"generation\":\"E1@1000\",\"bdSeq\":0,"
                + "\"definition\":{\"allowed\":[],\"result\":\"MISSING\"},\"counters\":{\"seqGaps\":2,\"rejectedSamples\":0,\"notInBirth\":0}}");
        r.put("uns/v1/_bridge/b1", "{\"v\":1,\"online\":false}");
        r.put("uns/v1/G1/E2/_node/Gone", "");
        return r;
    }

    @Test void scenario10_restart_republishesRetainedLiveValuesStale_statusFirst() throws Exception {
        List<Publication> out = core.restore(retainedOutput());
        assertEquals(STATUS, out.get(0).topic());
        JsonNode st = JSON.readTree(out.get(0).json());
        assertTrue(st.get("online").isNull(), "online unconfirmed");
        assertFalse(st.get("ready").asBoolean());
        assertEquals("E1@1000", st.get("generation").asText());
        assertEquals(2, st.get("counters").get("seqGaps").asInt(), "counters carry over");
        JsonNode r = last(out, RPM);
        assertEquals("STALE", r.get("state").asText());
        assertEquals("BRIDGE_RESTART", r.get("staleReason").asText());
        assertEquals(40, r.get("value").asInt());
        assertFalse(r.has("seq"));
        assertTrue(none(out, TEMP), "already STALE (DDEATH): keeps its reason");
        assertEquals(2, out.size(), "the _bridge topic, other groups and empty payloads are ignored");
    }

    @Test void scenario10_restart_dataBeforeTheCertificate_isRejected_thenCertificatesRestoreTheSession() throws Exception {
        core.restore(retainedOutput());
        assertTrue(ndata(41, rpm(41)).isEmpty(), "no birth known yet");
        assertTrue(core.onMessage(CERT_DBIRTH, wire(1000, 1L, aliasedTemp(5.0))).isEmpty(), "held until the NBIRTH certificate");
        JsonNode st = last(core.onMessage(CERT_NBIRTH, nbirthPayload(1000)), STATUS);
        assertTrue(st.get("online").isNull());
        assertFalse(st.get("ready").asBoolean());

        List<Publication> out = core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(5000, 42L, aliasOnly(6.5)));
        JsonNode live = last(out, STATUS);
        assertTrue(live.get("online").asBoolean(), "first live DATA confirms the edge");
        assertTrue(live.get("ready").asBoolean());
        JsonNode t = last(out, TEMP);
        assertEquals(6.5, t.get("value").asDouble(), "alias resolved from the DBIRTH certificate");
        assertEquals("LIVE", t.get("state").asText());
        assertEquals(42, t.get("seq").asInt());
        assertEquals(List.of(43), rpmValues(ndata(43, rpm(43))), "seq baseline from the first live DATA (42), not the certificate");
    }

    // ---- scenario 11: an earlier session's DBIRTH certificate ---------------------------------

    @Test void scenario11_dbirthCertificateOlderThanTheNbirthCertificate_isDiscarded() throws Exception {
        core.onMessage(CERT_DBIRTH, wire(1000, 1L, aliasedTemp(5.0)));   // session 1
        core.onMessage(CERT_NBIRTH, nbirthPayload(2000));                 // session 2: NBIRTH only
        ndata(7, rpm(7));
        assertTrue(core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(5000, 8L, aliasOnly(6.5))).isEmpty(),
                "D1 has no DBIRTH in this session");
        assertEquals(List.of(9), rpmValues(ndata(9, rpm(9))), "the rejected DDATA still used up seq 8");
    }

    @Test void scenario11_dbirthCertificateWithTheSameTimestamp_isValid() throws Exception {
        core.onMessage(CERT_NBIRTH, nbirthPayload(2000));
        core.onMessage(CERT_DBIRTH, wire(2000, 1L, aliasedTemp(5.0)));
        assertEquals(6.5, last(core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(5000, 8L, aliasOnly(6.5))), TEMP).get("value").asDouble());
    }

    // ---- scenario 12: restart after NDEATH ----------------------------------------------------

    @Test void scenario12_restartAfterNdeath_certificateDoesNotMakeTheEdgeOnline() throws Exception {
        core.restore(retainedOutput());
        List<Publication> out = core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        JsonNode st = last(out, STATUS);
        assertTrue(st.get("online").isNull(), "a certificate survives NDEATH: not evidence of life");
        assertFalse(st.get("ready").asBoolean());
        assertTrue(none(out, RPM), "values stay STALE (BRIDGE_RESTART)");
    }

    // ---- broker reconnect ---------------------------------------------------------------------

    @Test void reconnect_marksLiveValuesStale_andRecoversFromTheCertificate() throws Exception {
        liveSessionUpToSeq(40);
        List<Publication> out = core.reconnected();
        assertEquals(STATUS, out.get(0).topic());
        assertTrue(last(out, STATUS).get("online").isNull());
        assertEquals("BRIDGE_RESTART", last(out, RPM).get("staleReason").asText());
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        JsonNode r = last(ndata(77, rpm(77)), RPM);
        assertEquals("LIVE", r.get("state").asText());
        assertEquals("E1@1000", r.get("generation").asText());
    }

    @Test void certificatesOutsideRecovery_areIgnored() throws Exception {
        liveSessionUpToSeq(3);
        assertTrue(core.onMessage(CERT_NBIRTH, nbirthPayload(9000)).isEmpty());
        assertEquals("E1@1000", last(ndata(4, rpm(4)), RPM).get("generation").asText());
    }

    private static List<Integer> rpmValues(List<Publication> ps) throws Exception {
        List<Integer> out = new java.util.ArrayList<>();
        for (Publication p : ps) if (p.topic().equals(RPM)) out.add(JSON.readTree(p.json()).get("value").asInt());
        return out;
    }
}
