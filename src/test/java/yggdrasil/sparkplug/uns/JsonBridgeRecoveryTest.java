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
    private JsonBridgeCore core = new JsonBridgeCore("G1", () -> now[0], 16, 500);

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

    /** The edge may have restarted while the bridge was away, so its DATA cannot be read with the birth known before. */
    @Test void reconnect_rejectsDataUntilTheCertificate_andTakesTheNewSession() throws Exception {
        liveSessionUpToSeq(40);
        core.reconnected();
        assertEquals(List.of(), ndata(5, rpm(5)), "DATA before the certificate has no known generation");
        core.onMessage(CERT_NBIRTH, nbirthPayload(4500));
        JsonNode r = last(ndata(6, rpm(6)), RPM);
        assertEquals("LIVE", r.get("state").asText());
        assertEquals("E1@4500", r.get("generation").asText());
        assertEquals(6, r.get("value").asInt());
    }

    @Test void reconnect_aDeathBeforeTheCertificateIsStillReported() throws Exception {
        liveSessionUpToSeq(40);
        core.reconnected();
        List<Publication> out = core.onMessage("spBv1.0/G1/NDEATH/E1", wire(5000, null, bdSeq(0)));
        assertFalse(last(out, STATUS).get("online").asBoolean(true));
        assertFalse(last(out, STATUS).has("recovery"), "an edge known offline is not waiting to recover");
    }

    private static final String D1 = "spBv1.0/G1/%s/E1/D1", CERT_D1 = "$sparkplug/certificates/spBv1.0/G1/DBIRTH/E1/D1";
    private static final String D1_TEMP = "uns/v1/G1/E1/D1/Temp", D1_OLD = "uns/v1/G1/E1/D1/Old";

    private static Metric aliasedOld() throws Exception {
        return new MetricBuilder("Old", MetricDataType.Double, 0.0).alias(7L).timestamp(null).createMetric();
    }

    private List<Publication> device(String type, long timestamp, long seq, Metric... metrics) throws Exception {
        return core.onMessage(D1.formatted(type), wire(timestamp, seq, metrics));
    }

    /** Device D1 of session 1000 has alias 7 for "Old"; then the bridge loses the broker and comes back. */
    private void deviceSessionThenReconnect() throws Exception {
        liveSessionUpToSeq(2);
        device("DBIRTH", 1100, 3, aliasedOld());
        core.reconnected();
    }

    @Test void reconnect_aLiveDbirthBeforeTheCertificateIsKept() throws Exception {
        deviceSessionThenReconnect();
        device("DBIRTH", 6000, 9, aliasedTemp(1.0));
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1100, 3L, aliasedOld()));   // the older birth does not replace it
        List<Publication> out = device("DDATA", 6100, 10, aliasOnly(20.0));
        assertEquals(20.0, last(out, D1_TEMP).get("value").asDouble());
        assertTrue(none(out, D1_OLD), "alias 7 now names Temp");
    }

    @Test void reconnect_anAliasIsNotReadWithTheBirthKnownBefore() throws Exception {
        deviceSessionThenReconnect();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        assertTrue(none(device("DDATA", 6100, 10, aliasOnly(20.0)), D1_OLD), "its DBIRTH may have changed meanwhile");
    }

    @Test void reconnect_aNodeAliasStaysValidInTheSameSession() throws Exception {
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1000, 0L, bdSeq(0), aliasedTemp(1.0)));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, wire(1000, 0L, bdSeq(0), aliasedTemp(1.0)));
        assertEquals(20.0, last(ndata(9, aliasOnly(20.0)), "uns/v1/G1/E1/_node/Temp").get("value").asDouble());
    }

    @Test void reconnect_aDdeathBeforeTheCertificateIsKept_untilTheNextDbirth() throws Exception {
        deviceSessionThenReconnect();
        device("DDEATH", 6000, 9);
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1100, 3L, aliasedTemp(1.0)));   // a certificate outlives the death
        assertTrue(none(device("DDATA", 6100, 10, temp(20.0)), D1_TEMP), "dead until its next DBIRTH");
        device("DBIRTH", 6200, 11, aliasedTemp(1.0));
        assertEquals("LIVE", last(device("DDATA", 6300, 12, temp(21.0)), D1_TEMP).get("state").asText());
    }

    @Test void reconnect_aDdeathOfAnEarlierSessionDoesNotCount() throws Exception {
        deviceSessionThenReconnect();
        device("DDEATH", 6000, 9);
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        core.onMessage(CERT_D1, wire(9100, 1L, aliasedTemp(1.0)));
        assertEquals("LIVE", last(device("DDATA", 9200, 2, temp(20.0)), D1_TEMP).get("state").asText());
    }

    @Test void reconnect_aLateDbirthDoesNotUndoANewerDdeath() throws Exception {
        deviceSessionThenReconnect();
        device("DDEATH", 6000, 10);
        device("DBIRTH", 5900, 9, aliasedTemp(1.0));
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        assertTrue(none(device("DDATA", 6100, 11, temp(20.0)), D1_TEMP));
    }

    @Test void reconnect_aDbirthWithoutATimeIsNotReadIntoANewSession() throws Exception {
        deviceSessionThenReconnect();
        core.onMessage(D1.formatted("DBIRTH"), new SparkplugBPayloadBuilder().setSeq(9L).addMetric(aliasedOld()).createPayload());
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        assertTrue(none(device("DDATA", 9100, 2, aliasOnly(20.0)), D1_OLD));
    }

    @Test void reconnect_seqDecidesBetweenMessagesOfTheSameMillisecond() throws Exception {
        for (boolean wrap : new boolean[] {false, true}) {
            deviceSessionThenReconnect();
            device("DDEATH", 6000, wrap ? 0 : 10);
            device("DBIRTH", 6000, wrap ? 255 : 9, aliasedTemp(1.0));   // sent before the death
            core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
            assertTrue(none(device("DDATA", 6100, 11, temp(20.0)), D1_TEMP));

            deviceSessionThenReconnect();
            device("DDEATH", 6000, wrap ? 255 : 9);
            device("DBIRTH", 6000, wrap ? 0 : 10, aliasedTemp(1.0));   // sent after it
            core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
            assertEquals(20.0, last(device("DDATA", 6100, wrap ? 1 : 11, aliasOnly(20.0)), D1_TEMP).get("value").asDouble());
        }
    }

    @Test void reconnect_aDbirthCertificateAfterTheFirstDataIsStillTaken() throws Exception {
        deviceSessionThenReconnect();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        ndata(9, rpm(9));
        core.onMessage(CERT_D1, wire(5000, 5L, aliasedTemp(1.0)));
        assertEquals(20.0, last(device("DDATA", 6100, 10, aliasOnly(20.0)), D1_TEMP).get("value").asDouble());
        device("DBIRTH", 6200, 11, aliasedOld());
        core.onMessage(CERT_D1, wire(5000, 5L, aliasedTemp(1.0)));   // older than the live one
        assertEquals(21.0, last(device("DDATA", 6300, 12, aliasOnly(21.0)), D1_OLD).get("value").asDouble());
        device("DDEATH", 6400, 13);
        core.onMessage(CERT_D1, wire(6200, 11L, aliasedOld()));
        assertTrue(none(device("DDATA", 6500, 14, temp(22.0)), D1_TEMP), "a certificate does not undo a live DDEATH");
    }

    @Test void reconnect_twice_forgetsTheDeathOfAnUnknownSession() throws Exception {
        liveSessionUpToSeq(40);
        core.reconnected();
        ndeath(1);
        core.reconnected();   // an edge that starts again repeats its bdSeq, so an earlier death says nothing about this session
        core.onMessage(CERT_NBIRTH, wire(4500, 0L, bdSeq(1)));
        assertEquals("LIVE", last(ndata(6, rpm(6)), RPM).get("state").asText());
    }

    @Test void reconnect_aLateDdeathDoesNotUndoANewerDbirth() throws Exception {
        for (boolean certificate : new boolean[] {false, true}) {
            deviceSessionThenReconnect();
            if (certificate) core.onMessage(CERT_D1, wire(6000, 10L, aliasedTemp(1.0)));
            else device("DBIRTH", 6000, 10, aliasedTemp(1.0));
            if (certificate) device("DDEATH", 5900, 9);
            core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
            if (!certificate) device("DDEATH", 5900, 9);
            assertEquals(20.0, last(device("DDATA", 6100, certificate ? 10 : 11, aliasOnly(20.0)), D1_TEMP).get("value").asDouble());
        }
    }

    @Test void restart_aDeathOfTheKnownSessionCounts_andANewerSessionIsStillTaken() throws Exception {
        JsonBridgeCore restarted = new JsonBridgeCore("G1");
        liveSessionUpToSeq(3);
        restarted.restore(Map.of(STATUS, core.reconnected().get(0).json()));
        assertFalse(last(restarted.onMessage("spBv1.0/G1/NDEATH/E1", wire(5000, null, bdSeq(0))), STATUS).get("online").asBoolean(true));
        assertEquals(List.of(), restarted.onMessage(CERT_NBIRTH, nbirthPayload(1000)));
        assertTrue(none(restarted.onMessage("spBv1.0/G1/NDATA/E1", wire(5100, 4L, rpm(4))), RPM));
        restarted.onMessage(CERT_NBIRTH, nbirthPayload(9000));   // bdSeq 0 again, as after a process start
        assertEquals("E1@9000", last(restarted.onMessage("spBv1.0/G1/NDATA/E1", wire(9100, 6L, rpm(6))), RPM).get("generation").asText());
    }

    @Test void reconnect_twice_keepsADdeath() throws Exception {
        deviceSessionThenReconnect();
        device("DDEATH", 6000, 9);
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1100, 3L, aliasedTemp(1.0)));
        assertTrue(none(device("DDATA", 6100, 10, temp(20.0)), D1_TEMP));
    }

    @Test void aDbirthThatRevealsAResetIsKept_andOldAliasesAreNot() throws Exception {
        liveSessionUpToSeq(2);
        device("DBIRTH", 1100, 3, aliasedOld());
        for (int s = 4; s <= 40; s++) ndata(s, rpm(s));
        device("DBIRTH", 6000, 1, aliasedTemp(1.0));
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        List<Publication> out = device("DDATA", 6100, 2, aliasOnly(20.0));
        assertTrue(none(out, D1_OLD));
        assertEquals(20.0, last(out, D1_TEMP).get("value").asDouble());
    }

    @Test void theDeathOfANewSessionCountsAlsoAfterALateOneAndAfterARestart() throws Exception {
        liveSessionUpToSeq(40);
        core.reconnected();
        ndeath(0);
        ndeath(1);
        assertFalse(last(core.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(1))), STATUS).get("online").asBoolean(true));
        assertTrue(none(ndata(6, rpm(6)), RPM));

        JsonBridgeCore restarted = new JsonBridgeCore("G1");
        restarted.restore(retainedOutput());
        restarted.onMessage("spBv1.0/G1/NDEATH/E1", wire(5000, null, bdSeq(1)));
        assertFalse(last(restarted.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(1))), STATUS).get("online").asBoolean(true));
        assertTrue(none(restarted.onMessage("spBv1.0/G1/NDATA/E1", wire(9100, 6L, rpm(6))), RPM));
    }

    private List<Publication> ndeath(long bdSeq) throws Exception {
        return core.onMessage("spBv1.0/G1/NDEATH/E1", wire(5000, null, bdSeq(bdSeq)));
    }

    /** The Will of the session before arrives late; the certificate shows a newer one. */
    @Test void reconnect_aLateDeathDoesNotKeepTheNewSessionOut() throws Exception {
        liveSessionUpToSeq(40);
        core.reconnected();
        ndeath(0);
        assertEquals(List.of(), core.onMessage(CERT_NBIRTH, nbirthPayload(1000)), "the certificate of the dead session");
        assertTrue(none(ndata(41, rpm(41)), RPM));
        JsonNode st = last(core.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(1))), STATUS);
        assertTrue(st.get("online").isNull(), "a certificate is no proof of life");
        assertEquals("E1@9000", last(core.onMessage("spBv1.0/G1/NDATA/E1", wire(9001, 6L, rpm(6))), RPM).get("generation").asText());
    }

    @Test void reconnect_theDeathOfTheNewSessionIsKeptUntilItsCertificate() throws Exception {
        liveSessionUpToSeq(40);
        core.reconnected();
        assertEquals(List.of(), ndeath(1));   // not the session known so far
        JsonNode st = last(core.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(1))), STATUS);
        assertEquals("E1@9000", st.get("generation").asText());
        assertFalse(st.get("online").asBoolean(true));
        assertTrue(none(ndata(6, rpm(6)), RPM));
    }

    @Test void reconnect_aLiveBirthEndsTheWaitWithoutACertificate() throws Exception {
        liveSessionUpToSeq(40);
        core.reconnected();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        assertEquals("E1@9000", last(at("NDATA", 9001, 1L, rpm(1)), RPM).get("generation").asText());
    }

    /** A broker that lost its latest retained messages hands out an earlier session's certificate. */
    @Test void reconnect_anEarlierCertificateDoesNotBringBackAnEarlierSession() throws Exception {
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(4500));
        ndata(1, rpm(1));
        core.reconnected();
        assertEquals(List.of(), core.onMessage(CERT_NBIRTH, nbirthPayload(1000)));
        assertTrue(none(ndata(2, rpm(2)), RPM), "still waiting");
        now[0] += JsonBridgeCore.DEFAULT_RECOVERY_MILLIS;
        assertTrue(last(core.tick(), STATUS).get("recovery").get("overdue").asBoolean(), "the alarm tells the operator");
        core.onMessage(CERT_NBIRTH, nbirthPayload(4500));
        assertEquals("E1@4500", last(ndata(3, rpm(3)), RPM).get("generation").asText());
    }

    @Test void restart_anEarlierCertificateDoesNotBringBackAnEarlierSession() throws Exception {
        JsonBridgeCore restarted = new JsonBridgeCore("G1");
        restarted.restore(retainedOutput());   // generation E1@1000
        assertEquals(List.of(), restarted.onMessage(CERT_NBIRTH, nbirthPayload(500)));
        assertTrue(none(restarted.onMessage("spBv1.0/G1/NDATA/E1", wire(5000, 41L, rpm(41))), RPM));
    }

    @Test void anEarlierLiveBirthIsStillTaken() throws Exception {   // the edge's clock was set back
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        core.reconnected();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        assertEquals("E1@1000", last(ndata(1, rpm(1)), RPM).get("generation").asText());
    }

    /** The values cannot be followed any more, so they do not wait for the reconnect to go STALE. */
    @Test void disconnected_marksValuesStaleAtOnce_andNothingWaitingGoesOutLive() throws Exception {
        liveSessionUpToSeq(3);
        ndata(5, rpm(5));   // waits for seq 4
        List<Publication> out = core.disconnected();
        assertTrue(last(out, STATUS).get("online").isNull());
        assertFalse(last(out, STATUS).get("ready").asBoolean());
        assertEquals("BRIDGE_RESTART", last(out, RPM).get("staleReason").asText());
        now[0] += 10_000;
        assertTrue(none(core.tick(), RPM));
        now[0] += JsonBridgeCore.DEFAULT_RECOVERY_MILLIS;
        assertTrue(last(core.tick(), STATUS).get("recovery").get("overdue").asBoolean());
        assertFalse(last(core.reconnected(), STATUS).get("recovery").get("overdue").asBoolean(), "certificates can come only from now on");
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        assertEquals(9, last(ndata(9, rpm(9)), RPM).get("value").asInt());
    }

    @Test void disconnected_anOfflineEdgeStaysOffline() throws Exception {
        liveSessionUpToSeq(3);
        ndeath(0);
        core.disconnected();
        assertFalse(last(core.reconnected(), STATUS).has("recovery"));
    }

    private long clock;

    private static Metric nodeAlias(String name) throws Exception {
        return new MetricBuilder(name, MetricDataType.Int32, 1).alias(5L).timestamp(null).createMetric();
    }

    private static Metric nodeAliasOnly(int v) throws Exception {
        return new MetricBuilder(5L, MetricDataType.Int32, v).timestamp(null).createMetric();
    }

    @Test void reconnect_aNewSessionsNodeAliasComesFromItsCertificate() throws Exception {
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1000, 0L, bdSeq(0), nodeAlias("Old")));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, wire(4500, 0L, bdSeq(1), nodeAlias("Rpm")));
        assertEquals(8, last(ndata(4, nodeAliasOnly(8)), RPM).get("value").asInt());
    }

    @Test void restart_aNodeAliasComesFromTheCertificate() throws Exception {
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1000, 0L, bdSeq(0), rpm(1)));
        JsonBridgeCore restarted = new JsonBridgeCore("G1");
        restarted.restore(retainedOutput());
        restarted.onMessage(CERT_NBIRTH, wire(1000, 0L, bdSeq(0), nodeAlias("Rpm")));
        assertEquals(8, last(restarted.onMessage("spBv1.0/G1/NDATA/E1", wire(5000, 4L, nodeAliasOnly(8))), RPM).get("value").asInt());
    }

    /** The broker may send the certificate of a birth before the birth itself, while earlier DATA still waits for a gap. */
    @Test void reconnect_aCertificateDoesNotRenameEarlierDataOfAKnownDevice() throws Exception {
        deviceSessionThenReconnect();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1100, 1L, aliasedOld()));
        ndata(10, rpm(10));
        device("DDATA", 5200, 12, aliasOnly(12.0));   // waits for 11
        core.onMessage(CERT_D1, wire(5300, 13L, aliasedTemp(1.0)));
        List<Publication> out = ndata(11, rpm(11));
        assertTrue(none(out, D1_TEMP));
        assertEquals(12.0, last(out, D1_OLD).get("value").asDouble());
    }

    @Test void reconnect_aCertificateDoesNotRenameEarlierDataOfADeviceKnownOnlyFromIt() throws Exception {
        deviceSessionThenReconnect();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        ndata(10, rpm(10));
        device("DDATA", 5200, 12, aliasOnly(12.0));   // read with a birth the bridge never saw
        core.onMessage(CERT_D1, wire(5300, 13L, aliasedTemp(1.0)));
        assertTrue(none(ndata(11, rpm(11)), D1_TEMP));
        device("DBIRTH", 5300, 13, aliasedTemp(1.0));
        assertEquals(14.0, last(device("DDATA", 5400, 14, aliasOnly(14.0)), D1_TEMP).get("value").asDouble());
    }

    /** The certificate of a new session can come before the last DATA of the session before it. */
    @Test void reconnect_dataSentBeforeTheCertificatesSessionIsNotTakenForItsData() throws Exception {
        liveSessionUpToSeq(40);
        core.reconnected();
        core.onMessage(CERT_NBIRTH, wire(5001, 0L, bdSeq(1), nodeAlias("Rpm")));
        assertEquals(List.of(), ndata(41, rpm(41)));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(5001, 0L, bdSeq(1), rpm(1)));
        assertEquals("E1@5001", last(core.onMessage("spBv1.0/G1/NDATA/E1", wire(5002, 1L, rpm(2))), RPM).get("generation").asText());
    }

    /** The broker may still hand out the earlier session's certificate, and the new one only after live messages. */
    @Test void reconnect_aNewerNbirthCertificateIsTakenAfterTheFirstLiveMessage() throws Exception {
        deviceSessionThenReconnect();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        device("DBIRTH", 9001, 1, aliasedTemp(1.0));
        List<Publication> out = core.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(1)));
        assertEquals("E1@9000", last(out, STATUS).get("generation").asText());
        assertEquals("STALE", last(out, D1_TEMP).get("state").asText());
        JsonNode n = last(device("DDATA", 9002, 2, aliasOnly(2.0)), D1_TEMP);
        assertEquals("E1@9000 LIVE 2.0", n.get("generation").asText() + " " + n.get("state").asText() + " " + n.get("value"));
        assertEquals(0, last(out, STATUS).get("counters").get("seqGaps").asInt());
    }

    @Test void reconnect_aNewerNbirthCertificateKeepsTheDdeathSentAfterIt() throws Exception {
        deviceSessionThenReconnect();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        device("DBIRTH", 9001, 1, aliasedTemp(1.0));
        device("DDEATH", 9002, 2);
        core.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(1)));
        assertTrue(none(device("DDATA", 9003, 3, temp(3.0)), D1_TEMP));
    }

    @Test void reconnect_aDbirthCertificateSurvivesTheNewerNbirthCertificateAfterIt() throws Exception {
        deviceSessionThenReconnect();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(9001, 1L, aliasedTemp(1.0)));
        core.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(1)));
        assertEquals(5.0, last(device("DDATA", 9005, 5, aliasOnly(5.0)), D1_TEMP).get("value").asDouble());
    }

    @Test void reconnect_aHeldLiveDbirthSurvivesTheNewerNbirthCertificateAfterIt() throws Exception {
        deviceSessionThenReconnect();
        device("DBIRTH", 9001, 1, aliasedTemp(1.0));
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(1)));
        assertEquals(2.0, last(device("DDATA", 9002, 2, aliasOnly(2.0)), D1_TEMP).get("value").asDouble());
    }

    private List<Publication> at(String type, long ts, Long seq, Metric... metrics) throws Exception {
        return core.onMessage("spBv1.0/G1/" + type + (type.startsWith("D") ? "/E1/D1" : "/E1"), wire(ts, seq, metrics));
    }

    @Test void reconnect_messagesWaitingInTheWindowDoNotMoveToTheNewerSession() throws Exception {
        clock = 0;
        core = new JsonBridgeCore("G1", () -> clock, JsonBridgeCore.DEFAULT_WINDOW_MESSAGES, JsonBridgeCore.DEFAULT_WINDOW_MILLIS);
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        at("NDATA", 5000, 10L, rpm(10));
        at("NDATA", 5200, 12L, rpm(12));   // waits for 11
        at("NDATA", 9001, 1L, rpm(1));     // of the new session, taken for a duplicate
        core.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(1)));
        clock += JsonBridgeCore.DEFAULT_WINDOW_MILLIS;
        assertTrue(none(core.tick(), RPM));
        assertEquals(2, last(at("NDATA", 9002, 2L, rpm(2)), RPM).get("value").asInt());
    }

    @Test void reconnect_aMessageStillWaitingWhenTheNewSessionIsAlreadyFollowedIsDropped() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        at("NDATA", 5000, 0L, rpm(10));
        at("NDATA", 5200, 3L, rpm(13));   // waits for 1 and 2
        at("NDATA", 9001, 1L, rpm(1));    // of the new session, and the next in order
        core.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(1)));
        clock += JsonBridgeCore.DEFAULT_WINDOW_MILLIS;
        assertTrue(none(core.tick(), RPM));
        assertEquals(2, last(at("NDATA", 9002, 2L, rpm(2)), RPM).get("value").asInt());
    }

    @Test void reconnect_aLateMessageOfTheSessionBeforeIsNotTakenAfterTheFirstLiveOne() throws Exception {
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        at("NDATA", 9001, 1L, rpm(1));
        assertEquals(List.of(), at("NDATA", 8000, 2L, rpm(99)));   // or the clock was set back: known later
        assertEquals("LIVE 2", last(at("NDATA", 9002, 2L, rpm(2)), RPM).get("state").asText() + " 2");
    }

    @Test void reconnect_oneOfTimeAndSeqIsEnoughToTellThatDataIsEarlierThanABirth() throws Exception {
        for (int c = 0; c < 3; c++) {
            core = new JsonBridgeCore("G1");
            deviceSessionThenReconnect();
            core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
            core.onMessage(CERT_D1, wire(1100, 1L, aliasedOld()));
            at("DDATA", 5000, 11L, aliasOnly(1.0));
            core.onMessage(CERT_D1, wire(5300, 13L, aliasedTemp(1.0)));
            SparkplugBPayloadBuilder b = new SparkplugBPayloadBuilder().addMetric(aliasOnly(12.0));
            if (c == 0) b.setTimestamp(new java.util.Date(5200));
            if (c == 1) b.setSeq(12L);
            assertTrue(none(core.onMessage("spBv1.0/G1/DDATA/E1/D1", b.createPayload()), D1_TEMP), "case " + c);
            assertEquals(14.0, last(at("DDATA", 5400, c == 1 ? 13L : 12L, aliasOnly(14.0)), D1_TEMP).get("value").asDouble());
        }
    }

    @Test void reconnect_aDdeathInTheMillisecondOfTheHeldDbirthCountsWithoutASeq() throws Exception {
        deviceSessionThenReconnect();
        at("DBIRTH", 5100, null, aliasedTemp(1.0));
        at("DDEATH", 5100, null);
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        assertTrue(none(at("DDATA", 5200, 7L, temp(7.0)), D1_TEMP));
    }

    @Test void reconnect_anEarlierCertificateDoesNotBringBackNamesAnUntimedDbirthEnded() throws Exception {
        deviceSessionThenReconnect();
        at("DBIRTH", 5100, 5L, aliasedOld());
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", new SparkplugBPayloadBuilder().setSeq(6L).addMetric(aliasedTemp(1.0)).createPayload());
        core.onMessage(CERT_D1, wire(5150, 5L, aliasedOld()));
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        assertTrue(none(at("DDATA", 5300, 7L, aliasOnly(7.0)), D1_OLD));
    }

    @Test void reconnect_anEarlierDbirthCertificateAfterANewerOneIsAskedAboutOnce() throws Exception {
        for (boolean applied : new boolean[] {false, true}) {
            core = new JsonBridgeCore("G1");
            deviceSessionThenReconnect();
            core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
            core.onMessage(CERT_D1, wire(3000, 8L, aliasedTemp(1.0)));
            if (applied) at("DDATA", 3100, 9L, aliasOnly(9.0));
            assertTrue(core.drainCertificateRequests().isEmpty());
            core.onMessage(CERT_D1, wire(2000, 4L, aliasedOld()));
            assertFalse(core.drainCertificateRequests().isEmpty());
            core.onMessage(CERT_D1, wire(3000, 8L, aliasedTemp(1.0)));   // the one the broker keeps
            core.onMessage(CERT_D1, wire(2000, 4L, aliasedOld()));       // a broker that always mixes them up is not asked for ever
            assertTrue(core.drainCertificateRequests().isEmpty());
            core.onMessage(CERT_D1, wire(3000, 8L, aliasedTemp(1.0)));
            assertEquals(10.0, last(at("DDATA", 3200, applied ? 10L : 9L, aliasOnly(10.0)), D1_TEMP).get("value").asDouble());
        }
    }

    @Test void reconnect_anEarlierSessionsDbirthCertificateDoesNotEndADeviceBornInThisOne() throws Exception {
        deviceSessionThenReconnect();
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        core.onMessage(CERT_D1, wire(9001, 1L, aliasedTemp(1.0)));
        at("DDATA", 9002, 2L, aliasOnly(2.0));
        core.onMessage(CERT_D1, wire(1100, 1L, aliasedOld()));
        assertEquals(3.0, last(at("DDATA", 9003, 3L, aliasOnly(3.0)), D1_TEMP).get("value").asDouble());
    }

    private static Metric named(String name, long alias) throws Exception {
        return new MetricBuilder(name, MetricDataType.Double, 1.0).alias(alias).createMetric();
    }

    private void timedCore() {
        clock = 0;
        core = new JsonBridgeCore("G1", () -> clock, JsonBridgeCore.DEFAULT_WINDOW_MESSAGES, JsonBridgeCore.DEFAULT_WINDOW_MILLIS);
    }

    @Test void reconnect_anEdgeWhoseClockWasSetBackDuringItsSessionIsFollowedAgain() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        assertEquals(List.of(), at("NDATA", 4000, 1L, rpm(1)));
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        List<Publication> both = at("NDATA", 5000, 2L, rpm(2));
        assertEquals(List.of(1, 2), both.stream().filter(p -> p.topic().equals(RPM)).map(p -> value(p)).toList());   // nothing is lost
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        assertEquals("LIVE", last(at("NDATA", 5001, 3L, rpm(3)), RPM).get("state").asText());   // at once: the change is known
    }

    @Test void reconnect_aClockSetBackAfterAnUnseenNbirthOnlyDelaysTheValues() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        assertEquals("LIVE", last(at("NDATA", 9001, 1L, rpm(1)), RPM).get("state").asText());
        assertEquals(List.of(), at("NDATA", 5000, 2L, rpm(2)));
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS - 1;
        assertEquals(List.of(), core.tick());
        clock++;   // late messages of an earlier session would not go on this long
        assertEquals("LIVE", last(at("NDATA", 5001, 3L, rpm(3)), RPM).get("state").asText());
        assertEquals("LIVE", last(at("NDATA", 5002, 4L, rpm(4)), RPM).get("state").asText());
    }

    @Test void reconnect_aDbirthCertificateFromBeforeTheClockWasSetBackIsIgnored() throws Exception {
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        at("DBIRTH", 9001, 1L, aliasedOld());
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(100));
        core.reconnected();
        at("DBIRTH", 105, 2L, aliasedTemp(1.0));
        core.onMessage(CERT_NBIRTH, nbirthPayload(100));
        core.onMessage(CERT_D1, wire(9001, 1L, aliasedOld()));
        assertEquals(3.0, last(at("DDATA", 106, 3L, aliasOnly(3.0)), D1_TEMP).get("value").asDouble());
    }

    @Test void reconnect_aGapDoesNotEndWhileMessagesAreOlderThanTheSession() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        at("NDATA", 9100, 10L, rpm(10));
        at("NDATA", 9200, 12L, rpm(12));   // waits for 11
        at("NDATA", 5000, 13L, rpm(13));
        clock += JsonBridgeCore.DEFAULT_WINDOW_MILLIS;
        assertEquals("LIVE 12", state(core.tick()));   // of this session, whatever 13 is
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        assertEquals("STALE 12", state(core.tick()));   // 13 may be newer
        assertEquals("LIVE 14", state(at("NDATA", 5001, 14L, rpm(14))));
    }

    @Test void reconnect_aDbirthCertificateIsTakenOnceTheClockHasPassedTheEarlierSession() throws Exception {
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(100));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(100));
        core.onMessage(CERT_D1, wire(9500, 7L, aliasedTemp(1.0)));
        assertEquals(8.0, last(at("DDATA", 9501, 8L, aliasOnly(8.0)), D1_TEMP).get("value").asDouble());
    }

    @Test void reconnect_aCertificateFromBeforeAClockChangeNeverReplacesTheLiveNames() throws Exception {
        for (long seq : new long[] {1, 3, 6}) {   // behind, equal to and ahead of the live DBIRTH
            core = new JsonBridgeCore("G1");
            deviceSessionThenReconnect();
            at("DBIRTH", 5001, 3L, aliasedTemp(1.0));
            core.onMessage(CERT_D1, wire(9000, seq, aliasedOld()));
            core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
            for (long s = 4; s < 12; s++) assertTrue(none(at("DDATA", 5000 + s, s, aliasOnly(s)), D1_OLD));
            assertEquals(12.0, last(at("DDATA", 9100, 12L, aliasOnly(12.0)), D1_TEMP).get("value").asDouble());   // the clock is past it
        }
    }

    @Test void reconnect_aHeldLiveDbirthEndsTheCertificateFromBeforeAClockChange() throws Exception {
        deviceSessionThenReconnect();
        core.onMessage(CERT_D1, wire(9000, 3L, aliasedOld()));
        at("DBIRTH", 5001, 3L, aliasedTemp(1.0));
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        assertEquals(4.0, last(at("DDATA", 9100, 4L, aliasOnly(4.0)), D1_TEMP).get("value").asDouble());
    }

    @Test void reconnect_theCertificateOfTheLiveDbirthEndsTheOnesThatCameBeforeIt() throws Exception {
        deviceSessionThenReconnect();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(5010, 6L, aliasedOld()));   // of an earlier session; its seq is ahead by chance
        at("DBIRTH", 5001, 4L, aliasedTemp(1.0));
        core.onMessage(CERT_D1, wire(5001, 4L, aliasedTemp(1.0)));
        assertEquals(7.0, last(at("NDATA", 5019, 5L, rpm(7)), RPM).get("value").asDouble());
        at("NDATA", 5019, 6L, rpm(7));
        assertEquals(7.0, last(at("DDATA", 5020, 7L, aliasOnly(7.0)), D1_TEMP).get("value").asDouble());
    }

    /** No live DBIRTH was seen: the earlier session's certificate is believed until the right one comes. */
    @Test void reconnect_theRightDbirthCertificateReplacesOneFromBeforeAClockChange() throws Exception {
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(100));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(100));
        core.onMessage(CERT_D1, wire(9001, 1L, aliasedOld()));
        at("DDATA", 106, 3L, aliasOnly(3.0));
        core.onMessage(CERT_D1, wire(105, 2L, aliasedTemp(1.0)));
        assertEquals(4.0, last(at("DDATA", 107, 4L, aliasOnly(4.0)), D1_TEMP).get("value").asDouble());
    }

    @Test void reconnect_aClockSetBackAfterTheDbirthKeepsItsNames() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        at("DBIRTH", 9001, 1L, aliasedTemp(1.0));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        core.onMessage(CERT_D1, wire(9001, 1L, aliasedTemp(1.0)));
        at("DDATA", 5001, 2L, aliasOnly(1.0));
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        for (long s = 3; s < 6; s++) assertEquals((double) s, last(at("DDATA", 5000 + s, s, aliasOnly(s)), D1_TEMP).get("value").asDouble());
    }

    /** The first live message after the certificate sets the seq baseline, so the one it overtook counts as late. */
    @Test void reconnect_aDbirthOvertakenByTheFirstLiveMessageStillEndsTheOldNames() throws Exception {
        deviceSessionThenReconnect();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1100, 1L, aliasedOld()));
        at("NDATA", 5002, 29L, rpm(29));
        at("DBIRTH", 5001, 28L, aliasedTemp(1.0));
        assertEquals(30.0, last(at("DDATA", 5003, 30L, aliasOnly(30.0)), D1_TEMP).get("value").asDouble());
    }

    @Test void reconnect_aValueReadWithTheOldNamesIsWithdrawnWhenItsDbirthComesLate() throws Exception {
        deviceSessionThenReconnect();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1100, 1L, aliasedOld()));
        at("DDATA", 5002, 29L, aliasOnly(29.0));
        List<Publication> out = at("DBIRTH", 5001, 28L, aliasedTemp(1.0));
        assertEquals("STALE NOT_IN_BIRTH", last(out, D1_OLD).get("state").asText() + " " + last(out, D1_OLD).get("staleReason").asText());
        assertTrue(none(out, D1_TEMP));   // the value of the birth is older than the DATA
        assertEquals(30.0, last(at("DDATA", 5003, 30L, aliasOnly(30.0)), D1_TEMP).get("value").asDouble());
    }

    @Test void reconnect_aCertificateJustBeforeItsLiveDbirthEndsTheOnesBeforeIt() throws Exception {
        deviceSessionThenReconnect();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(5002, 15L, aliasedOld()));   // the clock was set back after it
        core.onMessage(CERT_D1, wire(5001, 2L, aliasedTemp(1.0)));
        at("DBIRTH", 5001, 2L, aliasedTemp(1.0));
        at("NDATA", 5010, 3L, rpm(3));
        assertEquals(4.0, last(at("DDATA", 5011, 4L, aliasOnly(4.0)), D1_TEMP).get("value").asDouble());
    }

    @Test void reconnect_aLateDbirthThatSwapsTheNamesWithdrawsTheValues() throws Exception {
        deviceSessionThenReconnect();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1100, 1L, named("Old", 7), named("Temp", 8)));
        assertEquals("LIVE", last(at("DDATA", 5002, 29L, aliasOnly(29.0)), D1_OLD).get("state").asText());
        List<Publication> out = at("DBIRTH", 5001, 28L, named("Temp", 7), named("Old", 8));
        assertEquals("STALE", last(out, D1_OLD).get("state").asText());
    }

    @Test void reconnect_aLaterCertificateIsTakenAfterTheDeviceDied() throws Exception {
        timedCore();
        deviceSessionThenReconnect();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        at("DBIRTH", 5001, 3L, aliasedOld());
        at("DDEATH", 5002, 4L);
        core.onMessage(CERT_D1, wire(5001, 3L, aliasedOld()));
        core.onMessage(CERT_D1, wire(5003, 5L, aliasedTemp(1.0)));   // its live DBIRTH is lost
        at("DDATA", 5005, 6L, aliasOnly(6.0));
        later(); core.tick();
        answer(5003, 5L, aliasedTemp(1.0));
        assertEquals(7.0, last(at("DDATA", 5006, 7L, aliasOnly(7.0)), D1_TEMP).get("value").asDouble());
    }

    /** The session known from a certificate only was never seen live, so it says nothing against one that was. */
    @Test void reconnect_aSessionSeenLiveIsFollowedAgainWithoutTheCertificateOfTheOther() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(100));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(100));
        at("NDATA", 110, 1L, rpm(1));
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        assertEquals("E1@100", last(at("NDATA", 5110, 2L, rpm(2)), RPM).get("generation").asText());
    }

    /** Both NBIRTHs are in order of time, so only the DBIRTH certificate of the session before is ahead of the clock. */
    @Test void reconnect_anUnseenClockChangeDoesNotBringBackTheOldNamesLater() throws Exception {
        for (boolean certificateFirst : new boolean[] {true, false}) {
            core = new JsonBridgeCore("G1");
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(10_000));
            core.reconnected();
            core.onMessage(CERT_NBIRTH, nbirthPayload(12_000));
            core.onMessage(CERT_D1, wire(14_000, 7L, aliasedOld()));
            if (certificateFirst) core.onMessage(CERT_D1, wire(12_005, 1L, aliasedTemp(1.0)));
            at("DBIRTH", 12_005, 1L, aliasedTemp(1.0));
            if (!certificateFirst) core.onMessage(CERT_D1, wire(12_005, 1L, aliasedTemp(1.0)));
            for (long s = 2; s < 12; s++) assertEquals((double) s, last(at("DDATA", 12_500 + 500 * s, s, aliasOnly(s)), D1_TEMP).get("value").asDouble());
        }
    }

    @Test void reconnect_aDbirthBeforeTheClockChangeIsKnownCountsOnceItIs() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        core.onMessage(CERT_D1, wire(9001, 1L, aliasedOld()));
        assertEquals("LIVE", last(at("DDATA", 9002, 2L, aliasOnly(2.0)), D1_OLD).get("state").asText());
        at("DBIRTH", 5000, 3L, aliasedTemp(1.0));
        core.onMessage(CERT_D1, wire(5000, 3L, aliasedTemp(1.0)));
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        assertEquals(4.0, last(at("DDATA", 8999, 4L, aliasOnly(4.0)), D1_TEMP).get("value").asDouble());
        assertEquals(5.0, last(at("DDATA", 9100, 5L, aliasOnly(5.0)), D1_TEMP).get("value").asDouble());
    }

    @Test void reconnect_aDbirthOfTheSessionBeforeDoesNotCountWhenTheKnownOneGoesOn() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        core.onMessage(CERT_D1, wire(9001, 1L, aliasedTemp(1.0)));
        at("DBIRTH", 5000, 200L, aliasedOld());
        assertEquals(2.0, last(at("DDATA", 9002, 2L, aliasOnly(2.0)), D1_TEMP).get("value").asDouble());
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        at("NDATA", 5001, 3L, rpm(1));
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        at("NDATA", 5002, 4L, rpm(1));
        assertEquals(3.0, last(at("DDATA", 9003, 5L, aliasOnly(3.0)), D1_TEMP).get("value").asDouble());
    }

    /** A broker that looks up the retained message while a new one arrives could send them the wrong way round. */
    @Test void reconnect_aSessionFollowedByMistakeIsLeftWhenTheOtherCertificateComesAgain() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(2000));
        at("NDATA", 2001, 1L, rpm(1));
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        assertEquals("E1@1000", last(at("NDATA", 2002, 2L, rpm(2)), RPM).get("generation").asText());
        assertFalse(core.drainCertificateRequests().isEmpty());
        core.onMessage(CERT_NBIRTH, nbirthPayload(2000));   // the answer
        assertEquals("E1@2000", last(at("NDATA", 2003, 3L, rpm(3)), RPM).get("generation").asText());
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));   // and if it is the older one after all, that is final
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        at("NDATA", 2004, 4L, rpm(4));
        assertFalse(core.drainCertificateRequests().isEmpty());   // for the names of its devices
        core.onMessage(CERT_NBIRTH, nbirthPayload(2000));
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        assertEquals("E1@1000", last(at("NDATA", 2005, 5L, rpm(5)), RPM).get("generation").asText());
        assertTrue(core.drainCertificateRequests().isEmpty());
    }

    @Test void reconnect_aValueReadWithTheOldNamesIsWithdrawnWhenTheCertificateOfItsDbirthComesFirst() throws Exception {
        deviceSessionThenReconnect();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1100, 1L, aliasedOld()));
        assertEquals("LIVE", last(at("DDATA", 5002, 29L, aliasOnly(29.0)), D1_OLD).get("state").asText());
        List<Publication> out = new java.util.ArrayList<>(core.onMessage(CERT_D1, wire(5001, 28L, aliasedTemp(1.0))));
        assertEquals("STALE", last(out, D1_OLD).get("state").asText());   // now: the device may send nothing for long
        out.addAll(at("DDATA", 5003, 30L, aliasOnly(30.0)));
        assertEquals("STALE NOT_IN_BIRTH", last(out, D1_OLD).get("state").asText() + " " + last(out, D1_OLD).get("staleReason").asText());
        assertEquals("30.0 LIVE", last(out, D1_TEMP).get("value").asDouble() + " " + last(out, D1_TEMP).get("state").asText());
        assertTrue(none(at("DBIRTH", 5001, 28L, aliasedTemp(1.0)), D1_TEMP));   // still LIVE
    }

    @Test void reconnect_aCertificateThatSwapsTheNamesWithdrawsTheValues() throws Exception {
        deviceSessionThenReconnect();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1100, 1L, named("Old", 7), named("Temp", 8)));
        at("DDATA", 5002, 29L, aliasOnly(29.0));
        List<Publication> out = new java.util.ArrayList<>(core.onMessage(CERT_D1, wire(5001, 28L, named("Temp", 7), named("Old", 8))));
        out.addAll(at("DDATA", 5003, 30L, aliasOnly(30.0)));
        assertEquals("STALE", last(out, D1_OLD).get("state").asText());
        assertEquals("LIVE", last(out, D1_TEMP).get("state").asText());
    }

    @Test void reconnect_theLaterOfTheDeviceMessagesBeforeAClockChangeIsKnownCounts() throws Exception {
        for (boolean swapped : new boolean[] {true, false}) {
            timedCore();
            core.reconnected();
            core.onMessage(CERT_NBIRTH, nbirthPayload(90000));
            core.onMessage(CERT_D1, wire(90001, 1L, aliasedOld()));
            at("DDATA", 90002, 2L, aliasOnly(2.0));
            if (!swapped) at("DDEATH", 5000, 3L);
            at("DBIRTH", 5001, 4L, aliasedTemp(4.0));
            if (swapped) at("DDEATH", 5000, 3L);   // sent before it
            core.onMessage(CERT_D1, wire(5001, 4L, aliasedTemp(4.0)));
            clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
            assertEquals(5.0, last(at("DDATA", 10001, 5L, aliasOnly(5.0)), D1_TEMP).get("value").asDouble());
        }
    }

    /** By time alone the one of the session before is later. */
    @Test void reconnect_aDeviceMessageOfTheSessionBeforeDoesNotHideOneAfterTheClockChange() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(90000));
        at("DDEATH", 89000, 200L);
        at("DBIRTH", 5001, 4L, aliasedTemp(4.0));
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        assertEquals(5.0, last(at("DDATA", 10001, 5L, aliasOnly(5.0)), D1_TEMP).get("value").asDouble());
    }

    /** The device died at 2,400 s; the edge then started again at 1,200 s, which is still after its NBIRTH before. */
    @Test void reconnect_aDeathOfTheSessionBeforeDoesNotEndADeviceAfterAnUnseenClockChange() throws Exception {
        for (String birth : new String[] {"held", "live", "certificate"}) {
            core = new JsonBridgeCore("G1");
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(10_000));
            at("DBIRTH", 10_001, 1L, aliasedOld());
            at("DDEATH", 2_400_000, 2L);
            core.reconnected();
            if (birth.equals("held")) at("DBIRTH", 1_200_500, 1L, aliasedTemp(1.0));
            core.onMessage(CERT_NBIRTH, nbirthPayload(1_200_000));
            if (birth.equals("live")) at("DBIRTH", 1_200_500, 1L, aliasedTemp(1.0));
            core.onMessage(CERT_D1, wire(1_200_500, 1L, aliasedTemp(1.0)));
            List<Publication> out = at("DDATA", 1_201_000, 2L, aliasOnly(2.0));
            assertFalse(none(out, D1_TEMP), birth);
        }
    }

    /** Its live DBIRTH was missed. The certificates of a topic come in the order they were made. */
    @Test void reconnect_ofTheCertificatesOfADeviceTheLastToComeCounts() throws Exception {
        for (int dataBetween = 0; dataBetween < 2; dataBetween++) {
            core = new JsonBridgeCore("G1");
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(10_000));
            core.reconnected();
            core.onMessage(CERT_NBIRTH, nbirthPayload(1_200_000));
            core.onMessage(CERT_D1, wire(2_400_000, 7L, aliasedOld()));   // of the session before
            if (dataBetween == 1) at("DDATA", 1_200_600, 2L, aliasOnly(2.0));
            core.onMessage(CERT_D1, wire(1_200_500, 1L, aliasedTemp(1.0)));
            assertFalse(none(at("DDATA", 1_201_000, 3L, aliasOnly(3.0)), D1_TEMP));
            assertFalse(none(at("DDATA", 2_500_000, 4L, aliasOnly(4.0)), D1_TEMP));
        }
    }

    @Test void reconnect_aCertificateNotNewerThanADdeathCountsWhenItsLaterSessionIsFound() throws Exception {
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(10_000));
        at("DBIRTH", 10_001, 1L, aliasedOld());
        at("DDEATH", 2_400_000, 2L);
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(10_000));
        core.onMessage(CERT_D1, wire(1_200_500, 1L, aliasedTemp(1.0)));
        core.onMessage(CERT_NBIRTH, nbirthPayload(1_200_000));
        assertFalse(none(at("DDATA", 1_201_000, 2L, aliasOnly(2.0)), D1_TEMP));
    }

    @Test void reconnect_aDeathHeldInAnEarlierWaitDoesNotCountInASessionWithTheClockSetBack() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1_000_000));
        core.reconnected();
        at("DDEATH", 1_300_000, 5L);   // no certificate NBIRTH came before the next loss
        core.reconnected();
        for (int i = 0; i < 2; i++) {   // the second time is the answer to the request
            core.onMessage(CERT_D1, wire(400_010, 1L, aliasedTemp(1.0)));
            core.onMessage(CERT_NBIRTH, nbirthPayload(400_000));
            if (i == 0) at("NDATA", 400_020, 2L, rpm(2));
            clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
            if (i == 0) at("NDATA", 405_020, 3L, rpm(3));
        }
        assertFalse(none(at("DDATA", 405_030, 4L, aliasOnly(4.0)), D1_TEMP));
    }

    /** The clock is set back within one session: what comes live after the reconnect was sent after the DDEATH. */
    @Test void reconnect_aLiveDbirthEndsTheDeathBeforeTheReconnectWhateverItsTime() throws Exception {
        for (boolean held : new boolean[] {true, false}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(10_000));
            at("DBIRTH", 10_001, 1L, aliasedOld());
            at("DDEATH", 2_400_000, 2L);
            core.reconnected();
            if (held) at("DBIRTH", 1_200_500, 3L, aliasedOld());
            core.onMessage(CERT_NBIRTH, nbirthPayload(10_000));
            if (!held) at("DBIRTH", 1_200_500, 3L, aliasedOld());
            if (!held) clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;   // it may have been a late one
            if (held) at("NDATA", 1_200_600, 4L, rpm(4));
            if (held) clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
            assertFalse(none(at("DDATA", 1_201_000, 4L, aliasOnly(4.0)), D1_OLD));
            core.onMessage(CERT_D1, wire(1_200_500, 3L, aliasedOld()));
            core.onMessage(CERT_D1, wire(1_202_000, 5L, aliasedTemp(1.0)));   // its live DBIRTH is lost
            at("NDATA", 1_202_001, 5L, rpm(5));
            assertFalse(none(at("DDATA", 1_203_000, 6L, aliasOnly(6.0)), D1_TEMP));
        }
    }

    @Test void reconnect_twice_keepsADdeathWithoutACertificate() throws Exception {
        deviceSessionThenReconnect();
        device("DDEATH", 6000, 9);
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        assertTrue(none(device("DDATA", 6100, 10, temp(20.0)), D1_TEMP));
    }

    @Test void reconnect_aNameLeftOutOfAMissedDbirthIsClearedInTheSameGeneration() throws Exception {
        for (boolean alias : new boolean[] {true, false}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            at("DBIRTH", 1100, 1L, alias ? aliasedOld() : new MetricBuilder("Old", MetricDataType.Double, 0.0).createMetric());
            core.reconnected();
            core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
            core.onMessage(CERT_D1, wire(1400, 3L, alias ? aliasedTemp(1.0) : temp(1.0)));
            assertTrue(none(at("DDATA", 1600, 4L, alias ? aliasOnly(2.0) : temp(2.0)), D1_OLD));   // it is STALE already
            clock += JsonBridgeCore.DEFAULT_VANISH_MILLIS + 1;
            List<Publication> out = core.tick();
            assertEquals("NOT_IN_BIRTH", last(out, D1_OLD).get("staleReason").asText());
            assertTrue(none(out, D1_TEMP));
            clock += JsonBridgeCore.DEFAULT_VANISH_MILLIS + 1;
            assertTrue(core.tick().contains(Publication.clear(D1_OLD)));
        }
    }

    @Test void reconnect_aNameTheMissedDbirthStillHasIsNotCleared() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1100, 1L, named("Old", 7), named("Temp", 8));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1400, 3L, named("Old", 7), named("Temp", 8)));
        at("DDATA", 1600, 4L, new MetricBuilder(8L, MetricDataType.Double, 2.0).createMetric());
        clock += JsonBridgeCore.DEFAULT_VANISH_MILLIS + 1;
        assertTrue(none(core.tick(), D1_OLD));   // STALE until it changes, but still a name of the device
    }

    @Test void reconnect_aGapStillEndsAfterAClockChangeWasFollowed() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(90000));
        at("NDATA", 90100, 1L, rpm(1));
        at("NDATA", 5000, 2L, rpm(2));
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        at("NDATA", 10000, 3L, rpm(3));
        at("NDATA", 10200, 5L, rpm(5));   // 4 is lost
        clock += JsonBridgeCore.DEFAULT_WINDOW_MILLIS;
        assertEquals("LIVE 5", last(core.tick(), RPM).get("state").asText() + " 5");
    }

    @Test void reconnect_aCertificateBeforeTheOneOfTheLiveDbirthIsOfAnEarlierBirth() throws Exception {
        for (long seq : new long[] {1, 5}) {
            core = new JsonBridgeCore("G1");
            deviceSessionThenReconnect();
            core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
            at("DBIRTH", 5001, 3L, aliasedTemp(1.0));
            core.onMessage(CERT_D1, wire(9000, seq, aliasedOld()));
            assertEquals(42.0, last(at("DDATA", 9100, 4L, aliasOnly(42.0)), D1_TEMP).get("value").asDouble());
            core.onMessage(CERT_D1, wire(5001, 3L, aliasedTemp(1.0)));
            core.onMessage(CERT_D1, wire(9200, 5L, aliasedOld()));   // and one after it is of a later birth
            assertEquals(6.0, last(at("DDATA", 9300, 5L, aliasOnly(6.0)), D1_OLD).get("value").asDouble());
        }
    }

    @Test void reconnect_aSessionLeftLiveIsNotFollowedAgainWhenOnlyItsCertificateComes() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        clock += JsonBridgeCore.DEFAULT_RECOVERY_MILLIS + 1000;
        assertTrue(none(at("NDATA", 40000, 3L, rpm(3)), RPM));
        assertTrue(last(core.tick(), STATUS).get("recovery").get("overdue").asBoolean());
    }

    @Test void reconnect_aDdeathOvertakenByTheFirstLiveMessageStillCounts() throws Exception {
        deviceSessionThenReconnect();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1100, 1L, aliasedTemp(1.0)));
        at("NDATA", 5002, 29L, rpm(29));
        at("DDEATH", 5001, 28L);
        assertTrue(none(at("DDATA", 5003, 30L, aliasOnly(30.0)), D1_TEMP));
    }

    @Test void reconnect_aLiveDbirthEndsACertificateFromBeforeAClockChange() throws Exception {
        deviceSessionThenReconnect();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(5010, 4L, aliasedOld()));
        at("DBIRTH", 5001, 4L, aliasedTemp(1.0));
        assertEquals(5.0, last(at("DDATA", 5020, 5L, aliasOnly(5.0)), D1_TEMP).get("value").asDouble());   // past the certificate's time
    }

    /** The edge started again with its clock behind while the bridge was away: its certificate is older than the known session. */
    @Test void reconnect_anUnseenSessionWithAnEarlierClockIsFollowedInTheEnd() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        at("DBIRTH", 9001, 1L, aliasedOld());
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(100));
        core.onMessage(CERT_D1, wire(101, 1L, aliasedTemp(1.0)));
        assertTrue(none(at("DDATA", 110, 5L, aliasOnly(5.0)), D1_TEMP));
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        assertTrue(none(at("DDATA", 5109, 6L, aliasOnly(6.0)), D1_TEMP));   // asks for the certificates again
        core.onMessage(CERT_D1, wire(101, 1L, aliasedTemp(1.0)));
        JsonNode value = last(at("DDATA", 5110, 7L, aliasOnly(6.0)), D1_TEMP);
        assertEquals("LIVE E1@100 6.0", value.get("state").asText() + " " + value.get("generation").asText() + " " + value.get("value"));
        assertEquals(7.0, last(at("DDATA", 5111, 8L, aliasOnly(7.0)), D1_TEMP).get("value").asDouble());
    }

    /** The certificates of a topic come in the order they were made. */
    @Test void reconnect_anEarlierCertificateAfterTheKnownOneIsOfANewSession() throws Exception {
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        core.onMessage(CERT_NBIRTH, nbirthPayload(100));
        assertEquals("E1@100", last(at("NDATA", 110, 5L, rpm(5)), RPM).get("generation").asText());
        assertEquals("E1@100", last(at("NDATA", 9100, 6L, rpm(6)), RPM).get("generation").asText());
    }

    @Test void reconnect_theOrderOfTheCertificatesTellsEvenASmallClockChange() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        core.onMessage(CERT_NBIRTH, nbirthPayload(8998));
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS - 1;
        assertTrue(none(at("NDATA", 9099, 4L, rpm(4)), RPM));   // may still be of the known session, sent before the certificate
        clock++;
        assertEquals("E1@8998", last(at("NDATA", 9100, 5L, rpm(5)), RPM).get("generation").asText());
    }

    /** The certificate of the session before is taken first, as it is newer by time, and must not shut out the right one. */
    @Test void reconnect_aSessionSeenLiveIsFollowedAgainAfterTheCertificateOfTheOneBefore() throws Exception {
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(100));
        at("NDATA", 110, 1L, rpm(1));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        core.onMessage(CERT_NBIRTH, nbirthPayload(100));
        assertEquals("E1@100", last(at("NDATA", 120, 2L, rpm(2)), RPM).get("generation").asText());
        core.reconnected();   // it is the known one again
        core.onMessage(CERT_NBIRTH, nbirthPayload(100));
        assertEquals("LIVE", last(at("NDATA", 130, 3L, rpm(3)), RPM).get("state").asText());
    }

    @Test void reconnect_aSessionWithAnEarlierClockTakesNoDeviceNamesFromTheOneBefore() throws Exception {
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        at("DBIRTH", 9001, 1L, aliasedOld());
        at("DDEATH", 9002, 2L);
        core.reconnected();
        core.drainCertificateRequests();
        core.onMessage(CERT_D1, wire(101, 1L, aliasedTemp(1.0)));   // older than the DDEATH
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        core.onMessage(CERT_NBIRTH, nbirthPayload(100));
        assertTrue(none(at("DDATA", 110, 5L, aliasOnly(5.0)), D1_OLD));
        assertFalse(core.drainCertificateRequests().isEmpty());
        core.onMessage(CERT_NBIRTH, nbirthPayload(100));
        core.onMessage(CERT_D1, wire(9001, 50L, aliasedOld()));     // the broker may first send the one before
        core.onMessage(CERT_D1, wire(101, 1L, aliasedTemp(1.0)));
        assertEquals(6.0, last(at("DDATA", 111, 6L, aliasOnly(6.0)), D1_TEMP).get("value").asDouble());
        assertEquals(7.0, last(at("DDATA", 9100, 7L, aliasOnly(7.0)), D1_TEMP).get("value").asDouble());
    }

    /** The clock of the new session is past the start of the known one, so only the broker's certificate tells them apart. */
    @Test void reconnect_anEarlierCertificateIsFollowedWhenTheKnownOneDoesNotComeInTime() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(100));
        clock += JsonBridgeCore.DEFAULT_RECOVERY_MILLIS - 1;
        assertTrue(none(at("NDATA", 9100, 5L, rpm(5)), RPM));
        clock++;
        assertEquals("E1@100", last(at("NDATA", 9200, 6L, rpm(6)), RPM).get("generation").asText());
    }

    @Test void reconnect_anEarlierCertificateIsNotFollowedWhenTheKnownSessionGoesOn() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(100));
        at("NDATA", 9100, 5L, rpm(5));
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        assertTrue(none(at("NDATA", 9200, 6L, rpm(6)), RPM));
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        assertEquals("E1@9000", last(at("NDATA", 9300, 7L, rpm(7)), RPM).get("generation").asText());
    }

    @Test void start_theLiveDbirthOfAnUnknownEdgeIsHeld() throws Exception {
        at("DBIRTH", 200, 5L, aliasedTemp(1.0));
        core.onMessage(CERT_NBIRTH, nbirthPayload(100));
        core.onMessage(CERT_D1, wire(150, 1L, aliasedOld()));
        assertEquals(6.0, last(at("DDATA", 210, 6L, aliasOnly(6.0)), D1_TEMP).get("value").asDouble());
    }

    @Test void reconnect_aSessionKnownOnlyFromItsCertificateIsNotLeft() throws Exception {
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(2000));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));   // late
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(2000));
        assertEquals("E1@2000", last(at("NDATA", 2001, 1L, rpm(1)), RPM).get("generation").asText());
    }

    @Test void reconnect_anUntimedDbirthEndsTheNamesOfTheOneHeldBeforeIt() throws Exception {
        deviceSessionThenReconnect();
        device("DBIRTH", 5100, 5, aliasedOld());
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", new SparkplugBPayloadBuilder().setSeq(6L).addMetric(aliasedTemp(1.0)).createPayload());
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        assertTrue(none(device("DDATA", 5300, 7, aliasOnly(7.0)), D1_OLD));
    }

    @Test void reconnect_aDdeathAppliedBeforeTheLossStillCounts() throws Exception {
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        device("DBIRTH", 1100, 1, aliasedTemp(1.0));
        device("DDEATH", 1200, 2);
        for (int losses = 0; losses < 2; losses++) {
            core.disconnected();
            core.reconnected();
            core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
            core.onMessage(CERT_D1, wire(1100, 1L, aliasedTemp(1.0)));   // the broker keeps it after the DDEATH
            assertTrue(none(device("DDATA", 5000, 3 + losses, temp(3.0)), D1_TEMP));
        }
        core.reconnected();
        core.onMessage(CERT_D1, wire(6000, 9L, aliasedTemp(6.0)));   // born again meanwhile
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        assertEquals(10.0, last(device("DDATA", 6100, 10, temp(10.0)), D1_TEMP).get("value").asDouble());
    }

    @Test void reconnect_theDeathsOfTwoUnknownSessionsAreBothKept() throws Exception {
        liveSessionUpToSeq(40);
        core.reconnected();
        ndeath(2);
        ndeath(1);   // a late Will of the session before it
        assertFalse(last(core.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(2))), STATUS).get("online").asBoolean(true));
        assertTrue(none(ndata(6, rpm(6)), RPM));
    }

    /** The edge's clock was set back, and then the broker comes back with an old state. */
    @Test void reconnect_theCertificateOfASessionTheBridgeHasLeftIsIgnored() throws Exception {
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.reconnected();
        assertEquals(List.of(), core.onMessage(CERT_NBIRTH, nbirthPayload(9000)));
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        assertEquals("E1@1000", last(ndata(1, rpm(1)), RPM).get("generation").asText());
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

    private static int value(Publication p) {
        try {
            return new com.fasterxml.jackson.databind.ObjectMapper().readTree(p.json()).get("value").asInt();
        } catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String state(List<Publication> out) throws Exception {
        return last(out, RPM).get("state").asText() + " " + last(out, RPM).get("value");
    }

    /** The new NBIRTH overtakes the last message of the session before, whose seq is the next one of the new session. */
    @Test void aLateMessageOfTheSessionBeforeDoesNotTakeThePlaceOfTheNewOne() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        assertEquals(List.of(), at("DBIRTH", 1001, 1L, temp(1.0)));
        assertEquals("LIVE 7", state(at("NDATA", 9001, 1L, rpm(7))));
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        assertEquals(List.of(), core.tick());
        assertEquals("LIVE 8", state(at("NDATA", 9002, 2L, rpm(8))));
    }

    /** The same, and then the edge says nothing: its value is not known to be current until it does. */
    @Test void aValueWithdrawnForAnEarlyMessageComesBackWhenTheSessionGoesOn() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        at("NDATA", 9001, 1L, rpm(1));
        assertEquals(List.of(), at("NDATA", 5000, 2L, rpm(99)));
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        assertEquals("STALE 1", state(core.tick()));
        assertEquals(List.of(), core.tick());
        List<Publication> out = core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(9002, 2L, temp(1.0)));
        assertEquals("LIVE 1", state(out));
    }

    @Test void aValueWithdrawnForAnEarlyMessageDoesNotComeBackAfterTheConnectionWasLost() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        at("NDATA", 9001, 1L, rpm(1));
        at("NDATA", 5000, 2L, rpm(99));
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        core.tick();
        core.disconnected();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        assertTrue(none(core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(9002, 2L, temp(1.0))), RPM));
    }

    /**
     * The clock was set back by less than the session's age, so later messages have a time after its NBIRTH again. The one
     * between cannot be told from a late one of the session before: it is a gap.
     */
    @Test void aMomentWithTheClockSetBackIsAGap() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        at("NDATA", 9100, 1L, rpm(1));
        assertEquals(List.of(), at("NDATA", 8990, 2L, rpm(2)));
        assertEquals(List.of(), at("NDATA", 9010, 3L, rpm(3)));   // 2 may still come
        clock += JsonBridgeCore.DEFAULT_WINDOW_MILLIS;
        List<Publication> out = core.tick();
        assertEquals("LIVE 3", state(out));
        assertEquals(1, last(out, STATUS).get("counters").get("seqGaps").asInt());
    }

    /** A DBIRTH overtakes the NBIRTH of its session. */
    @Test void aDbirthThatOvertakesItsNbirthCounts() throws Exception {
        timedCore();
        liveSessionUpToSeq(40);
        at("DBIRTH", 9001, 1L, aliasedTemp(1.0));
        List<Publication> out = core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        assertEquals("E1@9000", last(out, D1_TEMP).get("generation").asText());
        assertEquals(2.0, last(at("DDATA", 9002, 2L, aliasOnly(2.0)), D1_TEMP).get("value").asDouble());
    }

    /** The live NBIRTH of a session known from its certificate comes after what followed it. */
    @Test void aLateLiveNbirthDoesNotReplaceLaterValuesOfItsSession() throws Exception {
        timedCore();
        core.reconnected();
        SparkplugBPayload nbirth = wire(9000, 0L, bdSeq(0), rpm(0));
        core.onMessage(CERT_NBIRTH, nbirth);
        assertEquals("LIVE 1", state(at("NDATA", 9001, 1L, rpm(1))));
        assertTrue(none(core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirth), RPM));
        assertEquals("LIVE 2", state(at("NDATA", 9002, 2L, rpm(2))));
        assertEquals("LIVE 0", state(core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirth)));   // it comes once: this is another birth
    }

    /** An edge that starts again repeats bdSeq 0, and the Will of the session before comes after the new certificate. */
    @Test void aLiveNbirthCountsAfterTheLateNdeathOfTheSessionBefore() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        ndeath(0);
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        assertEquals("LIVE 1", state(at("NDATA", 9001, 1L, rpm(1))));
    }

    /** The certificate of a new session comes, but its live NBIRTH is lost, and its messages fit the seq of the one before. */
    @Test void aLostLiveNbirthIsNoticedFromItsCertificate() throws Exception {
        timedCore();
        liveSessionUpToSeq(1);
        assertEquals(List.of(), core.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(1))));
        assertEquals(List.of(), at("NDATA", 9002, 2L, rpm(2)));   // of the new session
        clock += JsonBridgeCore.DEFAULT_WINDOW_MILLIS;
        assertEquals("STALE 1", state(core.tick()));
        assertFalse(core.drainCertificateRequests().isEmpty());
        core.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(1)));
        assertEquals("E1@9000", last(at("NDATA", 9003, 3L, rpm(3)), RPM).get("generation").asText());
    }

    /** A DBIRTH that comes after its gap was declared still ends the names before it. */
    @Test void aDbirthAfterItsGapEndsTheOldNames() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1001, 1L, aliasedOld());
        at("NDATA", 1003, 3L, rpm(3));
        clock += JsonBridgeCore.DEFAULT_WINDOW_MILLIS;
        core.tick();
        at("DBIRTH", 1002, 2L, aliasedTemp(1.0));
        List<Publication> out = at("DDATA", 1004, 4L, aliasOnly(4.0));
        assertEquals(4.0, last(out, D1_TEMP).get("value").asDouble());
        assertTrue(none(out, D1_OLD));
    }

    /** A message on its way when the connection was lost is older than one that was applied before. */
    @Test void aMessageOlderThanTheLastOneBeforeTheReconnectIsNotNews() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("NDATA", 1005, 1L, rpm(1));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        assertEquals(List.of(), at("NDATA", 1004, 1L, rpm(99)));
        assertEquals("LIVE 2", state(at("NDATA", 1006, 2L, rpm(2))));
    }

    /** The certificate of a session with its clock set back comes before the last message of the session it ends. */
    @Test void theLastMessageOfAReplacedSessionIsNotOfTheNewOne() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(500));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        for (int seq = 1; seq <= 25; seq++) at("NDATA", 1100, (long) seq, rpm(seq));
        core.onMessage(CERT_NBIRTH, wire(1050, 0L, bdSeq(1)));
        assertEquals(List.of(), at("NDATA", 1101, 26L, rpm(26)));
        assertEquals("E1@1050", last(at("NDATA", 1060, 1L, rpm(1)), RPM).get("generation").asText());
    }

    /** The live DBIRTH is lost; its certificate comes before or after the gap is declared. */
    @Test void theCertificateOfALostDbirthEndsTheOldNames() throws Exception {
        for (boolean before : new boolean[] {true, false}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            at("DBIRTH", 1001, 1L, aliasedOld());
            if (before) core.onMessage(CERT_D1, wire(1002, 2L, aliasedTemp(1.0)));
            at("NDATA", 1003, 3L, rpm(3));
            clock += JsonBridgeCore.DEFAULT_WINDOW_MILLIS;
            core.tick();
            List<Publication> out = new java.util.ArrayList<>();
            if (before) {   // the names may have changed: the DATA wait for the certificate that is asked for
                assertTrue(!core.drainCertificateRequests().isEmpty());
                assertEquals(List.of(), at("DDATA", 1004, 4L, aliasOnly(4.0)));
            }
            out.addAll(answer(1002, 2L, aliasedTemp(1.0)));
            if (!before) out.addAll(at("DDATA", 1004, 4L, aliasOnly(4.0)));
            assertEquals(4.0, last(out, D1_TEMP).get("value").asDouble());
            assertTrue(none(out, D1_OLD));
        }
    }

    /** Two sessions are announced by their certificates; a DBIRTH of the first comes before either live NBIRTH. */
    @Test void aDbirthOfAnAnnouncedSessionIsNotOfTheOneBefore() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.onMessage(CERT_NBIRTH, wire(1100, 0L, bdSeq(1)));
        core.onMessage(CERT_NBIRTH, wire(1200, 0L, bdSeq(2)));
        assertTrue(none(at("DBIRTH", 1101, 1L, aliasedTemp(1.0)), D1_TEMP));
    }

    /** With the clock set back only the order of the certificates tells that a DBIRTH was of the session before. */
    @Test void aDbirthCertifiedBeforeTheNewNbirthIsNotOfTheNewSession() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(500));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        for (int seq = 1; seq <= 3; seq++) at("NDATA", 1100, (long) seq, rpm(seq));
        core.onMessage(CERT_D1, wire(1101, 4L, aliasedOld()));
        core.onMessage(CERT_NBIRTH, wire(1050, 0L, bdSeq(1)));
        clock += JsonBridgeCore.DEFAULT_WINDOW_MILLIS;
        assertTrue(none(at("DBIRTH", 1101, 4L, aliasedOld()), D1_OLD));
        assertEquals("E1@1050", last(at("DBIRTH", 1060, 1L, aliasedTemp(1.0)), D1_TEMP).get("generation").asText());
    }

    /** With the clock set back, a message that came before the NDEATH does not go on after the next NBIRTH. */
    @Test void whatCameBeforeTheNdeathIsNotOfTheNextSession() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1000, 0L, bdSeq(0)));
        core.reconnected();
        at("NDATA", 1100, 1L, rpm(99));
        core.onMessage("spBv1.0/G1/NDEATH/E1", wire(1100, null, bdSeq(0)));
        List<Publication> out = core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1050, 0L, bdSeq(1)));
        assertTrue(none(out, RPM) || last(out, RPM).get("value").asDouble() != 99.0);
    }

    /** The seq was taken from a message of the session before: the new one, from 1 on, is not dropped until it catches up. */
    @Test void aSessionBehindTheSeqTakenFromTheOneBeforeIsFollowed() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        at("NDATA", 1500, 12L, rpm(99));   // the clock was set back: 1000 is the newer session
        for (long seq = 1; seq <= 3; seq++) {
            at("NDATA", 1000 + seq, seq, rpm((int) seq));
            clock += JsonBridgeCore.DEFAULT_WINDOW_MILLIS;
        }
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        assertEquals("LIVE 4", state(at("NDATA", 1004, 4L, rpm(4))));
    }

    /** The live NBIRTH of a session that was followed from its certificate comes after the certificate of the next one. */
    @Test void aLateNbirthOfASessionThatEndedDoesNotBringItBack() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(500));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, wire(1000, 0L, bdSeq(1)));
        at("NDATA", 1001, 1L, rpm(1));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, wire(2000, 0L, bdSeq(2)));
        assertEquals(List.of(), core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1000, 0L, bdSeq(1))));
        assertEquals("E1@2000", last(at("NDATA", 2001, 1L, rpm(1)), RPM).get("generation").asText());
    }

    /** The broker first sends the certificate of the session before, while the messages are of the new one already. */
    @Test void aDbirthOfTheSessionWhoseCertificateComesLateGivesItsNames() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(500));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, wire(1000, 0L, bdSeq(1)));
        at("DBIRTH", 2001, 1L, aliasedOld());
        core.onMessage(CERT_D1, wire(2002, 2L, aliasedTemp(1.0)));
        core.onMessage(CERT_NBIRTH, wire(2000, 0L, bdSeq(2)));
        at("DBIRTH", 2002, 2L, aliasedTemp(1.0));
        List<Publication> out = at("DDATA", 2003, 3L, aliasOnly(4.0));
        assertTrue(none(out, D1_OLD));
        assertEquals("E1@2000", last(out, D1_TEMP).get("generation").asText());
    }

    /** Late messages of a declared gap are no new session: they come at once, or are few. */
    @Test void lateMessagesOfADeclaredGapDoNotStartARecovery() throws Exception {
        for (int late : new int[] {3, 2}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            at("NDATA", 1010, 5L, rpm(5));
            clock += JsonBridgeCore.DEFAULT_WINDOW_MILLIS;
            core.tick();
            for (long seq = 1; seq <= late; seq++) {
                if (late == 2) clock += JsonBridgeCore.DEFAULT_WINDOW_MILLIS;
                assertEquals(List.of(), at("NDATA", 1000 + seq, seq, rpm((int) seq)));
            }
            assertEquals("LIVE 6", state(at("NDATA", 1011, 6L, rpm(6))));
        }
    }

    /** The session followed from a certificate ended, and two more were announced: the live NBIRTH of the first does not hide the second. */
    @Test void anAnnouncedSessionIsKeptWhenTheOneBeforeItIsBorn() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(500));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, wire(1000, 0L, bdSeq(0)));
        at("NDATA", 1001, 7L, rpm(7));
        core.onMessage("spBv1.0/G1/NDEATH/E1", wire(1000, null, bdSeq(0)));
        core.onMessage(CERT_NBIRTH, wire(2000, 0L, bdSeq(1)));
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(2)));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1)));
        assertTrue(none(at("DBIRTH", 3001, 1L, aliasedTemp(1.0)), D1_TEMP));
    }

    /** The certificate of a DBIRTH comes before the live NBIRTH of its session, and the live DBIRTH is lost: its values stay. */
    @Test void aCertificateBeforeItsLiveNbirthKeepsTheValues() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1001, 1L, aliasedOld());
        core.onMessage(CERT_D1, wire(2001, 1L, aliasedOld()));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1)));
        at("DDEATH", 2002, 2L);
        for (long seq = 3; seq < 30; seq++) {
            clock += 10_000;
            for (Publication p : core.tick()) assertFalse(p.topic().equals(D1_OLD) && p.json().isEmpty(), "cleared");
            at("NDATA", 2000 + seq, seq, rpm((int) seq));
        }
    }

    private static Metric valued(String n, int v) throws Exception { return new MetricBuilder(n, MetricDataType.Int32, v).createMetric(); }
    private static final String MODE = "uns/v1/G1/E1/_node/Mode";
    private void later() { clock += JsonBridgeCore.DEFAULT_WINDOW_MILLIS; }
    private static boolean notLive(List<Publication> out, String topic) throws Exception {
        return none(out, topic) || !"LIVE".equals(last(out, topic).get("state").asText());
    }

    /** A late message of the session before does not fill a hole in the seq of this one. */
    @Test void aLateMessageOfTheSessionBeforeDoesNotFillAGap() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(9000, 0L, bdSeq(1)));
        at("NDATA", 9001, 1L, rpm(10));
        List<Publication> out = new java.util.ArrayList<>(at("NDATA", 1002, 2L, valued("Mode", 99)));
        out.addAll(at("NDATA", 9003, 3L, rpm(30)));
        later(); out.addAll(core.tick());
        assertTrue(notLive(out, MODE), out.toString());
    }

    /** A DDEATH overtakes its DBIRTH, and both the NBIRTH. */
    @Test void aDdeathThatOvertakesItsDbirthAndTheNbirthCounts() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(1)));
        List<Publication> out = new java.util.ArrayList<>(at("DDEATH", 9002, 2L));
        out.addAll(at("DBIRTH", 9001, 1L, aliasedTemp(1.0)));
        out.addAll(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(9000, 0L, bdSeq(1))));
        later(); out.addAll(core.tick());
        assertTrue(notLive(out, D1_TEMP), out.toString());
    }

    /** The DATA after the NBIRTH overtook it: what they do not carry still comes from the NBIRTH. */
    @Test void anOvertakenNbirthGivesTheValuesNothingReplaced() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(500));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(1), rpm(0), valued("Mode", 7)));
        at("NDATA", 9001, 1L, rpm(10));
        List<Publication> out = core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(9000, 0L, bdSeq(1), rpm(0), valued("Mode", 7)));
        assertEquals("LIVE", last(out, MODE).get("state").asText());
        assertTrue(none(out, RPM));
    }

    /** Too many messages came before the live NBIRTH to have overtaken it: which session they are of is not known. */
    @Test void anNbirthAfterManyMessagesOfItsSessionDoesNotReplaceTheirValues() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(500));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(1), rpm(0)));
        for (int q = 1; q <= 17; q++) at("NDATA", 9000 + q, (long) q, rpm(q));
        List<Publication> out = core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(9000, 0L, bdSeq(1), rpm(0)));
        assertTrue(notLive(out, RPM), out.toString());
    }

    /** The certificate of a lost DBIRTH comes after DATA was read with the names before it. */
    @Test void aValueReadWithTheNamesBeforeALostDbirthIsWithdrawn() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1001, 1L, aliasedOld());
        List<Publication> out = new java.util.ArrayList<>(at("DDATA", 1003, 3L, aliasOnly(42.0)));
        later(); out.addAll(core.tick());
        out.addAll(core.onMessage(CERT_D1, wire(1002, 2L, aliasedTemp(1.0))));
        assertTrue(notLive(out, D1_OLD), out.toString());
    }

    /** The certificate is of before the DDEATH, which was applied before the reconnect. */
    @Test void aGapDoesNotBringBackTheNamesOfADeadDevice() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1001, 1L, aliasedOld());
        core.onMessage(CERT_D1, wire(1001, 1L, aliasedOld()));
        at("DDEATH", 1002, 2L);
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1001, 1L, aliasedOld()));
        at("NDATA", 1003, 3L, rpm(3));
        List<Publication> out = new java.util.ArrayList<>(at("DDATA", 1005, 5L, aliasOnly(42.0)));
        later(); out.addAll(core.tick());
        assertTrue(notLive(out, D1_OLD), out.toString());
    }

    /** A device's DDEATH does not decide about a value of the node that waits. */
    @Test void aDeviceDeathDoesNotEndTheWaitOfOtherValues() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        for (int q = 1; q <= 3; q++) at("NDATA", 1000 + q, (long) q, rpm(q));
        at("NDATA", 1010, 5L, rpm(5));
        later(); core.tick();
        at("NDATA", 1011, 6L, rpm(6));
        at("NDATA", 900, 7L, rpm(99));
        clock += 5000; core.tick();
        at("DDEATH", 1004, 4L);
        List<Publication> out = at("DBIRTH", 1012, 7L, aliasedTemp(1.0));
        assertEquals("LIVE", last(out, RPM).get("state").asText());
    }

    /** A value withdrawn while an early message waited is cleared, and the session goes on. */
    @Test void aClearedValueDoesNotComeBack() throws Exception {
        for (long silent : new long[] {70_000, 130_000}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            at("DBIRTH", 1001, 1L, aliasedTemp(1.0));
            core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(9000, 0L, bdSeq(1), rpm(1)));
            at("DDATA", 1002, 2L, aliasedTemp(2.0));
            for (long end = clock + silent; clock < end; ) { clock += 1000; core.tick(); }
            List<Publication> out = at("NDATA", 9001, 1L, rpm(2));
            assertEquals("LIVE 2", state(out));
            assertTrue(none(out, D1_TEMP), out.toString());
        }
    }

    /** While the bridge was away the device may have been born again: the names of before do not come back with a gap. */
    @Test void aGapAfterAReconnectDoesNotBringBackTheNamesOfBefore() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1001, 1L, aliasedOld());
        core.onMessage(CERT_D1, wire(1001, 1L, aliasedOld()));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        List<Publication> out = new java.util.ArrayList<>(at("DDATA", 11000, 20L, aliasOnly(77.0)));
        out.addAll(at("DDATA", 11002, 22L, aliasOnly(78.0)));
        later(); out.addAll(core.tick());
        assertTrue(notLive(out, D1_OLD), out.toString());
    }

    /** The live NBIRTH of a newer session is lost: its certificate does not make an edge online that is known to be offline. */
    @Test void aCertificateDoesNotMakeADeadEdgeOnline() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.onMessage("spBv1.0/G1/NDEATH/E1", wire(1500, null, bdSeq(0)));
        core.onMessage(CERT_NBIRTH, wire(2000, 0L, bdSeq(1)));
        later(); core.tick();
        List<Publication> out = core.onMessage(CERT_NBIRTH, wire(2000, 0L, bdSeq(1)));
        assertTrue(last(out, STATUS).get("online").isNull(), out.toString());
        assertTrue(last(at("NDATA", 2001, 1L, rpm(1)), STATUS).get("online").asBoolean());
    }

    /** The late live NBIRTH of a session between two others: a later one is followed already. */
    @Test void theValuesOfASessionThatEndedAreNotLive() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(2), rpm(30)));
        at("NDATA", 3001, 1L, rpm(31));
        List<Publication> out = core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1), rpm(20)));
        assertTrue(notLive(out, RPM), out.toString());
    }

    /** Late messages counted before a reconnect do not count after it. */
    @Test void lateMessagesFromBeforeAReconnectDoNotCount() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("NDATA", 1005, 5L, rpm(5));
        later(); core.tick();
        at("NDATA", 1001, 1L, rpm(1));
        at("NDATA", 1002, 2L, rpm(2));
        core.reconnected();
        at("NDATA", 9004, 4L, rpm(4));
        core.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(1)));
        later();
        assertTrue(core.drainCertificateRequests().isEmpty());
        at("NDATA", 9003, 3L, rpm(3));
        assertTrue(core.drainCertificateRequests().isEmpty());
        assertEquals("LIVE 5", state(at("NDATA", 9005, 5L, rpm(5))));
    }

    /** An early message that came before the session went on does not make the newer value STALE. */
    @Test void anEarlyMessageBeforeAGapWaitsNoLonger() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(2000));
        at("NDATA", 1005, 5L, rpm(9));
        clock += 1;
        at("NDATA", 2002, 2L, rpm(3));
        later();
        assertEquals("LIVE 3", state(core.tick()));
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        assertTrue(none(core.tick(), RPM));
    }

    /** The DDEATH comes before the NBIRTH, and the DBIRTH after it; nothing else follows. */
    @Test void aDdeathThatOvertakesTheNbirthWaitsForItsDbirth() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(1)));
        List<Publication> out = new java.util.ArrayList<>(at("DDEATH", 9002, 2L));
        out.addAll(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(9000, 0L, bdSeq(1))));
        out.addAll(at("DBIRTH", 9001, 1L, aliasedTemp(1.0)));
        assertTrue(notLive(out, D1_TEMP), out.toString());
    }

    /** The clock was set back at the restart, so a message of the session before has a time of the new one. */
    @Test void dataOfTheSessionBeforeDoNotFillAHoleOfTheNewOne() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.onMessage(CERT_NBIRTH, wire(1500, 0L, bdSeq(1)));
        List<Publication> out = new java.util.ArrayList<>(at("NDATA", 1600, 2L, valued("Mode", 99)));
        out.addAll(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1500, 0L, bdSeq(1))));
        out.addAll(at("NDATA", 1510, 3L, rpm(3)));
        later(); out.addAll(core.tick());
        assertTrue(notLive(out, MODE), out.toString());
    }

    /** After a gap, the certificate of a DBIRTH that is still under way: what was read before that birth stays. */
    @Test void aCertificateNewerThanTheDataAfterAGapWithdrawsNothing() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1001, 1L, aliasedOld());
        at("DDATA", 1003, 3L, aliasOnly(3.0));
        later(); core.tick();
        assertEquals("LIVE", last(at("DDATA", 1004, 4L, aliasOnly(4.0)), D1_OLD).get("state").asText());
        assertTrue(none(core.onMessage(CERT_D1, wire(1005, 5L, aliasedTemp(1.0))), D1_OLD));
    }

    /** The clock was set back at the restart: a message of the session before was taken for one of the certificate's session. */
    @Test void aLiveNbirthFarBehindTheSeqEndsTheValuesBeforeIt() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(500));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(1)));
        assertEquals("LIVE 41", state(at("NDATA", 9500, 41L, rpm(41))));
        core.drainCertificateRequests();
        List<Publication> out = core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(9000, 0L, bdSeq(1)));
        assertEquals("STALE 41", state(out));
        assertTrue(!core.drainCertificateRequests().isEmpty());
    }

    /** Every retained value so far, as a subscriber sees it. */
    private void retain(Map<String, String> broker, List<Publication> out) throws Exception {
        for (Publication p : out) broker.put(p.topic(), p.json().isEmpty() ? "" : new ObjectMapper().readTree(p.json()).path("state").asText());
    }

    /** As {@link #aValueReadWithTheNamesBeforeALostDbirthIsWithdrawn}, in a session that came from its certificate; the device then sends nothing. */
    @Test void aValueReadWithTheNamesBeforeALostDbirthIsWithdrawnAfterAReconnectToo() throws Exception {
        timedCore();
        Map<String, String> broker = new java.util.HashMap<>();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1001, 1L, aliasedOld()));
        retain(broker, at("DDATA", 1002, 2L, aliasOnly(10.0)));
        assertEquals("LIVE", broker.get(D1_OLD));
        core.drainCertificateRequests();
        List<Publication> out = new java.util.ArrayList<>(at("DDATA", 1004, 4L, aliasOnly(42.0)));   // the DBIRTH with seq 3 is lost
        later(); out.addAll(core.tick());
        retain(broker, out);
        assertEquals("STALE", broker.get(D1_OLD));
        assertTrue(out.stream().noneMatch(p -> p.json().contains("LIVE")), out.toString());   // not even for a moment
        assertTrue(!core.drainCertificateRequests().isEmpty());
        out = answer(1003, 3L, aliasedTemp(1.0));
        retain(broker, out);
        assertEquals("LIVE", broker.get(D1_TEMP));
        assertEquals(42.0, last(out, D1_TEMP).get("value").asDouble());
        assertTrue(!"LIVE".equals(broker.get(D1_OLD)));
    }

    /** Which session is the last one is told by the certificate that the broker keeps, whatever the late NBIRTH says. */
    @Test void afterALateNbirthOfASessionBetweenTheLastOneGoesOn() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(2)));
        at("NDATA", 3001, 1L, rpm(31));
        core.drainCertificateRequests();
        List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1), rpm(20))));
        out.addAll(at("DBIRTH", 2001, 1L, aliasedTemp(20.0)));
        out.addAll(at("DDATA", 2002, 2L, aliasedTemp(21.0)));
        assertTrue(out.stream().noneMatch(p -> p.json().contains("LIVE")), out.toString());
        assertTrue(!core.drainCertificateRequests().isEmpty());
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(2)));
        out = at("NDATA", 3003, 3L, rpm(33));
        assertEquals("LIVE 33", state(out));
        assertEquals("E1@3000", last(out, RPM).get("generation").asText());
    }

    /** The same NBIRTH, but its certificate is the last one: the edge started again with its clock set back. */
    @Test void afterAnNbirthWithTheClockSetBackItsSessionGoesOn() throws Exception {
        for (int since : new int[] {0, 2, 30}) {   // messages before the certificate comes
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            core.reconnected();
            core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(2)));
            at("NDATA", 3001, 1L, rpm(31));
            SparkplugBPayload nbirth = wire(2000, 0L, bdSeq(3), rpm(20), valued("Mode", 7));
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirth);
            for (int q = 1; q <= since; q++) {
                assertTrue(at("NDATA", 2000 + q, (long) q, rpm(20 + q)).stream().noneMatch(p -> p.json().contains("LIVE")));
            }
            List<Publication> out = core.onMessage(CERT_NBIRTH, nbirth);
            assertTrue(last(out, STATUS).get("ready").asBoolean());
            assertEquals("LIVE", last(out, MODE).get("state").asText());
            assertEquals("LIVE " + (20 + since), state(out));
            out = at("NDATA", 2100, since + 1L, rpm(77));
            assertEquals("LIVE 77", state(out));
            assertEquals("E1@2000", last(out, RPM).get("generation").asText());
        }
    }

    /** Two certificates came before the live NBIRTH of the first of them. */
    @Test void dataOfASessionThatIsKnownToHaveEndedAreNotLive() throws Exception {
        for (boolean overtakes : new boolean[] {false, true}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            core.onMessage(CERT_NBIRTH, wire(2000, 0L, bdSeq(1)));
            core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(2)));
            List<Publication> out = new java.util.ArrayList<>();
            if (overtakes) out.addAll(at("NDATA", 2001, 1L, rpm(21)));
            out.addAll(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1), rpm(20))));
            if (!overtakes) out.addAll(at("NDATA", 2001, 1L, rpm(21)));
            assertTrue(none(out, RPM) || out.stream().noneMatch(p -> p.topic().equals(RPM) && p.json().contains("LIVE")), out.toString());
            core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(3000, 0L, bdSeq(2)));
            assertEquals("LIVE 31", state(at("NDATA", 3001, 1L, rpm(31))));
        }
    }

    /** DATA, NBIRTH and DBIRTH arrive the wrong way round, and nothing follows: the value of the DBIRTH is not the last one. */
    @Test void aValueOlderThanOneThatWasPassedOverDoesNotStayLive() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(1)));
        at("DDATA", 9002, 2L, aliasedTemp(42.0));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(9000, 0L, bdSeq(1)));
        Map<String, String> broker = new java.util.HashMap<>();
        retain(broker, at("DBIRTH", 9001, 1L, aliasedTemp(10.0)));
        later(); retain(broker, core.tick());
        assertEquals("STALE", broker.get(D1_TEMP));
        assertEquals("LIVE", last(at("DDATA", 9003, 3L, aliasedTemp(43.0)), D1_TEMP).get("state").asText());
    }

    /** ... but the message with its seq still comes: it counts. */
    @Test void aMessageTakesThePlaceOfOneThatWasPassedOver() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.onMessage(CERT_NBIRTH, wire(1500, 0L, bdSeq(1)));
        at("NDATA", 1600, 3L, rpm(99));   // of the session before, whose clock was ahead
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1500, 0L, bdSeq(1)));
        at("NDATA", 1510, 1L, rpm(1));
        List<Publication> out = new java.util.ArrayList<>(at("NDATA", 1530, 3L, rpm(3)));
        out.addAll(at("NDATA", 1520, 2L, rpm(2)));
        assertEquals("LIVE 3", state(out));
        later();
        assertTrue(none(core.tick(), RPM));
    }

    /** A message that may have replaced a value of the NBIRTH was lost, or came too late to count. */
    @Test void anOvertakenNbirthGivesNoValuesAfterAGap() throws Exception {
        for (int how = 0; how < 3; how++) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(500));
            core.reconnected();
            core.onMessage(CERT_NBIRTH, wire(9000, 0L, bdSeq(1), rpm(0), valued("Mode", 7)));
            if (how == 0) at("NDATA", 9001, 1L, rpm(10));   // then 2 is lost
            at("NDATA", 9003, 3L, rpm(30));
            if (how == 1) at("NDATA", 9001, 1L, valued("Mode", 8));   // behind the baseline
            later(); core.tick();
            List<Publication> out = core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(9000, 0L, bdSeq(1), rpm(0), valued("Mode", 7)));
            assertTrue(notLive(out, MODE), how + " " + out);
        }
    }

    /** More early messages than are kept: what was lost is not known, though the seq may fit again. */
    @Test void tooManyEarlyMessagesStartARecovery() throws Exception {
        timedCore();
        Map<String, String> broker = new java.util.HashMap<>();
        retain(broker, core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(9000, 0L, bdSeq(0), valued("Mode", 7))));
        retain(broker, at("NDATA", 1001, 1L, valued("Mode", 99)));
        for (int q = 2; q <= 1255; q++) retain(broker, at("NDATA", 1000 + q, (long) (q & 0xFF), rpm(q)));
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        retain(broker, at("NDATA", 5000, 1256L & 0xFF, rpm(1256)));
        later(); retain(broker, core.tick());
        assertEquals("STALE", broker.get(MODE));
        assertTrue(!core.drainCertificateRequests().isEmpty());
    }

    /** An early message of before a certificate changed the session says nothing about the new one. */
    @Test void earlyMessagesDoNotCountInTheNextSession() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        at("NDATA", 1001, 1L, rpm(1));
        at("NDATA", 900, 1L, rpm(9));
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(1)));
        assertEquals("LIVE 30", state(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(3000, 0L, bdSeq(1), rpm(30)))));
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        assertTrue(none(core.tick(), RPM));
    }

    /** While the last session is not known, neither a gap that the timer closes nor a certificate makes a value LIVE. */
    @Test void nothingIsLiveWhileTheLastSessionIsNotKnown() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(2)));
        at("NDATA", 3001, 1L, rpm(31));
        clock += 1;
        List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1), rpm(20))));
        assertTrue(!last(out, STATUS).get("ready").asBoolean());
        out.addAll(at("DBIRTH", 2001, 1L, aliasedOld()));
        out.addAll(core.onMessage(CERT_D1, wire(2001, 1L, aliasedOld())));
        out.addAll(at("DDATA", 2003, 3L, aliasOnly(3.0)));
        clock += JsonBridgeCore.DEFAULT_WINDOW_MILLIS - 1;
        out.addAll(at("DDATA", 2004, 4L, aliasOnly(4.0)));
        for (int q = 6; q <= 25; q++) out.addAll(at("NDATA", 2000 + q, (long) q, rpm(q)));   // the window is full: a gap
        out.addAll(core.onMessage(CERT_D1, wire(2001, 1L, aliasedOld())));   // the names are confirmed
        assertTrue(out.stream().noneMatch(p -> p.json().contains("LIVE")), out.toString());
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(2)));
        assertEquals("LIVE 33", state(at("NDATA", 3003, 3L, rpm(33))));
    }

    /** The bridge hears of an edge for the first time from a DBIRTH that overtook its NBIRTH. */
    @Test void theFirstDbirthMayOvertakeItsNbirth() throws Exception {
        timedCore();
        at("DBIRTH", 1001, 1L, aliasedTemp(1.0));
        List<Publication> out = core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        assertEquals("LIVE", last(out, D1_TEMP).get("state").asText());
        assertEquals(2.0, last(at("DDATA", 1002, 2L, aliasOnly(2.0)), D1_TEMP).get("value").asDouble());
    }

    /** The DBIRTH of the next session overtakes its NBIRTH and has the seq that this session waits for. */
    @Test void aDbirthOfTheNextSessionDoesNotFillAHoleOfThisOne() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DDATA", 1003, 2L, aliasOnly(3.0));   // the DBIRTH with seq 1 is lost
        assertTrue(at("DBIRTH", 1101, 1L, aliasedTemp(10.0)).stream().noneMatch(p -> p.json().contains("LIVE")));
        List<Publication> out = core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1100, 0L, bdSeq(1)));
        assertEquals(10.0, last(out, D1_TEMP).get("value").asDouble());
        assertEquals("E1@1100", last(out, D1_TEMP).get("generation").asText());
    }

    /** The seq went on over the change of the session: whether the first messages of the new one were missed is not known. */
    @Test void anNbirthAfterMessagesTakenForTheSessionBeforeGivesNoValues() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        at("NDATA", 1001, 1L, rpm(1));
        at("NDATA", 3002, 2L, rpm(2));   // of the next session already
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(1), valued("Mode", 7)));
        assertEquals("LIVE 3", state(at("NDATA", 3003, 3L, rpm(3))));
        List<Publication> out = core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(3000, 0L, bdSeq(1), valued("Mode", 7)));
        assertTrue(notLive(out, MODE), out.toString());
    }

    /** DDATA that waits for the names of its session is not read in the next one. */
    @Test void whatWaitsForNamesEndsWithItsSession() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1001, 1L, aliasedOld()));
        at("DDATA", 1002, 2L, aliasOnly(2.0));
        at("DDATA", 1004, 4L, aliasOnly(42.0));
        later(); core.tick();
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(1)));
        List<Publication> out = core.onMessage(CERT_D1, wire(3001, 1L, aliasedTemp(1.0)));
        assertTrue(out.stream().noneMatch(p -> p.json().contains("LIVE")), out.toString());
        assertEquals(5.0, last(at("DDATA", 3002, 2L, aliasOnly(5.0)), D1_TEMP).get("value").asDouble());
    }

    /** Only so many DDATA wait for the names. */
    @Test void onlySoManyDdataWaitForNames() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1001, 1L, aliasedTemp(1.0));
        core.onMessage(CERT_D1, wire(1001, 1L, aliasedTemp(1.0)));
        at("DDATA", 1003, 3L, aliasOnly(3.0));
        later(); core.tick();
        for (int q = 4; q <= 500; q++) at("DDATA", 1000 + q, (long) (q & 0xFF), aliasOnly(q));
        List<Publication> out = answer(1001, 1L, aliasedTemp(1.0));
        assertEquals(JsonBridgeCore.MAX_UNNAMED, out.stream().filter(p -> p.topic().equals(D1_TEMP)).count());
        assertEquals(500.0, last(out, D1_TEMP).get("value").asDouble());
    }

    /** The message with the seq of one that was passed over comes in its turn: no gap remains. */
    @Test void aMessageInItsTurnTakesThePlaceOfOneThatWasPassedOver() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.onMessage(CERT_NBIRTH, wire(1500, 0L, bdSeq(1)));
        at("NDATA", 1600, 2L, rpm(99));   // of the session before, whose clock was ahead
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1500, 0L, bdSeq(1)));
        at("NDATA", 1510, 1L, rpm(1));
        assertEquals("LIVE 2", state(at("NDATA", 1520, 2L, rpm(2))));
        later();
        assertTrue(none(core.tick(), RPM));
    }

    /** A session between two others is followed for a moment: a gap that ends then makes nothing LIVE. */
    @Test void aGapOfASessionThatIsKnownToHaveEndedMakesNothingLive() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.onMessage(CERT_NBIRTH, wire(2000, 0L, bdSeq(1)));
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(2)));
        at("NDATA", 2003, 3L, rpm(23));
        clock += 100;
        List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1), rpm(20))));
        out.addAll(at("NDATA", 2004, 4L, rpm(24)));
        clock += 400; out.addAll(core.tick());
        clock += 100; out.addAll(core.tick());
        assertTrue(out.stream().noneMatch(p -> p.json().contains("LIVE")), out.toString());
    }

    /** After the clock was set back the certificate of the session before comes once more. */
    @Test void aSessionThatWasLeftDoesNotComeBackWithItsCertificate() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(2)));
        at("NDATA", 3001, 1L, rpm(31));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(3), rpm(20)));
        core.onMessage(CERT_NBIRTH, wire(2000, 0L, bdSeq(3), rpm(20)));
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(2)));
        assertEquals("LIVE 21", state(at("NDATA", 2001, 1L, rpm(21))));
        later();
        assertTrue(none(core.tick(), RPM));
    }

    private static Metric aliased(String n, long alias, double v) throws Exception {
        return new MetricBuilder(n, MetricDataType.Double, v).alias(alias).createMetric();
    }

    private static Metric alias(long alias, double v) throws Exception { return new MetricBuilder(alias, MetricDataType.Double, v).createMetric(); }

    private static final String VALUES = "uns/v1/G1/E1/D1/";

    private static boolean live(List<Publication> out, String topic, double value) throws Exception {
        for (Publication p : out) if (p.topic().equals(topic) && p.json().contains("LIVE") && new com.fasterxml.jackson.databind.ObjectMapper().readTree(p.json()).get("value").asDouble() == value) return true;
        return false;
    }

    /** DDATA that waits for the names is not current any more after another gap. */
    @Test void whatWaitsForNamesDoesNotOutliveTheNextGap() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1001, 1L, aliased("Temp", 7, 10));
        core.onMessage(CERT_D1, wire(1001, 1L, aliased("Temp", 7, 10)));
        at("DDATA", 1003, 3L, alias(7, 30));
        later(); core.tick();
        at("NDATA", 1005, 5L, rpm(5));   // 4 is lost: Temp = 40
        later(); core.tick();
        List<Publication> out = answer(1001, 1L, aliased("Temp", 7, 10));
        assertTrue(notLive(out, VALUES + "Temp"), out.toString());
        assertTrue(live(at("DDATA", 1006, 6L, alias(7, 60)), VALUES + "Temp", 60));
    }

    /** A value that its name made LIVE after a gap is not LIVE while a later message waits too long, or is dropped. */
    @Test void aNamedValueIsNotLiveOnceALaterMessageCannotBeRead() throws Exception {
        for (boolean many : new boolean[] {false, true}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            at("DBIRTH", 1001, 1L, aliased("Temp", 7, 10), aliased("Pressure", 8, 1));
            core.onMessage(CERT_D1, wire(1001, 1L, aliased("Temp", 7, 10), aliased("Pressure", 8, 1)));
            at("DDATA", 1003, 3L, aliased("Temp", 7, 30));
            later();
            assertTrue(live(core.tick(), VALUES + "Temp", 30));
            List<Publication> out = new java.util.ArrayList<>(at("DDATA", 1004, 4L, alias(7, 40)));
            if (many) for (int i = 5; i < 5 + JsonBridgeCore.MAX_UNNAMED; i++) out.addAll(at("DDATA", 1000 + i, (long) (i & 0xFF), alias(8, i)));
            else { later(); out.addAll(core.tick()); }
            assertEquals("STALE", last(out, VALUES + "Temp").get("state").asText());
            out = answer(1001, 1L, aliased("Temp", 7, 10), aliased("Pressure", 8, 1));
            assertTrue(!live(out, VALUES + "Temp", 30));
            assertEquals(!many, live(out, VALUES + "Temp", 40));
        }
    }

    /** The first message of an edge is DDATA that overtook its DBIRTH and its NBIRTH. */
    @Test void theFirstDdataMayOvertakeBothBirths() throws Exception {
        timedCore();
        at("DDATA", 1002, 2L, alias(7, 42));
        at("DBIRTH", 1001, 1L, aliased("Temp", 7, 10));
        List<Publication> out = core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        assertEquals(42.0, last(out, VALUES + "Temp").get("value").asDouble());
        assertEquals("LIVE", last(out, VALUES + "Temp").get("state").asText());
    }

    /** With the clock set back only the values of the session that goes on come back. */
    @Test void aValueOfTheSessionBeforeDoesNotComeBackWhenTheNextIsConfirmed() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(2)));
        at("NDATA", 3001, 1L, rpm(31));
        SparkplugBPayload nbirth = wire(2000, 0L, bdSeq(3), valued("Mode", 7));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirth);
        List<Publication> out = core.onMessage(CERT_NBIRTH, nbirth);
        assertEquals("LIVE", last(out, MODE).get("state").asText());
        assertTrue(notLive(out, RPM), out.toString());
    }

    /** The certificate of the last live DBIRTH is lost, and then the next DBIRTH: its certificate gives the names. */
    @Test void aCertificateAfterAnAwaitedOneThatWasLostGivesTheNames() throws Exception {
        for (boolean fromCertificate : new boolean[] {true, false}) {
            timedCore();
            core.reconnected();
            if (fromCertificate) core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
            else core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            core.onMessage(CERT_D1, wire(1001, 1L, aliased("Old", 7, 1)));
            if (!fromCertificate) at("DBIRTH", 1001, 1L, aliased("Old", 7, 1));
            at("DDATA", 1002, 2L, alias(7, 2));
            at("DBIRTH", 1003, 3L, aliased("Middle", 7, 3));
            List<Publication> out = new java.util.ArrayList<>(at("DDATA", 1005, 5L, alias(7, 42)));
            later(); out.addAll(core.tick());
            out.addAll(answer(1004, 4L, aliased("Temp", 7, 4)));
            assertTrue(!live(out, VALUES + "Middle", 42), out.toString());
            assertTrue(live(out, VALUES + "Temp", 42), out.toString());
            assertTrue(live(at("DDATA", 1006, 6L, alias(7, 6)), VALUES + "Temp", 6));
        }
    }

    /** The certificate of an earlier birth, still under way, does not give the names of a later live one. */
    @Test void aCertificateBeforeTheAwaitedOneDoesNotEndTheWait() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1001, 1L, aliased("Old", 7, 1));
        at("DBIRTH", 1002, 2L, aliased("Middle", 7, 2));
        core.onMessage(CERT_D1, wire(1001, 1L, aliased("Old", 7, 1)));
        at("DDATA", 1005, 5L, alias(7, 42));   // the DBIRTH with seq 3 is lost
        later(); core.tick();
        assertTrue(none(core.onMessage(CERT_D1, wire(1001, 1L, aliased("Old", 7, 1))), VALUES + "Middle"));
        List<Publication> out = new java.util.ArrayList<>(core.onMessage(CERT_D1, wire(1002, 2L, aliased("Middle", 7, 2))));
        out.addAll(answer(1003, 3L, aliased("Temp", 7, 3)));
        assertTrue(!live(out, VALUES + "Old", 42) && !live(out, VALUES + "Middle", 42), out.toString());
        assertTrue(live(out, VALUES + "Temp", 42), out.toString());
    }

    /** Messages of two sessions wait at once: time tells them apart, in either order. */
    @Test void aMessageOfTheNextSessionDoesNotWaitWithThisOne() throws Exception {
        for (boolean nextFirst : new boolean[] {false, true}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            List<Publication> out = new java.util.ArrayList<>();
            if (!nextFirst) out.addAll(at("NDATA", 1003, 3L, rpm(3)));
            out.addAll(at("DBIRTH", 2002, 2L, aliased("Temp", 7, 42)));
            if (nextFirst) out.addAll(at("NDATA", 1003, 3L, rpm(3)));
            out.addAll(core.onMessage("spBv1.0/G1/DBIRTH/E1/D2", wire(1001, 1L, aliased("X", 7, 1))));
            assertTrue(!live(out, VALUES + "Temp", 42), out.toString());
            later(); out = core.tick();
            assertEquals("LIVE 3", state(out));
            assertTrue(!live(out, VALUES + "Temp", 42), out.toString());
        }
    }

    /** The very first thing the bridge hears of an edge is a DBIRTH certificate: it counts as one after a gap. */
    @Test void theFirstDbirthCertificateIsKnownAfterAGap() throws Exception {
        timedCore();
        core.onMessage(CERT_D1, wire(1001, 1L, aliased("Old", 7, 1)));
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        assertTrue(live(at("DDATA", 1002, 2L, alias(7, 10)), VALUES + "Old", 10));
        at("DDATA", 1004, 4L, alias(7, 42));   // the DBIRTH with seq 3 is lost
        later();
        assertTrue(!live(core.tick(), VALUES + "Old", 42));
        assertTrue(live(answer(1003, 3L, aliased("Temp", 7, 3)), VALUES + "Temp", 42));
    }

    /** DDATA that came long before its live NBIRTH is not applied, but what came before it is not current. */
    @Test void whatOvertookTheNbirthTooLongAgoLeavesAGap() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.onMessage(CERT_NBIRTH, wire(2000, 0L, bdSeq(1)));
        at("DDATA", 2002, 2L, alias(7, 42));
        clock += JsonBridgeCore.DEFAULT_WINDOW_MILLIS + 1;
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1)));
        List<Publication> out = new java.util.ArrayList<>(at("DBIRTH", 2001, 1L, aliased("Temp", 7, 10)));
        later(); out.addAll(core.tick());
        assertEquals("STALE", last(out, VALUES + "Temp").get("state").asText());
    }

    /** A DBIRTH that was taken for lost comes after all: the DDATA that waits is read when the names are confirmed. */
    @Test void aLateDbirthDoesNotDropWhatWaitsForNames() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1001, 1L, aliased("Old", 7, 10));
        core.onMessage(CERT_D1, wire(1001, 1L, aliased("Old", 7, 10)));
        at("DDATA", 1003, 3L, alias(7, 30));
        later(); core.tick();
        at("DDATA", 1004, 4L, alias(7, 40));
        SparkplugBPayload birth = wire(1002, 2L, aliased("Temp", 7, 20));
        List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", birth));
        core.drainCertificateRequests();
        out.addAll(core.onMessage(CERT_D1, birth));
        assertTrue(!core.drainCertificateRequests().isEmpty(), "it may be of before the gap");
        out.addAll(core.onMessage(CERT_D1, birth));
        assertTrue(live(out, VALUES + "Temp", 40), out.toString());
        assertTrue(!live(out, VALUES + "Old", 40));
    }

    /** The first message of an edge is NDATA that overtook the NBIRTH. */
    @Test void theFirstNdataMayOvertakeItsNbirth() throws Exception {
        timedCore();
        at("NDATA", 1001, 1L, rpm(11));
        assertEquals("LIVE 11", state(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1000, 0L, bdSeq(1), rpm(10)))));
    }

    /** A message stamped so much later than one that follows it may be of the next session: it waits, but it is not lost. */
    @Test void aMessageStampedALittleLateIsAppliedAfterTheWait() throws Exception {
        for (boolean ahead : new boolean[] {false, true}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            if (!ahead) at("NDATA", 1001, 1L, rpm(1));
            at("NDATA", 1005, 3L, rpm(3));
            List<Publication> out = new java.util.ArrayList<>(at("DBIRTH", 1015, 2L, aliased("Temp", 7, 20)));
            if (ahead) out.addAll(at("NDATA", 1001, 1L, rpm(1)));
            assertTrue(!live(out, VALUES + "Temp", 20));
            later(); out = core.tick();
            assertTrue(live(out, VALUES + "Temp", 20), out.toString());
            assertEquals("LIVE 3", state(out));
            assertTrue(none(out, STATUS), "no gap");
        }
    }

    /** An edge that stamps its messages in another order than it numbers them: seq tells at once. */
    @Test void aMessageStampedAMillisecondLateDoesNotWait() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        for (int q = 1; q <= 6; q++) at("NDATA", 1000 + q, (long) q, rpm(q));
        at("NDATA", 1015, 8L, rpm(8));
        List<Publication> out = at("DBIRTH", 1016, 7L, aliased("Temp", 7, 20));
        assertTrue(live(out, VALUES + "Temp", 20), out.toString());
        assertEquals("LIVE 8", state(out));
    }

    /** Two DBIRTHs are lost: DDATA sent between them has names that no certificate gives. */
    @Test void ddataBetweenTwoLostDbirthsIsNotRead() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1001, 1L, aliased("Old", 7, 1));
        core.onMessage(CERT_D1, wire(1001, 1L, aliased("Old", 7, 1)));
        at("DDATA", 1030, 3L, alias(7, 33));
        List<Publication> out = new java.util.ArrayList<>(at("NDATA", 1040, 4L, rpm(4)));
        later(); out.addAll(core.tick());
        out.addAll(core.onMessage(CERT_D1, wire(1050, 5L, aliased("Temp", 7, 5))));
        assertTrue(!live(out, VALUES + "Old", 33) && !live(out, VALUES + "Temp", 33), out.toString());
    }

    /** The NDEATH of the last session comes while a late NBIRTH hides that session. */
    @Test void anNdeathWhileTheLastSessionIsNotKnownCounts() throws Exception {
        for (boolean answered : new boolean[] {true, false}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            core.reconnected();
            core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(9)));
            at("NDATA", 3001, 1L, rpm(31));
            core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(8), rpm(20)));
            ndeath(9);
            if (!answered) { clock += 60_000; core.tick(); }
            assertEquals("false", last(core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(9))), STATUS).get("online").asText());
        }
    }

    /** The certificates are asked for once a second: an answer after a second still settles the session. */
    @Test void theAnswerMayTakeMoreThanASecond() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(2)));
        at("NDATA", 3001, 1L, rpm(31));
        SparkplugBPayload nbirth = wire(2000, 0L, bdSeq(3), rpm(20), valued("Mode", 7));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirth);
        clock += 1500; core.tick();
        assertEquals("LIVE", last(core.onMessage(CERT_NBIRTH, nbirth), MODE).get("state").asText());
    }

    /** The certificate of the known DBIRTH has not come before the next DBIRTH is lost: its names are in doubt too. */
    @Test void aDeviceWhoseFirstCertificateIsStillToComeWaitsAfterAGapToo() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D2", wire(1001, 1L, aliased("X", 7, 1)));
        core.onMessage("$sparkplug/certificates/spBv1.0/G1/DBIRTH/E1/D2", wire(1001, 1L, aliased("X", 7, 1)));
        at("DBIRTH", 1002, 2L, aliased("Old", 7, 1));
        at("DDATA", 1004, 4L, alias(7, 42));
        later();
        assertTrue(!live(core.tick(), VALUES + "Old", 42));
        List<Publication> out = new java.util.ArrayList<>(core.onMessage(CERT_D1, wire(1002, 2L, aliased("Old", 7, 1))));
        out.addAll(answer(1003, 3L, aliased("Temp", 7, 3)));
        assertTrue(!live(out, VALUES + "Old", 42), out.toString());
        assertTrue(live(out, VALUES + "Temp", 42), out.toString());
        assertTrue(live(at("DDATA", 1005, 5L, alias(7, 5)), VALUES + "Temp", 5));
    }

    /** The certificate of a DBIRTH came before the one that leaves its value out, and it is lost: its value is not cleared. */
    @Test void aValueThatTheLostDbirthNamesDoesNotVanish() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1001, 1L, aliased("Temp", 7, 1));
        core.onMessage(CERT_D1, wire(1004, 4L, aliased("Temp", 7, 4)));
        at("DBIRTH", 1002, 2L);
        at("DDEATH", 1003, 3L);
        at("NDATA", 1005, 5L, rpm(5));
        List<Publication> out = new java.util.ArrayList<>();
        for (int i = 0; i < 100; i++) { later(); out.addAll(core.tick()); }
        assertTrue(out.stream().noneMatch(p -> p.topic().equals(VALUES + "Temp") && p.json().isEmpty()));
    }

    /** After another reconnect the NBIRTH of a session before the last one, known from its certificate, is still under way. */
    @Test void aLateNbirthAfterAReconnectIsNotTheLastSession() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(2)));
        at("NDATA", 3001, 1L, rpm(31));
        core.reconnected();
        List<Publication> out = core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1), rpm(20)));
        assertTrue(!live(out, RPM, 20), out.toString());
        out = core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(3000, 0L, bdSeq(2), rpm(30)));   // its own is late too
        assertTrue(!live(out, RPM, 30), out.toString());
        assertEquals("LIVE 32", state(at("NDATA", 3002, 2L, rpm(32))));
    }

    /** A late DBIRTH that was sent after all that waits for names leaves nothing waiting. */
    @Test void aLateDbirthMayEndTheWaitOfAllThatWaits() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1001, 1L, aliased("Old", 7, 10));
        core.onMessage(CERT_D1, wire(1001, 1L, aliased("Old", 7, 10)));
        at("DDATA", 1003, 3L, alias(7, 30));
        later(); core.tick();
        at("DBIRTH", 1020, 2L, aliased("Temp", 7, 20));
        for (int i = 0; i < 3; i++) { later(); core.tick(); }
        List<Publication> out = new java.util.ArrayList<>(at("DDATA", 1025, 4L, alias(7, 40)));
        out.addAll(answer(1020, 2L, aliased("Temp", 7, 20)));
        assertTrue(!live(out, VALUES + "Old", 40) && live(out, VALUES + "Temp", 40), out.toString());
    }

    /** However many messages were sent since the birth whose certificate was lost, a later certificate gives the names. */
    @Test void aLaterCertificateCountsWhateverItsDistance() throws Exception {
        for (int seq : new int[] {127, 128, 129, 255, 256, 257, 300}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            core.onMessage("spBv1.0/G1/DBIRTH/E1/D2", wire(1001, 1L, aliased("X", 7, 1)));
            core.onMessage("$sparkplug/certificates/spBv1.0/G1/DBIRTH/E1/D2", wire(1001, 1L, aliased("X", 7, 1)));
            at("DBIRTH", 1002, 2L, aliased("Old", 7, 1));   // its certificate is lost
            for (int q = 3; q < seq; q++) at("NDATA", 1000 + q, (long) (q & 0xFF), rpm(q));
            at("DDATA", 1001 + seq, (long) ((seq + 1) & 0xFF), alias(7, 42));   // the DBIRTH with this seq is lost
            later(); core.tick();
            answer(1000 + seq, (long) (seq & 0xFF), aliased("Temp", 7, 2));
            assertTrue(live(at("DDATA", 1002 + seq, (long) ((seq + 2) & 0xFF), alias(7, 43)), VALUES + "Temp", 43), "seq " + seq);
        }
    }

    /** A message that may be of the next session waits its own time, not that of the ones before it. */
    @Test void aDoubtfulMessageWaitsItsOwnTime() throws Exception {
        for (int more : new int[] {0, 20}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            at("NDATA", 1002, 2L, rpm(2));
            clock += JsonBridgeCore.DEFAULT_WINDOW_MILLIS - 10;
            List<Publication> out = new java.util.ArrayList<>(at("DBIRTH", 1401, 1L, aliased("Temp", 7, 42)));
            for (int i = 0; i < more; i++) out.addAll(at("NDATA", 1003 + i, 3L + i, rpm(3 + i)));   // the window is full
            clock += 10; out.addAll(core.tick());
            clock += 10; out.addAll(core.tick());
            assertTrue(!live(out, VALUES + "Temp", 42), out.toString());
            out = core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1400, 0L, bdSeq(1)));
            assertEquals("E1@1400", last(out, VALUES + "Temp").get("generation").asText());
        }
    }

    /** No DBIRTH certificate has come at all, but the broker is known to have certificates. */
    @Test void theOnlyDeviceWaitsAfterAGapBeforeItsFirstCertificate() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        at("DBIRTH", 1001, 1L, aliased("Old", 7, 1));
        at("DDATA", 1003, 3L, alias(7, 42));
        later();
        List<Publication> out = new java.util.ArrayList<>(core.tick());
        assertTrue(!core.drainCertificateRequests().isEmpty());
        out.addAll(core.onMessage(CERT_D1, wire(1001, 1L, aliased("Old", 7, 1))));
        out.addAll(answer(1002, 2L, aliased("Temp", 7, 2)));
        assertTrue(!live(out, VALUES + "Old", 42), out.toString());
        assertTrue(live(out, VALUES + "Temp", 42), out.toString());
    }

    /** NDATA that overtook its NBIRTH fitted the session before: the first values of the NBIRTH do not stay LIVE. */
    @Test void anNbirthAfterItsNdataDoesNotGoBackToItsFirstValues() throws Exception {
        for (boolean death : new boolean[] {false, true}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            at("NDATA", 2001, 1L, rpm(42));
            if (death) ndeath(0);
            List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1), rpm(10))));
            later(); out.addAll(core.tick());
            assertTrue(notLive(out, RPM), out.toString());
            at("NDATA", 2002, 2L, rpm(43));
            later();
            assertEquals("LIVE 43", state(core.tick()));
        }
    }

    /** The NDEATH of the session before comes between an overtaking message of the next one and its NBIRTH. */
    @Test void aLateNdeathDoesNotForgetTheMessagesOfTheNextSession() throws Exception {
        for (boolean announced : new boolean[] {true, false}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            at("NDATA", 1001, 1L, rpm(1));
            if (announced) core.onMessage(CERT_NBIRTH, wire(2000, 0L, bdSeq(2)));
            at("NDATA", 2001, 1L, rpm(42));
            ndeath(0);
            assertEquals("LIVE 42", state(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(2), rpm(10)))));
        }
    }

    /** The certificate came before the live DBIRTH: a later one gives the names, whatever their distance. */
    @Test void aCertificateBeforeItsLiveDbirthIsNotAwaited() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1001, 1L, aliased("Old", 7, 1)));
        at("DBIRTH", 1001, 1L, aliased("Old", 7, 1));
        at("DDATA", 1003, 3L, alias(7, 42));
        later(); core.tick();
        assertTrue(live(answer(1001, 1L, aliased("Old", 7, 1)), VALUES + "Old", 42));   // the answer: nothing was lost but a value
    }

    /** A value withdrawn because of an early message does not come back over a later one. */
    @Test void aSuspendedValueDoesNotReplaceALaterOne() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(9000, 0L, bdSeq(1), rpm(1)));
        at("NDATA", 1003, 3L, rpm(3));
        for (int i = 0; i < 12; i++) { later(); core.tick(); }
        core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(15002, 2L));
        at("NDATA", 15020, 1L, rpm(50));
        later();
        List<Publication> out = new java.util.ArrayList<>(core.tick());
        assertEquals("LIVE 50", state(out));
        assertTrue(!live(core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(15030, 3L)), RPM, 1));
    }

    /** Without certificates the generation in a retained status alone does not hold back a live NBIRTH. */
    @Test void withoutCertificatesAnNbirthWithTheClockSetBackIsTakenAtOnce() throws Exception {
        timedCore();
        List<Publication> before = core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        Map<String, String> retained = new java.util.HashMap<>();
        for (Publication p : before) retained.put(p.topic(), p.json());
        timedCore();
        core.restore(retained);
        assertEquals("LIVE 20", state(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(2), rpm(20)))));
        for (int i = 0; i < 10; i++) { later(); core.tick(); }
        assertEquals("LIVE 21", state(at("NDATA", 2001, 1L, rpm(21))));
    }

    /** While the bridge waits for certificates after a reconnect it cannot tell which session a message before the NDEATH is of. */
    @Test void anNbirthAfterADroppedMessageOfItsSessionDoesNotStayLive() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.reconnected();
        at("NDATA", 2001, 1L, rpm(42));
        ndeath(0);
        List<Publication> out = core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1), rpm(10)));
        assertTrue(notLive(out, RPM), out.toString());
    }

    /** DDATA stamped a millisecond after the DBIRTH that follows it, whose certificate comes first, has the names before it. */
    @Test void seqTellsWhenStampsAreCloseTogether() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1001, 1L, aliased("Old", 7, 1)));
        at("DDATA", 1010, 2L, alias(7, 2));
        core.onMessage(CERT_D1, wire(1020, 4L, aliased("Temp", 7, 4)));
        assertTrue(!live(at("DDATA", 1021, 3L, alias(7, 3)), VALUES + "Temp", 3));
        assertTrue(live(at("DBIRTH", 1020, 4L, aliased("Temp", 7, 4)), VALUES + "Temp", 4));
        assertTrue(live(at("DDATA", 1019, 5L, alias(7, 5)), VALUES + "Temp", 5));
    }

    /** The clock was set back, and the certificate that seems to answer was already on its way: the next one still counts. */
    @Test void aCertificateOfBeforeTheNbirthDoesNotEndItsSessionForGood() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(1)));
        core.reconnected();
        SparkplugBPayload nbirth = wire(2000, 0L, bdSeq(2), rpm(20));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirth);
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(1)));   // sent before the NBIRTH
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirth);
        List<Publication> out = new java.util.ArrayList<>();
        for (int q = 1; q <= 40; q++) {
            clock += 1000;
            out.addAll(at("NDATA", 2000 + 1000 * q / 100, (long) q, rpm(q)));
            out.addAll(core.tick());
            if (!core.drainCertificateRequests().isEmpty()) out.addAll(core.onMessage(CERT_NBIRTH, nbirth));
        }
        assertEquals("LIVE 40", state(out));
        assertEquals("E1@2000", last(out, RPM).get("generation").asText());
    }

    /** The certificate of D1 comes, and again when the core asks for it. */
    private List<Publication> answer(long timestamp, long seq, Metric... metrics) throws Exception {
        core.drainCertificateRequests();
        List<Publication> out = new java.util.ArrayList<>(core.onMessage(CERT_D1, wire(timestamp, seq, metrics)));
        if (!core.drainCertificateRequests().isEmpty()) out.addAll(core.onMessage(CERT_D1, wire(timestamp, seq, metrics)));
        return out;
    }

    /** An edge that is born again at once: messages of two sessions are stamped together, and seq says nothing about their order. */
    @Test void seqDoesNotTellAcrossSessionsStampedTogether() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1000, 0L, bdSeq(0), rpm(10)));
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D2", wire(1999, 2L, aliased("X", 7, 1)));
        List<Publication> out = new java.util.ArrayList<>(at("NDATA", 2002, 1L, rpm(42)));
        assertTrue(!live(out, RPM, 42), out.toString());
        out = core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(0), rpm(20)));
        assertEquals("LIVE 42", state(out));
    }

    /** The DBIRTH certificate of the next session, stamped with the last DDATA of this one, does not name it. */
    @Test void aCertificateOfTheNextSessionStampedTogetherDoesNotNameTheLastDdata() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1100, 1L, aliased("Old", 7, 1)));
        assertTrue(live(at("DDATA", 1990, 2L, alias(7, 10)), VALUES + "Old", 10));
        core.onMessage(CERT_D1, wire(2002, 1L, aliased("Temp", 7, 2)));
        assertTrue(!live(at("DDATA", 1999, 3L, alias(7, 42)), VALUES + "Temp", 42));
    }

    /** DDATA that is not read had replaced the value that its name made LIVE before. */
    @Test void aNamedValueDoesNotStayLiveWhenALaterDdataIsNotRead() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1010, 1L, aliased("Temp", 7, 1));
        core.onMessage(CERT_D1, wire(1010, 1L, aliased("Temp", 7, 1)));
        at("DDATA", 1030, 3L, aliased("Temp", 7, 30));
        later();
        assertTrue(live(core.tick(), VALUES + "Temp", 30));
        at("DDATA", 1040, 4L, alias(7, 40));
        List<Publication> out = answer(1050, 5L, aliased("Temp", 7, 5));
        assertEquals("STALE", last(out, VALUES + "Temp").get("state").asText());
    }

    /** Two DBIRTHs are lost and the certificate of the first is still under way: only the answer to the request tells. */
    @Test void theCertificateOfTheFirstOfTwoLostDbirthsDoesNotEndTheWait() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1010, 1L, aliased("Old", 7, 1));
        core.onMessage(CERT_D1, wire(1010, 1L, aliased("Old", 7, 1)));
        at("DDATA", 1040, 4L, alias(7, 42));
        later(); core.tick();
        List<Publication> out = new java.util.ArrayList<>(core.onMessage(CERT_D1, wire(1020, 2L, aliased("Middle", 7, 2))));
        out.addAll(answer(1030, 3L, aliased("Temp", 7, 3)));
        assertTrue(!live(out, VALUES + "Middle", 42) && live(out, VALUES + "Temp", 42), out.toString());
    }

    /** The first DBIRTH is stamped a millisecond before its NBIRTH. */
    @Test void aDbirthStampedJustBeforeItsNbirthIsApplied() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        assertTrue(live(at("DBIRTH", 999, 1L, aliased("Temp", 7, 1)), VALUES + "Temp", 1));
        assertTrue(live(at("DDATA", 1002, 2L, alias(7, 42)), VALUES + "Temp", 42));
    }

    /** Born again in the millisecond of its last message, all in order: the values of the NBIRTH stay LIVE. */
    @Test void anNbirthStampedWithTheLastMessageKeepsItsValues() throws Exception {
        for (long stamp : new long[] {2000, 2001}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            for (int q = 1; q <= 56; q++) at("NDATA", 1000 + q, (long) q, rpm(q));
            at("NDATA", stamp, 57L, rpm(57));
            List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(0), rpm(100), valued("Mode", 7))));
            out.addAll(at("NDATA", 2003, 1L, rpm(101)));
            later(); out.addAll(core.tick());
            assertEquals("LIVE", last(out, MODE).get("state").asText());
            assertEquals("LIVE 101", state(out));
        }
    }

    /** A late DBIRTH of the session before has the seq that the new session waits for: it is not of this one. */
    @Test void aLateDbirthOfASessionJustBeforeIsNotOfTheNext() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1004, 0L, bdSeq(1)));
        assertTrue(!live(at("DBIRTH", 1000, 1L, aliased("Temp", 7, 42)), VALUES + "Temp", 42));
        assertTrue(live(at("DBIRTH", 1005, 1L, aliased("Temp", 7, 43)), VALUES + "Temp", 43));
    }

    /** A message of the session that ended is stamped in the millisecond of the next NBIRTH: it is not applied as one of that. */
    @Test void aMessageBeforeTheNdeathStampedWithTheNextNbirthIsNotApplied() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        for (int q = 1; q <= 255; q++) at("NDATA", 1000 + q, (long) q, rpm(q));
        at("NDATA", 2000, 1L, rpm(42));   // the one with seq 0 is still under way
        ndeath(0);
        clock += 10;
        List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1), rpm(20))));
        assertTrue(!live(out, RPM, 42), out.toString());
        out.addAll(at("NDATA", 2001, 1L, rpm(21)));
        assertEquals("LIVE 21", state(out));
    }

    /** After a restart the certificate of a DBIRTH stamped a millisecond before its NBIRTH gives the names once it came again. */
    @Test void aDbirthCertificateStampedJustBeforeItsNbirthGivesTheNames() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(999, 1L, aliased("Temp", 7, 1)));
        assertTrue(!live(at("DDATA", 1010, 2L, alias(7, 42)), VALUES + "Temp", 42));   // it may be of the session before
        assertTrue(!core.drainCertificateRequests().isEmpty());
        assertTrue(live(core.onMessage(CERT_D1, wire(999, 1L, aliased("Temp", 7, 1))), VALUES + "Temp", 42));
    }

    /** The lost DBIRTH is stamped a millisecond after the DDATA that follows it. */
    @Test void ddataStampedJustBeforeALostDbirthIsNotReadWithTheNamesBeforeIt() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1010, 1L, aliased("Old", 7, 1));
        core.onMessage(CERT_D1, wire(1010, 1L, aliased("Old", 7, 1)));
        at("DDATA", 1030, 3L, alias(7, 42));
        later();
        List<Publication> out = new java.util.ArrayList<>(core.tick());
        out.addAll(answer(1031, 2L, aliased("Temp", 7, 2)));
        assertTrue(!live(out, VALUES + "Old", 42), out.toString());
        assertTrue(live(at("DDATA", 1050, 4L, alias(7, 43)), VALUES + "Temp", 43));
    }

    /** The last DBIRTH certificate of the session before is stamped just before the next NBIRTH: it does not name what comes after that. */
    @Test void aCertificateOfTheSessionBeforeDoesNotNameTheNextOne() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1999, 1L, aliased("Old", 7, 1)));
        core.onMessage(CERT_NBIRTH, wire(2000, 0L, bdSeq(1)));
        List<Publication> out = new java.util.ArrayList<>(at("DDATA", 2020, 2L, alias(7, 42)));
        later(); out.addAll(core.tick());
        out.addAll(answer(2010, 1L, aliased("Temp", 7, 2)));
        assertTrue(!live(out, VALUES + "Old", 42), out.toString());
        assertTrue(live(at("DDATA", 2050, 3L, alias(7, 43)), VALUES + "Temp", 43));
    }

    /** The certificate that was here before the gap comes once more: it was sent before the DBIRTH that is lost. */
    @Test void oneLateCopyOfTheCertificateBeforeTheGapDoesNotEndTheWait() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1010, 1L, aliased("Old", 7, 1));
        core.onMessage(CERT_D1, wire(1010, 1L, aliased("Old", 7, 1)));
        at("DDATA", 1040, 3L, alias(7, 42));
        later();
        List<Publication> out = new java.util.ArrayList<>(core.tick());
        out.addAll(core.onMessage(CERT_D1, wire(1010, 1L, aliased("Old", 7, 1))));
        out.addAll(answer(1030, 2L, aliased("Temp", 7, 2)));
        assertTrue(!live(out, VALUES + "Old", 42) && live(out, VALUES + "Temp", 42), out.toString());
    }

    /** A DBIRTH without a seq cannot be compared: the requests for its certificate end all the same. */
    @Test void aCertificateWithoutSeqIsNotAskedForWithoutEnd() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        SparkplugBPayload birth = wire(1001, null, aliased("Temp", 7, 1));
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", birth);
        core.onMessage(CERT_D1, birth);
        at("NDATA", 1010, 2L, rpm(2));
        at("DDATA", 1011, 3L, alias(7, 42));
        later(); core.tick();
        int asked = 0;
        while (!core.drainCertificateRequests().isEmpty() && ++asked < 10) core.onMessage(CERT_D1, birth);
        assertTrue(asked < 4, "asked " + asked);
        assertTrue(live(at("DDATA", 1012, 4L, alias(7, 43)), VALUES + "Temp", 43));
    }

    /** The DBIRTH certificate of the next session has the very millisecond of the last DDATA of this one. */
    @Test void aCertificateOfTheNextSessionInTheSameMillisecondDoesNotNameTheLastDdata() throws Exception {
        for (long last : new long[] {1990, 1997}) {   // the message before tells, or leaves it open
            timedCore();
            core.reconnected();
            core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
            core.onMessage(CERT_D1, wire(1100, 1L, aliased("Old", 7, 1)));
            at("DDATA", last, 2L, alias(7, 10));
            core.onMessage(CERT_D1, wire(2000, 1L, aliased("Temp", 7, 2)));
            assertTrue(!live(at("DDATA", 2000, 3L, alias(7, 42)), VALUES + "Temp", 42), "" + last);
        }
    }

    /** A certificate stamped just before its NBIRTH, or without a time, is confirmed once: the requests end. */
    @Test void aCertificateThatIsInDoubtIsNotAskedForWithoutEnd() throws Exception {
        for (Long stamp : new Long[] {999L, 1001L, null}) for (boolean gap : new boolean[] {false, true}) {
            timedCore();
            core.reconnected();
            SparkplugBPayload nbirth = nbirthPayload(1000), birth = wire(1001, 1L, aliased("Temp", 7, 1));
            birth.setTimestamp(stamp == null ? null : new java.util.Date(stamp));
            core.onMessage(CERT_NBIRTH, nbirth);
            core.onMessage(CERT_D1, birth);
            if (gap) {
                at("NDATA", 1010, 2L, rpm(2));
                at("NDATA", 1012, 4L, rpm(4));
                later(); core.tick();
            }
            int asked = 0;
            while (!core.drainCertificateRequests().isEmpty() && ++asked < 10) {
                core.onMessage(CERT_NBIRTH, nbirth);
                core.onMessage(CERT_D1, birth);
            }
            assertTrue(asked < 5, stamp + " " + gap + ": asked " + asked);
        }
    }

    private void endsAt255ThenNbirthAt2000() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1000, 0L, bdSeq(0), rpm(0)));
        for (long q = 1; q <= 255; q++) at("NDATA", 1000 + q, q, rpm((int) q));
        ndeath(0);
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1), rpm(20)));
    }

    /** A message of the session before has the millisecond of the NBIRTH and the seq that is next: it is not a value of the new session. */
    @Test void aLateMessageInTheMillisecondOfTheNbirthDoesNotTakeThePlaceOfTheNextOne() throws Exception {
        endsAt255ThenNbirthAt2000();
        List<Publication> out = new java.util.ArrayList<>(at("NDATA", 2000, 1L, rpm(42)));
        out.addAll(at("NDATA", 2001, 1L, rpm(21)));
        assertTrue(!live(out, RPM, 42) && live(out, RPM, 21), out.toString());
        assertTrue(live(at("NDATA", 2002, 2L, rpm(22)), RPM, 22));
    }

    /** The same for a message that is not next yet. */
    @Test void aLateMessageInTheMillisecondOfTheNbirthDoesNotWaitInThePlaceOfAnother() throws Exception {
        endsAt255ThenNbirthAt2000();
        List<Publication> out = new java.util.ArrayList<>(at("NDATA", 2000, 2L, rpm(42)));
        out.addAll(at("NDATA", 2002, 2L, rpm(22)));
        out.addAll(at("NDATA", 2001, 1L, rpm(21)));
        assertTrue(!live(out, RPM, 42) && live(out, RPM, 22), out.toString());
    }

    /** Two with one seq in that millisecond: nothing tells which one counts, so neither does. */
    @Test void ofTwoMessagesInTheMillisecondOfTheNbirthNeitherCounts() throws Exception {
        endsAt255ThenNbirthAt2000();
        List<Publication> out = new java.util.ArrayList<>(at("NDATA", 2000, 1L, rpm(42)));
        out.addAll(at("NDATA", 2000, 1L, rpm(21)));
        later(); out.addAll(core.tick());
        assertTrue(!live(out, RPM, 42) && !live(out, RPM, 21), out.toString());
        out.addAll(at("NDATA", 2002, 2L, rpm(22)));
        later(); out.addAll(core.tick());
        assertTrue(live(out, RPM, 22), out.toString());
    }

    /** Alone, it is the next message of the new session once the window is over. */
    @Test void aMessageInTheMillisecondOfTheNbirthIsAppliedAfterTheWindow() throws Exception {
        endsAt255ThenNbirthAt2000();
        assertTrue(!live(at("NDATA", 2000, 1L, rpm(21)), RPM, 21));
        at("NDATA", 2002, 2L, aliased("Other", 9, 1));
        later();
        List<Publication> out = core.tick();
        assertTrue(live(out, RPM, 21) && out.stream().noneMatch(p -> p.json().contains("SEQ_GAP")), out.toString());
    }

    /** After a reconnect the device is born, dies and is born again; the last DBIRTH is lost before the session is known, so there is no gap. */
    @Test void theCertificateOfADbirthLostBeforeTheSessionWasKnownGivesTheNames() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1010, 1L, aliased("Old", 7, 1));
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1010, 1L, aliased("Old", 7, 1)));
        core.disconnected();
        core.reconnected();
        at("DBIRTH", 4044, 22L, aliased("Old", 7, 2));
        at("NDATA", 4045, 23L, rpm(23));
        at("NDATA", 4046, 24L, rpm(24));
        at("DDEATH", 4047, 25L);
        at("NDATA", 4651, 27L, rpm(27));
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        List<Publication> out = new java.util.ArrayList<>(at("NDATA", 4653, 28L, rpm(28)));
        out.addAll(core.onMessage(CERT_D1, wire(4049, 26L, aliased("Temp", 7, 3))));
        out.addAll(at("DDATA", 4658, 29L, alias(7, 42)));
        for (int i = 0; i < 3; i++) {
            later(); out.addAll(core.tick());
            if (!core.drainCertificateRequests().isEmpty()) {
                out.addAll(core.onMessage(CERT_NBIRTH, nbirthPayload(1000)));
                out.addAll(core.onMessage(CERT_D1, wire(4049, 26L, aliased("Temp", 7, 3))));
            }
        }
        out.addAll(at("DDATA", 4668, 30L, alias(7, 43)));
        assertTrue(!live(out, VALUES + "Old", 42) && live(out, VALUES + "Temp", 43), out.stream().map(p -> p.topic() + " " + p.json()).collect(java.util.stream.Collectors.joining("|")));
    }

    /** A DDEATH is lost; the DBIRTH after it and its certificate are here. */
    @Test void aLostDdeathBeforeADbirthDoesNotKeepTheValuesAway() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1010, 1L, aliased("Old", 7, 1));
        core.onMessage(CERT_D1, wire(1010, 1L, aliased("Old", 7, 1)));
        SparkplugBPayload birth = wire(1062, 3L, aliased("Temp", 7, 2));
        core.onMessage(CERT_D1, birth);
        List<Publication> out = new java.util.ArrayList<>(at("DBIRTH", 1062, 3L, aliased("Temp", 7, 2)));
        core.onMessage(CERT_D1, birth);
        at("DDATA", 1065, 4L, alias(7, 41));
        at("NDATA", 1066, 5L, rpm(5));
        later(); out.addAll(core.tick());
        for (int i = 0; i < 3 && !core.drainCertificateRequests().isEmpty(); i++) out.addAll(core.onMessage(CERT_D1, birth));
        out.addAll(at("DDATA", 1070, 6L, alias(7, 42)));
        assertTrue(live(out, VALUES + "Temp", 42), out.toString());
    }

    /** The DBIRTH after a DDEATH is stamped a millisecond before it, and is known only from its certificate after a reconnect. */
    @Test void aCertificateStampedJustBeforeTheDdeathItFollowsBringsTheDeviceBack() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        for (long q = 1; q <= 2; q++) at("NDATA", 1000 + q, q, rpm((int) q));
        at("DBIRTH", 1050, 3L, aliased("Old", 7, 1));
        at("DDEATH", 1052, 4L);
        core.disconnected();
        core.reconnected();
        core.onMessage(CERT_D1, wire(1051, 5L, aliased("Temp", 7, 2)));
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        List<Publication> out = new java.util.ArrayList<>();
        for (long q = 9; q < 12; q++) out.addAll(at("DDATA", 2000 + q, q, alias(7, q)));
        assertTrue(live(out, VALUES + "Temp", 11), out.toString());
    }

    /** The certificate of the birth that the DDEATH ended does not, even when it is stamped just after it. */
    @Test void aCertificateOfTheBirthThatDiedDoesNotBringTheDeviceBack() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        for (long q = 1; q <= 2; q++) at("NDATA", 1000 + q, q, rpm((int) q));
        at("DBIRTH", 1053, 3L, aliased("Old", 7, 1));
        at("DDEATH", 1052, 4L);
        core.disconnected();
        core.reconnected();
        core.onMessage(CERT_D1, wire(1053, 3L, aliased("Old", 7, 1)));
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        assertTrue(!live(at("DDATA", 2009, 9L, alias(7, 42)), VALUES + "Old", 42));
    }

    /** The certificate of the session before comes after the NBIRTH certificate of this one. */
    @Test void aLateCertificateOfTheSessionBeforeDoesNotNameThisOne() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, wire(2000, 0L, bdSeq(1)));
        core.onMessage(CERT_D1, wire(1999, 1L, aliased("Old", 7, 1)));
        List<Publication> out = new java.util.ArrayList<>(at("DDATA", 2020, 2L, alias(7, 42)));
        out.addAll(answer(2010, 1L, aliased("Temp", 7, 2)));
        assertTrue(!live(out, VALUES + "Old", 42), out.toString());
        assertTrue(live(at("DDATA", 2050, 3L, alias(7, 43)), VALUES + "Temp", 43));
    }

    /** More than one message of this session has the millisecond of the next session's DBIRTH certificate. */
    @Test void aMessageInBetweenDoesNotHideThatACertificateIsOfTheNextSession() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1100, 1L, aliased("Old", 7, 1)));
        at("DDATA", 1999, 2L, alias(7, 10));
        at("NDATA", 2000, 3L, rpm(3));
        core.onMessage(CERT_D1, wire(2000, 1L, aliased("Temp", 7, 2)));
        assertTrue(!live(at("DDATA", 2000, 4L, alias(7, 42)), VALUES + "Temp", 42));
    }

    /** As after a reconnect, but the NBIRTH was lost and the seq started again. */
    @Test void aDbirthLostWhileARestartIsSuspectedIsNoticed() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        for (long q = 1; q < 50; q++) at("NDATA", 1000 + q, q, rpm((int) q));
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        at("NDATA", 4001, 1L, rpm(1));
        at("DBIRTH", 4010, 2L, aliased("Old", 7, 1));
        at("DDEATH", 4020, 3L);
        at("NDATA", 4040, 5L, rpm(5));   // 4 is lost
        List<Publication> out = new java.util.ArrayList<>();
        for (int i = 0; i < 4; i++) {
            core.drainCertificateRequests();
            out.addAll(core.onMessage(CERT_NBIRTH, wire(4000, 0L, bdSeq(1))));
            out.addAll(core.onMessage(CERT_D1, wire(4030, 4L, aliased("Temp", 7, 2))));
            out.addAll(at("DDATA", 4050 + i, 6L + i, alias(7, 42 + i)));
            later(); out.addAll(core.tick());
        }
        assertTrue(!out.toString().contains("D1/Old, json={\"v\":1,\"value\":4"), out.toString());
        assertTrue(live(out, VALUES + "Temp", 45), out.toString());
    }

    /** After a gap nothing orders the certificate of a DBIRTH without a time, which Sparkplug does not allow: no alias is read until a later one. */
    @Test void afterAGapADbirthWithoutATimeStaysStaleUntilOneWithATime() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        SparkplugBPayload birth = wire(1001, 1L, aliased("Temp", 7, 1));
        birth.setTimestamp(null);
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", birth);
        core.onMessage(CERT_D1, birth);
        at("DDATA", 1010, 3L, alias(7, 41));   // 2 is lost
        later();
        List<Publication> out = new java.util.ArrayList<>(core.tick());
        for (int i = 0; i < 3; i++) {
            core.drainCertificateRequests();
            out.addAll(core.onMessage(CERT_D1, birth));
            out.addAll(at("DDATA", 1020 + i, 4L + i, alias(7, 42)));
        }
        assertTrue(!live(out, VALUES + "Temp", 42) && !live(out, VALUES + "Temp", 41), out.toString());
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(1030, 7L, aliased("Temp", 7, 2)));
        assertTrue(live(at("DDATA", 1031, 8L, alias(7, 43)), VALUES + "Temp", 43));
    }

    private void endsAtThenOvertaken(long last) throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1000, 0L, bdSeq(0), rpm(0)));
        for (long q = 1; q <= last; q++) at("NDATA", 1000 + q, q & 0xFF, rpm((int) q));
        ndeath(0);
        clock += 10;
    }

    /** Two messages overtake the NBIRTH. The first waits because it may be of the session before; the second is not lost. */
    @Test void whatFollowsAMessageThatWaitsIsKept() throws Exception {
        endsAtThenOvertaken(255);
        at("NDATA", 2000, 1L, aliased("A", 1, 21));
        at("NDATA", 2001, 2L, aliased("B", 2, 22));
        List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1), aliased("A", 1, 1), aliased("B", 2, 2))));
        later(); out.addAll(core.tick());
        assertTrue(live(out, "uns/v1/G1/E1/_node/B", 22) && live(out, "uns/v1/G1/E1/_node/A", 21), out.toString());
        assertTrue(out.stream().noneMatch(p -> p.json().contains("SEQ_GAP")), out.toString());
    }

    /** Two messages with one seq overtake the NBIRTH: the one stamped later is of the new session. */
    @Test void ofTwoMessagesWithOneSeqThatOvertookTheNbirthTheLaterCounts() throws Exception {
        for (boolean first : new boolean[] {true, false}) {
            endsAtThenOvertaken(256);
            if (first) at("DBIRTH", 2001, 1L, aliased("Temp", 7, 2));
            at("NDATA", 2000, 1L, rpm(42));
            if (!first) at("DBIRTH", 2001, 1L, aliased("Temp", 7, 2));
            List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1), rpm(20))));
            later(); out.addAll(core.tick());
            assertTrue(!live(out, RPM, 42) && live(out, VALUES + "Temp", 2), first + " " + out);
        }
    }

    /** An edge with many devices is born again within a millisecond, in order and without a loss: every value is there. */
    @Test void aRebirthOfManyDevicesInOneMillisecondLosesNothing() throws Exception {
        for (int before : new int[] {-1, 3, 100, 250, 255}) for (int devices : new int[] {1, 16, 17, 40, 200}) for (int apart : new int[] {0, 5}) {
            timedCore();
            if (before < 0) {   // nothing is known of the session before but its certificate
                core.reconnected();
                core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
            } else {
                core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
                for (int q = 1; q <= before; q++) at("NDATA", 1000 + q, (long) q, rpm(q));
            }
            List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(9000, 0L, bdSeq(1), aliased("Mode", 1, 8))));
            for (int d = 1; d <= devices; d++) out.addAll(core.onMessage("spBv1.0/G1/DBIRTH/E1/D" + d, wire(9000, (long) d, aliased("Temp", d + 10, d))));
            for (int q = 1; q <= 30; q++) {
                clock += apart;
                out.addAll(at("NDATA", 9000 + (long) q * apart, (long) (devices + q) & 0xFF, aliased("Count", 2, q)));
            }
            later(); out.addAll(core.tick());
            String which = "before " + before + ", devices " + devices + ", apart " + apart;
            for (int d = 1; d <= devices; d++) assertTrue(live(out, "uns/v1/G1/E1/D" + d + "/Temp", d), which + ": D" + d);
            assertTrue(live(out, "uns/v1/G1/E1/_node/Count", 30), which);
            assertTrue(out.stream().noneMatch(p -> p.json().contains("SEQ_GAP")), which + ": a gap");
        }
    }

    /** The first DBIRTH of a session is stamped before the last one of the session before: its names count all the same. */
    @Test void theFirstDbirthStampedBeforeTheLastOneOfTheSessionBeforeGivesTheNames() throws Exception {
        for (boolean lost : new boolean[] {false, true}) {
            timedCore();
            core.reconnected();
            SparkplugBPayload birth = wire(2063, 1L, aliased("Temp", 7, 2));
            core.onMessage(CERT_NBIRTH, wire(2060, 0L, bdSeq(1)));
            core.onMessage(CERT_D1, wire(2064, 3L, aliased("Old", 7, 1)));
            core.onMessage(CERT_D1, birth);
            core.onMessage(CERT_NBIRTH, wire(2065, 0L, bdSeq(2)));
            List<Publication> out = new java.util.ArrayList<>();
            if (!lost) out.addAll(core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", birth));
            for (int i = 0; i < 5; i++) {
                out.addAll(at("DDATA", 2066 + i, 2L + i, alias(7, 42 + i)));
                if (!core.drainCertificateRequests().isEmpty()) {
                    out.addAll(core.onMessage(CERT_D1, birth));
                    out.addAll(core.onMessage(CERT_NBIRTH, wire(2065, 0L, bdSeq(2))));
                }
                later(); out.addAll(core.tick());
            }
            assertTrue(out.stream().noneMatch(p -> p.topic().endsWith("/Old") && p.json().contains("LIVE")), lost + " " + out);
            assertTrue(live(out, VALUES + "Temp", 46), lost + " " + out);
        }
    }

    /** After a gap: the certificate of the lost first DBIRTH, stamped just before its NBIRTH, gives the names. */
    @Test void theCertificateOfALostFirstDbirthStampedBeforeItsNbirthIsTakenAfterAGap() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1001, 1L, aliased("Old", 7, 1));
        for (long q = 2; q <= 40; q++) at("NDATA", 1000 + q, q, rpm((int) q));
        ndeath(0);
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1)));
        core.onMessage(CERT_D1, wire(1999, 1L, aliased("Temp", 7, 2)));   // its live one is lost
        at("DDATA", 2010, 2L, alias(7, 41));
        later();
        List<Publication> out = new java.util.ArrayList<>(core.tick());
        for (int i = 0; i < 5; i++) {
            if (!core.drainCertificateRequests().isEmpty()) out.addAll(core.onMessage(CERT_D1, wire(1999, 1L, aliased("Temp", 7, 2))));
            out.addAll(at("DDATA", 2020 + i, 3L + i, alias(7, 42 + i)));
        }
        assertTrue(live(out, VALUES + "Temp", 46), out.toString());
    }

    /** The DBIRTH certificate of the next session, in the millisecond of a message of this one that is far ahead of it by seq. */
    @Test void aCertificateOfTheNextSessionFarBehindBySeqDoesNotNameADdataOfItsMillisecond() throws Exception {
        for (long far : new long[] {15, 16, 17, 40, 120}) {
            timedCore();
            core.reconnected();
            core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
            core.onMessage(CERT_D1, wire(1100, 1L, aliased("Old", 7, 1)));
            at("DDATA", 1200, 2L, alias(7, 10));
            for (long q = 3; q < 3 + far; q++) at("NDATA", 1300 + q, q, rpm((int) q));
            core.onMessage(CERT_D1, wire(2000, 3L, aliased("Temp", 7, 2)));
            assertTrue(!live(at("DDATA", 2000, 3 + far, alias(7, 42)), VALUES + "Temp", 42), "seq ahead by " + far);
        }
    }

    /** The first message of a session, stamped just before its NBIRTH, overtakes it: what the NBIRTH says is not current. */
    @Test void aFirstMessageStampedBeforeTheNbirthItOvertakesWithdrawsItsValues() throws Exception {
        endsAtThenOvertaken(40);
        at("NDATA", 1999, 1L, rpm(42));
        List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1), rpm(10))));
        later(); out.addAll(core.tick());
        later(); out.addAll(core.tick());
        assertEquals("STALE", last(out, RPM).get("state").asText());
    }

    /** Before the NDEATH a message of the next session came, and then a late one of the session that ended. */
    @Test void theLatestMessageBeforeAnNdeathTellsThatTheNextNbirthWasOvertaken() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.disconnected();
        core.reconnected();
        at("NDATA", 2001, 1L, rpm(42));
        at("DBIRTH", 1040, 40L, aliased("Temp", 7, 1));
        ndeath(0);
        List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1), rpm(10))));
        later(); out.addAll(core.tick());
        later(); out.addAll(core.tick());
        assertEquals("STALE", last(out, RPM).get("state").asText());
    }

    /** A DDATA overtakes its NBIRTH and its DBIRTH. It may be of another session, so it is not applied, but the older value does not stay. */
    @Test void whatADdataThatOvertookTwoBirthsReplacedDoesNotStayLive() throws Exception {
        for (long last : new long[] {17, 40, 200}) {   // a seq that the session before cannot send any more
            endsAtThenOvertaken(last);
            at("DDATA", 2002, 2L, alias(7, 42));
            List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1))));
            out.addAll(at("DBIRTH", 2001, 1L, aliased("Temp", 7, 10)));
            core.onMessage(CERT_NBIRTH, wire(2000, 0L, bdSeq(1)));
            core.onMessage(CERT_D1, wire(2001, 1L, aliased("Temp", 7, 10)));
            later(); out.addAll(core.tick());
            assertEquals("STALE", last(out, VALUES + "Temp").get("state").asText(), last + " " + out);
            core.onMessage(CERT_D1, wire(2001, 1L, aliased("Temp", 7, 10)));   // asked for again after the gap
            core.onMessage(CERT_D1, wire(2001, 1L, aliased("Temp", 7, 10)));
            assertTrue(live(at("DDATA", 3000, 3L, alias(7, 43)), VALUES + "Temp", 43));
        }
    }

    /** A DDATA of the next session overtakes the NBIRTH of this one too: it does not get a name of this one. */
    @Test void aDdataOfTheNextSessionThatOvertookThisNbirthIsNotOfThisOne() throws Exception {
        timedCore();
        List<Publication> out = new java.util.ArrayList<>(at("DDATA", 3020, 2L, alias(7, 42)));
        out.addAll(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1))));
        out.addAll(core.onMessage(CERT_NBIRTH, wire(2000, 0L, bdSeq(1))));
        out.addAll(core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(2))));
        out.addAll(at("NDATA", 2020, 2L, rpm(1)));
        out.addAll(at("DBIRTH", 2010, 1L, aliased("Old", 7, 1)));
        out.addAll(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(3000, 0L, bdSeq(2))));
        out.addAll(at("DBIRTH", 3010, 1L, aliased("New", 7, 2)));
        assertTrue(!live(out, VALUES + "Old", 42), out.toString());
    }

    /** The session before went on for longer than the window before it ended, and the clock was set back. */
    @Test void aLateDdataOfASessionThatWentOnUnseenIsNotOfTheNewOne() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("DBIRTH", 1001, 1L, aliased("Old", 7, 1));
        for (long q = 2; q < 240; q++) at("NDATA", 1000 + q, q, rpm((int) q));
        List<Publication> out = new java.util.ArrayList<>(at("DDATA", 2100, 2L, alias(7, 42)));
        out.addAll(ndeath(0));
        out.addAll(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1))));
        out.addAll(at("DBIRTH", 2001, 1L, aliased("New", 7, 2)));
        later(); out.addAll(core.tick());
        assertTrue(!live(out, VALUES + "New", 42), out.toString());
    }

    /** The same, but the message in its place comes after all: that one counts. */
    @Test void aMessageOfTheSessionBeforeThatWaitsGivesWayToTheOneWithItsSeq() throws Exception {
        endsAtThenOvertaken(256);
        at("NDATA", 2000, 2L, rpm(42));   // of the session before
        List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1), rpm(10))));
        out.addAll(at("NDATA", 2002, 2L, rpm(12)));
        out.addAll(at("NDATA", 2001, 1L, rpm(11)));
        later(); out.addAll(core.tick());
        assertTrue(!live(out, RPM, 42), out.toString());
        assertEquals("LIVE 12", state(out));
    }

    /** While it is open which of two sessions goes on, a certificate does not make a value LIVE either. */
    @Test void aCertificateMakesNothingLiveWhileTheSessionIsUnsettled() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(2)));
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1)));
        List<Publication> out = new java.util.ArrayList<>(at("DBIRTH", 2001, 1L, aliased("Temp", 7, 10)));
        core.onMessage(CERT_D1, wire(2001, 1L, aliased("Temp", 7, 10)));
        out = new java.util.ArrayList<>(at("DDATA", 2003, 3L, alias(7, 42)));
        later(); out.addAll(core.tick());
        out.addAll(core.onMessage(CERT_D1, wire(2001, 1L, aliased("Temp", 7, 10))));
        out.addAll(core.onMessage(CERT_D1, wire(2001, 1L, aliased("Temp", 7, 10))));
        assertTrue(!live(out, VALUES + "Temp", 42), out.toString());
    }

    /** The NBIRTH has no time, which Sparkplug does not allow. The broker answers each request with the same certificates. */
    @Test void theRequestsForCertificatesEndWhenTheNbirthHasNoTime() throws Exception {
        for (boolean nbirthFirst : new boolean[] {true, false}) {
            timedCore();
            core.reconnected();
            SparkplugBPayload nbirth = new SparkplugBPayload(null, List.of(bdSeq(3)), 0L, null, null), dbirth = wire(4766, 19L, aliased("Temp", 7, 10));
            if (nbirthFirst) core.onMessage(CERT_NBIRTH, nbirth);
            core.onMessage(CERT_D1, dbirth);
            if (!nbirthFirst) core.onMessage(CERT_NBIRTH, nbirth);
            int asked = 0;
            for (int i = 0; i < 50; i++) {
                later(); core.tick();
                if (core.drainCertificateRequests().isEmpty()) continue;
                asked++;
                core.onMessage(CERT_NBIRTH, nbirth);
                core.onMessage(CERT_D1, dbirth);
            }
            assertTrue(asked < 5, "asked " + asked + " times");
        }
    }
}
