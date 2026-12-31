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
        for (long seq : new long[] {1, 5, 200}) {
            timedCore();
            deviceSessionThenReconnect();
            core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
            at("DBIRTH", 5001, 3L, aliasedTemp(1.0));
            core.onMessage(CERT_D1, wire(9000, seq, aliasedOld()));
            assertEquals(42.0, last(at("DDATA", 9100, 4L, aliasOnly(42.0)), D1_TEMP).get("value").asDouble());
            core.onMessage(CERT_D1, wire(5001, 3L, aliasedTemp(1.0)));
            core.onMessage(CERT_D1, wire(9200, 5L, aliasedOld()));   // and one after it is of a later birth
            List<Publication> out = new java.util.ArrayList<>(at("DDATA", 9300, 5L, aliasOnly(6.0)));
            if (seq == 5) {   // two births and this DATA have that seq: it waits for its time
                clock += JsonBridgeCore.DEFAULT_WINDOW_MILLIS;
                out.addAll(core.tick());
            }
            assertEquals("LIVE", last(out, D1_OLD).get("state").asText());
            assertEquals(6.0, last(out, D1_OLD).get("value").asDouble());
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
        List<Publication> next = new java.util.ArrayList<>(at("DDATA", 9003, 3L, aliasedTemp(43.0)));
        later(); next.addAll(core.tick());   // whether the one with seq 2 was of this session is not known: it is waited for
        assertEquals("LIVE", last(next, D1_TEMP).get("state").asText());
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
            out = new java.util.ArrayList<>(at("NDATA", 2002, 2L, rpm(43)));
            later(); out.addAll(core.tick());
            assertEquals("LIVE 43", state(out));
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
        out.addAll(sent("DBIRTH", "D1", 2001, 1, valued("A", 21)));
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
            // Which seq the session before was at is not known, and all came with one time: only a later message tells that they are not of that one.
            if (before < 0 && apart == 0) out.addAll(at("NDATA", 9001, (long) (devices + 31) & 0xFF, aliased("Mode", 1, 9)));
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

    /** What a value topic shows in the end. */
    private static String shown(List<Publication> all, String name) throws Exception {
        String last = "nothing";
        for (Publication p : all) if (p.topic().endsWith("/" + name) && !p.topic().contains("_status") && !p.json().isEmpty()) {
            JsonNode n = JSON.readTree(p.json());
            last = n.path("state").asText() + " " + n.path("value").asLong();
        }
        return last;
    }

    /** One that waited for a seq when the NBIRTH came is not forgotten because another one had been applied to the session before. */
    @Test void aMessageThatWaitedWhileAnotherWasAppliedToTheSessionBeforeIsNotForgotten() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("NDATA", 2010, 1L, rpm(42));
        core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(2030, 3L, valued("A", 30)));
        List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1), rpm(10))));
        out.addAll(core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(2020, 2L, valued("A", 20))));
        for (int i = 0; i < 4; i++) { later(); out.addAll(core.tick()); }
        assertTrue(!"LIVE 20".equals(shown(out, "A")), shown(out, "A"));
    }

    /** One far ahead in the millisecond of the NBIRTH may be of this session after all: when its turn comes it is missed. */
    @Test void aMessageFarAheadInTheMillisecondOfTheNbirthIsMissedWhenItsTurnComes() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        for (int q = 1; q <= 18; q++) at("NDATA", 1000 + q, (long) q, rpm(q));
        later(); core.tick();
        List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(10000, 0L, bdSeq(1), rpm(5))));
        out.addAll(at("NDATA", 10000, 1L, rpm(10)));
        out.addAll(at("NDATA", 10000, 19L, rpm(90)));
        for (int q = 2; q <= 18; q++) out.addAll(core.onMessage("spBv1.0/G1/DBIRTH/E1/D" + q, wire(10000, (long) q, valued("A" + q, q))));
        for (int i = 0; i < 4; i++) { later(); out.addAll(core.tick()); }
        assertTrue(!"LIVE 10".equals(shown(out, "Rpm")), shown(out, "Rpm"));
    }

    /** However late the NBIRTH comes, its first values do not replace a later one of its session. */
    @Test void anNbirthThatComesLongAfterItsNdataDoesNotShowItsFirstValues() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("NDATA", 2010, 1L, rpm(42));
        later(); later(); core.tick();
        List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1), rpm(10))));
        for (int i = 0; i < 4; i++) { later(); out.addAll(core.tick()); }
        assertTrue(!"LIVE 10".equals(shown(out, "Rpm")), shown(out, "Rpm"));
    }

    /** The last message of the session before is stamped 1 ms after the NBIRTH: its seq tells that it is not of this one. */
    @Test void theLastMessageOfTheSessionBeforeIsNotOfThisOneWhenItIsStampedJustAfterTheNbirth() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        for (int q = 1; q <= 41; q++) at("NDATA", 1000 + q, (long) q, rpm(q));
        List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(3000, 0L, bdSeq(1), rpm(400))));
        out.addAll(at("NDATA", 3001, 42L, rpm(42)));
        for (int i = 0; i < 4; i++) { later(); out.addAll(core.tick()); }
        assertTrue(!live(out, RPM, 42), out.toString());
        assertEquals("LIVE 400", shown(out, "Rpm"), "nothing of this session is missing");
        out.addAll(at("NDATA", 4000, 1L, rpm(401)));
        assertEquals("LIVE 401", shown(out, "Rpm"));
    }

    /** Nothing is lost and all comes in order, but the last messages of the session before are stamped after the NBIRTH: the first ones of this session count. */
    @Test void theFirstMessagesAreNotDroppedBecauseThoseOfTheSessionBeforeAreStampedLater() throws Exception {
        for (long old : new long[] {2001, 4000, 60_000}) for (boolean certificate : new boolean[] {false, true}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            for (int q = 1; q <= 6; q++) at("NDATA", old, (long) q, rpm(q));
            ndeath(0);
            SparkplugBPayload nbirth = wire(2000, 0L, bdSeq(1), rpm(400));
            List<Publication> out = new java.util.ArrayList<>();
            if (certificate) out.addAll(core.onMessage(CERT_NBIRTH, nbirth));
            out.addAll(core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirth));
            for (int q = 1; q <= 8; q++) {
                later(); later(); out.addAll(core.tick());
                out.addAll(at("NDATA", 2000 + 1000 * q, (long) q, rpm(400 + q)));
                // Whether those are of this session and its NBIRTH was seconds late is not known: STALE, until their seqs are past.
                if (old == 2001 || q >= 6) assertEquals("LIVE " + (400 + q), shown(out, "Rpm"), "old ones at " + old);
                else assertTrue(shown(out, "Rpm").endsWith(" " + (400 + q)), "none is dropped: " + shown(out, "Rpm"));
            }
        }
    }

    /** A seq that was used already, with a later time, is of the next session: what follows it is not read with the names of this one. */
    @Test void aSeqThatComesAgainLaterStartsTheNextSession() throws Exception {
        for (boolean applied : new boolean[] {true, false}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(1001, 1L, aliased("Temp", 7, 1)));
            if (applied) at("NDATA", 2000, 2L, rpm(7));
            List<Publication> out = new java.util.ArrayList<>(at("DDATA", 2010, applied ? 2L : 3L, alias(7, 20)));
            if (!applied) out.addAll(at("DDATA", 5000, 3L, alias(7, 25)));   // the one before it still waits
            out.addAll(at("DDATA", 5020, 4L, alias(7, 30)));
            if (applied) out.addAll(at("DDATA", 5030, 3L, alias(7, 35)));
            else out.addAll(at("NDATA", 2000, 2L, rpm(7)));
            assertTrue(!live(out, VALUES + "Temp", 25) && !live(out, VALUES + "Temp", 30) && !live(out, VALUES + "Temp", 35), out.toString());
            assertTrue(!core.drainCertificateRequests().isEmpty());
            out.clear();
            for (int i = 0; i < 2; i++) { later(); out.addAll(core.tick()); }
            assertTrue(shown(out, "Temp").startsWith("STALE"), "no NBIRTH came: " + shown(out, "Temp"));
        }
    }

    /** The broker may deliver a message twice: that is no other session, applied or still waiting. */
    @Test void aMessageDeliveredTwiceStartsNoSession() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        List<Publication> out = new java.util.ArrayList<>();
        for (long q : new long[] {1, 1, 3, 3, 2, 2, 3, 4}) out.addAll(at("NDATA", 1000 + 10 * q, q, rpm((int) q)));
        for (int i = 0; i < 3; i++) { later(); out.addAll(core.tick()); }
        assertEquals("LIVE 4", shown(out, "Rpm"));
        assertTrue(core.drainCertificateRequests().isEmpty());
    }

    // A value is not current when a later message of its device has come, whatever became of that one.

    private void ticks(List<Publication> out, int n) {
        for (int i = 0; i < n; i++) { later(); out.addAll(core.tick()); }
    }

    /** One that waits when the next session shows is of that session too. */
    @Test void whatWaitsWhenTheNextSessionShowsIsNotReadWithTheNamesOfThisOne() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(1010, 1L, aliased("Temp", 7, 1)));
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D2", wire(1020, 2L, valued("X", 2)));
        List<Publication> out = new java.util.ArrayList<>(at("DDATA", 2040, 4L, alias(7, 30)));
        out.addAll(at("NDATA", 2020, 2L, rpm(9)));
        out.addAll(core.onMessage("spBv1.0/G1/DDATA/E1/D2", wire(1030, 3L, valued("X", 3))));
        assertTrue(!live(out, VALUES + "Temp", 30), out.toString());
    }

    /** DDATA overtakes the DBIRTH of its device by more than the window, with a seq that the session before was to send next. */
    @Test void aDbirthThatComesLongAfterItsDdataDoesNotShowItsFirstValue() throws Exception {
        for (long next : new long[] {3003, 3300, 13_000}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            at("NDATA", 1100, 1L, rpm(1));
            at("NDATA", 1200, 2L, rpm(2));
            List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(3000, 0L, bdSeq(1))));
            out.addAll(at("NDATA", 3001, 1L, rpm(3)));
            out.addAll(core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(next, 3L, valued("A", 30))));
            ticks(out, 1);
            out.addAll(core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(3002, 2L, valued("A", 20))));
            ticks(out, 4);
            assertTrue(!"LIVE 20".equals(shown(out, "A")), next + ": " + shown(out, "A"));
        }
    }

    /** One too far ahead for the window is still missed when its turn comes, however long that takes. */
    @Test void aMessageFarAheadIsMissedHoweverLateItsTurnComes() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        for (int q = 1; q <= 18; q++) at("NDATA", 1000 + q, (long) q, rpm(q));
        List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(10000, 0L, bdSeq(1), rpm(5))));
        out.addAll(at("NDATA", 10001, 1L, rpm(10)));
        out.addAll(at("NDATA", 10004, 19L, rpm(90)));
        ticks(out, 2);
        for (int q = 2; q <= 18; q++) out.addAll(core.onMessage("spBv1.0/G1/DBIRTH/E1/D" + q, wire(10002 + q / 10, (long) q, valued("A" + q, q))));
        ticks(out, 4);
        assertTrue(!"LIVE 10".equals(shown(out, "Rpm")), shown(out, "Rpm"));
    }

    /** An edge may report only every few seconds: the time between two messages does not tell that one is of another session. */
    @Test void aMessageThatWaitedIsNotForgottenBecauseItWasSentMuchLater() throws Exception {
        for (long next : new long[] {2030, 3000, 12_000, 60_000}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1))));
            out.addAll(at("NDATA", 2010, 1L, rpm(42)));
            out.addAll(core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(next, 4L, valued("A", 30))));
            ticks(out, 1);   // the gap is declared, and this one applied
            out.addAll(core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(2020, 2L, valued("A", 20))));
            ticks(out, 4);
            assertTrue(!"LIVE 20".equals(shown(out, "A")), next + ": " + shown(out, "A"));
        }
    }

    /** ... also when both overtook the NBIRTH. */
    @Test void aMessageThatOvertookTheNbirthIsNotForgottenBecauseItWasSentLater() throws Exception {
        for (long next : new long[] {2030, 3000, 6999, 7000, 12_000, 60_000}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            at("NDATA", 2010, 1L, rpm(42));
            core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(next, 3L, valued("A", 30)));
            List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1))));
            ticks(out, 1);
            int before = out.size();
            out.addAll(core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(2020, 2L, valued("A", 20))));
            ticks(out, 4);
            assertTrue(!live(out.subList(before, out.size()), VALUES + "A", 20), next + ": also not for a moment");
            assertTrue(!"LIVE 20".equals(shown(out, "A")), next + ": " + shown(out, "A"));
        }
    }

    /** The session before the last one ended at the same seq: that does not hide that a third one started. */
    @Test void aSeqThatComesAgainStartsTheNextSessionAlsoAfterAnEarlierRestart() throws Exception {
        for (int waits : new int[] {0, 1, 9, 10, 12}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            at("NDATA", 1100, 1L, rpm(1));
            core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(3000, 0L, bdSeq(1)));
            core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(3010, 1L, aliased("Temp", 7, 10)));
            at("NDATA", 3020, 2L, rpm(2));
            ticks(new java.util.ArrayList<>(), waits);
            List<Publication> out = new java.util.ArrayList<>(at("NDATA", 4020 + 500 * waits, 2L, rpm(8)));
            out.addAll(at("DDATA", 4030 + 500 * waits, 3L, alias(7, 30)));
            assertTrue(!live(out, VALUES + "Temp", 30), waits + ": " + out);
        }
    }

    /** Messages of the session before took the next seqs of this one: the one that is still on its way is waited for. */
    @Test void aDbirthIsWaitedForThoughTheSessionBeforeUsedItsSeq() throws Exception {
        for (int old : new int[] {2, 3, 6}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(1001, 1L, aliased("A", 7, 1)));
            for (int q = 2; q <= old; q++) at("NDATA", 2001, (long) q, rpm(q));   // 1 ms after the NBIRTH that follows
            List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1))));
            out.addAll(core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(2002, 1L, aliased("A", 7, 10))));
            ticks(out, 16);
            out.addAll(at("DDATA", 10_001, 3L, alias(7, 30)));
            clock += 20;
            out.addAll(core.tick());
            out.addAll(core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(10_000, 2L, aliased("B", 7, 20))));
            ticks(out, 2);
            assertTrue(!live(out, VALUES + "A", 30), old + ": " + out);
            assertEquals("LIVE 30", shown(out, "B"), "last seq " + old);
        }
    }

    /** With the clock set back between two sessions the messages of the first one do not make those of the second one old. */
    @Test void messagesOfTheSessionBeforeDoNotHoldBackOneWithAnEarlierClock() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(5000));
        for (int q = 1; q <= 12; q++) at("NDATA", 5000 + q, (long) q, rpm(q));
        core.disconnected();
        core.reconnected();
        at("NDATA", 5087, 16L, rpm(16));
        at("NDATA", 5093, 17L, rpm(17));
        ndeath(0);
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(3000, 0L, bdSeq(1), rpm(18)));
        List<Publication> out = new java.util.ArrayList<>();
        for (int q = 1; q <= 4; q++) {
            out.addAll(at("NDATA", 3000 + 5 * q, (long) q, rpm(18 + q)));
            assertEquals("LIVE " + (18 + q), shown(out, "Rpm"));
        }
    }

    /** The last DDATA of a session comes after the next NBIRTH: it is not published, but the value it replaced is no longer current. */
    @Test void aLateMessageOfTheSessionBeforeEndsTheValueItReplaced() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(1001, 1L, valued("A", 1))));
        assertEquals("LIVE 1", shown(out, "A"));
        out.addAll(core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(3000, 0L, bdSeq(1))));
        out.addAll(core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(2500, 2L, valued("A", 2))));
        ticks(out, 1);
        assertEquals("STALE 1", shown(out, "A"));
    }

    /** The message that shows the next session comes when the wait of another one of it is just over. */
    @Test void theNextSessionShowsJustWhenTheWaitIsOver() throws Exception {
        for (int waits : new int[] {499, 500, 501}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(1000, 0L, bdSeq(0), rpm(1)));
            core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(1010, 1L, valued("A", 1)));
            core.onMessage("spBv1.0/G1/DBIRTH/E1/D2", wire(1020, 2L, valued("X", 2)));
            List<Publication> out = new java.util.ArrayList<>(at("NDATA", 2040, 4L, rpm(90)));
            clock += waits;
            out.addAll(core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(2020, 2L, valued("A", 91))));
            assertTrue(!live(out, RPM, 90), waits + ": " + out);
        }
    }

    /** What was found to be of another session stays so, also when the seqs of this one have gone round. */
    @Test void aMessageOfTheSessionBeforeDoesNotCountAgainWhenTheSeqsGoRound() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        at("NDATA", 4000, 1L, rpm(90));   // stamped after the NBIRTH that follows: the clock was set back
        core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(2000, 0L, bdSeq(1)));
        List<Publication> out = new java.util.ArrayList<>(at("NDATA", 2001, 1L, rpm(10)));
        for (int q = 2; q <= 600; q++) {
            clock += 10;
            out.addAll(q % 16 == 0 ? at("NDATA", 2000 + q, (long) (q & 0xFF), rpm(q)) : core.onMessage("spBv1.0/G1/DDATA/E1/D9", wire(2000 + q, (long) (q & 0xFF), valued("Z", q))));
            out.addAll(core.tick());
            if (q >= 16) assertEquals("LIVE " + q / 16 * 16, shown(out, "Rpm"));
        }
    }

    /** One message belongs in one place: it still waits for its turn though the clock went on while it was handled. */
    @Test void aMessageThatWaitsDoesNotEndTheValueBeforeItWhileItWaits() throws Exception {
        long[] now = {0};
        core = new JsonBridgeCore("G1", () -> now[0]++, 16, 500);   // each look at the clock is later
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        List<Publication> out = new java.util.ArrayList<>(core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(1001, 1L, valued("A", 10))));
        out.addAll(core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(1003, 3L, valued("A", 30))));
        long waits = now[0] - 1;   // the last look at the clock: since then it is in the window
        now[0] = waits + 490;
        while (now[0] - waits < 497) {
            out.addAll(core.tick());
            assertEquals("LIVE 10", shown(out, "A"), "after " + (now[0] - waits) + " ms");
        }
    }

    /** With the clock set back a message of the session before looks later than all of this one, however long it goes on. */
    @Test void aMessageOfTheSessionBeforeDoesNotEndValuesAfterTheClockWasSetBack() throws Exception {
        for (long stamp : new long[] {3000, 3001}) for (boolean certificate : new boolean[] {false, true}) {
            timedCore();
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
            core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(1001, 1L, valued("A", 1)));
            for (int q = 2; q < 42; q++) at("NDATA", 1100 + q, (long) q, rpm(q));
            clock += 1000;
            core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(3000, 0L, bdSeq(1)));
            at("DDATA", stamp, 42L, valued("A", 2));   // the last one of the session before
            core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(3001, 1L, valued("A", 3)));
            if (certificate) {   // the session goes on after a cut connection
                core.disconnected();
                clock += 1000;
                core.reconnected();
                core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(1)));
                core.onMessage(CERT_D1, wire(3001, 1L, valued("A", 3)));
            }
            for (int q = 2; q < 600; q++) {
                clock += 100;
                List<Publication> out = new java.util.ArrayList<>(at("DDATA", -3_600_000L + 3100 + q * 100, (long) (q & 0xFF), valued("A", q)));
                out.addAll(core.tick());
                if (q >= 60) assertEquals("LIVE " + q, shown(out, "A"), "seq " + q);   // that the clock was set back shows after 5 s
            }
        }
    }

    /** While the certificates are waited for the work for a message does not grow with the number of devices: this took minutes. */
    @Test void manyDevicesThatReportWhileTheCertificatesAreWaitedForDoNotHoldUpTheBridge() throws Exception {
        timedCore();
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(1000));
        long seq = 0;
        for (int d = 0; d < 300; d++) {
            Metric[] all = new Metric[10];
            for (int i = 0; i < 10; i++) all[i] = valued("M" + i, i);
            core.onMessage("spBv1.0/G1/DBIRTH/E1/D" + d, wire(1001 + d, ++seq & 0xFF, all));
        }
        core.disconnected();
        clock += 1000;
        core.reconnected();
        long from = System.nanoTime();
        for (int n = 0; n < 9000; n++) {
            clock += 2;
            core.onMessage("spBv1.0/G1/DDATA/E1/D" + n % 300, wire(5000 + 2 * n, ++seq & 0xFF, valued("M0", n)));
            if (n % 100 == 0) core.tick();
        }
        long seconds = (System.nanoTime() - from) / 1_000_000_000;
        assertTrue(seconds < 30, seconds + " s");
    }

    private List<Publication> sent(String type, String device, long ts, long seq, Metric... metrics) throws Exception {
        clock += 5;
        return core.onMessage("spBv1.0/G1/" + type + "/E1" + (device.isEmpty() ? "" : "/" + device), wire(ts, seq, metrics));
    }

    /** Certificates of one topic come in their order: the one of the DBIRTH that is known ends those that came before it, also of the same millisecond with a later seq. */
    @Test void aCertificateOfTheSessionBeforeDoesNotNameWhatComesAfterTheOneOfThisSession() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        sent("DBIRTH", "D1", 1001, 1, aliased("Temp", 7, 1));
        for (int q = 2; q <= 5; q++) sent("NDATA", "", 1000 + q, q, rpm(q));
        List<Publication> out = new java.util.ArrayList<>(sent("NBIRTH", "", 3000, 0, bdSeq(1)));
        clock += 600;
        out.addAll(sent("DBIRTH", "D1", 3001, 6, aliased("Pressure", 7, 2)));   // the last one of the session before
        clock += 600;
        out.addAll(sent("DBIRTH", "D1", 3001, 1, aliased("Temp", 7, 3)));
        clock += 600;
        core.onMessage(CERT_D1, wire(3001, 6L, aliased("Pressure", 7, 2)));
        clock += 600;
        out.addAll(sent("DDATA", "D1", 3002, 2, alias(7, 4)));
        core.onMessage(CERT_D1, wire(3001, 1L, aliased("Temp", 7, 3)));
        ticks(out, 4);
        out.addAll(sent("DDATA", "D1", 9000, 3, alias(7, 5)));
        assertTrue(!live(out, VALUES + "Pressure", 5), out.toString());
        assertEquals("LIVE 5", shown(out, "Temp"));
    }

    /** A DBIRTH shows the next session as well as DATA does: what another device sent after it is not of this one. */
    @Test void whatFollowsADbirthOfTheNextSessionIsNotReadWithTheNamesOfThisOne() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        sent("DBIRTH", "D1", 1010, 1, aliased("P", 11, 1));
        sent("DBIRTH", "D2", 1020, 2, aliased("Temp", 7, 2));
        List<Publication> out = new java.util.ArrayList<>(sent("DBIRTH", "D1", 5010, 1, aliased("P", 11, 3)));
        out.addAll(sent("DDATA", "D2", 5030, 3, alias(7, 15)));   // 7 is Pressure in the next session
        assertTrue(out.stream().noneMatch(p -> p.json().contains("\"LIVE\"")), out.toString());
        out.addAll(sent("NBIRTH", "", 5000, 0, bdSeq(1)));
        out.addAll(sent("DBIRTH", "D2", 5020, 2, aliased("Pressure", 7, 14)));
        ticks(out, 3);
        assertTrue(!live(out, VALUES + "Temp", 15), out.toString());
    }

    /** So does the certificate of a DBIRTH when it comes before the DBIRTH itself. */
    @Test void whatFollowsACertificateOfTheNextSessionIsNotReadWithTheNamesOfThisOne() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        sent("DBIRTH", "D1", 1010, 1, aliased("Temp", 7, 1));
        sent("NDATA", "", 1020, 2, rpm(2));
        List<Publication> out = new java.util.ArrayList<>(core.onMessage(CERT_D1, wire(5020, 2L, aliased("Pressure", 7, 4))));
        out.addAll(sent("DDATA", "D1", 5030, 3, alias(7, 15)));
        assertTrue(!live(out, VALUES + "Temp", 15), out.toString());
        out.addAll(sent("NBIRTH", "", 5000, 0, bdSeq(1)));
        out.addAll(sent("NDATA", "", 5010, 1, rpm(1)));
        out.addAll(sent("DBIRTH", "D1", 5020, 2, aliased("Pressure", 7, 4)));
        ticks(out, 3);
        for (int i = 0; i < 3; i++) {
            core.onMessage(CERT_NBIRTH, wire(5000, 0L, bdSeq(1)));
            core.onMessage(CERT_D1, wire(5020, 2L, aliased("Pressure", 7, 4)));
        }
        out.addAll(sent("DDATA", "D1", 6000, 4, alias(7, 16)));
        assertEquals("LIVE 16", shown(out, "Pressure"));
    }

    /** No certificate tells the names of a DBIRTH that came before its NBIRTH and not in its turn, but the DBIRTH itself does. */
    @Test void aDbirthThatOvertookTheNbirthStillNamesWhatFollowsIt() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        for (int q = 1; q <= 31; q++) sent("NDATA", "", 1000 + q, q, rpm(q));
        List<Publication> out = new java.util.ArrayList<>(sent("DBIRTH", "D1", 5010, 1, aliased("Temp", 7, 1)));
        out.addAll(sent("DBIRTH", "D1", 5030, 3, aliased("Pressure", 7, 2)));
        out.addAll(sent("NBIRTH", "", 5000, 0, bdSeq(1)));
        out.addAll(sent("NDATA", "", 5020, 2, rpm(2)));
        out.addAll(sent("DDATA", "D1", 5040, 4, alias(7, 16)));
        ticks(out, 3);
        assertTrue(!live(out, VALUES + "Temp", 16), out.toString());
        assertEquals("LIVE 16", shown(out, "Pressure"));
    }

    /** Of two messages with one seq that were both sent after a late NBIRTH the earlier one is of its session, the later one of the next. */
    @Test void aLateNbirthDoesNotTakeWhatWasSentInTheSessionAfterIt() throws Exception {
        for (boolean swapped : new boolean[] {false, true}) {
            timedCore();
            sent("NBIRTH", "", 1000, 0, bdSeq(0));
            for (int q = 1; q <= 40; q++) sent("NDATA", "", 1000 + q, q, rpm(q));
            List<Publication> out = new java.util.ArrayList<>();
            if (swapped) out.addAll(sent("DBIRTH", "D2", 5210, 1, valued("X", 7)));
            out.addAll(sent("DBIRTH", "D1", 5010, 1, valued("A", 5)));
            if (!swapped) out.addAll(sent("DBIRTH", "D2", 5210, 1, valued("X", 7)));
            out.addAll(sent("NBIRTH", "", 5000, 0, bdSeq(1)));
            assertTrue(!live(out, "uns/v1/G1/E1/D2/X", 7), swapped + ": " + out);
            out.addAll(sent("NBIRTH", "", 5200, 0, bdSeq(2)));
            ticks(out, 3);
            assertEquals("LIVE 7", shown(out, "X"), "" + swapped);
        }
    }

    /** The next session starts with the earliest of them, whatever the order they came in. */
    @Test void aLateNbirthLeavesAllThatTheSessionAfterItSent() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        for (int q = 1; q <= 40; q++) sent("NDATA", "", 1000 + q, q, rpm(q));
        List<Publication> out = new java.util.ArrayList<>(sent("DBIRTH", "D2", 5210, 1, valued("X", 7), valued("Y", 8)));
        out.addAll(sent("DDATA", "D2", 5220, 2, valued("X", 9)));
        out.addAll(sent("DDATA", "D2", 5230, 3, valued("X", 10)));
        out.addAll(sent("NDATA", "", 5020, 2, rpm(2)));
        out.addAll(sent("DBIRTH", "D1", 5010, 1, valued("A", 5)));
        out.addAll(sent("NBIRTH", "", 5000, 0, bdSeq(1)));
        assertTrue(out.stream().noneMatch(p -> p.topic().contains("/D2/") && p.json().contains("\"LIVE\"")), out.toString());
        out.addAll(sent("NBIRTH", "", 5200, 0, bdSeq(2)));
        ticks(out, 3);
        assertEquals("LIVE 8", shown(out, "Y"));
        assertEquals("LIVE 10", shown(out, "X"));
    }

    /** Data and the certificate of the NBIRTH both show the next session, whose NBIRTH does not come: that is one gap. */
    @Test void twoSignsOfOneLostNbirthAreOneGap() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        sent("NDATA", "", 1010, 1, rpm(1));
        List<Publication> out = new java.util.ArrayList<>(core.onMessage(CERT_NBIRTH, wire(5000, 0L, bdSeq(1))));
        out.addAll(sent("NDATA", "", 4999, 1, rpm(2)));
        clock += 600;
        out.addAll(core.tick());
        String last = out.stream().filter(p -> p.topic().endsWith("_status/state")).reduce((a, b) -> b).orElseThrow().json();
        assertTrue(last.contains("\"seqGaps\":1,"), last);
    }

    /** A message of the session before does not show that the edge of this certificate is online. */
    @Test void aMessageOfTheSessionBeforeDoesNotConfirmTheOneFromTheCertificate() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        for (int q = 1; q <= 41; q++) sent("NDATA", "", 1000 + q, q, rpm(q));
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(1)));
        ticks(new java.util.ArrayList<>(), 2);   // its live NBIRTH is lost
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(1)));
        List<Publication> out = new java.util.ArrayList<>(sent("NDATA", "", 3001, 42, rpm(42)));
        assertTrue(out.stream().noneMatch(p -> p.json().contains("\"ready\":true")), out.toString());
        out.addAll(sent("NDATA", "", 3010, 1, rpm(5)));
        assertTrue(out.stream().anyMatch(p -> p.json().contains("\"ready\":true")), out.toString());
    }

    /** Two sessions may send different devices with one seq in one millisecond: neither is a repetition of the other. */
    @Test void aMessageOfAnotherDeviceWithTheSameSeqAndTimeIsNotTakenForARepetition() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        sent("DBIRTH", "D1", 1010, 1, valued("A", 1));
        sent("DDATA", "D1", 3001, 2, valued("A", 2));
        List<Publication> out = new java.util.ArrayList<>(sent("DDATA", "D2", 3001, 2, valued("X", 5)));   // of the next session
        out.addAll(sent("NBIRTH", "", 3000, 0, bdSeq(1)));
        ticks(out, 2);
        out.addAll(sent("DBIRTH", "D2", 3000, 1, valued("X", 4)));
        ticks(out, 4);
        assertTrue(!"LIVE 4".equals(shown(out, "X")), out.toString());
    }

    /** What the seqs and times of this session rule out says nothing about its values. */
    @Test void aLateMessageThatDoesNotFitThisSessionLeavesItsValues() throws Exception {
        // sent before what has a lower seq here; after what has a higher one; with the seq of another message here
        long[][] late = {{30, 3001}, {250, 9_900_000}, {3, 3002}};
        for (long[] w : late) {
            timedCore();
            sent("NBIRTH", "", 1000, 0, bdSeq(0));
            sent("DBIRTH", "D1", 1001, 1, valued("A", 1));
            for (int q = 2; q < w[0]; q++) sent("NDATA", "", 1001 + q, q, rpm(q));
            List<Publication> out = new java.util.ArrayList<>(sent("NBIRTH", "", 3000, 0, bdSeq(1)));
            out.addAll(sent("DBIRTH", "D1", 3000, 1, valued("A", 2)));
            boolean close = w[0] == 3;
            out.addAll(sent("NDATA", "", close ? 3001 : 9000, 2, rpm(2)));
            out.addAll(sent("NDATA", "", close ? 3003 : 9001, 3, valued("B", 3)));   // not on the topic of the late one: MQTT keeps that order
            out.addAll(sent("NDATA", "", close ? 3004 : 9002, 4, rpm(4)));
            out.addAll(sent("DDATA", "D1", w[1], w[0], valued("A", 9)));
            ticks(out, 4);
            for (int q = 5; q <= 25; q++) {
                out.addAll(sent("NDATA", "", 12_000 + q, q, rpm(q)));
                ticks(out, 1);
            }
            assertEquals("LIVE 2", shown(out, "A"), "seq " + w[0]);
        }
    }

    /** Stamps of one session are off by a few milliseconds: near each other the seq tells which value is the later one. */
    @Test void aLateMessageStampedSlightlyLaterDoesNotEndTheValueThatFollowedIt() throws Exception {
        timedCore();
        sent("NBIRTH", "", 3000, 0, bdSeq(0));
        sent("DBIRTH", "D1", 3000, 1, valued("A", 1));
        List<Publication> out = new java.util.ArrayList<>(sent("NDATA", "", 3001, 2, rpm(2)));
        out.addAll(sent("NDATA", "", 3002, 4, rpm(4)));   // 3 is late
        out.addAll(sent("DDATA", "D1", 3003, 5, valued("A", 5)));
        ticks(out, 3);
        out.addAll(sent("DDATA", "D1", 3006, 3, valued("A", 3)));
        ticks(out, 3);
        assertEquals("LIVE 5", shown(out, "A"));
    }

    /** With the clock set back at the restart, what the session before left looks later than all of the new one. */
    @Test void whatTheSessionBeforeLeftDoesNotCountWhenTheClockWasSetBackAtTheRestart() throws Exception {
        for (boolean certificate : new boolean[] {false, true}) for (boolean applied : new boolean[] {false, true}) {
            timedCore();
            sent("NBIRTH", "", 50_000, 0, bdSeq(0));
            sent("DBIRTH", "D1", 50_001, 1, valued("A", 1));
            if (applied) for (int q = 2; q <= 5; q++) sent(q < 5 ? "NDATA" : "DDATA", q < 5 ? "" : "D1", 60_000 + q, q, valued(q < 5 ? "Rpm" : "A", q));
            else sent("DDATA", "D1", 60_000, 5, valued("A", 5));   // 2 to 4 are missing: it is not applied
            List<Publication> out = new java.util.ArrayList<>();
            if (certificate) {
                core.disconnected();
                clock += 1000;
                core.reconnected();
                core.onMessage(CERT_NBIRTH, wire(2000, 0L, bdSeq(1)));
                core.onMessage(CERT_D1, wire(2001, 1L, valued("A", 6)));
                boolean live = false;
                for (int q = 2; q <= 60; q++) {   // the value stays while more than a window follows it
                    boolean device = q <= 20;
                    List<Publication> now = new java.util.ArrayList<>(sent(device ? "DDATA" : "NDATA", device ? "D1" : "", 2000 + q, q, valued(device ? "A" : "Rpm", 7)));
                    ticks(now, 1);
                    boolean stale = now.stream().anyMatch(p -> p.topic().equals(VALUES + "A") && p.json().contains("\"STALE\""));
                    assertTrue(!live || !stale, applied + " " + q + ": also not for a moment: " + now);
                    out.addAll(now);
                    live |= "LIVE 7".equals(shown(out, "A"));
                }
            } else {
                out.addAll(sent("NBIRTH", "", 2000, 0, bdSeq(1)));
                out.addAll(sent("DBIRTH", "D1", 2001, 1, valued("A", 7)));
                out.addAll(sent("NDATA", "", 2002, 2, rpm(2)));
            }
            ticks(out, 4);
            assertEquals("LIVE 7", shown(out, "A"), certificate + " " + applied);
        }
    }

    /** Nor when the new session is known from its certificates, because its live NBIRTH was lost. */
    @Test void whatTheSessionBeforeAppliedDoesNotCountEitherWhenOnlyTheCertificateOfTheNbirthCame() throws Exception {
        timedCore();
        core.onMessage(CERT_NBIRTH, wire(50_000, 0L, bdSeq(0)));
        core.onMessage(CERT_D1, wire(50_001, 1L, valued("A", 1)));
        sent("NBIRTH", "", 50_000, 0, bdSeq(0));
        sent("DBIRTH", "D1", 50_001, 1, valued("A", 1));
        for (int q = 2; q <= 5; q++) sent(q < 5 ? "NDATA" : "DDATA", q < 5 ? "" : "D1", 50_000 + q, q, valued(q < 5 ? "Rpm" : "A", q));
        clock += 900;   // it was quiet before the restart
        core.onMessage(CERT_NBIRTH, wire(2000, 0L, bdSeq(1)));
        core.onMessage(CERT_D1, wire(2001, 1L, valued("A", 7)));
        List<Publication> out = new java.util.ArrayList<>(sent("DBIRTH", "D1", 2001, 1, valued("A", 7)));
        out.addAll(sent("NDATA", "", 2002, 2, rpm(2)));
        ticks(out, 4);
        assertEquals("LIVE 7", shown(out, "A"));
    }

    @Test void norWhatItLeftUnapplied() throws Exception {
        timedCore();
        core.disconnected();
        clock += 1000;
        core.reconnected();
        core.onMessage(CERT_NBIRTH, wire(50_000, 0L, bdSeq(0)));
        core.onMessage(CERT_D1, wire(50_001, 1L, valued("A", 1)));
        sent("DBIRTH", "D1", 50_001, 1, valued("A", 1));
        sent("NDATA", "", 50_052, 4, rpm(4));   // 2 and 3 are missing: it is not applied
        core.onMessage(CERT_NBIRTH, wire(2000, 0L, bdSeq(1)));
        core.onMessage(CERT_D1, wire(2001, 1L, valued("A", 7)));
        List<Publication> out = new java.util.ArrayList<>(sent("NDATA", "", 2022, 2, rpm(102)));
        ticks(out, 4);
        assertEquals("LIVE 102", shown(out, "Rpm"));
        assertTrue(!live(out, "uns/v1/G1/E1/_node/Rpm", 4), out.toString());
        out.addAll(sent("NDATA", "", 2032, 3, rpm(103)));
        out.addAll(sent("NDATA", "", 2042, 4, rpm(104)));   // its place was not taken by the 4 of the session before
        assertEquals("LIVE 104", shown(out, "Rpm"));
    }

    /** A DBIRTH of the next session shows it too when the message with its seq still waits; also of another device than the DATA that follows. */
    @Test void aDbirthWithTheSeqOfAMessageThatWaitsShowsTheNextSession() throws Exception {
        timedCore();
        sent("NBIRTH", "", 100, 0, bdSeq(0));
        for (int q = 1; q <= 40; q++) sent("NDATA", "", 100 + q * 5, q, rpm(q));
        List<Publication> out = new java.util.ArrayList<>(sent("NBIRTH", "", 1000, 0, bdSeq(1)));
        out.addAll(sent("NDATA", "", 1100, 2, rpm(102)));
        out.addAll(sent("DBIRTH", "D2", 1300, 2, valued("Z", 209)));
        out.addAll(sent("DDATA", "D1", 1310, 3, alias(7, 203)));
        out.addAll(sent("DBIRTH", "D1", 1010, 1, aliased("X", 7, 101)));
        out.addAll(sent("NBIRTH", "", 1200, 0, bdSeq(2)));
        out.addAll(sent("DBIRTH", "D1", 1210, 1, aliased("Y", 7, 201)));
        ticks(out, 4);
        assertTrue(!live(out, "uns/v1/G1/E1/D1/X", 203), out.toString());
        for (int i = 0; i < 3; i++) {
            core.onMessage(CERT_NBIRTH, wire(1200, 0L, bdSeq(2)));
            core.onMessage(CERT_D1, wire(1210, 1L, aliased("Y", 7, 201)));
        }
        out.addAll(sent("DDATA", "D1", 2000, 4, alias(7, 204)));
        assertEquals("LIVE 204", shown(out, "Y"));
    }

    /** The certificate of a DBIRTH that is known says nothing new, also when the seqs went round since. */
    @Test void aLateCertificateOfAKnownDbirthDoesNotLookLikeTheNextSession() throws Exception {
        for (boolean setBack : new boolean[] {false, true}) {   // before the NBIRTH as well, so that the change of the clock is noticed
            timedCore();
            sent("NBIRTH", "", 4000, 0, bdSeq(0));
            sent("DBIRTH", "D1", 9000, 1, aliased("X", 7, 101));
            for (int i = 2; i <= 257; i++) {
                if (setBack) clock += 100;
                sent("NDATA", "", (setBack ? 1000 : 5000) + i, i & 0xFF, rpm(i));
            }
            List<Publication> out = new java.util.ArrayList<>(core.onMessage(CERT_D1, wire(9000, 1L, aliased("X", 7, 101))));
            for (int q = 2; q <= 4; q++) {
                out.addAll(sent("NDATA", "", (setBack ? 2000 : 9000) + q, q, rpm(300 + q)));
                assertEquals("LIVE " + (300 + q), shown(out, "Rpm"), setBack + " " + q);
                clock += 300;
                out.addAll(core.tick());
            }
            assertTrue(out.stream().noneMatch(p -> p.json().contains("\"STALE\"")), out.toString());
        }
    }

    /** The DBIRTH that follows its NBIRTH within a few milliseconds is told from the next session's as well. */
    @Test void aLateNbirthTakesItsOwnDbirthAlsoWhenThatWasSentRightAfterIt() throws Exception {
        for (long after : new long[] {1, 5, 6, 10}) {
            timedCore();
            sent("NBIRTH", "", 100, 0, bdSeq(0));
            for (int q = 1; q <= 40; q++) sent("NDATA", "", 100 + q * 5, q, rpm(q));
            List<Publication> out = new java.util.ArrayList<>(sent("DBIRTH", "D1", 1000 + after, 1, valued("X", 101)));
            out.addAll(sent("DBIRTH", "D1", 2010, 1, valued("Y", 201)));
            out.addAll(sent("DDATA", "D1", 2020, 2, valued("Y", 202)));
            out.addAll(sent("NBIRTH", "", 1000, 0, bdSeq(1)));
            assertTrue(!live(out, "uns/v1/G1/E1/D1/Y", 201) && !live(out, "uns/v1/G1/E1/D1/Y", 202), after + ": " + out);
            out.addAll(sent("NBIRTH", "", 2000, 0, bdSeq(2)));
            ticks(out, 3);
            assertEquals("LIVE 202", shown(out, "Y"), "" + after);
        }
    }

    /** What the session before sent last can wait at a seq of this one: the message of this session is not taken for the next one's. */
    @Test void theLastMessageOfTheSessionBeforeDoesNotTakeThePlaceOfThisOnes() throws Exception {
        for (long after : new long[] {0, 1}) for (int last : new int[] {3, 5, 8, 12, 16}) {
            timedCore();
            sent("NBIRTH", "", 1000, 0, bdSeq(0));
            sent("DBIRTH", "D1", 1010, 1, aliased("A", 7, 1));
            for (int q = 2; q < last; q++) sent("NDATA", "", 1010 + q, q, rpm(q));
            List<Publication> out = new java.util.ArrayList<>(sent("NBIRTH", "", 3000, 0, bdSeq(1)));
            out.addAll(sent("DBIRTH", "D1", 3010, 1, aliased("B", 7, 2)));
            out.addAll(sent("DDATA", "D1", 3000 + after, last, alias(7, 99)));   // late
            for (int q = 2; q <= 20; q++) {
                clock += 20;
                out.addAll(sent("DDATA", "D1", 3010 + q * 25, q, alias(7, 100 + q)));
                out.addAll(core.tick());
            }
            assertTrue(!live(out, "uns/v1/G1/E1/D1/B", 99), after + " " + last + ": " + out);
            assertEquals("LIVE 120", shown(out, "B"), after + " " + last);
            assertTrue(out.stream().noneMatch(p -> p.topic().endsWith("/B") && p.json().contains("\"STALE\"")), after + " " + last + ": " + out);
        }
    }

    /** Two DBIRTHs of a device keep the order of their topic, also when their stamps and seqs tell another one. */
    @Test void theDbirthThatCameLaterNamesTheValuesWhateverTheSeqs() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        sent("DBIRTH", "D1", 1010, 1, aliased("A", 1, 1), aliased("B", 2, 2));
        sent("NDATA", "", 1020, 2, rpm(2));
        sent("NDATA", "", 1030, 3, rpm(3));
        List<Publication> out = new java.util.ArrayList<>();
        clock += 600; out.addAll(core.tick());
        out.addAll(sent("DDATA", "D1", 3004, 2, alias(1, 13), alias(2, 14)));
        clock += 600; out.addAll(core.tick());
        core.onMessage(CERT_D1, wire(3001, 4L, aliased("C", 1, 5), aliased("B", 2, 6)));
        clock += 600; out.addAll(core.tick());
        out.addAll(sent("DBIRTH", "D1", 3001, 4, aliased("C", 1, 5), aliased("B", 2, 6)));
        clock += 600; out.addAll(core.tick());
        core.onMessage(CERT_NBIRTH, wire(3002, 0L, bdSeq(1)));
        clock += 600; out.addAll(core.tick());
        out.addAll(sent("NBIRTH", "", 3002, 0, bdSeq(1)));
        clock += 600; out.addAll(core.tick());
        out.addAll(sent("DBIRTH", "D1", 3003, 1, aliased("B", 1, 11), aliased("A", 2, 12)));
        clock += 600; out.addAll(core.tick());
        for (int i = 0; i < 3; i++) {
            core.onMessage(CERT_NBIRTH, wire(3002, 0L, bdSeq(1)));
            core.onMessage(CERT_D1, wire(3003, 1L, aliased("B", 1, 11), aliased("A", 2, 12)));
        }
        for (int q = 3; q <= 6; q++) {
            out.addAll(sent("DDATA", "D1", 9000 + q, q, alias(1, 100 + q), alias(2, 200 + q)));
            assertTrue(!live(out, VALUES + "C", 100 + q) && !live(out, VALUES + "B", 200 + q), q + ": " + out);
        }
        assertEquals("LIVE 106", shown(out, "B"));
        assertEquals("LIVE 206", shown(out, "A"));
    }

    /** A certificate that the bridge had before says nothing about a next session: a device that was not born again keeps an old one. */
    @Test void aCertificateThatComesAgainDoesNotLookLikeTheNextSession() throws Exception {
        timedCore();
        sent("NBIRTH", "", 100_000, 0, bdSeq(0));
        sent("DBIRTH", "D1", 100_010, 1, valued("A", 1));
        core.onMessage(CERT_NBIRTH.replace("NBIRTH/E1", "DBIRTH/E1/D2"), wire(100_020, 2L, valued("X", 2)));
        sent("DBIRTH", "D2", 100_020, 2, valued("X", 2));
        List<Publication> out = new java.util.ArrayList<>(sent("NBIRTH", "", 90_000, 0, bdSeq(1)));
        out.addAll(sent("DBIRTH", "D1", 90_010, 1, valued("A", 3)));
        for (int q = 2; q <= 10; q++) out.addAll(sent("NDATA", "", 90_010 + q, q, rpm(q)));
        out.clear();
        out.addAll(core.onMessage(CERT_NBIRTH.replace("NBIRTH/E1", "DBIRTH/E1/D2"), wire(100_020, 2L, valued("X", 2))));
        out.addAll(sent("NDATA", "", 100_030, 11, rpm(11)));
        ticks(out, 2);
        out.addAll(sent("NDATA", "", 101_030, 12, rpm(12)));
        assertTrue(live(out, "uns/v1/G1/E1/_node/Rpm", 11) && live(out, "uns/v1/G1/E1/_node/Rpm", 12), out.toString());
        assertTrue(out.stream().noneMatch(p -> p.topic().endsWith("/Rpm") && p.json().contains("\"STALE\"")), out.toString());
    }

    /** One that came before another one with an earlier seq of this session is of the session before, even if its seq fits. */
    @Test void aDbirthOfTheSessionBeforeIsNotAppliedAfterTheOneThatFollowedIt() throws Exception {
        for (boolean first : new boolean[] {false, true}) {   // the live DBIRTH of the session before comes before the NBIRTH, or after
            timedCore();
            sent("NBIRTH", "", 1000, 0, bdSeq(0));
            sent("DBIRTH", "D1", 1010, 1, valued("A", 1));
            sent("NDATA", "", 1020, 2, rpm(2));
            List<Publication> out = new java.util.ArrayList<>();
            core.onMessage(CERT_D1, wire(3001, 3L, valued("C", 7)));
            core.onMessage(CERT_D1, wire(3001, 1L, valued("A", 11)));
            if (first) out.addAll(sent("DBIRTH", "D1", 3001, 3, valued("C", 7)));
            core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(1)));
            if (first) out.addAll(sent("DBIRTH", "D1", 3001, 1, valued("A", 11)));
            out.addAll(sent("DDATA", "D1", 3002, 2, valued("A", 12)));
            out.addAll(sent("NBIRTH", "", 3000, 0, bdSeq(1)));
            if (!first) {
                out.addAll(sent("DBIRTH", "D1", 3001, 3, valued("C", 7)));
                out.addAll(sent("DBIRTH", "D1", 3001, 1, valued("A", 11)));
            }
            ticks(out, 3);
            assertTrue(out.stream().noneMatch(p -> p.topic().endsWith("/C") && p.json().contains("E1@3000") && p.json().contains("\"LIVE\"")), first + ": " + out);
        }
    }

    /** Stamped just before its NBIRTH, but with a seq the session before was not near: it is of the new session. */
    @Test void aMessageStampedJustBeforeItsNbirthCountsWhenTheSessionBeforeWasNotNearItsSeq() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        for (int q = 1; q <= 100; q++) sent("NDATA", "", 1000 + q, q, rpm(q));
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(1)));
        List<Publication> out = new java.util.ArrayList<>(sent("NBIRTH", "", 3000, 0, bdSeq(1)));
        out.addAll(sent("NDATA", "", 3003, 1, valued("Other", 1)));
        out.addAll(sent("NDATA", "", 2999, 2, rpm(777)));
        ticks(out, 3);
        assertTrue(live(out, RPM, 777), out.toString());
    }

    private void slowly(List<Publication> out, List<Publication> more) {
        out.addAll(more);
        clock += 600;
        out.addAll(core.tick());
    }

    /** The session before gave up a seq just before its end; that message is not taken for one of the next session. */
    @Test void aSeqTheSessionBeforeGaveUpDoesNotReachPastItsLastOne() throws Exception {
        timedCore();
        List<Publication> out = new java.util.ArrayList<>();
        sent("NBIRTH", "", 1000, 0, bdSeq(0), valued("Rpm", 1));
        sent("DBIRTH", "D1", 1001, 1, valued("A", 1));
        sent("DBIRTH", "D2", 1002, 2, valued("C", 5));
        for (int q = 3; q <= 252; q++) sent("NDATA", "", 1001 + q, q, valued("Rpm", 100 + q));
        slowly(out, sent("DDEATH", "D1", 3000, 253));
        slowly(out, sent("DDATA", "D2", 3001, 254, valued("C", 6)));
        slowly(out, core.onMessage(CERT_D1, wire(3001, 1L, valued("A", 11))));
        slowly(out, sent("DDATA", "D1", 3003, 3, valued("A", 13)));
        slowly(out, sent("DBIRTH", "D1", 3001, 1, valued("A", 11)));
        slowly(out, core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(0), valued("Rpm", 400))));
        slowly(out, sent("NDATA", "", 3002, 2, valued("Rpm", 402)));
        slowly(out, sent("NBIRTH", "", 3000, 0, bdSeq(0), valued("Rpm", 400)));
        ticks(out, 3);
        assertEquals("STALE 400", shown(out, "Rpm"), out.toString());   // 402 came after it
    }

    /** A DDEATH stamped just before the NBIRTH comes long after it: the device goes on, so its values come back. */
    @Test void aDdeathStampedJustBeforeTheNbirthDoesNotEndTheDeviceOfTheNewSession() throws Exception {
        timedCore();
        List<Publication> out = new java.util.ArrayList<>();
        sent("NBIRTH", "", 1000, 0, bdSeq(0), valued("Rpm", 1));
        sent("DBIRTH", "D1", 1001, 1, valued("A", 1));
        sent("DBIRTH", "D2", 1002, 2, valued("C", 5));
        slowly(out, sent("DDATA", "D1", 3005, 3, valued("A", 13)));
        slowly(out, sent("DDATA", "D2", 3001, 4, valued("C", 6)));
        slowly(out, sent("NBIRTH", "", 3002, 0, bdSeq(0), valued("Rpm", 400)));
        slowly(out, core.onMessage(CERT_NBIRTH, wire(3002, 0L, bdSeq(0), valued("Rpm", 400))));
        slowly(out, sent("DBIRTH", "D1", 3003, 1, valued("A", 11)));
        slowly(out, core.onMessage(CERT_D1, wire(3003, 1L, valued("A", 11))));
        slowly(out, sent("NDATA", "", 3004, 2, valued("Rpm", 402)));
        slowly(out, sent("DDEATH", "D1", 3000, 3));
        for (int i = 0; i < 4; i++) {
            slowly(out, sent("DDATA", "D1", 9000 + i * 1000, 4 + i, valued("A", 20 + i)));
            core.onMessage(CERT_NBIRTH, wire(3002, 0L, bdSeq(0), valued("Rpm", 400)));
            slowly(out, core.onMessage(CERT_D1, wire(3003, 1L, valued("A", 11))));
        }
        assertTrue(out.stream().anyMatch(p -> p.topic().endsWith("/A") && p.json().contains("\"value\":23") && p.json().contains("\"LIVE\"")), out.toString());
    }

    /** The last messages of the session before come around the certificate that opens the next one: its names are not for them. */
    @Test void theLastValuesOfTheSessionBeforeAreNotReadWithTheNamesOfTheNextOne() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        sent("DBIRTH", "D1", 1001, 1, aliased("A", 1, 1), aliased("B", 2, 2));
        for (int q = 2; q <= 40; q++) sent("NDATA", "", 1001 + q, q, valued("Rpm", 100 + q));
        List<Publication> out = new java.util.ArrayList<>(sent("DBIRTH", "D1", 3001, 1, aliased("B", 1, 11), aliased("A", 2, 12)));
        out.addAll(sent("DDATA", "D1", 3000, 41, alias(1, 41)));
        out.addAll(core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(0))));
        out.addAll(sent("DDATA", "D1", 3001, 42, alias(1, 42)));
        out.addAll(sent("NBIRTH", "", 3000, 0, bdSeq(0)));
        out.addAll(core.onMessage(CERT_D1, wire(3001, 1L, aliased("B", 1, 11), aliased("A", 2, 12))));
        out.addAll(sent("DDATA", "D1", 3002, 2, alias(1, 13)));
        out.addAll(sent("DDATA", "D1", 3003, 3, alias(1, 14)));
        ticks(out, 3);
        assertTrue(!live(out, "uns/v1/G1/E1/D1/B", 41) && !live(out, "uns/v1/G1/E1/D1/B", 42) && live(out, "uns/v1/G1/E1/D1/B", 14), out.toString());
    }

    /** Of two with one seq the one sent earlier does not take the place: it is most likely of the session before. */
    @Test void aLateMessageWithTheSeqOfALaterOneIsNotApplied() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0), rpm(1));
        sent("DBIRTH", "D1", 1001, 1, valued("A", 2));
        sent("DBIRTH", "D2", 1002, 2, valued("Z", 3));
        sent("DDATA", "D2", 3001, 4, valued("Z", 8));
        core.onMessage(CERT_NBIRTH, wire(3000, 0L, bdSeq(1), rpm(9)));
        core.onMessage(CERT_D1, wire(3001, 1L, valued("A", 12)));
        List<Publication> out = new java.util.ArrayList<>(sent("DDATA", "D1", 3002, 2, valued("A", 13)));
        out.addAll(sent("DDATA", "D1", 3003, 3, valued("A", 14)));
        out.addAll(sent("NBIRTH", "", 3000, 0, bdSeq(1), rpm(9)));
        out.addAll(sent("NDATA", "", 3000, 3, rpm(7)));   // of the session before
        out.addAll(sent("DBIRTH", "D1", 3001, 1, valued("A", 12)));
        ticks(out, 4);
        assertTrue(!live(out, "uns/v1/G1/E1/_node/Rpm", 7), out.toString());
    }

    /** A DBIRTH that overtook two NBIRTHs still names its device, on a broker without certificates. */
    @Test void aDbirthThatOvertookTwoNbirthsStillNamesWhatFollowsIt() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        sent("DBIRTH", "D1", 1010, 1, aliased("X", 7, 1));
        sent("NDATA", "", 1020, 2, rpm(2));
        for (int q = 3; q <= 40; q++) sent("NDATA", "", 1020 + q, q, rpm(q));
        List<Publication> out = new java.util.ArrayList<>(sent("DBIRTH", "D1", 5015, 2, aliased("Y", 7, 2)));
        out.addAll(sent("NBIRTH", "", 4900, 0, bdSeq(1)));
        out.addAll(sent("NBIRTH", "", 5000, 0, bdSeq(2)));
        out.addAll(sent("DBIRTH", "D2", 5006, 1, valued("Z", 3)));
        ticks(out, 3);
        for (int q = 3; q <= 5; q++) out.addAll(sent("DDATA", "D1", 9000 + q, q, alias(7, 100 + q)));
        ticks(out, 1);
        assertEquals("LIVE 105", shown(out, "Y"));
    }

    /** What overtook the NBIRTH was sent long before this one with an earlier seq: this one is of the session after it, whether that was read or only holds a place. */
    @Test void aDbirthSentLongAfterOneWithALaterSeqIsOfTheNextSession() throws Exception {
        timedCore();
        sent("NBIRTH", "", 100_000, 0, bdSeq(0));
        sent("DBIRTH", "D1", 100_010, 1, valued("A", 1));
        sent("DBIRTH", "D2", 100_020, 2, valued("B", 2));
        for (int q = 3; q <= 13; q++) sent("NDATA", "", 100_020 + q, q, rpm(q));
        List<Publication> out = new java.util.ArrayList<>(sent("DBIRTH", "D2", 102_285, 2, valued("B", 3)));
        out.addAll(ndeath(0));
        clock += 100;
        out.addAll(sent("NBIRTH", "", 102_267, 0, bdSeq(1)));
        clock += 20;
        out.addAll(sent("DBIRTH", "D2", 102_484, 1, valued("B", 28)));   // of the session after it
        assertTrue(!live(out, "uns/v1/G1/E1/D2/B", 28), out.toString());
        clock += 80;
        out.addAll(sent("NBIRTH", "", 102_477, 0, bdSeq(2)));
        ticks(out, 2);
        assertTrue(out.stream().noneMatch(p -> p.json().contains("\"value\":28,") && p.json().contains("E1@102267") && p.json().contains("\"LIVE\"")), out.toString());
        assertTrue(live(out, "uns/v1/G1/E1/D2/B", 28), out.toString());
    }

    private List<Publication> certified(String type, String device, long ts, long seq, Metric... metrics) throws Exception {
        return core.onMessage("$sparkplug/certificates/spBv1.0/G1/" + type + "/E1" + (device.isEmpty() ? "" : "/" + device), wire(ts, seq, metrics));
    }

    /** A gap that is declared leaves it open which session goes on, but a DBIRTH that came still names what follows it. */
    @Test void aDbirthThatComesAfterAGapNamesWhatFollowsIt() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        sent("DBIRTH", "D1", 1001, 1, aliased("A", 7, 10));
        List<Publication> out = new java.util.ArrayList<>(sent("NBIRTH", "", 3000, 0, bdSeq(1)));
        out.addAll(sent("DBIRTH", "D1", 3000, 1, aliased("X", 7, 20)));
        out.addAll(sent("NDATA", "", 3000, 2, rpm(42)));
        out.addAll(sent("NDATA", "", 3000, 2, rpm(21)));
        ticks(out, 1);
        out.addAll(sent("DBIRTH", "D1", 3002, 3, aliased("Y", 7, 30)));
        out.addAll(sent("DDATA", "D1", 3010, 4, alias(7, 40)));
        ticks(out, 2);
        assertEquals("LIVE 40", shown(out, "Y"));
        assertTrue(!live(out, "uns/v1/G1/E1/D1/X", 40), out.toString());
    }

    /** MQTT keeps the order within a topic: what comes there behind a message of this session is of it, whatever its stamp. */
    @Test void whatComesBehindAMessageOfThisSessionOnItsTopicIsOfThisSession() throws Exception {
        for (long millis : new long[]{2, 1, 0}) {
            timedCore();
            sent("NBIRTH", "", 1000, 0, bdSeq(0));
            sent("DBIRTH", "D1", 1001, 1, valued("X", 10));
            sent("DBIRTH", "D2", 1002, 2, valued("B", 11));
            List<Publication> out = new java.util.ArrayList<>(sent("NBIRTH", "", 3000, 0, bdSeq(1)));
            out.addAll(sent("DBIRTH", "D1", 3001, 1, valued("X", 20)));
            out.addAll(sent("DDATA", "D1", 3003, 2, valued("X", 21)));
            out.addAll(sent("DDATA", "D1", 3000 + millis, 3, valued("X", 22)));
            ticks(out, 2);
            assertEquals("LIVE 22", shown(out, "X"), "stamped " + millis);
        }
    }

    /** Also when the clock of the edge went back by a millisecond between the two. */
    @Test void whatComesBehindALaterStampOnItsTopicIsOfThisSession() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        sent("DBIRTH", "D1", 1001, 1, valued("X", 10));
        sent("DBIRTH", "D2", 1002, 2, valued("B", 11));
        List<Publication> out = new java.util.ArrayList<>(sent("NBIRTH", "", 3000, 0, bdSeq(1)));
        out.addAll(sent("NDATA", "", 3001, 1, rpm(1)));
        out.addAll(sent("DBIRTH", "D1", 3002, 2, valued("X", 20)));
        out.addAll(sent("DDATA", "D1", 3006, 4, valued("X", 22)));
        out.addAll(sent("DDATA", "D1", 3005, 5, valued("X", 23)));
        out.addAll(sent("NDATA", "", 3003, 3, rpm(3)));
        ticks(out, 2);
        assertEquals("LIVE 23", shown(out, "X"));
    }

    /** Without certificates a DBIRTH from before the connection was lost names nothing: the device may have been born again unseen. */
    @Test void reconnect_aDbirthFromBeforeItNamesNothingWithoutCertificates() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        sent("DBIRTH", "D1", 1001, 1, aliased("Old", 7, 10));
        sent("DBIRTH", "D1", 3001, 1, aliased("Old", 7, 20));
        core.reconnected();
        List<Publication> out = new java.util.ArrayList<>(sent("NBIRTH", "", 3000, 0, bdSeq(1)));
        out.addAll(sent("DDATA", "D1", 3020, 1, alias(7, 30)));
        ticks(out, 2);
        assertTrue(!shown(out, "Old").startsWith("LIVE"), shown(out, "Old"));
    }

    /** The same for two DBIRTHs: the later one on the topic gives the names. */
    @Test void ofTwoDbirthsOnATopicTheLaterOneGivesTheNames() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        sent("DBIRTH", "D1", 1001, 1, aliased("A", 7, 10));
        sent("DBIRTH", "D2", 1002, 2, valued("B", 11));
        List<Publication> out = new java.util.ArrayList<>(sent("NBIRTH", "", 3000, 0, bdSeq(1)));
        out.addAll(sent("NDATA", "", 3001, 1, rpm(1)));
        out.addAll(sent("DBIRTH", "D1", 3003, 2, aliased("X", 7, 20)));
        out.addAll(sent("DBIRTH", "D1", 3002, 3, aliased("Y", 7, 30)));
        out.addAll(sent("DDATA", "D1", 3010, 4, alias(7, 40)));
        ticks(out, 2);
        assertEquals("LIVE 40", shown(out, "Y"));
        assertTrue(!live(out, "uns/v1/G1/E1/D1/X", 40), out.toString());
    }

    /** Late DATA that waited for a seq before it is not read with the names of a DBIRTH that was sent after it. */
    @Test void aDbirthDoesNotNameWhatWasSentBeforeIt() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        List<Publication> out = new java.util.ArrayList<>(sent("DBIRTH", "D1", 3370, 2, aliased("A", 1, 1), aliased("B", 2, 2)));
        out.addAll(sent("NBIRTH", "", 3353, 0, bdSeq(1)));
        out.addAll(sent("DBIRTH", "D2", 3360, 1, valued("Z", 1)));
        ticks(out, 1);
        clock += 300;
        out.addAll(sent("DDATA", "D1", 3909, 4, alias(1, 33)));
        out.addAll(sent("DBIRTH", "D1", 3953, 7, aliased("B", 1, 5), aliased("A", 2, 6)));
        out.addAll(sent("DDEATH", "D1", 3918, 5));
        out.addAll(sent("DBIRTH", "D1", 4139, 2, aliased("B", 1, 7), aliased("A", 2, 8)));   // of the next session
        out.addAll(sent("NDATA", "", 3891, 3, rpm(3)));
        ticks(out, 1);
        assertTrue(!live(out, "uns/v1/G1/E1/D1/B", 33), out.toString());
    }

    /** A DDEATH of the session before that comes when this session has gone on does not end a device that was born in it. */
    @Test void aLateDdeathOfTheSessionBeforeDoesNotEndTheDeviceForGood() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        certified("NBIRTH", "", 1000, 0, bdSeq(0));
        sent("DBIRTH", "D1", 1001, 1, aliased("A", 1, 1), aliased("B", 2, 2));
        certified("DBIRTH", "D1", 1001, 1, aliased("A", 1, 1), aliased("B", 2, 2));
        sent("DBIRTH", "D2", 1002, 2, aliased("A", 1, 3), aliased("B", 2, 4));
        certified("DBIRTH", "D2", 1002, 2, aliased("A", 1, 3), aliased("B", 2, 4));
        List<Publication> out = new java.util.ArrayList<>(sent("DDATA", "D1", 3003, 3, alias(1, 13)));
        out.addAll(sent("DBIRTH", "D1", 3001, 1, aliased("B", 1, 11), aliased("A", 2, 12)));
        out.addAll(sent("DDATA", "D2", 3001, 4, alias(1, 14)));   // of the session before, like the DDEATH
        out.addAll(sent("NBIRTH", "", 3000, 0, bdSeq(0)));
        out.addAll(sent("DDEATH", "D1", 3000, 3));
        out.addAll(sent("NDATA", "", 3002, 2, rpm(2)));
        out.addAll(certified("DBIRTH", "D1", 3001, 1, aliased("B", 1, 11), aliased("A", 2, 12)));
        out.addAll(certified("NBIRTH", "", 3000, 0, bdSeq(0)));
        for (int q = 4; q <= 9; q++) {
            for (int i = 0; i < 4; i++) {
                ticks(out, 1);
                if (core.drainCertificateRequests().isEmpty()) continue;
                out.addAll(certified("NBIRTH", "", 3000, 0, bdSeq(0)));
                out.addAll(certified("DBIRTH", "D1", 3001, 1, aliased("B", 1, 11), aliased("A", 2, 12)));
            }
            out.addAll(sent("DDATA", "D1", 9000 + 100 * q, q, alias(1, 100 + q)));
        }
        ticks(out, 1);
        assertEquals("LIVE 109", shown(out, "D1/B"));
    }

    /** One of the session before waits in the place of a message of this one: that one is not of the next session. */
    @Test void aMessageThatOvertakesTheOnesBeforeItIsNotOfTheNextSession() throws Exception {
        for (long stamp : new long[]{3000, 3001}) for (int k : new int[]{2, 3, 5, 8}) {
            timedCore();
            sent("NBIRTH", "", 1000, 0, bdSeq(0));
            sent("DBIRTH", "D1", 1001, 1, aliased("A", 1, 1), aliased("B", 2, 2));
            for (int q = 2; q < k; q++) sent("NDATA", "", 1001 + q, q, rpm(q));
            List<Publication> out = new java.util.ArrayList<>(sent("NBIRTH", "", 3000, 0, bdSeq(1), rpm(0)));
            core.drainCertificateRequests();
            out.addAll(sent("DDATA", "D1", stamp, k, alias(1, 99)));
            out.addAll(sent("NDATA", "", 3010 + k, k, rpm(100 + k)));
            clock += 20;
            out.addAll(sent("DBIRTH", "D1", 3011, 1, aliased("B", 1, 11), aliased("A", 2, 12)));
            for (int q = 2; q < k; q++) out.addAll(sent("NDATA", "", 3010 + q, q, rpm(100 + q)));
            ticks(out, 3);
            String order = "stamp " + stamp + " seq " + k;
            assertTrue(!live(out, "uns/v1/G1/E1/D1/B", 99), order + out);
            assertEquals("LIVE 11", shown(out, "B"), order);
            assertEquals("LIVE " + (100 + k), shown(out, "Rpm"), order);
            assertTrue(core.drainCertificateRequests().isEmpty(), order);
        }
    }

    /** A live DBIRTH that is stamped just before its NBIRTH names what follows it, not the certificate of the session before. */
    @Test void aDbirthStampedJustBeforeItsNbirthNamesWhatFollowsIt() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        sent("DBIRTH", "D1", 1001, 1, aliased("P", 7, 1));
        List<Publication> out = new java.util.ArrayList<>(core.disconnected());
        clock += 1000;
        out.addAll(core.reconnected());
        out.addAll(certified("NBIRTH", "", 2056, 0, bdSeq(5)));
        out.addAll(certified("DBIRTH", "D1", 2056, 1, aliased("P", 7, 28)));
        out.addAll(certified("NBIRTH", "", 3071, 0, bdSeq(6)));
        out.addAll(certified("DBIRTH", "D1", 3066, 3, aliased("T", 7, 29)));
        out.addAll(sent("DBIRTH", "D1", 3070, 1, aliased("P", 7, 30)));
        out.addAll(sent("DDATA", "D1", 3072, 2, alias(7, 31)));
        ticks(out, 3);
        assertTrue(!live(out, "uns/v1/G1/E1/D1/T", 31), out.toString());
    }

    /** With the certificate of a newer NBIRTH here, a message that fits both sessions waits for that NBIRTH. */
    @Test void aMessageThatFitsBothSessionsWaitsForTheNbirthThatIsAnnounced() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        sent("DBIRTH", "D1", 1001, 1, aliased("A", 7, 1));
        List<Publication> out = new java.util.ArrayList<>(certified("NBIRTH", "", 3000, 0, bdSeq(1)));
        out.addAll(sent("DDATA", "D1", 2998, 2, alias(7, 22)));
        out.addAll(sent("NBIRTH", "", 3000, 0, bdSeq(1)));
        out.addAll(sent("DBIRTH", "D1", 3001, 1, aliased("B", 7, 21)));
        ticks(out, 1);
        assertTrue(!live(out, "uns/v1/G1/E1/D1/A", 22), out.toString());
    }

    /** The last message of the session before is stamped like the NBIRTH: the DBIRTHs that overtook the NBIRTH still count. */
    @Test void dbirthsThatOvertookTheNbirthCountWhenTheSessionBeforeEndedWithIt() throws Exception {
        timedCore();
        sent("NBIRTH", "", 100_000, 0, bdSeq(0));
        sent("DBIRTH", "D1", 100_001, 1, aliased("X", 1, 1));
        sent("DBIRTH", "D2", 100_002, 2, aliased("Z", 2, 2));
        for (int q = 3; q <= 16; q++) sent("NDATA", "", 100_223 + q, q, rpm(q));
        sent("NBIRTH", "", 100_249, 0, bdSeq(1));
        sent("DBIRTH", "D1", 100_253, 1, aliased("X", 1, 3));
        sent("DBIRTH", "D2", 100_256, 2, aliased("Z", 2, 4));
        sent("DDATA", "D2", 100_249, 17, alias(2, 5));
        sent("DBIRTH", "D1", 100_281, 3, aliased("X", 1, 6));
        clock += 75;
        List<Publication> out = new java.util.ArrayList<>(sent("DBIRTH", "D1", 100_368, 1, aliased("X", 1, 11)));
        core.drainCertificateRequests();
        out.addAll(sent("DDATA", "D2", 100_371, 3, alias(2, 13)));
        out.addAll(sent("NDATA", "", 100_361, 4, rpm(4)));
        out.addAll(sent("NDATA", "", 100_367, 5, rpm(5)));
        out.addAll(sent("DBIRTH", "D2", 100_370, 2, aliased("Z", 2, 12)));
        out.addAll(sent("NBIRTH", "", 100_367, 0, bdSeq(2)));
        ticks(out, 1);
        out.addAll(sent("DDATA", "D2", 100_908, 4, alias(2, 14)));
        ticks(out, 3);
        out.addAll(sent("NDATA", "", 102_410, 5, rpm(15)));
        for (int q = 6; q <= 8; q++) out.addAll(sent("DDATA", "D1", 109_000 + q, q, alias(1, 100 + q)));
        for (int q = 9; q <= 10; q++) out.addAll(sent("DDATA", "D2", 109_000 + q, q, alias(2, 100 + q)));
        ticks(out, 1);
        assertEquals("LIVE 108", shown(out, "X"));
        assertEquals("LIVE 110", shown(out, "Z"));
    }

    private void answer(List<Publication> out, Map<String, java.util.concurrent.Callable<List<Publication>>> certificates, long at) throws Exception {
        clock = at;
        out.addAll(core.tick());
        if (!core.drainCertificateRequests().isEmpty()) for (var c : certificates.values()) out.addAll(c.call());
    }

    /** Goes on until nothing changes any more; asked for, the broker sends its certificates. */
    private void quiet(List<Publication> out, Map<String, java.util.concurrent.Callable<List<Publication>>> certificates) throws Exception {
        for (int i = 0; i < 24; i++) {
            ticks(out, 1);
            if (certificates != null && !core.drainCertificateRequests().isEmpty()) for (var c : certificates.values()) out.addAll(c.call());
        }
    }

    /** Without certificates, and with births that may be of either session: the last live DBIRTH of the device, sent long before the data, names it. */
    @Test void theLastLiveDbirthNamesWhatFollowsItWithoutCertificates() throws Exception {
        timedCore();
        java.util.Map<String, java.util.concurrent.Callable<List<Publication>>> certificates = new java.util.LinkedHashMap<>();
        List<Publication> out = new java.util.ArrayList<>(sent("NBIRTH", "", 100_000, 0, bdSeq(0)));
        out.addAll(sent("DBIRTH", "D1", 100_001, 1, aliased("D1B", 1, 1), aliased("D1A", 2, 2)));
        out.addAll(sent("DBIRTH", "D2", 100_002, 2, aliased("D2B", 1, 3), aliased("D2A", 2, 4)));
        for (int q = 3; q <= 10; q++) out.addAll(sent("NDATA", "", 100_002 + q, q, rpm(q)));
        clock = 101980;
        out.addAll(sent("DDATA", "D1", 101924, 11, alias(1, 924)));
        clock = 102068;
        out.addAll(sent("DBIRTH", "D1", 101969, 13, aliased("D1A", 1, 969), aliased("D1B", 2, 970)));
        clock = 102165;
        out.addAll(sent("DDATA", "D2", 102077, 3, alias(1, 77)));
        clock = 102279;
        out.addAll(sent("NBIRTH", "", 101971, 0, bdSeq(2)));
        clock = 102371;
        out.addAll(sent("DDEATH", "D2", 101743, 10));
        clock = 102372;
        out.addAll(sent("NBIRTH", "", 102331, 0, bdSeq(5)));
        clock = 102444;
        out.addAll(sent("DBIRTH", "D1", 101974, 1, aliased("D1A", 1, 974), aliased("D1B", 2, 975)));
        clock = 102444;
        out.addAll(sent("DBIRTH", "D1", 102332, 2, aliased("D1A", 1, 332), aliased("D1B", 2, 333)));
        clock = 102548;
        out.addAll(sent("DDEATH", "D1", 102319, 7));
        clock = 102592;
        out.addAll(sent("DDATA", "D1", 101950, 12, alias(1, 950)));
        clock = 102592;
        out.addAll(sent("DDATA", "D1", 102098, 4, alias(1, 98)));
        clock = 102592;
        out.addAll(sent("DDATA", "D1", 102114, 5, alias(1, 114)));
        clock = 102593;
        out.addAll(sent("DBIRTH", "D2", 101978, 2, aliased("D2A", 1, 978), aliased("D2B", 2, 979)));
        clock = 102899;
        out.addAll(sent("NDATA", "", 102329, 8, rpm(329)));
        clock = 102899;
        out.addAll(sent("NDATA", "", 102402, 5, rpm(402)));
        clock = 102937;
        out.addAll(sent("DDATA", "D1", 102293, 6, alias(1, 293)));
        clock = 102937;
        out.addAll(sent("DDATA", "D1", 102357, 3, alias(1, 357)));
        clock = 102947;
        out.addAll(sent("DBIRTH", "D2", 102332, 1, aliased("D2A", 1, 332), aliased("D2B", 2, 333)));
        clock = 103000;
        out.addAll(sent("DDATA", "D2", 102381, 4, alias(1, 381)));
        quiet(out, null);
        clock = 116000;
        out.addAll(sent("NDATA", "", 116005, 6, rpm(5)));
        clock = 116010;
        out.addAll(sent("DDATA", "D2", 116015, 7, alias(1, 15)));
        clock = 116020;
        out.addAll(sent("DDATA", "D1", 116025, 8, alias(1, 25)));
        clock = 119020;
        out.addAll(sent("NDATA", "", 117025, 9, rpm(25)));
        clock = 119020;
        out.addAll(sent("DDATA", "D2", 117035, 10, alias(1, 35)));
        clock = 119020;
        out.addAll(sent("DDATA", "D1", 117045, 11, alias(1, 45)));
        clock = 122020;
        out.addAll(sent("NDATA", "", 118045, 12, rpm(45)));
        clock = 122020;
        out.addAll(sent("DDATA", "D2", 118055, 13, alias(1, 55)));
        clock = 122020;
        out.addAll(sent("DDATA", "D1", 118065, 14, alias(1, 65)));
        assertTrue(shown(out, "D1A").startsWith("LIVE"), shown(out, "D1A"));
        assertEquals("LIVE 55", shown(out, "D2A"));
        assertTrue(!shown(out, "D2B").startsWith("LIVE"), shown(out, "D2B"));
    }

    /** The certificates came before the device waited for its names: they are asked for once more. */
    @Test void aDeviceThatKeepsWaitingForItsNamesAsksOnceMore() throws Exception {
        timedCore();
        java.util.Map<String, java.util.concurrent.Callable<List<Publication>>> certificates = new java.util.LinkedHashMap<>();
        List<Publication> out = new java.util.ArrayList<>(sent("NBIRTH", "", 100_000, 0, bdSeq(0)));
        out.addAll(sent("DBIRTH", "D1", 100_001, 1, aliased("D1B", 1, 1), aliased("D1A", 2, 2)));
        out.addAll(sent("DBIRTH", "D2", 100_002, 2, aliased("D2B", 1, 3), aliased("D2A", 2, 4)));
        for (int q = 3; q <= 13; q++) out.addAll(sent("NDATA", "", 100_002 + q, q, rpm(q)));
        clock = 101575;
        out.addAll(sent("DDEATH", "D1", 101513, 16));
        clock = 101665;
        out.addAll(sent("DBIRTH", "D2", 101520, 1, aliased("D2A", 1, 520), aliased("D2B", 2, 521)));
        answer(out, certificates, 101670);
        clock = 101665;
        certificates.put("NBIRTH", () -> certified("NBIRTH", "", 101519, 0, bdSeq(5)));
        out.addAll(certificates.get("NBIRTH").call());
        clock = 101665;
        certificates.put("DBIRTHD2", () -> certified("DBIRTH", "D2", 101520, 1, aliased("D2A", 1, 520), aliased("D2B", 2, 521)));
        out.addAll(certificates.get("DBIRTHD2").call());
        clock = 101665;
        certificates.put("DBIRTHD1", () -> certified("DBIRTH", "D1", 101581, 4, aliased("D1A", 1, 581), aliased("D1B", 2, 582)));
        out.addAll(certificates.get("DBIRTHD1").call());
        clock = 101665;
        certificates.put("NBIRTH", () -> certified("NBIRTH", "", 101583, 0, bdSeq(6)));
        out.addAll(certificates.get("NBIRTH").call());
        clock = 101665;
        certificates.put("DBIRTHD1", () -> certified("DBIRTH", "D1", 101584, 1, aliased("D1A", 1, 584), aliased("D1B", 2, 585)));
        out.addAll(certificates.get("DBIRTHD1").call());
        clock = 101665;
        certificates.put("DBIRTHD2", () -> certified("DBIRTH", "D2", 101588, 2, aliased("D2A", 1, 588), aliased("D2B", 2, 589)));
        out.addAll(certificates.get("DBIRTHD2").call());
        answer(out, certificates, 101689);
        clock = 101684;
        out.addAll(sent("DDATA", "D2", 101508, 15, alias(1, 508)));
        clock = 101684;
        out.addAll(sent("DDATA", "D2", 101560, 3, alias(1, 560)));
        clock = 101761;
        out.addAll(sent("NBIRTH", "", 101519, 0, bdSeq(5)));
        answer(out, certificates, 101768);
        answer(out, certificates, 101766);
        clock = 101774;
        out.addAll(sent("DBIRTH", "D1", 101581, 4, aliased("D1A", 1, 581), aliased("D1B", 2, 582)));
        clock = 101778;
        out.addAll(sent("DDATA", "D1", 101606, 4, alias(1, 606)));
        answer(out, certificates, 101793);
        answer(out, certificates, 101783);
        clock = 101870;
        out.addAll(ndeath(1));
        clock = 101887;
        out.addAll(sent("DBIRTH", "D2", 101588, 2, aliased("D2A", 1, 588), aliased("D2B", 2, 589)));
        clock = 101900;
        out.addAll(sent("NDATA", "", 101508, 14, rpm(508)));
        clock = 101900;
        out.addAll(sent("NDATA", "", 101518, 17, rpm(518)));
        clock = 101900;
        out.addAll(sent("NDATA", "", 101538, 2, rpm(538)));
        clock = 101932;
        out.addAll(sent("NBIRTH", "", 101583, 0, bdSeq(6)));
        clock = 101935;
        out.addAll(sent("DBIRTH", "D1", 101584, 1, aliased("D1A", 1, 584), aliased("D1B", 2, 585)));
        clock = 101985;
        out.addAll(sent("NDATA", "", 101590, 3, rpm(590)));
        quiet(out, certificates);
        clock = 114985;
        out.addAll(sent("NDATA", "", 114990, 5, rpm(990)));
        clock = 114995;
        out.addAll(sent("DDATA", "D1", 115000, 6, alias(1, 0)));
        clock = 115005;
        out.addAll(sent("DDATA", "D2", 115010, 7, alias(1, 10)));
        clock = 118005;
        out.addAll(sent("NDATA", "", 116010, 8, rpm(10)));
        clock = 118005;
        out.addAll(sent("DDATA", "D1", 116020, 9, alias(1, 20)));
        clock = 118005;
        out.addAll(sent("DDATA", "D2", 116030, 10, alias(1, 30)));
        clock = 121005;
        out.addAll(sent("NDATA", "", 117030, 11, rpm(30)));
        clock = 121005;
        out.addAll(sent("DDATA", "D1", 117040, 12, alias(1, 40)));
        clock = 121005;
        out.addAll(sent("DDATA", "D2", 117050, 13, alias(1, 50)));
        quiet(out, certificates);
        assertTrue(shown(out, "D1A").startsWith("LIVE"), shown(out, "D1A"));
        assertTrue(shown(out, "D2A").startsWith("LIVE"), shown(out, "D2A"));
    }

    /** The same when that DBIRTH overtook the NBIRTH of its session. */
    @Test void aLiveDbirthThatOvertookItsNbirthNamesWhatFollowsItWithoutCertificates() throws Exception {
        timedCore();
        sent("NBIRTH", "", 100_000, 0, bdSeq(0));
        sent("DBIRTH", "D1", 100_001, 1, aliased("D1B", 1, 1), aliased("D1A", 2, 2));
        sent("DBIRTH", "D2", 100_002, 2, aliased("D2B", 1, 3), aliased("D2A", 2, 4));
        for (int q = 3; q <= 13; q++) sent("NDATA", "", 100_002 + q, q, rpm(q));
        clock = 100_297;
        List<Publication> out = new java.util.ArrayList<>(sent("DBIRTH", "D1", 100_300, 14, aliased("D1B", 1, 17), aliased("D1A", 2, 18)));
        clock = 100_317;
        out.addAll(sent("DBIRTH", "D2", 100_321, 15, aliased("D2A", 1, 19), aliased("D2B", 2, 20)));
        clock = 100_322;
        out.addAll(sent("DBIRTH", "D2", 100_321, 1, aliased("D2B", 1, 23), aliased("D2A", 2, 24)));
        clock = 100_323;
        out.addAll(sent("NBIRTH", "", 100_321, 0, bdSeq(1)));
        quiet(out, null);
        for (int q = 2; q < 8; q++) {
            clock += 1000;
            out.addAll(sent(q % 2 == 0 ? "NDATA" : "DDATA", q % 2 == 0 ? "" : "D2", clock, q, q % 2 == 0 ? rpm(q) : alias(1, 30 + q)));
        }
        assertEquals("LIVE 37", shown(out, "D2B"));
    }

    /** Asked for once more, not each time it reports. */
    @Test void aDeviceThatKeepsWaitingAsksOnlyOnceMore() throws Exception {
        timedCore();
        java.util.Map<String, java.util.concurrent.Callable<List<Publication>>> certificates = new java.util.LinkedHashMap<>();
        List<Publication> out = new java.util.ArrayList<>(sent("NBIRTH", "", 100_000, 0, bdSeq(0)));
        out.addAll(sent("DBIRTH", "D1", 100_001, 1, aliased("D1B", 1, 1), aliased("D1A", 2, 2)));
        out.addAll(sent("DBIRTH", "D2", 100_002, 2, aliased("D2B", 1, 3), aliased("D2A", 2, 4)));
        for (int q = 3; q <= 13; q++) out.addAll(sent("NDATA", "", 100_002 + q, q, rpm(q)));
        clock = 101575;
        out.addAll(sent("DDEATH", "D1", 101513, 16));
        clock = 101665;
        out.addAll(sent("DBIRTH", "D2", 101520, 1, aliased("D2A", 1, 520), aliased("D2B", 2, 521)));
        answer(out, certificates, 101670);
        clock = 101665;
        certificates.put("NBIRTH", () -> certified("NBIRTH", "", 101519, 0, bdSeq(5)));
        out.addAll(certificates.get("NBIRTH").call());
        clock = 101665;
        certificates.put("DBIRTHD2", () -> certified("DBIRTH", "D2", 101520, 1, aliased("D2A", 1, 520), aliased("D2B", 2, 521)));
        out.addAll(certificates.get("DBIRTHD2").call());
        clock = 101665;
        certificates.put("DBIRTHD1", () -> certified("DBIRTH", "D1", 101581, 4, aliased("D1A", 1, 581), aliased("D1B", 2, 582)));
        out.addAll(certificates.get("DBIRTHD1").call());
        clock = 101665;
        certificates.put("NBIRTH", () -> certified("NBIRTH", "", 101583, 0, bdSeq(6)));
        out.addAll(certificates.get("NBIRTH").call());
        clock = 101665;
        certificates.put("DBIRTHD1", () -> certified("DBIRTH", "D1", 101584, 1, aliased("D1A", 1, 584), aliased("D1B", 2, 585)));
        out.addAll(certificates.get("DBIRTHD1").call());
        clock = 101665;
        certificates.put("DBIRTHD2", () -> certified("DBIRTH", "D2", 101588, 2, aliased("D2A", 1, 588), aliased("D2B", 2, 589)));
        out.addAll(certificates.get("DBIRTHD2").call());
        answer(out, certificates, 101689);
        clock = 101684;
        out.addAll(sent("DDATA", "D2", 101508, 15, alias(1, 508)));
        clock = 101684;
        out.addAll(sent("DDATA", "D2", 101560, 3, alias(1, 560)));
        clock = 101761;
        out.addAll(sent("NBIRTH", "", 101519, 0, bdSeq(5)));
        answer(out, certificates, 101768);
        answer(out, certificates, 101766);
        clock = 101774;
        out.addAll(sent("DBIRTH", "D1", 101581, 4, aliased("D1A", 1, 581), aliased("D1B", 2, 582)));
        clock = 101778;
        out.addAll(sent("DDATA", "D1", 101606, 4, alias(1, 606)));
        answer(out, certificates, 101793);
        answer(out, certificates, 101783);
        clock = 101870;
        out.addAll(ndeath(1));
        clock = 101887;
        out.addAll(sent("DBIRTH", "D2", 101588, 2, aliased("D2A", 1, 588), aliased("D2B", 2, 589)));
        clock = 101900;
        out.addAll(sent("NDATA", "", 101508, 14, rpm(508)));
        clock = 101900;
        out.addAll(sent("NDATA", "", 101518, 17, rpm(518)));
        clock = 101900;
        out.addAll(sent("NDATA", "", 101538, 2, rpm(538)));
        clock = 101932;
        out.addAll(sent("NBIRTH", "", 101583, 0, bdSeq(6)));
        clock = 101935;
        out.addAll(sent("DBIRTH", "D1", 101584, 1, aliased("D1A", 1, 584), aliased("D1B", 2, 585)));
        clock = 101985;
        out.addAll(sent("NDATA", "", 101590, 3, rpm(590)));
        quiet(out, null);
        core.drainCertificateRequests();
        int asked = 0;
        for (int i = 0; i < 30; i++) {   // no certificate comes any more
            clock += 3000;
            out.addAll(sent("DDATA", "D1", clock, (5 + i) & 0xFF, alias(1, i)));
            out.addAll(core.tick());
            asked += core.drainCertificateRequests().size();
        }
        assertTrue(asked <= 3, "asked " + asked + " times");
    }

    /** A DBIRTH that waits for its place names nothing that was sent before it: no value may show its names, not even for a moment. */
    @Test void aDbirthThatWaitsForItsPlaceDoesNotNameTheDataBeforeIt() throws Exception {
        for (long millis : new long[]{0, 1, 3, 5, 6}) {
            timedCore();
            sent("NBIRTH", "", 1000, 0, bdSeq(0));
            clock = 1;
            sent("DBIRTH", "D1", 2000, 1, aliased("Old", 7, 10));
            clock = 2;
            sent("DBIRTH", "D1", 2000 + millis, 4, aliased("New", 7, 40));
            clock = 3;
            List<Publication> out = sent("DDATA", "D1", 2000 + millis, 2, alias(7, 20));
            assertEquals("LIVE 20", shown(out, "Old"), "stamped " + millis);
            assertTrue(none(out, "uns/v1/G1/E1/D1/New"), "stamped " + millis);
        }
    }

    /** The clock of the edge is set back within a session, but not to before its NBIRTH: the values go on. */
    @Test void aClockSetBackToAfterTheNbirthDoesNotStopTheValues() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        clock = 1;
        sent("DBIRTH", "D1", 20_000, 1, aliased("Old", 7, 10));
        clock = 2;
        sent("DDATA", "D1", 20_001, 2, alias(7, 20));
        for (int q = 3; q <= 11; q++) {
            clock += 600;
            List<Publication> out = new java.util.ArrayList<>(sent("DDATA", "D1", 1100 + 600L * (q - 3), q, alias(7, q)));
            out.addAll(core.tick());
            assertEquals("LIVE " + q, shown(out, "Old"));
        }
    }

    /** Set back by less than messages may be late, it cannot be told from one that was sent before the birth: STALE, until a later one tells. */
    @Test void aClockSetBackByLittleBehindADbirthMakesTheValuesStale() throws Exception {
        timedCore();
        sent("NBIRTH", "", 1000, 0, bdSeq(0));
        clock = 1;
        sent("DBIRTH", "D1", 20_000, 1, aliased("Old", 7, 10));
        clock = 600;
        List<Publication> out = sent("DDATA", "D1", 19_700, 2, alias(7, 20));
        assertEquals("STALE 10", shown(out, "Old"));
        clock = 1200;
        out = new java.util.ArrayList<>(sent("DDATA", "D1", 20_300, 3, alias(7, 30)));
        out.addAll(core.tick());
        assertEquals("LIVE 30", shown(out, "Old"));
    }

    /** The certificate is asked for once more however often, or seldom, the device reports. */
    @Test void aDeviceThatWaitsForItsNamesAsksOnceMoreHoweverOftenItReports() throws Exception {
        for (int every : new int[]{10, 20, 100, 3000, 0}) {
            timedCore();
            sent("NBIRTH", "", 1000, 0, bdSeq(0));
            sent("DBIRTH", "D1", 2000, 1, aliased("Old", 7, 10));
            certified("DBIRTH", "D1", 2000, 1, aliased("Old", 7, 10));
            clock = 2;
            sent("DDATA", "D1", 2100, 3, alias(7, 1));
            clock = 603;
            core.tick();
            core.drainCertificateRequests();
            int asked = 0;
            for (long end = clock + 30_000, i = 0; clock < end; i++) {
                clock += every == 0 ? 10 : every;
                if (every > 0) sent("DDATA", "D1", 2100 + clock, (int) (4 + i) & 0xFF, alias(7, i));
                core.tick();
                if (!core.drainCertificateRequests().isEmpty()) asked++;
            }
            assertEquals(1, asked, "every " + every);
        }
    }

    /** Born again within a few milliseconds: the DDATA sent just before the DBIRTH, and overtaken by it, keeps the names of its own birth. */
    @Test void aDdataOvertakenByTheNextDbirthKeepsItsNames() throws Exception {
        for (long millis : new long[]{0, 1, 3}) {
            timedCore();
            sent("NBIRTH", "", 1000, 0, bdSeq(0));
            sent("DBIRTH", "D1", 1002, 1, aliased("P", 1, 10), aliased("T", 2, 11));
            sent("DDATA", "D1", 1003, 2, alias(1, 12));
            sent("NDATA", "", 1004, 3, rpm(1));
            clock = 6;
            List<Publication> out = new java.util.ArrayList<>(sent("DBIRTH", "D1", 1006 + millis, 5, aliased("T", 1, 21), aliased("P", 2, 22)));
            clock = 9;
            out.addAll(sent("DDATA", "D1", 1006, 4, alias(1, 13)));
            for (Publication p : out) assertTrue(!p.topic().endsWith("/T") || !p.json().contains("\"value\":13"), p.topic() + " " + p.json());
            assertEquals("LIVE 21", shown(out, "T"), "stamped " + millis);
        }
    }

    /** The clock is set back after the device was born again: its values go on, however far it was set back. */
    @Test void aClockSetBackBehindARebirthDoesNotStopTheValues() throws Exception {
        for (long back : new long[]{3_000, 30_000, 3_600_000}) {
            timedCore();
            sent("NBIRTH", "", 1000, 0, bdSeq(0));
            sent("DBIRTH", "D1", 1001, 1, aliased("X", 7, 1));
            clock = 7_200_000;
            sent("DBIRTH", "D1", 7_201_000, 2, aliased("X", 7, 2));
            for (int q = 3; q < 40; q++) {
                clock += 1000;
                List<Publication> out = new java.util.ArrayList<>(sent("DDATA", "D1", 1000 + clock - back, q, alias(7, 100 + q)));
                out.addAll(core.tick());
                assertEquals("LIVE " + (100 + q), shown(out, "X"), "set back by " + back);
            }
        }
    }
}
