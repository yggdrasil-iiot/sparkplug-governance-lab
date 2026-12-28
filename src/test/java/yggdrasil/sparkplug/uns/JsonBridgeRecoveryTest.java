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
        assertEquals("E1@9000", last(ndata(1, rpm(1)), RPM).get("generation").asText());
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
        List<Publication> out = at("NDATA", 8000, 2L, rpm(99));
        assertEquals("STALE 1", last(out, RPM).get("state").asText() + " " + last(out, RPM).get("value"));   // or the clock was set back: not followed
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
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        at("NDATA", 5000, 1L, rpm(1));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        assertEquals("LIVE", last(at("NDATA", 5001, 2L, rpm(2)), RPM).get("state").asText());
    }

    @Test void reconnect_aClockSetBackAfterAnUnseenNbirthOnlyDelaysTheValues() throws Exception {
        timedCore();
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        assertEquals("LIVE", last(at("NDATA", 9001, 1L, rpm(1)), RPM).get("state").asText());
        assertEquals("STALE", last(at("NDATA", 5000, 2L, rpm(2)), RPM).get("state").asText());
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS - 1;
        assertTrue(none(at("NDATA", 5000, 2L, rpm(2)), RPM));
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
        assertTrue(core.tick().stream().noneMatch(p -> p.json().contains("LIVE")));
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
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(9000));
        at("DBIRTH", 9001, 1L, aliasedTemp(1.0));
        core.reconnected();
        core.onMessage(CERT_NBIRTH, nbirthPayload(9000));
        core.onMessage(CERT_D1, wire(9001, 1L, aliasedTemp(1.0)));
        for (long s = 2; s < 5; s++) assertEquals((double) s, last(at("DDATA", 5000 + s, s, aliasOnly(s)), D1_TEMP).get("value").asDouble());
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
        deviceSessionThenReconnect();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        at("DBIRTH", 5001, 3L, aliasedOld());
        at("DDEATH", 5002, 4L);
        core.onMessage(CERT_D1, wire(5001, 3L, aliasedOld()));
        core.onMessage(CERT_D1, wire(5003, 5L, aliasedTemp(1.0)));   // its live DBIRTH is lost
        at("NDATA", 5004, 5L, rpm(5));
        assertEquals(6.0, last(at("DDATA", 5005, 6L, aliasOnly(6.0)), D1_TEMP).get("value").asDouble());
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
        at("NDATA", 5001, 201L, rpm(1));
        clock += JsonBridgeCore.CLOCK_CHANGE_MILLIS;
        at("NDATA", 5002, 202L, rpm(1));
        assertEquals(3.0, last(at("DDATA", 9003, 203L, aliasOnly(3.0)), D1_TEMP).get("value").asDouble());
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
        core.onMessage(CERT_D1, wire(5001, 28L, aliasedTemp(1.0)));
        List<Publication> out = at("DDATA", 5003, 30L, aliasOnly(30.0));
        assertEquals("STALE NOT_IN_BIRTH", last(out, D1_OLD).get("state").asText() + " " + last(out, D1_OLD).get("staleReason").asText());
        assertEquals("30.0 LIVE", last(out, D1_TEMP).get("value").asDouble() + " " + last(out, D1_TEMP).get("state").asText());
        assertTrue(none(at("DBIRTH", 5001, 28L, aliasedTemp(1.0)), D1_TEMP));   // still LIVE
    }

    @Test void reconnect_aCertificateThatSwapsTheNamesWithdrawsTheValues() throws Exception {
        deviceSessionThenReconnect();
        core.onMessage(CERT_NBIRTH, nbirthPayload(1000));
        core.onMessage(CERT_D1, wire(1100, 1L, named("Old", 7), named("Temp", 8)));
        at("DDATA", 5002, 29L, aliasOnly(29.0));
        core.onMessage(CERT_D1, wire(5001, 28L, named("Temp", 7), named("Old", 8)));
        List<Publication> out = at("DDATA", 5003, 30L, aliasOnly(30.0));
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
            core = new JsonBridgeCore("G1");
            core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirthPayload(10_000));
            at("DBIRTH", 10_001, 1L, aliasedOld());
            at("DDEATH", 2_400_000, 2L);
            core.reconnected();
            if (held) at("DBIRTH", 1_200_500, 3L, aliasedOld());
            core.onMessage(CERT_NBIRTH, nbirthPayload(10_000));
            if (!held) at("DBIRTH", 1_200_500, 3L, aliasedOld());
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
}
