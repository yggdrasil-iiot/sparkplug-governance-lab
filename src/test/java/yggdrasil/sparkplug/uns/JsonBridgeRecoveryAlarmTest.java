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
 * The alarm of docs/uns-json-bridge-contract.md §5 ("not recovered in time: raise the alarm level"): while an edge
 * waits for its certificate NBIRTH, {@code _status.recovery} says since when, and {@code tick()} reports it overdue
 * once {@code recoveryMillis} has passed; the field goes when the edge recovers. Manual clock; every payload goes
 * through the Tahu encoder and decoder.
 */
class JsonBridgeRecoveryAlarmTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String STATUS = "uns/v1/G1/E1/_status/state";
    private static final String CERT_NBIRTH = "$sparkplug/certificates/spBv1.0/G1/NBIRTH/E1";
    private static final long RECOVERY = 1_000;

    private final long[] now = {0};
    private final JsonBridgeCore core = new JsonBridgeCore("G1", () -> now[0], 16, 500, 60_000, RECOVERY, Map.of());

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

    private static SparkplugBPayload nbirth(long timestamp) throws Exception {
        return wire(timestamp, 0L, new MetricBuilder("bdSeq", MetricDataType.Int64, 0L).timestamp(null).createMetric());
    }

    private List<Publication> ndata(long seq, int value) throws Exception {
        return core.onMessage("spBv1.0/G1/NDATA/E1", wire(5000, seq, rpm(value)));
    }

    private void liveSessionUpToSeq(int last) throws Exception {
        core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirth(1000));
        for (int s = 1; s <= last; s++) ndata(s, s);
    }

    private static JsonNode status(List<Publication> ps) throws Exception {
        JsonNode hit = null;
        for (Publication p : ps) if (p.topic().equals(STATUS)) hit = JSON.readTree(p.json());
        return hit;
    }

    private static Map<String, String> retainedOutput() {
        return retainedOutput("true");
    }

    /** @param online the retained {@code _status.online}: true, false (NDEATH before the restart) or null */
    private static Map<String, String> retainedOutput(String online) {
        Map<String, String> r = new LinkedHashMap<>();
        r.put("uns/v1/G1/E1/_node/Rpm", "{\"v\":1,\"value\":40,\"datatype\":\"Int32\",\"state\":\"LIVE\",\"generation\":\"E1@1000\",\"seq\":40}");
        r.put(STATUS, "{\"v\":1,\"profile\":\"generic\",\"online\":" + online + ",\"ready\":false,\"generation\":\"E1@1000\",\"bdSeq\":0,"
                + "\"definition\":{\"allowed\":[],\"result\":\"MISSING\"},\"counters\":{\"seqGaps\":0,\"rejectedSamples\":0,\"notInBirth\":0}}");
        return r;
    }

    @Test void liveSession_hasNoRecoveryField_andTickReportsNothing() throws Exception {
        assertFalse(status(core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirth(1000))).has("recovery"));
        for (int s = 1; s <= 3; s++) ndata(s, s);
        now[0] = 10 * RECOVERY;
        assertNull(status(core.tick()));
    }

    @Test void seqReset_reportsTheRecovery_thenOverdueOnceAfterRecoveryMillis_thenClearsOnTheCertificate() throws Exception {
        liveSessionUpToSeq(40);
        now[0] = 200;
        JsonNode st = status(ndata(0, 999));
        assertEquals(200, st.get("recovery").get("since").asLong());
        assertFalse(st.get("recovery").get("overdue").asBoolean());

        now[0] = 200 + RECOVERY - 1;
        assertNull(status(core.tick()), "not overdue yet");
        now[0] = 200 + RECOVERY;
        JsonNode overdue = status(core.tick());
        assertTrue(overdue.get("recovery").get("overdue").asBoolean());
        assertEquals(200, overdue.get("recovery").get("since").asLong(), "since stays the start of the recovery");
        assertFalse(overdue.get("ready").asBoolean());
        now[0] += 5 * RECOVERY;
        assertNull(status(core.tick()), "reported once");

        JsonNode recovered = status(core.onMessage(CERT_NBIRTH, nbirth(1000)));
        assertFalse(recovered.has("recovery"), "the certificate NBIRTH ends the recovery and the alarm");
        now[0] += 5 * RECOVERY;
        assertNull(status(core.tick()));
    }

    @Test void restart_withoutCertificate_isOverdue_andALiveNbirthClearsIt() throws Exception {
        now[0] = 50;
        JsonNode st = status(core.restore(retainedOutput()));
        assertEquals(50, st.get("recovery").get("since").asLong());
        now[0] = 50 + RECOVERY;
        assertTrue(status(core.tick()).get("recovery").get("overdue").asBoolean());
        JsonNode live = status(core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirth(4000)));
        assertFalse(live.has("recovery"));
        assertTrue(live.get("ready").asBoolean());
    }

    @Test void reconnect_certificateInTime_neverOverdue() throws Exception {
        liveSessionUpToSeq(5);
        now[0] = 300;
        assertEquals(300, status(core.reconnected()).get("recovery").get("since").asLong());
        now[0] = 300 + RECOVERY / 2;
        assertFalse(status(core.onMessage(CERT_NBIRTH, nbirth(1000))).has("recovery"));
        now[0] = 300 + 5 * RECOVERY;
        assertNull(status(core.tick()));
    }

    @Test void ndeath_whileRecovering_endsTheRecovery() throws Exception {
        liveSessionUpToSeq(40);
        ndata(0, 999);
        JsonNode dead = status(core.onMessage("spBv1.0/G1/NDEATH/E1", nbirth(1000)));
        assertFalse(dead.get("online").asBoolean());
        assertFalse(dead.has("recovery"), "the edge is known to be offline: nothing left to recover");
        now[0] = 5 * RECOVERY;
        assertNull(status(core.tick()));
    }

    @Test void restart_ofAnEdgeAlreadyOffline_startsNoRecovery_andALiveNbirthStillWorks() throws Exception {
        JsonNode st = status(core.restore(retainedOutput("false")));
        assertTrue(st.get("online").isNull(), "online unconfirmed after a restart, as before");
        assertFalse(st.has("recovery"), "the edge sent NDEATH before the restart: nothing to wait for");
        now[0] = 5 * RECOVERY;
        assertNull(status(core.tick()), "no alarm for an edge that stays offline");
        JsonNode live = status(core.onMessage("spBv1.0/G1/NBIRTH/E1", nbirth(4000)));
        assertTrue(live.get("ready").asBoolean());
        assertFalse(live.has("recovery"));
    }

    @Test void restart_ofAnEdgeWhoseOnlineWasUnconfirmed_stillRecovers() throws Exception {
        now[0] = 70;
        assertEquals(70, status(core.restore(retainedOutput("null"))).get("recovery").get("since").asLong(),
                "online null means the bridge did not know: it waits as for a live edge");
    }

    @Test void reconnect_afterNdeath_startsNoRecovery() throws Exception {
        liveSessionUpToSeq(5);
        core.onMessage("spBv1.0/G1/NDEATH/E1", nbirth(1000));
        assertFalse(status(core.reconnected()).has("recovery"));
        now[0] = 5 * RECOVERY;
        assertNull(status(core.tick()));
    }

    @Test void offlineEdge_staysOfflineThroughACertificate_untilLiveDataArrives() throws Exception {
        core.restore(retainedOutput("false"));
        core.onMessage(CERT_NBIRTH, nbirth(1000));   // certificates outlive NDEATH: not proof of life
        assertFalse(status(core.reconnected()).has("recovery"), "still offline as far as the bridge knows");
        core.onMessage(CERT_NBIRTH, nbirth(1000));
        ndata(41, 41);                                // live DATA: the edge is back
        now[0] = 900;
        assertEquals(900, status(core.reconnected()).get("recovery").get("since").asLong(), "a live edge recovers again");
    }

    @Test void recoveryMillis_mustBePositive() {
        assertThrows(IllegalArgumentException.class, () -> new JsonBridgeCore("G1", () -> 0, 16, 500, 60_000, 0, Map.of()));
    }
}
