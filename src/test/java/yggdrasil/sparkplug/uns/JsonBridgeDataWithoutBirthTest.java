package yggdrasil.sparkplug.uns;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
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
 * DATA without an accepted birth (docs/uns-json-bridge-contract.md §5 rejects it): the bridge still rejects it, and
 * outside a recovery counts it in {@code _status.counters.dataWithoutBirth}, republishing {@code _status} at most once
 * per {@link JsonBridgeCore#STATUS_INTERVAL_MILLIS}. Manual clock; every payload goes through the Tahu encoder and
 * decoder.
 */
class JsonBridgeDataWithoutBirthTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String STATUS = "uns/v1/G1/E1/_status/state";
    private static final long INTERVAL = JsonBridgeCore.STATUS_INTERVAL_MILLIS;

    private final long[] now = {0};
    private final JsonBridgeCore core = new JsonBridgeCore("G1", () -> now[0], 16, 500, 60_000, 1_000, Map.of());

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

    private static Metric bdSeq() throws Exception {
        return new MetricBuilder("bdSeq", MetricDataType.Int64, 0L).timestamp(null).createMetric();
    }

    private List<Publication> nbirth(long timestamp) throws Exception {
        return core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(timestamp, 0L, bdSeq(), rpm(1)));
    }

    private List<Publication> ndeath() throws Exception {
        return core.onMessage("spBv1.0/G1/NDEATH/E1", wire(9000, null, bdSeq()));
    }

    private List<Publication> ndata(long seq, int value) throws Exception {
        return core.onMessage("spBv1.0/G1/NDATA/E1", wire(5000, seq, rpm(value)));
    }

    private static JsonNode status(List<Publication> ps) throws Exception {
        JsonNode hit = null;
        for (Publication p : ps) if (p.topic().equals(STATUS)) hit = JSON.readTree(p.json());
        return hit;
    }

    private static long count(JsonNode status) {
        return status.get("counters").get("dataWithoutBirth").asLong();
    }

    private static void noValues(List<Publication> ps) {
        assertTrue(ps.stream().allMatch(p -> p.topic().endsWith("/_status/state")), "no value published: " + ps);
    }

    @Test void liveSession_reportsZero() throws Exception {
        assertEquals(0, count(status(nbirth(1000))));
        assertNull(status(ndata(1, 2)));
    }

    @Test void afterNdeath_dataIsRejected_counted_andTheStatusIsRateLimited() throws Exception {
        nbirth(1000);
        now[0] = 10;
        ndeath();   // _status at 10

        now[0] = 20;
        List<Publication> first = ndata(1, 2);
        assertTrue(first.isEmpty(), "a _status went out 10 ms ago: deferred");
        now[0] = 10 + INTERVAL - 1;
        assertNull(status(core.tick()));
        now[0] = 10 + INTERVAL;
        JsonNode deferred = status(core.tick());
        assertEquals(1, count(deferred));
        assertFalse(deferred.get("online").asBoolean(), "still offline: DATA is no birth");
        assertFalse(deferred.get("ready").asBoolean());
        now[0] += 5 * INTERVAL;
        assertNull(status(core.tick()), "sent once");

        List<Publication> later = new ArrayList<>(ndata(2, 3));
        assertEquals(2, count(status(later)), "more than an interval since the last _status: now");
        now[0] += 100;
        later.addAll(ndata(3, 4));
        later.addAll(ndata(4, 5));
        noValues(later);
        now[0] += INTERVAL;
        assertEquals(4, count(status(core.tick())));
    }

    @Test void theNextBirth_keepsTheCounter_andDataFlowsAgain() throws Exception {
        nbirth(1000);
        now[0] = 10;
        ndeath();
        now[0] = 5000;
        ndata(1, 2);
        now[0] = 6000;
        JsonNode born = status(nbirth(4000));
        assertEquals(1, count(born), "a counter, kept like the others");
        assertTrue(born.get("online").asBoolean());
        List<Publication> live = ndata(1, 7);
        assertNull(status(live), "a live session counts nothing");
        assertEquals(1, live.size());
    }

    @Test void unknownEdge_getsAStatus_onlineUnconfirmed() throws Exception {
        List<Publication> out = ndata(5, 2);
        assertEquals(1, out.size());
        JsonNode st = status(out);
        assertTrue(st.get("online").isNull(), "no birth seen: online unknown");
        assertFalse(st.get("ready").asBoolean());
        assertEquals("generic", st.get("profile").asText());
        assertEquals(1, count(st));
        assertFalse(st.has("recovery"), "no recovery is started for it");
    }

    @Test void deviceAfterDdeath_isCounted_untilItsNextDbirth() throws Exception {
        nbirth(1000);
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(1001, 1L, rpm(1)));
        core.onMessage("spBv1.0/G1/DDEATH/E1/D1", wire(1002, 2L));
        now[0] = 5000;
        List<Publication> out = core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(1003, 3L, rpm(2)));
        noValues(out);
        assertEquals(1, count(status(out)));
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(1004, 4L, rpm(3)));
        List<Publication> back = core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(1005, 5L, rpm(4)));
        assertEquals(4, JSON.readTree(back.get(0).json()).get("value").asInt());
    }

    @Test void birthsAndDeathsWithoutABirth_areNotCounted() throws Exception {
        nbirth(1000);
        now[0] = 10;
        ndeath();
        now[0] = 5000;
        assertTrue(core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(1001, 1L, rpm(1))).isEmpty());
        assertTrue(core.onMessage("spBv1.0/G1/DDEATH/E1/D1", wire(1002, 2L)).isEmpty());
        assertEquals(0, count(status(nbirth(6000))));
    }

    @Test void whileRecovering_dataIsNotCounted_theRecoveryReportsItself() throws Exception {
        Map<String, String> retained = new LinkedHashMap<>();
        retained.put(STATUS, "{\"v\":1,\"profile\":\"generic\",\"online\":true,\"ready\":true,\"generation\":\"E1@1000\",\"bdSeq\":0,"
                + "\"definition\":{\"allowed\":[],\"result\":\"MISSING\"},\"counters\":{\"seqGaps\":0,\"rejectedSamples\":0,\"notInBirth\":0}}");
        assertTrue(status(core.restore(retained)).has("recovery"));
        now[0] = 5000;
        assertTrue(ndata(1, 2).isEmpty());
        assertEquals(0, count(status(core.onMessage("$sparkplug/certificates/spBv1.0/G1/NBIRTH/E1", wire(1000, 0L, bdSeq())))));

        nbirth(1000);   // a seq reset is a recovery too
        ndata(1, 2);
        ndata(0, 3);
        assertTrue(ndata(1, 4).isEmpty(), "waiting for the certificate");
    }

    @Test void restart_ofAnOfflineEdge_keepsTheCounter_andCountsMore() throws Exception {
        Map<String, String> retained = new LinkedHashMap<>();
        retained.put(STATUS, "{\"v\":1,\"profile\":\"generic\",\"online\":false,\"ready\":false,\"generation\":\"E1@1000\",\"bdSeq\":0,"
                + "\"definition\":{\"allowed\":[],\"result\":\"MISSING\"},\"counters\":{\"seqGaps\":0,\"rejectedSamples\":0,\"notInBirth\":0,\"dataWithoutBirth\":7}}");
        assertEquals(7, count(status(core.restore(retained))));
        now[0] = 5000;
        assertEquals(8, count(status(ndata(1, 2))));
    }
}
