package yggdrasil.sparkplug.uns;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Date;
import java.util.List;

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
 * seq ordering of the bridge core: scenarios 7 and 8 of docs/uns-json-bridge-contract.md §8 and the reorder
 * window rules of §10. A manual clock drives the window; every payload goes through the Tahu encoder and decoder.
 */
class JsonBridgeSeqTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String RPM = "uns/v1/G1/E1/_node/Rpm";
    private static final String TEMP = "uns/v1/G1/E1/_node/Temp";
    private static final String STATUS = "uns/v1/G1/E1/_status/state";

    private final long[] now = {0};
    private JsonBridgeCore core = new JsonBridgeCore("G1", () -> now[0], 16, 500);

    private static SparkplugBPayload wire(Long seq, Metric... metrics) throws Exception {
        SparkplugBPayloadBuilder b = new SparkplugBPayloadBuilder().setTimestamp(new Date(1000));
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

    private List<Publication> nbirth() throws Exception {
        return core.onMessage("spBv1.0/G1/NBIRTH/E1",
                wire(0L, new MetricBuilder("bdSeq", MetricDataType.Int64, 0L).timestamp(null).createMetric()));
    }

    private List<Publication> ndata(long seq, Metric... metrics) throws Exception {
        return core.onMessage("spBv1.0/G1/NDATA/E1", wire(seq, metrics));
    }

    private static JsonNode last(List<Publication> ps, String topic) throws Exception {
        Publication hit = null;
        for (Publication p : ps) if (p.topic().equals(topic)) hit = p;
        assertNotNull(hit, "no publication on " + topic + " in " + ps);
        return JSON.readTree(hit.json());
    }

    private static List<Integer> rpmValues(List<Publication> ps) throws Exception {
        List<Integer> out = new java.util.ArrayList<>();
        for (Publication p : ps) if (p.topic().equals(RPM)) out.add(JSON.readTree(p.json()).get("value").asInt());
        return out;
    }

    // ---- scenario 8: duplicates, reordering, wrap ---------------------------------------------

    @Test void scenario8_duplicate_isDropped() throws Exception {
        nbirth();
        assertFalse(ndata(1, rpm(10)).isEmpty());
        assertTrue(ndata(1, rpm(99)).isEmpty(), "same seq again is a duplicate");
    }

    @Test void scenario8_outOfOrderInsideWindow_isPublishedInSeqOrder() throws Exception {
        nbirth();
        assertTrue(ndata(2, rpm(20)).isEmpty(), "ahead of the expected seq: waits");
        List<Publication> out = ndata(1, rpm(10));
        assertEquals(List.of(10, 20), rpmValues(out));
        JsonNode n = last(out, RPM);
        assertEquals("LIVE", n.get("state").asText());
        assertEquals(2, n.get("seq").asInt());
        assertTrue(out.stream().noneMatch(p -> p.topic().equals(STATUS)), "no gap, so _status is unchanged");
    }

    @Test void scenario8_wrapFrom255To0_continuesWithoutAGap() throws Exception {
        nbirth();
        for (int s = 1; s <= 254; s++) assertFalse(ndata(s, rpm(s)).isEmpty(), "seq " + s);
        assertTrue(ndata(0, rpm(1000)).isEmpty(), "0 after 254 is ahead (255 is missing): waits");
        assertEquals(List.of(255, 1000), rpmValues(ndata(255, rpm(255))));
        assertEquals(List.of(1), rpmValues(ndata(1, rpm(1))));
    }

    // ---- scenario 7: gap ----------------------------------------------------------------------

    @Test void scenario7_gapStillOpenWhenTheWindowEnds_marksValuesStale_thenSamplesBringThemBack() throws Exception {
        nbirth();
        ndata(1, rpm(10), temp(20.0));
        assertTrue(ndata(3, rpm(30)).isEmpty(), "seq 2 is missing: waits");
        now[0] = 499;
        assertTrue(core.tick().isEmpty(), "window not over yet");
        now[0] = 500;
        List<Publication> out = core.tick();

        assertEquals(STATUS, out.get(0).topic(), "_status goes first");
        assertEquals(1, JSON.readTree(out.get(0).json()).get("counters").get("seqGaps").asInt());
        JsonNode t = last(out, TEMP);
        assertEquals("STALE", t.get("state").asText());
        assertEquals("SEQ_GAP", t.get("staleReason").asText());
        assertEquals(20.0, t.get("value").asDouble());
        assertFalse(t.has("seq"));
        JsonNode r = last(out, RPM);
        assertEquals("LIVE", r.get("state").asText(), "the waiting message (seq 3) carried Rpm");
        assertEquals(30, r.get("value").asInt());

        JsonNode back = last(ndata(4, temp(21.0)), TEMP);
        assertEquals("LIVE", back.get("state").asText(), "next cycle brings Temp back");
        assertFalse(back.has("staleReason"));
    }

    @Test void scenario7_tooManyMessagesWaiting_declaresTheGapWithoutWaitingForTime() throws Exception {
        core = new JsonBridgeCore("G1", () -> now[0], 2, 500);
        nbirth();
        ndata(1, rpm(10));
        assertTrue(ndata(3, rpm(30)).isEmpty());
        assertTrue(ndata(4, rpm(40)).isEmpty());
        List<Publication> out = ndata(5, rpm(50));
        assertEquals(STATUS, out.get(0).topic());
        assertEquals(List.of(10, 30, 40, 50), rpmValues(out));
    }

    @Test void messageArrivingAfterItsGapWasDeclared_isDropped() throws Exception {
        nbirth();
        ndata(1, rpm(10));
        ndata(3, rpm(30));
        now[0] = 500;
        core.tick();
        assertTrue(ndata(2, rpm(20)).isEmpty(), "would overwrite seq 3 with an older value");
    }

    @Test void gapDoesNotHideAnEarlierDdeath() throws Exception {
        nbirth();
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(1L, temp(5.0)));
        core.onMessage("spBv1.0/G1/DDEATH/E1/D1", wire(2L));
        ndata(4, rpm(40));
        now[0] = 500;
        List<Publication> out = core.tick();
        assertTrue(out.stream().noneMatch(p -> p.topic().equals("uns/v1/G1/E1/D1/Temp")),
                "already STALE (DDEATH): not republished as SEQ_GAP");
    }

    @Test void dataForADeadDevice_stillUsesUpItsSeq() throws Exception {
        nbirth();
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(1L, temp(5.0)));
        core.onMessage("spBv1.0/G1/DDEATH/E1/D1", wire(2L));
        assertTrue(core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(3L, temp(6.0))).isEmpty(), "rejected: device is dead");
        List<Publication> out = ndata(4, rpm(40));
        assertEquals(List.of(40), rpmValues(out), "seq 4 follows the rejected seq 3: no gap");
    }

    @Test void ndeath_discardsMessagesStillWaiting() throws Exception {
        nbirth();
        ndata(1, rpm(10));
        ndata(3, rpm(30));
        core.onMessage("spBv1.0/G1/NDEATH/E1", wire(null, new MetricBuilder("bdSeq", MetricDataType.Int64, 0L).timestamp(null).createMetric()));
        now[0] = 500;
        assertTrue(core.tick().isEmpty());
    }

    @Test void newNbirth_restartsTheExpectedSeq() throws Exception {
        nbirth();
        for (int s = 1; s <= 5; s++) ndata(s, rpm(s));
        nbirth();
        assertEquals(List.of(100), rpmValues(ndata(1, rpm(100))));
    }

    @Test void messageWithoutSeq_isAppliedAsItArrives() throws Exception {
        nbirth();
        List<Publication> out = core.onMessage("spBv1.0/G1/NDATA/E1", wire(null, rpm(7)));
        assertEquals(List.of(7), rpmValues(out));
        assertFalse(last(out, RPM).has("seq"));
    }

    @Test void windowSizeOutsideTheSeqHalfRange_isRefused() {
        assertThrows(IllegalArgumentException.class, () -> new JsonBridgeCore("G1", () -> 0, 128, 500));
        assertThrows(IllegalArgumentException.class, () -> new JsonBridgeCore("G1", () -> 0, 0, 500));
    }
}
