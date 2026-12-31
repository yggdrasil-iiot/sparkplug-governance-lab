package yggdrasil.sparkplug.uns;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Date;
import java.util.List;

import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.Metric.MetricBuilder;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * A payload does not say which session sent it. When the stamps and seqs fit two histories with different current values,
 * no bridge can tell them apart. When one of the two is what came, in the order it came in, that one is taken: a session
 * that begins in order has its values, though the edge is quiet from then on.
 */
class JsonBridgeDoubtfulValueTest {

    private static final long REBIRTH = 101_000;

    private long now = 100_000;
    private final JsonBridgeCore core = new JsonBridgeCore("G1", () -> now, 16, 500);
    private String shown = "nothing";

    private void on(long arrives, String type, long stamp, long seq, String name, long value) throws Exception {
        until(arrives);
        Metric m = new MetricBuilder(name, MetricDataType.Int64, value).timestamp(null).createMetric();
        see(core.onMessage("spBv1.0/G1/" + type, new SparkplugBPayload(new Date(stamp), List.of(m), seq, null, null)));
    }

    private void until(long time) throws Exception {
        while (now < time) {
            now = Math.min(time, (now / 100 + 1) * 100);
            see(core.tick());
        }
    }

    private void see(List<Publication> out) throws Exception {
        for (Publication p : out) if (p.topic().endsWith("/Temp")) {
            JsonNode n = new ObjectMapper().readTree(p.json());
            shown = n.path("state").asText() + " " + n.path("value").asText();
        }
    }

    /**
     * The DDATA with 20 is stamped in the ms of the NBIRTH and came before it. Either it was the last one of the session
     * before, and 30 of the DBIRTH is current; or it is the first one of the new session, overtook its births, and 20 is.
     */
    private void eitherHistory() throws Exception {
        on(100_005, "NBIRTH/E1", 100_000, 0, "bdSeq", 0);
        on(100_006, "DBIRTH/E1/D1", 100_001, 1, "Temp", 10);
        on(REBIRTH + 5, "DDATA/E1/D1", REBIRTH, 2, "Temp", 20);
        on(REBIRTH + 105, "NBIRTH/E1", REBIRTH, 0, "bdSeq", 0);
        on(REBIRTH + 106, "DBIRTH/E1/D1", REBIRTH, 1, "Temp", 30);
    }

    @Test void theHistoryInTheOrderOfArrivalIsTaken() throws Exception {
        eitherHistory();
        until(REBIRTH + 106 + 1100);
        assertEquals("LIVE 30", shown);
        until(REBIRTH + 60_000);
        assertEquals("LIVE 30", shown);
    }

    /**
     * Every message comes in the order of the seqs, but the DBIRTH with seq 2 is stamped 1 ms before the one with seq 1, and
     * the session before had seq 2 still to come. It is of this session: else it would be stamped 3 ms too late.
     */
    @Test void aDbirthStampedJustBeforeTheOneAheadOfItIsApplied() throws Exception {
        on(100_005, "NBIRTH/E1", 100_000, 0, "bdSeq", 0);
        on(100_006, "DBIRTH/E1/D1", 100_003, 1, "Temp", 10);
        on(REBIRTH + 5, "NBIRTH/E1", REBIRTH, 0, "bdSeq", 0);
        on(REBIRTH + 8, "DBIRTH/E1/D2", REBIRTH + 4, 1, "Other", 20);
        on(REBIRTH + 8, "DBIRTH/E1/D1", REBIRTH + 3, 2, "Temp", 30);
        until(REBIRTH + 700);
        assertEquals("LIVE 30", shown);
        on(REBIRTH + 1005, "DDATA/E1/D1", REBIRTH + 1000, 3, "Temp", 40);
        assertEquals("LIVE 40", shown);
    }

    @Test void theNextMessageTellsInBothHistories() throws Exception {
        eitherHistory();
        on(REBIRTH + 1005, "DDATA/E1/D1", REBIRTH + 1000, 2, "Temp", 40);   // seq 2 was still to come: the first history
        assertEquals("LIVE 40", shown);

        JsonBridgeDoubtfulValueTest second = new JsonBridgeDoubtfulValueTest();
        second.eitherHistory();
        second.on(REBIRTH + 1005, "DDATA/E1/D1", REBIRTH + 1000, 3, "Temp", 40);
        second.until(REBIRTH + 1005 + 600);
        assertEquals("LIVE 40", second.shown);
    }
}
