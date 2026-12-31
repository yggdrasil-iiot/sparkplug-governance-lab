package yggdrasil.sparkplug.uns;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.eclipse.tahu.message.SparkplugBPayloadDecoder;
import org.eclipse.tahu.message.SparkplugBPayloadEncoder;
import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.Metric.MetricBuilder;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * An edge that reports on change may send nothing for hours after a restart. What is shown one second after its last message
 * must be right without another one: every value of the session LIVE, none of a session before.
 */
class JsonBridgeQuietEdgeTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String CERTIFICATE = JsonBridgeCore.CERTIFICATES + "spBv1.0/G1/";

    private long now;
    private JsonBridgeCore core;
    private final Map<String, String> shown = new HashMap<>();
    private final List<String> wentLive = new ArrayList<>();
    private boolean certificates;

    private void start(boolean certificates) {
        this.certificates = certificates;
        now = 0;
        core = new JsonBridgeCore("G1", () -> now, 16, 500);
        shown.clear();
        wentLive.clear();
    }

    private void see(List<Publication> out) throws Exception {
        for (Publication p : out) {
            if (p.topic().contains("/_status/") || p.json() == null) continue;
            JsonNode n = JSON.readTree(p.json());
            String topic = p.topic().substring("uns/v1/G1/E1/".length()), value = n.path("state").asText() + " " + n.path("value").asText();
            shown.put(topic, value);
            if (value.startsWith("LIVE")) wentLive.add(topic + " " + n.path("value").asText());
        }
    }

    private void quiet(long millis) throws Exception {
        for (long end = now + millis; now < end; ) {
            now += 100;
            see(core.tick());
        }
    }

    private static Metric metric(String name, long value) throws Exception {
        return new MetricBuilder(name, MetricDataType.Int64, value).timestamp(null).createMetric();
    }

    private static Metric aliased(String name, long alias, long value) throws Exception {
        MetricBuilder b = name == null ? new MetricBuilder(alias, MetricDataType.Int64, value) : new MetricBuilder(name, MetricDataType.Int64, value).alias(alias);
        return b.timestamp(null).createMetric();
    }

    private static SparkplugBPayload payload(long stamp, long seq, Metric... metrics) {
        return new SparkplugBPayload(new Date(stamp), Arrays.asList(metrics), seq & 0xFF, null, null);
    }

    private void live(String type, String device, SparkplugBPayload p) throws Exception {
        String topic = type + "/E1" + (device.isEmpty() ? "" : "/" + device);
        if (certificates && type.endsWith("BIRTH")) see(core.onMessage(CERTIFICATE + topic, p));
        see(core.onMessage("spBv1.0/G1/" + topic, p));
    }

    private long stale() {
        return shown.values().stream().filter(v -> v.startsWith("STALE")).count();
    }

    /** Everything comes as it was sent. All births carry one stamp, as from an edge that takes the time once. */
    @Test void everyDeviceIsLiveAfterItsBirthThoughNothingFollows() throws Exception {
        for (boolean withCertificates : new boolean[] {true, false}) for (int before : new int[] {0, 2, 20, 200, 254}) for (int devices : new int[] {1, 2, 10, 16, 97, 255, 256, 257, 260, 300, 500}) {
            start(withCertificates);
            live("NBIRTH", "", payload(1000, 0, metric("bdSeq", 0), metric("Rpm", 1)));
            for (int q = 1; q < before; q++) live("NDATA", "", payload(1000 + q, q, metric("Rpm", q)));
            quiet(2000);
            now = 100_000;
            live("NBIRTH", "", payload(100_000, 0, metric("bdSeq", 1), metric("Rpm", 7)));
            for (int d = 1; d <= devices; d++) live("DBIRTH", "D" + d, payload(100_000, d, metric("X", 1000 + d)));
            quiet(1100);
            String which = "certificates " + withCertificates + ", before " + before + ", devices " + devices;
            assertEquals(0, stale(), which);
            assertEquals("LIVE 7", shown.get("_node/Rpm"), which);
            for (int d = 1; d <= devices; d++) assertEquals("LIVE " + (1000 + d), shown.get("D" + d + "/X"), which);
            for (int i = 1; i <= 3; i++) {   // and stays so while others report
                live("NDATA", "", payload(105_000 + i * 1000, devices + i, metric("Rpm", 7 + i)));
                quiet(1000);
                assertEquals(0, stale(), which + ", after " + i);
            }
        }
    }

    /** Two sessions with one stamp, as from an edge with a coarse clock: the topics keep their order, so the second one holds. */
    @Test void ofTwoSessionsWithOneStampTheLastOneHolds() throws Exception {
        for (boolean withCertificates : new boolean[] {true, false}) for (boolean death : new boolean[] {true, false}) for (boolean lost : new boolean[] {true, false}) for (int before : new int[] {2, 20, 254}) for (int devices : new int[] {1, 2, 10, 97, 300}) {
            start(withCertificates);
            live("NBIRTH", "", payload(1000, 0, metric("bdSeq", 0)));
            live("DBIRTH", "D1", payload(1000, 1, metric("X", 1)));
            for (int q = 2; q <= before; q++) live("DDATA", "D1", payload(1000 + q, q, metric("X", q)));
            now = 100_000;
            for (int session = 1; session <= 2; session++) {
                if (session == 2 && death) see(core.onMessage("spBv1.0/G1/NDEATH/E1", new SparkplugBPayload(new Date(100_000), Arrays.asList(metric("bdSeq", 1)), null, null, null)));
                if (session == 1 || !lost) live("NBIRTH", "", payload(100_000, 0, metric("bdSeq", session)));
                for (int d = 1; d <= devices; d++) live("DBIRTH", "D" + d, payload(100_000, d, metric("X", session * 1000 + d)));
            }
            quiet(1100);
            String which = "certificates " + withCertificates + ", NDEATH " + death + ", second NBIRTH lost " + lost + ", before " + before + ", devices " + devices;
            for (int d = 1; d <= devices; d++) {
                if (lost) assertEquals(false, ("LIVE " + (1000 + d)).equals(shown.get("D" + d + "/X")), which);
                else assertEquals("LIVE " + (2000 + d), shown.get("D" + d + "/X"), which);
            }
        }
    }

    /** Any run of sessions, all in the order it was sent: whenever the edge is quiet for a second the topics show what it sent last, and nothing else as LIVE. */
    @Test void whatIsShownIsRightWheneverTheEdgeIsQuiet() throws Exception {
        for (int seed = 0; seed < 1000; seed++) {
            java.util.Random random = new java.util.Random(seed);
            start(random.nextBoolean());
            now = 1000;
            StringBuilder log = new StringBuilder("seed " + seed + (certificates ? " with" : " without") + " certificates");
            long value = 0;
            int bdSeq = 0, most = random.nextInt(10) == 0 ? 300 : 5;
            for (int session = 0; session < 4; session++) {
                Map<String, Long> right = new HashMap<>();
                long stamp = now;
                boolean oneStamp = random.nextBoolean();   // for all births
                int q = 0;
                live("NBIRTH", "", payload(stamp, q++, metric("bdSeq", bdSeq), metric("Rpm", ++value)));
                right.put("_node/Rpm", value);
                int devices = random.nextInt(most + 1);
                List<String> alive = new ArrayList<>();
                for (int d = 1; d <= devices; d++) {
                    if (random.nextInt(4) == 0) continue;   // not born again
                    if (!oneStamp) now += random.nextInt(3);
                    live("DBIRTH", "D" + d, payload(oneStamp ? stamp : now, q++, metric("A", ++value), metric("B", ++value)));
                    right.put("D" + d + "/A", value - 1);
                    right.put("D" + d + "/B", value);
                    alive.add("D" + d);
                }
                log.append("; NBIRTH@").append(stamp).append(oneStamp ? " one stamp " : " ").append(alive);
                for (int phase = 0; phase < 2; phase++) {
                    if (phase == 1 || random.nextInt(3) > 0) {   // else the next session follows at once
                        quiet(1100);
                        String at = log + ", quiet at " + now;
                        shown.forEach((topic, is) -> {
                            if (is.startsWith("LIVE")) assertEquals("LIVE " + right.get(topic), is, () -> topic + ": " + at);
                        });
                        for (Map.Entry<String, Long> e : right.entrySet()) assertEquals("LIVE " + e.getValue(), shown.get(e.getKey()), () -> e.getKey() + ": " + at);
                    }
                    if (phase == 1) break;
                    int messages = random.nextInt(8) == 0 ? 280 : random.nextInt(20);
                    boolean atOnce = random.nextInt(4) == 0;   // in the millisecond of the birth
                    for (int i = 0; i < messages; i++) {
                        if (!atOnce) now += random.nextInt(4) * (random.nextInt(5) == 0 ? 100 : 1);
                        int what = random.nextInt(12);
                        String device = alive.isEmpty() ? "" : alive.get(random.nextInt(alive.size()));
                        if (what < 4 || device.isEmpty()) {
                            live("NDATA", "", payload(now, q++, metric("Rpm", ++value)));
                            right.put("_node/Rpm", value);
                        } else if (what < 11) {
                            String name = random.nextInt(5) == 0 ? "B" : "A";
                            live("DDATA", device, payload(now, q++, metric(name, ++value)));
                            right.put(device + "/" + name, value);
                        } else {
                            live("DDEATH", device, new SparkplugBPayload(new Date(now), List.of(), q++ & 0xFFL, null, null));
                            alive.remove(device);
                            right.remove(device + "/A");
                            right.remove(device + "/B");
                        }
                    }
                    log.append(" +").append(messages).append(" to ").append(now);
                    if (random.nextInt(3) == 0) break;
                }
                if (random.nextBoolean()) {
                    live("NDEATH", "", new SparkplugBPayload(new Date(now), List.of(metric("bdSeq", bdSeq)), null, null, null));
                    log.append(" NDEATH");
                }
                bdSeq++;
                now += 1 + random.nextInt(random.nextBoolean() ? 20 : 3000);
            }
        }
    }

    /** A device that is not born again: its values are of the session before, however long ago they came. */
    @Test void aValueOfTheSessionBeforeIsNotLiveThoughItCameLongAgo() throws Exception {
        for (boolean withCertificates : new boolean[] {true, false}) for (int between : new int[] {0, 60, 120, 300}) {
            start(withCertificates);
            now = 1000;
            live("NBIRTH", "", payload(1000, 0, metric("bdSeq", 0), metric("Rpm", 1)));
            live("DBIRTH", "D1", payload(1010, 1, metric("Once", 10), metric("Often", 20)));
            live("DDATA", "D1", payload(1020, 2, metric("Once", 11)));
            int q = 3;
            for (int i = 0; i < between; i++, q++) {
                now += 100;
                live("NDATA", "", payload(now, q, metric("Rpm", i)));
            }
            now += 100;
            live("DDATA", "D1", payload(now, q, metric("Often", 21)));
            now += 1100;
            live("NBIRTH", "", payload(now, 0, metric("bdSeq", 1), metric("Rpm", 5000)));   // no NDEATH
            quiet(1000);
            assertEquals("STALE 11", shown.get("D1/Once"), "after " + between);
            assertEquals("STALE 21", shown.get("D1/Often"), "after " + between);
            assertEquals("LIVE 5000", shown.get("_node/Rpm"), "after " + between);
        }
    }

    /** A value is in doubt; then a DATA comes that Tahu cannot read. What it carried may have replaced the value: that does not come back. */
    @Test void aValueInDoubtDoesNotComeBackAfterADataThatCouldNotBeRead() throws Exception {
        start(false);
        now = 90_005;
        live("NBIRTH", "", payload(90_000, 0, metric("bdSeq", 0)));
        live("NDATA", "", payload(90_020, 2, metric("Rpm", 2)));
        live("NDATA", "", payload(90_010, 1, metric("Rpm", 1)));   // messages do not come in order here
        now = 100_005;
        live("NBIRTH", "", payload(100_000, 0, metric("bdSeq", 0)));
        live("DBIRTH", "D1", payload(100_001, 1, metric("Temp", 10)));
        now = 101_005;
        live("DDATA", "D1", payload(101_000, 2, metric("Temp", 20)));   // of either session
        quiet(100);
        live("NBIRTH", "", payload(101_000, 0, metric("bdSeq", 1)));
        live("DBIRTH", "D1", payload(101_000, 1, metric("Temp", 30)));
        quiet(1500);
        assertEquals("STALE 30", shown.get("D1/Temp"));
        SparkplugBPayload unreadable = new SparkplugBPayloadDecoder().buildFromByteArray(new SparkplugBPayloadEncoder().getBytes(payload(103_000, 2, metric("Temp", 40)), true), null);
        live("DDATA", "D1", unreadable);
        for (int q = 3; q < 8; q++) {
            live("NDATA", "", payload(103_000 + q * 100, q, metric("Rpm", q)));
            quiet(500);
        }
        assertEquals("STALE 30", shown.get("D1/Temp"));
        live("DDATA", "D1", payload(104_000, 8, metric("Temp", 50)));
        quiet(600);
        assertEquals("LIVE 50", shown.get("D1/Temp"));
    }

    /** All in the order it was sent, and the last one is a DATA of the millisecond of the NBIRTH, with a seq the session before may have reached. */
    @Test void aDataOfTheMillisecondOfTheNbirthIsLiveThoughNothingFollows() throws Exception {
        for (boolean withCertificates : new boolean[] {true, false}) for (boolean ofTheNode : new boolean[] {true, false}) for (int before : new int[] {1, 2, 3, 20}) for (int late : new int[] {0, 95, 400}) {
            start(withCertificates);
            now = 10_005;
            live("NBIRTH", "", payload(10_000, 0, metric("bdSeq", 0), metric("Rpm", 0)));
            if (before > 1) live("DBIRTH", "D1", payload(10_001, 1, metric("X", 1)));
            for (int q = 2; q < before; q++) live("DDATA", "D1", payload(10_000 + q, q, metric("X", 100 + q)));
            now = 20_005;
            live("NBIRTH", "", payload(20_000, 0, metric("bdSeq", 1), metric("Rpm", 1)));
            live("DBIRTH", "D1", payload(20_000, 1, metric("X", 2)));
            now += late;
            if (ofTheNode) live("NDATA", "", payload(20_000, 2, metric("Rpm", 3)));
            else live("DDATA", "D1", payload(20_000, 2, metric("X", 3)));
            quiet(1100);
            String which = "certificates " + withCertificates + ", node " + ofTheNode + ", before " + before + ", late " + late;
            assertEquals("LIVE 3", shown.get(ofTheNode ? "_node/Rpm" : "D1/X"), which);
            assertEquals(0, stale(), which);
        }
    }

    /** All in the order it was sent: the session begins in the millisecond of the last message of the one before, as after a Rebirth command. */
    @Test void aSessionThatBeginsInTheMillisecondOfTheLastDataIsLiveThoughNothingFollows() throws Exception {
        for (boolean withCertificates : new boolean[] {true, false}) for (boolean ofTheNode : new boolean[] {true, false}) for (boolean dies : new boolean[] {true, false}) for (int last : new int[] {3, 14, 16, 60, 200, 252, 255}) for (int later : new int[] {0, 1}) {
            start(withCertificates);
            now = 1000;
            live("NBIRTH", "", payload(1000, 0, metric("bdSeq", 0), metric("Rpm", 1), metric("Mode", 2)));
            live("DBIRTH", "D1", payload(1010, 1, metric("A", 10), metric("B", 20)));
            for (int q = 2; q < last; q++) {
                now += 100;
                live("NDATA", "", payload(now, q, metric("Rpm", q)));
            }
            now += 1000;
            if (ofTheNode) live("NDATA", "", payload(now, last, metric("Rpm", 11)));
            else live("DDATA", "D1", payload(now, last, metric("A", 11)));
            if (dies) live("NDEATH", "", new SparkplugBPayload(new Date(now), List.of(metric("bdSeq", 0)), null, null, null));
            live("NBIRTH", "", payload(now, 0, metric("bdSeq", dies ? 1 : 0), metric("Rpm", 5000), metric("Mode", 5001)));
            now += later;
            live("DBIRTH", "D1", payload(now, 1, metric("A", 30), metric("B", 40)));
            quiet(1100);
            String which = "certificates " + withCertificates + ", node " + ofTheNode + ", NDEATH " + dies + ", last " + last + ", later " + later;
            assertEquals(Map.of("_node/Rpm", "LIVE 5000", "_node/Mode", "LIVE 5001", "D1/A", "LIVE 30", "D1/B", "LIVE 40"), shown, which);
        }
    }

    /** So many births with one stamp that the seqs go round, and data at once: none of it is held back, whatever the session before had last. */
    @Test void aLargeEdgeThatReportsAtOnceAfterItsBirthsIsFollowed() throws Exception {
        for (boolean withCertificates : new boolean[] {true, false}) for (int devices : new int[] {240, 250, 256, 270}) for (int last : new int[] {200, 223, 230, 239, 245, 250, 255}) {
            start(withCertificates);
            now = 1000;
            live("NBIRTH", "", payload(1000, 0, metric("bdSeq", 0), metric("Rpm", 1)));
            for (int q = 1; q <= last; q++) {
                now += 10;
                live("NDATA", "", payload(now, q, metric("Rpm", q)));
            }
            now += 1000;
            live("NDEATH", "", new SparkplugBPayload(new Date(now), List.of(metric("bdSeq", 0)), null, null, null));
            live("NBIRTH", "", payload(now, 0, metric("bdSeq", 1), metric("Rpm", 7)));
            for (int d = 1; d <= devices; d++) live("DBIRTH", "D" + d, payload(now, d, metric("X", 1000 + d)));
            for (int i = 1; i <= 60; i++) {
                now += 5;
                see(core.tick());
                live("DDATA", "D" + i, payload(now, devices + i, metric("X", 2000 + i)));
            }
            quiet(1100);
            String which = "certificates " + withCertificates + ", devices " + devices + ", last " + last;
            assertEquals(0, stale(), which);
            for (int d = 1; d <= devices; d++) assertEquals("LIVE " + (d <= 60 ? 2000 + d : 1000 + d), shown.get("D" + d + "/X"), which);
        }
    }

    /** The same DATA, where the topics came out of order in the session before: it may be of that one. */
    @Test void aDataOfTheMillisecondOfTheNbirthStaysInDoubtWhereMessagesComeOutOfOrder() throws Exception {
        start(true);
        now = 10_000;
        live("NBIRTH", "", payload(10_000, 0, metric("bdSeq", 0)));
        live("NDATA", "", payload(10_001, 1, metric("Rpm", 1)));
        now = 20_300;
        live("DBIRTH", "D1", payload(20_000, 1, metric("X", 1)));   // before its NBIRTH: the session of 10_000 had this seq already
        now = 20_400;
        live("NBIRTH", "", payload(20_000, 0, metric("bdSeq", 1)));
        live("NBIRTH", "", payload(20_200, 0, metric("bdSeq", 2)));
        now = 20_500;
        live("DBIRTH", "D1", payload(20_200, 1, metric("X", 3)));
        now = 20_600;
        live("DDATA", "D1", payload(20_200, 2, metric("X", 2)));   // the last one of 20_000
        quiet(5000);
        assertEquals(false, wentLive.contains("D1/X 2"), wentLive.toString());
        live("DDATA", "D1", payload(26_000, 2, metric("X", 4)));
        quiet(1100);
        assertEquals("LIVE 4", shown.get("D1/X"));
    }

    /**
     * Two sessions in order, of up to three messages each after the NBIRTH, stamped together or up to 5 ms apart: 1.1 s after the
     * last message every value of the second one is LIVE and nothing of the first one is, whatever came with the same seq or shortly before.
     */
    @Test void afterTwoSessionsInOrderTheValuesOfTheSecondOneAreLive() throws Exception {
        String[][] first = {{}, {"N"}, {"B1"}, {"B1", "N"}, {"N", "B1"}, {"B1", "X1"}, {"B1", "B2"}, {"B1", "D1"}, {"B1", "N", "D1"}, {"B1", "D1", "X1"}};
        String[][] second = {{}, {"N"}, {"B1"}, {"B2"}, {"B1", "N"}, {"N", "B1"}, {"B1", "D1"}, {"B2", "B1"}, {"B1", "N", "D1"}, {"B1", "X1", "N"}};
        for (boolean withCertificates : new boolean[] {true, false}) for (boolean dies : new boolean[] {true, false}) for (String[] a : first) for (String[] b : second)
            for (int gap : new int[] {0, 3, 5}) for (int step : new int[] {0, 1}) {
                String which = String.join(" ", a) + " | " + String.join(" ", b) + " gap " + gap + " step " + step + " certificates " + withCertificates + " NDEATH " + dies;
                start(withCertificates);
                Map<String, String> due = new HashMap<>();
                now = 100_000;
                session(0, a, 100, due);
                if (dies) live("NDEATH", "", new SparkplugBPayload(new Date(now), List.of(metric("bdSeq", 0)), null, null, null));
                now += gap;
                due.clear();
                session(1, b, step, due);
                quiet(1100);
                due.forEach((name, value) -> assertEquals("LIVE " + value, shown.get(name), which + ": " + name));
                shown.forEach((name, state) -> assertEquals(true, due.containsKey(name) || !state.startsWith("LIVE"), which + ": " + name + " " + state));
            }
    }

    /** Three sessions in order, the first two gone within 5 ms; the edge numbers them on, or starts its bdSeq again. */
    @Test void afterThreeSessionsInOrderTheValuesOfTheLastOneAreLive() throws Exception {
        String[][] before = {{}, {"N"}, {"B1", "D1"}, {"B1", "X1"}}, last = {{}, {"N"}, {"B1", "D1"}, {"B2", "B1"}};
        for (boolean withCertificates : new boolean[] {true, false}) for (boolean dies : new boolean[] {true, false}) for (int[] ends : new int[][] {{0, 1, 2}, {9, 0, 1}})
            for (String[] a : before) for (String[] b : before) for (String[] c : last) for (int gap : new int[] {0, 3}) {
                String which = String.join(" ", a) + " | " + String.join(" ", b) + " | " + String.join(" ", c) + " gap " + gap + " bdSeq " + ends[0] + " certificates " + withCertificates + " NDEATH " + dies;
                start(withCertificates);
                Map<String, String> due = new HashMap<>();
                now = 100_000;
                String[][] all = {a, b, c};
                for (int i = 0; i < 3; i++) {
                    due.clear();
                    session(ends[i], all[i], 0, due);
                    if (i == 2) break;
                    if (dies) live("NDEATH", "", new SparkplugBPayload(new Date(now), List.of(metric("bdSeq", ends[i])), null, null, null));
                    now += gap;
                }
                quiet(1100);
                due.forEach((name, value) -> assertEquals("LIVE " + value, shown.get(name), which + ": " + name));
                shown.forEach((name, state) -> assertEquals(true, due.containsKey(name) || !state.startsWith("LIVE"), which + ": " + name + " " + state));
            }
    }

    /** In order: the last message of the session before is stamped in the millisecond of the NBIRTH, whatever it is and whatever number it has. */
    @Test void theLastMessageOfTheSessionBeforeKeepsNoValueOfTheNextOneInDoubt() throws Exception {
        for (boolean withCertificates : new boolean[] {true, false}) for (String kind : new String[] {"DBIRTH", "DDATA", "NDATA", "DDEATH"})
            for (int last : new int[] {2, 3, 6, 7, 128, 240, 244, 254, 255, 256, 257, 262}) for (int devices : new int[] {1, 5}) {
                String which = kind + " " + last + " devices " + devices + " certificates " + withCertificates;
                start(withCertificates);
                now = 100_000;
                live("NBIRTH", "", payload(now, 0, metric("bdSeq", 0), metric("Rpm", 1)));
                live("DBIRTH", "D1", payload(now, 1, metric("X", 1)));
                for (int q = 2; q < last; q++) {
                    now += 10;
                    live("NDATA", "", payload(now, q & 0xFF, metric("Rpm", q)));
                }
                quiet(1100);
                if (kind.equals("DDEATH")) live(kind, "D1", payload(now, last & 0xFF));
                else live(kind, kind.equals("NDATA") ? "" : "D1", payload(now, last & 0xFF, metric(kind.equals("NDATA") ? "Rpm" : "X", 1000)));
                live("NDEATH", "", new SparkplugBPayload(new Date(now), List.of(metric("bdSeq", 0)), null, null, null));
                live("NBIRTH", "", payload(now, 0, metric("bdSeq", 1), metric("Rpm", 2000)));
                for (int d = 1; d <= devices; d++) live("DBIRTH", "D" + d, payload(now, d, metric("X", 2000 + d)));
                quiet(1100);
                assertEquals("LIVE 2000", shown.get("_node/Rpm"), which);
                for (int d = 1; d <= devices; d++) assertEquals("LIVE " + (2000 + d), shown.get("D" + d + "/X"), which);
            }
    }

    /** In order: the last two messages of the session before have the millisecond of the NBIRTH, and may be the same as the first two after it. */
    @Test void theLastTwoMessagesOfTheSessionBeforeKeepNoValueOfTheNextOneInDoubt() throws Exception {
        String[][] endings = {{"DBIRTH", "NDATA"}, {"NDATA", "DBIRTH"}, {"DBIRTH", "DDEATH"}, {"DBIRTH", "DDATA"}, {"NDATA", "NDATA"}};
        for (boolean withCertificates : new boolean[] {true, false}) for (String[] ending : endings) for (boolean goesOn : new boolean[] {false, true}) for (int gap : new int[] {0, 3}) {
            String which = String.join(" ", ending) + " goes on " + goesOn + " gap " + gap + " certificates " + withCertificates;
            start(withCertificates);
            now = 100_000;
            live("NBIRTH", "", payload(now, 0, metric("bdSeq", 0), metric("Rpm", 1)));
            now += 100;
            for (int i = 0; i < 2; i++) send(ending[i], i + 1, 10 + i);
            now += gap;
            live("NBIRTH", "", payload(now, 0, metric("bdSeq", 1), metric("Rpm", 2000)));
            if (goesOn) {
                send("DBIRTH", 1, 2001);
                send("DDEATH", 2, 0);
                send("NDATA", 3, 2003);
            }
            quiet(1100);
            assertEquals("LIVE " + (goesOn ? 2003 : 2000), shown.get("_node/Rpm"), which);
            assertEquals(false, shown.getOrDefault("D1/X", "").startsWith("LIVE"), which);
        }
    }

    private void send(String type, int seq, long value) throws Exception {
        if (type.equals("DDEATH")) live(type, "D1", payload(now, seq));
        else live(type, type.startsWith("N") ? "" : "D1", payload(now, seq, metric(type.startsWith("N") ? "Rpm" : "X", value)));
    }

    /** The broker finds the connection of the session before dead only after the next one began: its NDEATH comes late, though every message came in order. */
    @Test void aLateNdeathOfTheSessionBeforeKeepsNoValueInDoubt() throws Exception {
        for (boolean withCertificates : new boolean[] {true, false}) for (int after = 0; after <= 5; after++) {
            start(withCertificates);
            now = 1000;
            live("NBIRTH", "", payload(now, 0, metric("bdSeq", 0), metric("Rpm", 1)));
            live("DBIRTH", "D1", payload(now, 1, metric("X", 2)));
            now = 2103;
            live("DDATA", "D1", payload(now, 2, metric("X", 4)));
            now = 6545;
            live("NBIRTH", "", payload(now, 0, metric("bdSeq", 1), metric("Rpm", 5)));
            for (int d = 1; d <= 5; d++) {
                if (d == after + 1) live("NDEATH", "", new SparkplugBPayload(new Date(1000), List.of(metric("bdSeq", 0)), null, null, null));
                live("DBIRTH", "D" + d, payload(now, d, metric("X", 10 + d)));
            }
            if (after == 5) live("NDEATH", "", new SparkplugBPayload(new Date(1000), List.of(metric("bdSeq", 0)), null, null, null));
            quiet(1100);
            assertEquals("LIVE 5", shown.get("_node/Rpm"));
            for (int d = 1; d <= 5; d++) assertEquals("LIVE " + (10 + d), shown.get("D" + d + "/X"), "NDEATH after " + after + " DBIRTHs");
        }
    }

    /** N: NDATA, B1: DBIRTH of D1, X1: its DDEATH, D1: its DDATA; the last one of the first session goes with the end of it. */
    private void session(int bdSeq, String[] messages, int step, Map<String, String> due) throws Exception {
        int value = 100 * (bdSeq + 1);
        live("NBIRTH", "", payload(now, 0, metric("bdSeq", bdSeq), metric("Rpm", value)));
        due.put("_node/Rpm", "" + value);
        for (int q = 1; q <= messages.length; q++) {
            String m = messages[q - 1], device = m.equals("N") ? "" : "D" + m.charAt(1);
            now += step;
            if (m.equals("N")) live("NDATA", "", payload(now, q, metric("Rpm", value + q)));
            else if (m.startsWith("X")) live("DDEATH", device, payload(now, q));
            else live(m.startsWith("B") ? "DBIRTH" : "DDATA", device, payload(now, q, metric("X", value + q)));
            if (m.startsWith("X")) due.remove(device + "/X");
            else due.put(m.equals("N") ? "_node/Rpm" : device + "/X", "" + (value + q));
        }
    }

    /** The seqs went round: the DBIRTH came last and has the next one, but was sent before all that came since the NBIRTH. */
    @Test void aDbirthOfTheSessionBeforeIsNotLiveThoughItsSeqIsTheNextOne() throws Exception {
        for (boolean withCertificates : new boolean[] {true, false}) for (int count : new int[] {1, 2, 95, 96, 254, 255, 256, 257, 511}) {
            start(withCertificates);
            now = 10_005;
            live("NBIRTH", "", payload(10_000, 0, metric("bdSeq", 0)));
            for (int q = 1; q <= count; q++) {
                now++;
                live("NDATA", "", payload(10_000 + q, q, metric("Rpm", q)));
            }
            now = 20_005;
            live("NBIRTH", "", payload(20_000, 0, metric("bdSeq", 1)));
            now = 20_015;
            for (int d = 1; d <= count; d++) live("DBIRTH", "D" + d, payload(20_010, d, metric("X", d)));
            now = 20_100;
            live("DBIRTH", "Old", payload(20_000, count + 1, metric("X", 3)));
            quiet(30_000);
            assertEquals(false, wentLive.contains("Old/X 3"), "certificates " + withCertificates + ", " + count);
        }
    }

    /** An edge that names its devices anew at every start does not fill the memory of the bridge. */
    @Test void theBirthsOfDevicesLongGoneAreForgotten() throws Exception {
        start(true);
        for (int session = 0; session < 60; session++) {
            now += 10_000;
            live("NBIRTH", "", payload(now, 0, metric("bdSeq", session)));
            for (int d = 1; d <= 20; d++) live("DBIRTH", "S" + session + "D" + d, payload(now + d, d, metric("X", d)));
        }
        java.lang.reflect.Field judges = JsonBridgeCore.class.getDeclaredField("judges");
        judges.setAccessible(true);
        Object judge = ((Map<?, ?>) judges.get(core)).get("E1");
        for (String name : List.of("birthOrder", "certificateOrder")) {
            java.lang.reflect.Field births = SessionJudge.class.getDeclaredField(name);
            births.setAccessible(true);
            int size = ((Map<?, ?>) births.get(judge)).size();
            assertEquals(true, size <= 120, name + " " + size);   // of the last sessions and of the record of 96, not of 1200 devices
        }
    }

    /** The DBIRTH that a DATA waits for was lost. The certificate that comes is of the next session, and gives the alias to another name. */
    @Test void aDataThatWaitsForItsNamesIsNotReadWithThoseOfTheNextSession() throws Exception {
        for (int certificateOfThis : new int[] {0, 1, 2}) for (boolean nbirthToo : new boolean[] {true, false}) {
            start(true);
            now = 1000;
            live("NBIRTH", "", payload(1000, 0, metric("bdSeq", 0)));
            live("DBIRTH", "D2", payload(1010, 1, aliased("A", 1, 2), aliased("B", 2, 3)));
            now = 5000;
            if (certificateOfThis == 1) see(core.onMessage(CERTIFICATE + "NBIRTH/E1", payload(5000, 0, metric("bdSeq", 1))));
            if (certificateOfThis > 0) see(core.onMessage(CERTIFICATE + "DBIRTH/E1/D2", payload(5010, 1, aliased("B", 1, 5), aliased("A", 2, 6))));
            see(core.onMessage("spBv1.0/G1/NBIRTH/E1", payload(5000, 0, metric("bdSeq", 1))));
            now = 5100;
            live("DDATA", "D2", payload(5095, 2, aliased(null, 1, 7)));   // B
            now = 5200;
            live("NDATA", "", payload(5195, 3, metric("Rpm", 8)));
            quiet(550);
            if (nbirthToo) see(core.onMessage(CERTIFICATE + "NBIRTH/E1", payload(5790, 0, metric("bdSeq", 2))));
            SparkplugBPayload next = payload(5800, 1, aliased("A", 1, 10), aliased("B", 2, 11));
            see(core.onMessage(CERTIFICATE + "DBIRTH/E1/D2", next));
            for (int i = 0; i < 15; i++) {
                quiet(100);
                if (!core.drainCertificateRequests().isEmpty()) see(core.onMessage(CERTIFICATE + "DBIRTH/E1/D2", next));
            }
            assertEquals(false, wentLive.contains("D2/A 7"), "certificate of this session " + certificateOfThis + ", NBIRTH of the next " + nbirthToo + ": " + wentLive);
        }
    }

    /**
     * Two sessions a moment apart: the DBIRTH of the first one comes after the NBIRTH of the second and is taken for its own. The right one has the
     * same seq. It gets its place once no NBIRTH came that would make it one of a next session, though nothing follows.
     */
    @Test void aDbirthWithTheSeqOfOneOfTheSessionBeforeTakesItsPlace() throws Exception {
        for (boolean withCertificates : new boolean[] {true, false}) for (long stamp : new long[] {1032, 1033, 1035}) for (boolean dataWaits : new boolean[] {false, true}) for (boolean otherDevice : new boolean[] {false, true}) {
            String which = "certificates " + withCertificates + ", stamp " + stamp + ", data waits " + dataWaits + ", other device " + otherDevice;
            twoSessions(withCertificates);
            if (otherDevice && stamp == 1032) continue;   // nothing tells them apart
            String right = otherDevice ? "D3" : "D2";
            live("DBIRTH", "D2", payload(1032, 1, aliased("A", 1, 9), aliased("B", 2, 10)));
            live("DBIRTH", right, payload(stamp, 1, aliased("B", 1, 13), aliased("A", 2, 14)));
            assertEquals(false, wentLive.contains("D2/A 9"), which);
            if (dataWaits) {
                quiet(200);
                live("DDATA", right, payload(1250, 2, aliased(null, 2, 15)));
            }
            quiet(1100);
            assertEquals("LIVE 13", shown.get(right + "/B"), which);
            assertEquals("LIVE " + (dataWaits ? 15 : 14), shown.get(right + "/A"), which);
            if (otherDevice) assertEquals(false, shown.getOrDefault("D2/A", "").startsWith("LIVE"), which);
            live("DDATA", right, payload(3000, dataWaits ? 3 : 2, aliased(null, 1, 16)));
            quiet(1100);
            assertEquals("LIVE 16", shown.get(right + "/B"), which);
        }
    }

    /** The same, but it is of a next session: its NBIRTH comes later, and until then its values are not shown as of this one. */
    @Test void aDbirthWithTheSeqOfAnotherWaitsForTheNbirthItMayBeOf() throws Exception {
        for (int late : new int[] {0, 100, 400}) for (long stamp : new long[] {1035, 1300}) {
            twoSessions(false);
            live("DBIRTH", "D2", payload(1032, 1, aliased("A", 1, 9), aliased("B", 2, 10)));
            live("DBIRTH", "D2", payload(stamp, 1, aliased("B", 1, 13), aliased("A", 2, 14)));
            quiet(late);
            assertEquals(false, wentLive.contains("D2/B 13"), "before the NBIRTH, " + late + ", " + stamp);
            live("NBIRTH", "", payload(stamp - 1, 0, metric("bdSeq", 3), metric("Rpm", 12)));
            quiet(1100);
            live("DDATA", "D2", payload(3000, 2, aliased(null, 1, 17)));
            quiet(1100);
            assertEquals("LIVE 17", shown.get("D2/B"), "after " + late + ", " + stamp);
        }
    }

    /** Both devices of the first session are taken for those of the second, which declares them in the other order. */
    @Test void theDbirthsOfTheSessionBeforeGiveWayToThoseInAnotherOrder() throws Exception {
        for (boolean withCertificates : new boolean[] {true, false}) {
            twoSessions(withCertificates);
            live("DBIRTH", "D1", payload(1032, 1, aliased("A", 1, 18), aliased("B", 2, 19)));
            live("DBIRTH", "D2", payload(1032, 2, aliased("B", 1, 20), aliased("A", 2, 21)));
            live("DBIRTH", "D2", payload(1032, 1, aliased("A", 1, 24), aliased("B", 2, 25)));
            live("DBIRTH", "D1", payload(1034, 2, aliased("B", 1, 27), aliased("A", 2, 26)));
            quiet(1100);
            String which = "certificates " + withCertificates + " " + shown;
            assertEquals("LIVE 24", shown.get("D2/A"), which);
            assertEquals("LIVE 25", shown.get("D2/B"), which);
            assertEquals("LIVE 26", shown.get("D1/A"), which);
            assertEquals("LIVE 27", shown.get("D1/B"), which);
            for (int old = 18; old <= 21; old++) assertEquals(false, wentLive.contains((old < 20 ? "D1/" : "D2/") + (old == 18 || old == 21 ? "A " : "B ") + old), which);
        }
    }

    /** The one of the session before was of a device that this session does not declare: its names do not hold for what comes then. */
    @Test void aDeviceOfTheSessionBeforeIsNotReadWithItsNames() throws Exception {
        twoSessions(false);
        live("DBIRTH", "D2", payload(1032, 1, aliased("A", 1, 9), aliased("B", 2, 10)));
        live("DBIRTH", "D1", payload(1034, 1, aliased("A", 1, 13), aliased("B", 2, 14)));
        quiet(1100);
        live("DDATA", "D2", payload(3000, 3, aliased(null, 1, 15)));   // its DBIRTH, seq 2, was lost: it may have changed the names
        quiet(1100);
        assertEquals(false, wentLive.contains("D2/A 15"), wentLive.toString());
    }

    /** Two sessions begin in one millisecond, and the live NBIRTHs are lost: the late NDEATH of the first does not end the second. */
    @Test void anNdeathOfASessionWithTheSameStampDoesNotEndTheNext() throws Exception {
        for (int first : new int[] {1, 255}) {
            start(true);
            for (int bdSeq : new int[] {first, (first + 1) % 256}) {
                see(core.onMessage(CERTIFICATE + "NBIRTH/E1", payload(1000, 0, metric("bdSeq", bdSeq), metric("Rpm", 1))));
                see(core.onMessage(CERTIFICATE + "DBIRTH/E1/D1", payload(1000, 1, metric("X", bdSeq))));
            }
            see(core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", payload(1000, 1, metric("X", 10))));
            live("NDEATH", "", new SparkplugBPayload(new Date(900), List.of(metric("bdSeq", first)), null, null, null));
            for (int q = 2; q < 5; q++) {
                now += 200;
                live("DDATA", "D1", payload(1000 + q * 200, q, metric("X", 10 + q)));
            }
            quiet(1100);
            assertEquals("LIVE 14", shown.get("D1/X"), "bdSeq " + first);
            live("NDEATH", "", new SparkplugBPayload(new Date(1000), List.of(metric("bdSeq", (first + 1) % 256)), null, null, null));
            assertEquals("STALE 14", shown.get("D1/X"), "its own NDEATH does, bdSeq " + first);
        }
    }

    private void twoSessions(boolean certificates) throws Exception {
        start(certificates);
        now = 1000;
        live("NBIRTH", "", payload(1000, 0, metric("bdSeq", 0), metric("Rpm", 1)));
        now = 1035;
        live("NBIRTH", "", payload(1031, 0, metric("bdSeq", 1), metric("Rpm", 7)));
        live("NBIRTH", "", payload(1032, 0, metric("bdSeq", 2), metric("Rpm", 11)));
    }

    /** All of a session comes before its NBIRTH, after a DBIRTH of the session before with the same stamp: the last DBIRTH on the topic names what follows. */
    @Test void aDeviceIsNamedByItsLastDbirthThoughTheNbirthCameLast() throws Exception {
        for (boolean withCertificates : new boolean[] {true, false}) {
            start(withCertificates);
            now = 1000;
            live("NBIRTH", "", payload(1000, 0, metric("bdSeq", 0), metric("Rpm", 1)));
            live("DBIRTH", "D1", payload(1001, 1, aliased("A", 1, 3), aliased("B", 2, 4)));
            quiet(1000);
            now = 2380;
            live("NBIRTH", "", payload(2363, 0, metric("bdSeq", 1), metric("Rpm", 24)));
            live("DBIRTH", "D1", payload(2371, 2, aliased("A", 1, 26), aliased("B", 2, 27)));
            now = 2450;
            live("DBIRTH", "D1", payload(2371, 1, aliased("B", 1, 32), aliased("A", 2, 33)));
            now = 2600;
            live("DDATA", "D1", payload(2393, 3, aliased(null, 2, 36)));
            now = 2750;
            live("DBIRTH", "D2", payload(2371, 2, aliased("A", 1, 34), aliased("B", 2, 35)));
            now = 2800;
            live("NBIRTH", "", payload(2371, 0, metric("bdSeq", 2), metric("Rpm", 30)));
            quiet(5000);
            live("NDATA", "", payload(8000, 4, metric("Rpm", 37)));
            live("DDATA", "D1", payload(8010, 5, aliased(null, 1, 40)));
            quiet(1100);
            assertEquals("LIVE 40", shown.get("D1/B"), "certificates " + withCertificates);
        }
    }
}
