package yggdrasil.sparkplug.uns;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.IntStream;

import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.Metric.MetricBuilder;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.junit.jupiter.api.Test;

/**
 * An edge whose messages are scrambled as badly as MQTT allows, which keeps the order within a topic only: lost, late
 * by any time, stamped a little off, without a time or a seq, across lost connections and a clock that is set back. DDATA carries aliases only, and the
 * names behind them change with each DBIRTH. Some orders cannot be told apart, so a value under a wrong name is
 * counted, not excluded, and so are one under another session and an old value that is LIVE at the end although the bridge got a newer one: a change to
 * the bridge must not make either more often. The seeds are fixed.
 */
class JsonBridgeScrambledTest {

    private static final String CERTIFICATES = JsonBridgeCore.CERTIFICATES, LIVE = "spBv1.0/G1/";
    private static final int SEEDS = 10_000;
    /**
     * Measured. Lower it when a change makes it less; do not raise it without knowing why. What the bridge asks for changes what
     * comes after it, so a few more or less may be other orders only: then compare the two on many more seeds.
     */
    private static final int KNOWN = 646, KNOWN_WHOLE = 42, KNOWN_SESSION = 475, KNOWN_OLD = 54;

    private record Sent(String topic, SparkplugBPayload payload) { }

    @Test void wrongNamesAndOldValuesDoNotBecomeMoreOften() {
        int[][] counted = IntStream.range(0, SEEDS).parallel().mapToObj(JsonBridgeScrambledTest::run).toArray(int[][]::new);
        int all = IntStream.range(0, SEEDS).map(i -> counted[i][0]).sum(), old = IntStream.range(0, SEEDS).map(i -> counted[i][1]).sum();
        int session = IntStream.range(0, SEEDS).map(i -> counted[i][2]).sum();
        int whole = IntStream.range(0, SEEDS).filter(JsonBridgeScrambledTest::whole).map(i -> counted[i][0]).sum();
        assertTrue(all <= KNOWN && whole <= KNOWN_WHOLE && session <= KNOWN_SESSION && old <= KNOWN_OLD, "wrong names: " + all + ", of them lost by a cut connection only and with every time and seq: " + whole
                + ", wrong sessions: " + session + ", old values: " + old);
    }

    /** Orders of the ones above that a single rule keeps right: an NDEATH before its NBIRTH (6999), a message that is applied out of its turn (36). */
    @Test void theseOrdersStayRight() {
        for (int seed : new int[] {36, 6999}) assertArrayEquals(new int[3], Arrays.copyOf(run(seed), 3), "seed " + seed);
    }

    private static Random random(int seed) { return new Random(seed * 7919L + 13); }

    private static boolean whole(int seed) { return (random(seed).nextInt(8) & 3) == 0; }

    private static int[] run(int seed) {
        try {
            return new Edge(random(seed)).run();
        } catch (Exception e) {
            throw new IllegalStateException("seed " + seed, e);
        }
    }

    private static final class Edge {
        private final Random r;
        private final long[] clock = {0};
        private final JsonBridgeCore core = new JsonBridgeCore("G1", () -> clock[0], 16, 500);
        private final Map<Long, String> names = new HashMap<>();   // value -> the end of its topic
        private final Map<Long, Date> sessions = new HashMap<>();   // value -> the time of its NBIRTH
        private final Map<String, String[]> born = new HashMap<>();
        private final Map<String, SparkplugBPayload> certificates = new LinkedHashMap<>();
        private final Map<String, Long> got = new HashMap<>(), shown = new HashMap<>();   // end of a topic -> the newest value that arrived, the one that is LIVE
        private final List<Sent> late = new ArrayList<>();
        private long time = 1000, seq, bdSeq = -1, value;
        private Date session;
        private int wrong, wrongSession;

        Edge(Random r) { this.r = r; }

        int[] run() throws Exception {
            int style = r.nextInt(8);
            boolean loses = (style & 1) != 0, omits = (style & 2) != 0, goesOn = (style & 4) != 0, cut = false;
            for (int left = 30 + r.nextInt(goesOn ? 400 : 60); left > 0; left--) {
                List<Sent> sent = next(omits, goesOn);
                for (Sent s : List.copyOf(sent)) if (s.topic.contains("BIRTH")) {
                    Sent certificate = new Sent(CERTIFICATES + s.topic, s.payload);
                    certificates.put(certificate.topic, s.payload);
                    if (cut) continue;
                    if (r.nextInt(3) == 0) late.add(certificate);
                    else sent.add(r.nextInt(sent.size() + 1), certificate);
                }
                for (Sent s : sent) {
                    if (cut || loses && r.nextInt(12) == 0) continue;
                    if (r.nextInt(8) == 0) late.add(s);
                    else arrives(s);
                }
                while (!cut && !late.isEmpty() && r.nextInt(3) == 0) {
                    Sent s = late.remove(first(late.get(r.nextInt(late.size())).topic));
                    deliver(s);
                }
                if (r.nextInt(3) == 0) clock[0] += r.nextInt(4) == 0 ? 500 : r.nextInt(30);
                if (r.nextInt(4) == 0) check(core.tick());
                if (!cut && r.nextInt(40) == 0) {
                    cut = true;
                    check(core.disconnected());
                    late.clear();
                } else if (cut && r.nextInt(5) == 0) {
                    cut = false;
                    check(core.reconnected());
                    List<String> topics = new ArrayList<>(certificates.keySet());
                    Collections.shuffle(topics, r);
                    for (String t : topics) {
                        if (r.nextInt(5) == 0) late.add(new Sent(t, certificates.get(t)));
                        else arrives(new Sent(t, certificates.get(t)));
                    }
                }
                if (!cut && r.nextInt(3) == 0 && !core.drainCertificateRequests().isEmpty()) {
                    for (String t : List.copyOf(certificates.keySet())) if (r.nextInt(6) != 0) arrives(new Sent(t, certificates.get(t)));
                }
            }
            if (!cut) settle();
            int old = (int) shown.entrySet().stream().filter(e -> e.getValue() < got.getOrDefault(e.getKey(), 0L)).count();
            return new int[] {wrong, old, wrongSession};
        }

        private List<Sent> next(boolean omits, boolean goesOn) throws Exception {
            List<Sent> sent = new ArrayList<>();
            int what = r.nextInt(100), device = 1 + r.nextInt(2);
            time += r.nextInt(10) < 6 ? r.nextInt(2) : r.nextInt(10) < 8 ? r.nextInt(12) : r.nextInt(900);
            Date at = new Date(Math.max(1, time + (r.nextInt(8) == 0 ? r.nextInt(5) - 2 : 0)));
            if (omits && r.nextInt(12) == 0) at = null;
            Long number = omits && r.nextInt(25) == 0 ? null : seq & 0xFF;
            String d = "D" + device;
            if (bdSeq < 0 || what < 5 && (!goesOn || r.nextInt(12) == 0)) {
                if (bdSeq >= 0 && r.nextInt(4) != 0) sent.add(new Sent(LIVE + "NDEATH/E1", new SparkplugBPayload(at, List.of(metric("bdSeq", null, bdSeq)), null, null, null)));
                if (r.nextInt(25) == 0) time = Math.max(1000, time - 3000);
                born.clear();
                session = at;
                sent.add(new Sent(LIVE + "NBIRTH/E1", new SparkplugBPayload(at, List.of(metric("bdSeq", null, ++bdSeq)), 0L, null, null)));
                seq = 1;
                return sent;
            }
            seq++;
            if (what < 22) {
                String[] order = r.nextBoolean() ? new String[] {"A", "B"} : new String[] {"B", "A"};
                born.put(d, order);
                sent.add(new Sent(LIVE + "DBIRTH/E1/" + d, new SparkplugBPayload(at, List.of(value(d, 0, true), value(d, 1, true)), number, null, null)));
            } else if (what < 28 && born.remove(d) != null) {
                sent.add(new Sent(LIVE + "DDEATH/E1/" + d, new SparkplugBPayload(at, List.of(), number, null, null)));
            } else if (what < 80 && born.containsKey(d)) {
                sent.add(new Sent(LIVE + "DDATA/E1/" + d, new SparkplugBPayload(at, List.of(value(d, r.nextInt(2), r.nextInt(6) == 0)), number, null, null)));
            } else {
                sent.add(new Sent(LIVE + "NDATA/E1", new SparkplugBPayload(at, List.of(), number, null, null)));
            }
            return sent;
        }

        /** The next value of the metric that has this alias now; no two values are the same. */
        private Metric value(String device, int alias, boolean named) throws Exception {
            String name = born.get(device)[alias];
            names.put(++value, "/" + device + "/" + name);
            sessions.put(value, session);
            return metric(named ? name : null, alias + 1L, value);
        }

        private static Metric metric(String name, Long alias, long value) throws Exception {
            MetricBuilder b = name == null ? new MetricBuilder(alias, MetricDataType.Int64, value) : new MetricBuilder(name, MetricDataType.Int64, value);
            return (name == null || alias == null ? b : b.alias(alias)).timestamp(null).createMetric();
        }

        /** A broker keeps the order within a topic: one that comes before an earlier one of its topic waits for that. */
        private void arrives(Sent s) {
            if (first(s.topic) < 0) deliver(s);
            else late.add(s);
        }

        private void deliver(Sent s) {
            if (s.topic.contains("/D") && !s.topic.startsWith(CERTIFICATES)) {
                for (Metric m : s.payload.getMetrics()) got.merge(names.get((Long) m.getValue()), (Long) m.getValue(), Math::max);
            }
            check(core.onMessage(s.topic, s.payload));
        }

        /** Everything that is under way arrives, what is asked for is answered, and nothing more is sent. */
        private void settle() {
            while (!late.isEmpty()) deliver(late.remove(0));
            quiet();
            clock[0] += JsonBridgeCore.DEFAULT_VANISH_MILLIS;   // so long a value of the session before may stay
            quiet();
            assertTrue(core.drainCertificateRequests().isEmpty(), "still asks for certificates");
        }

        /** Long enough for every gap that fits into the window, one after the other. */
        private void quiet() {
            for (int i = 0; i < 24; i++) {
                clock[0] += 500;
                check(core.tick());
                if (!core.drainCertificateRequests().isEmpty()) certificates.forEach((t, p) -> deliver(new Sent(t, p)));
            }
        }

        private int first(String topic) {
            for (int i = 0; i < late.size(); i++) if (late.get(i).topic.equals(topic)) return i;
            return -1;
        }

        private void check(List<Publication> out) {
            for (Publication p : out) {
                int device = p.topic().indexOf("/D");
                if (device < 0) continue;
                shown.remove(p.topic().substring(device));
                if (!p.json().contains("\"state\":\"LIVE\"")) continue;
                int at = p.json().indexOf("\"value\":") + 8;
                long v = Long.parseLong(p.json().substring(at, p.json().indexOf(',', at)));
                if (p.topic().endsWith(names.get(v))) shown.put(names.get(v), v);
                else wrong++;
                Date of = sessions.get(v);
                if (of != null && !p.json().contains("\"generation\":\"E1@" + of.getTime() + "\"")) wrongSession++;
            }
        }
    }
}
