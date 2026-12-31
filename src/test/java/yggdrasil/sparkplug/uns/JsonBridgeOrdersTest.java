package yggdrasil.sparkplug.uns;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;

import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.Metric.MetricBuilder;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.junit.jupiter.api.Test;

/**
 * Every order in which the messages around one rebirth can arrive: MQTT keeps the order within a topic only. The new DBIRTH
 * swaps the names behind the aliases. No order may show a value under the wrong name, or leave a value LIVE that a
 * message which arrived has replaced; and the values are back LIVE with the DATA that follows.
 */
class JsonBridgeOrdersTest {

    private static final String LIVE = "spBv1.0/G1/", CERTIFICATES = JsonBridgeCore.CERTIFICATES;

    private record Sent(String topic, SparkplugBPayload payload, String text) { }

    /** What to do besides: nothing, or lose one message, or lose the connection once. */
    enum Besides { NOTHING, ONE_LOST, RECONNECT }

    static final class Rebirth {
        final List<Sent> before = new ArrayList<>(), around = new ArrayList<>(), after = new ArrayList<>();
        final Map<Long, String> names = new HashMap<>(), sessions = new HashMap<>();   // value -> its name, and the session that sent it
        private String session = "E1@1000";
        final List<String> wrongName = new ArrayList<>(), wrongSession = new ArrayList<>(), back = new ArrayList<>(), unexplained = new ArrayList<>(), asking = new ArrayList<>(), later = new ArrayList<>(), old = new ArrayList<>(), stays = new ArrayList<>(), notBack = new ArrayList<>();
        final Besides besides;
        int every = 5;   // ms between two arrivals
        long orders;

        Rebirth(int last, int millis, boolean ndeath, int more, Besides besides) throws Exception {
            this.besides = besides;
            send(before, "NBIRTH/E1", 1000, 0, bdSeq(0), named("Rpm", null, 100));
            send(before, "DBIRTH/E1/D1", 1001, 1, named("A", 1L, 1), named("B", 2L, 2));
            for (int q = 2; q < last; q++) send(before, "NDATA/E1", 1001 + q, q, named("Rpm", null, 100 + q));
            send(around, "NDATA/E1", 3000, last, named("Rpm", null, 100 + last));
            send(around, "DDATA/E1/D1", 3005, last + 1, value("A", 1, 3));
            long born = 3005 + millis;
            session = "E1@" + born;
            if (ndeath) around.add(new Sent(LIVE + "NDEATH/E1", new SparkplugBPayload(new Date(born), List.of(bdSeq(0)), null, null, null), "NDEATH"));
            send(around, "NBIRTH/E1", born, 0, bdSeq(ndeath ? 1 : 0), named("Rpm", null, 400));
            send(around, "DBIRTH/E1/D1", born + 1, 1, named("B", 1L, 11), named("A", 2L, 12));
            send(around, "DDATA/E1/D1", born + 10, 2, value("B", 1, 13));
            for (int i = 0; i < more; i++) send(around, "DDATA/E1/D1", born + 11 + i, 3 + i, value("A", 2, 14 + i));
            for (int i = 0; i < 3; i++) send(after, "DDATA/E1/D1", born + 20_000 + i * 1000, 3 + more + i, value("B", 1, 20 + 2 * i), value("A", 2, 21 + 2 * i));
            send(after, "NDATA/E1", born + 24_000, 6 + more, named("Rpm", null, 500));
        }

        /** The session before ends with a DBIRTH of the device: two of them then come on one topic. */
        static Rebirth afterADbirth(int last, int every) throws Exception {
            Rebirth r = new Rebirth(every);
            r.send(r.before, "NBIRTH/E1", 1000, 0, bdSeq(0), r.named("Rpm", null, 100));
            r.send(r.before, "DBIRTH/E1/D1", 1001, 1, r.named("A", 1L, 1), r.named("B", 2L, 2));
            for (int q = 2; q <= last; q++) r.send(r.before, "NDATA/E1", 1001 + q, q, r.named("Rpm", null, 100 + q));
            r.send(r.around, "DBIRTH/E1/D1", 3001, last + 1, r.named("C", 1L, 3), r.named("B", 2L, 4));
            r.session = "E1@3000";
            r.send(r.around, "NBIRTH/E1", 3000, 0, bdSeq(0), r.named("Rpm", null, 400));
            r.send(r.around, "DBIRTH/E1/D1", 3001, 1, r.named("B", 1L, 11), r.named("A", 2L, 12));
            r.send(r.around, "DDATA/E1/D1", 3002, 2, r.value("B", 1, 13));
            // Six: when the seq of the session before was taken for one of this session, three behind it show that.
            for (int i = 0; i < 6; i++) r.send(r.after, "DDATA/E1/D1", 23_000 + i * 1000, 3 + i, r.value("B", 1, 14 + 2 * i), r.value("A", 2, 15 + 2 * i));
            r.send(r.after, "NDATA/E1", 30_000, 9, r.named("Rpm", null, 500));
            return r;
        }

        /** The last two messages of the session before are stamped 3000 and 3001, the NBIRTH after it at that time; the first is a DDEATH of the device or not. */
        static Rebirth atOnce(int last, boolean death, long born, int every) throws Exception {
            Rebirth r = new Rebirth(every);
            r.send(r.before, "NBIRTH/E1", 1000, 0, bdSeq(0), r.named("Rpm", null, 100));
            r.send(r.before, "DBIRTH/E1/D1", 1001, 1, r.named("A", 1L, 1), r.named("B", 2L, 2));
            r.send(r.before, "DBIRTH/E1/D2", 1002, 2, r.named("C", 1L, 5));
            for (int q = 3; q <= last; q++) r.send(r.before, "NDATA/E1", 1001 + q, q, r.named("Rpm", null, 100 + q));
            if (death) r.send(r.around, "DDEATH/E1/D1", 3000, last + 1);
            else r.send(r.around, "NDATA/E1", 3000, last + 1, r.named("Rpm", null, 399));
            r.send(r.around, "DDATA/E1/D2", 3001, last + 2, r.value("C", 1, 6));
            r.session = "E1@" + born;
            r.send(r.around, "NBIRTH/E1", born, 0, bdSeq(0), r.named("Rpm", null, 400));
            r.send(r.around, "DBIRTH/E1/D1", born + 1, 1, r.named("B", 1L, 11), r.named("A", 2L, 12));
            r.send(r.around, "DDATA/E1/D1", born + 2, 2, r.value("B", 1, 13));
            for (int i = 0; i < 6; i++) r.send(r.after, "DDATA/E1/D1", 23_000 + i * 1000, 3 + i, r.value("B", 1, 14 + 2 * i), r.value("A", 2, 15 + 2 * i));
            r.send(r.after, "NDATA/E1", 30_000, 9, r.named("Rpm", null, 500));
            return r;
        }

        /** The last two messages of the session before are stamped 3000 and 3001, the NBIRTH after it at that time; both are DATA of the device that is born again. */
        static Rebirth withItsData(int last, int every) throws Exception {
            Rebirth r = new Rebirth(every);
            r.send(r.before, "NBIRTH/E1", 1000, 0, bdSeq(0), r.named("Rpm", null, 100));
            r.send(r.before, "DBIRTH/E1/D1", 1001, 1, r.named("A", 1L, 1), r.named("B", 2L, 2));
            r.send(r.before, "DBIRTH/E1/D2", 1002, 2, r.named("C", 1L, 5));
            for (int q = 3; q <= last; q++) r.send(r.before, "NDATA/E1", 1001 + q, q, r.named("Rpm", null, 100 + q));
            r.send(r.around, "DDATA/E1/D1", 3000, last + 1, r.value("A", 1, 3));
            r.send(r.around, "DDATA/E1/D1", 3001, last + 2, r.value("B", 2, 4));
            long born = 3000;
            r.session = "E1@" + born;
            r.send(r.around, "NBIRTH/E1", born, 0, bdSeq(0), r.named("Rpm", null, 400));
            r.send(r.around, "DBIRTH/E1/D1", born + 1, 1, r.named("B", 1L, 11), r.named("A", 2L, 12));
            r.send(r.around, "DDATA/E1/D1", born + 2, 2, r.value("B", 1, 13));
            for (int i = 0; i < 6; i++) r.send(r.after, "DDATA/E1/D1", 23_000 + i * 1000, 3 + i, r.value("B", 1, 14 + 2 * i), r.value("A", 2, 15 + 2 * i));
            r.send(r.after, "NDATA/E1", 30_000, 9, r.named("Rpm", null, 500));
            return r;
        }

        private Rebirth(int every) {
            besides = Besides.NOTHING;
            this.every = every;
        }

        private void send(List<Sent> to, String topic, long time, int seq, Metric... metrics) {
            SparkplugBPayload p = new SparkplugBPayload(new Date(time), List.of(metrics), (long) seq & 0xFF, null, null);
            String text = topic.substring(0, topic.indexOf('/')) + seq;
            to.add(new Sent(LIVE + topic, p, text));
            if (topic.contains("BIRTH")) to.add(new Sent(CERTIFICATES + LIVE + topic, p, "certificate of " + text));
        }

        private static Metric bdSeq(long v) throws Exception { return metric(new MetricBuilder("bdSeq", MetricDataType.Int64, v)); }

        private Metric named(String name, Long alias, long v) throws Exception {
            names.put(v, name);
            sessions.put(v, session);
            MetricBuilder b = new MetricBuilder(name, MetricDataType.Int64, v);
            return metric(alias == null ? b : b.alias(alias));
        }

        /** With its alias only. */
        private Metric value(String name, long alias, long v) throws Exception {
            names.put(v, name);
            sessions.put(v, session);
            return metric(new MetricBuilder(alias, MetricDataType.Int64, v));
        }

        private static Metric metric(MetricBuilder b) throws Exception { return b.timestamp(null).createMetric(); }

        void all() {
            List<List<Sent>> all = new ArrayList<>();
            all(new ArrayList<>(), around, all);
            all.parallelStream().forEach(order -> {
                if (besides == Besides.NOTHING) run(order, -1, 0, false);
                else for (int i = 0; i < order.size(); i++) {
                    if (besides == Besides.ONE_LOST) run(order, i, 0, false);
                    else for (int sent = order.subList(0, i).stream().mapToInt(around::indexOf).max().orElse(-1) + 1; sent <= around.size(); sent++) {
                        run(order, i, sent, false);
                        run(order, i, sent, true);
                    }
                }
            });
        }

        private static void all(List<Sent> order, List<Sent> left, List<List<Sent>> to) {
            if (left.isEmpty()) {
                to.add(List.copyOf(order));
                return;
            }
            Set<String> topics = new HashSet<>();
            for (int i = 0; i < left.size(); i++) {
                if (!topics.add(left.get(i).topic)) continue;   // one before it on its topic comes first
                List<Sent> rest = new ArrayList<>(left);
                order.add(rest.remove(i));
                all(order, rest, to);
                order.remove(order.size() - 1);
            }
        }

        /** With a reconnect: before the message at that place, when the broker had so many, and answers with the certificates in this or the other order. */
        private void run(List<Sent> order, int at, int sent, boolean nbirthLast) {
            if (besides == Besides.ONE_LOST && order.get(at).topic.startsWith(CERTIFICATES)) return;
            long[] now = {0};
            JsonBridgeCore core = new JsonBridgeCore("G1", () -> now[0], 16, 500);
            Map<String, Long> live = new TreeMap<>(), got = new HashMap<>();
            Map<String, Long> newest = new HashMap<>();
            boolean[] wrong = {false, false, false}, born = {false, false};   // born: the NBIRTH of the next session came, live or as certificate; one that is wrong came after that
            Consumer<List<Publication>> check = out -> {
                for (Publication p : out) {
                    if (p.topic().contains("_status")) continue;
                    String name = p.topic().substring(p.topic().lastIndexOf('/') + 1);
                    live.remove(name);
                    if (!p.json().contains("\"state\":\"LIVE\"")) continue;
                    int i = p.json().indexOf("\"value\":") + 8;
                    long v = Long.parseLong(p.json().substring(i, p.json().indexOf(',', i)));
                    live.put(name, v);
                    wrong[0] |= !name.equals(names.get(v));
                    wrong[1] |= !p.json().contains("\"generation\":\"" + sessions.get(v) + "\"");
                    born[1] |= born[0] && (!name.equals(names.get(v)) || !p.json().contains("\"generation\":\"" + sessions.get(v) + "\""));
                    wrong[2] |= newest.merge(name, v, Math::max) > v;   // an earlier one after a later one
                }
            };
            Map<String, SparkplugBPayload> certificates = new TreeMap<>();
            Consumer<Sent> arrives = s -> {
                born[0] |= s.topic.contains("/NBIRTH/") && around.contains(s);
                if (s.topic.startsWith(CERTIFICATES)) certificates.put(s.topic, s.payload);
                else for (Metric m : s.payload.getMetrics()) if (names.containsKey(m.getValue())) got.merge(names.get(m.getValue()), (Long) m.getValue(), Math::max);
                check.accept(core.onMessage(s.topic, s.payload));
            };
            boolean[] stillAsking = {false};
            Runnable quiet = () -> {
                for (int i = 0; i < 24; i++) {
                    now[0] += 500;
                    check.accept(core.tick());
                    boolean asks = !core.drainCertificateRequests().isEmpty();
                    if (asks && i >= 18) stillAsking[0] = true;   // answered for 9 s, and nothing else came
                    if (asks) certificates.forEach((t, p) -> check.accept(core.onMessage(t, p)));
                }
            };
            for (Sent s : before) arrives.accept(s);
            now[0] += 10_000;
            for (int i = 0; i < order.size(); i++) {
                now[0] += every;
                if (i == at && besides == Besides.RECONNECT) {
                    check.accept(core.disconnected());
                    now[0] += 1000;
                    check.accept(core.reconnected());
                    for (Sent s : around.subList(0, sent)) if (s.topic.startsWith(CERTIFICATES)) certificates.put(s.topic, s.payload);
                    List<String> topics = new ArrayList<>(certificates.keySet());   // the broker keeps the last ones
                    if (!nbirthLast) Collections.reverse(topics);
                    for (String topic : topics) {
                        born[0] |= topic.contains("/NBIRTH/") && around.stream().anyMatch(s -> s.payload == certificates.get(topic));
                        check.accept(core.onMessage(topic, certificates.get(topic)));
                    }
                }
                if (around.indexOf(order.get(i)) < sent && i >= at && at >= 0 && besides == Besides.RECONNECT) continue;   // sent before the bridge subscribed again
                if (i != at || besides != Besides.ONE_LOST) arrives.accept(order.get(i));
                check.accept(core.tick());
            }
            quiet.run();
            String text = (at < 0 ? "" : besides + " at " + at + (sent > 0 ? " sent " + sent + (nbirthLast ? " NBIRTH last" : "") : "") + ": ") + String.join(" ", order.stream().map(Sent::text).toList());
            Map<String, Long> then = new TreeMap<>(live);
            boolean replaced = live.entrySet().stream().anyMatch(e -> e.getValue() < got.getOrDefault(e.getKey(), 0L));
            boolean[] notAtOnce = {false};
            for (Sent s : after) {
                now[0] += 1000;
                arrives.accept(s);
                quiet.run();
                if (!s.payload.getMetrics().stream().allMatch(m -> m.getValue().equals(live.get(names.get(m.getValue()))))) notAtOnce[0] = true;
            }
            synchronized (this) {
                orders++;
                if (wrong[0]) wrongName.add(text);
                if (wrong[1]) wrongSession.add(text);
                if (born[1]) unexplained.add(text);
                if (notAtOnce[0]) later.add(text);
                if (wrong[2]) back.add(text);
                if (stillAsking[0] || !core.drainCertificateRequests().isEmpty()) asking.add(text);
                if (then.entrySet().stream().anyMatch(e -> !e.getKey().equals(names.get(e.getValue())))) stays.add(then + " " + text);
                if (replaced) old.add(then + " " + text);
                if (!Long.valueOf(24).equals(live.get("B")) || !Long.valueOf(25).equals(live.get("A")) || !Long.valueOf(500).equals(live.get("Rpm"))) notBack.add(live + " " + text);
            }
        }

        @Override public String toString() {
            return "wrong though the NBIRTH came " + unexplained.size() + ", wrong names " + wrongName.size() + ", of them staying " + stays.size() + ", wrong sessions " + wrongSession.size() + ", back to earlier values " + back.size() + ", back only later " + later.size() + ", asking " + asking.size() + ", old values " + old.size() + ", not back " + notBack.size();
        }
    }

    /**
     * With -1 ms the last message of a session is stamped after the next NBIRTH. When that session sent hardly anything, its
     * seq and its time then both fit the next one: that is left out (contract, limits).
     */
    @Test void noOrderShowsAWrongNameOrSessionOrAnOldValue() throws Exception {
        for (int last : new int[] {2, 10, 40, 200}) for (int millis : new int[] {-1, 0, 1, 50}) for (int more : new int[] {0, 1, 2}) for (boolean ndeath : new boolean[] {false, true}) {
            if (last == 2 && millis <= 0 || more > 0 && ndeath) continue;
            Rebirth r = new Rebirth(last, millis, ndeath, more, Besides.NOTHING);
            check(r, true);
            assertEquals(List.of(), first(r.later), "back only with a later message; " + r);
        }
    }

    /**
     * The same with arrivals so far apart that the reorder window ends in between. What comes long before its NBIRTH may be
     * read as one of the session before until that comes; nothing of it stays, and no replaced value stays LIVE.
     */
    @Test void norDoesItStayWhenTheMessagesComeSlowly() throws Exception {
        for (int every : new int[] {170, 499, 500, 501, 700}) for (int last : new int[] {2, 10, 40}) for (int millis : new int[] {1, 50}) for (boolean ndeath : new boolean[] {false, true}) {
            Rebirth r = new Rebirth(last, millis, ndeath, 0, Besides.NOTHING);
            r.every = every;
            check(r, false);
        }
    }

    /** When the seq fits both sessions and what would tell them apart is lost, a value may be read as one of the session before until the NBIRTH comes. */
    @Test void norWhenOneMessageIsLost() throws Exception {
        for (int last : new int[] {2, 10, 40, 200}) for (int millis : new int[] {-1, 1}) for (boolean ndeath : new boolean[] {false, true}) {
            if (millis > 0 || last > 2 && !ndeath) check(new Rebirth(last, millis, ndeath, 0, Besides.ONE_LOST), last > 2);
        }
    }

    /**
     * After a reconnect the certificates tell the session. DATA of the next one that comes before its NBIRTH and that
     * one's certificate is read as one of the session before until one of them comes (contract, limits); nothing of it stays.
     */
    @Test void afterAReconnectOnlyDataBeforeTheNbirthIsReadAsOfTheSessionBefore() throws Exception {
        for (int last : new int[] {2, 10, 40, 200}) check(new Rebirth(last, 1, false, 0, Besides.RECONNECT), false);
        check(new Rebirth(40, 1, true, 0, Besides.RECONNECT), false);
    }

    /**
     * A DBIRTH of the session before, stamped after the next NBIRTH. Its place on the topic tells which of the two is the later one,
     * so no name stays wrong. When they come slowly, a value may show the session before until its NBIRTH comes (contract, limits).
     */
    @Test void aDbirthJustBeforeTheNextSessionDoesNotNameItsValues() throws Exception {
        for (int every : new int[] {5, 170, 600}) for (int last : new int[] {2, 3, 5, 12, 40}) {
            Rebirth r = Rebirth.afterADbirth(last, every);
            r.all();
            String text = every + " ms, last " + last + ", " + r.orders + " orders: " + r;
            assertEquals(1260, r.orders, text);
            assertEquals(List.of(), first(r.wrongName), text);
            assertEquals(List.of(), first(r.notBack), "not back; " + text);
            assertEquals(List.of(), first(r.old), "a replaced value stays LIVE; " + text);
            assertEquals(List.of(), first(r.asking), "certificates are asked for without end; " + text);
            if (every == 5) assertEquals(List.of(), first(r.wrongSession), text);
        }
    }

    /** Seq and time do not tell of which session these are; the device always comes back, however slowly they come. */
    @Test void aDeviceComesBackWhenTheSessionBeforeEndedTogetherWithTheNbirth() throws Exception {
        for (int every : new int[] {5, 170, 600}) for (int last : new int[] {2, 5, 40, 252}) for (boolean death : new boolean[] {false, true}) for (long born : new long[] {3000, 3002}) {
            Rebirth r = Rebirth.atOnce(last, death, born, every);
            r.all();
            String text = every + " ms, last " + last + ", " + death + ", " + born + ", " + r.orders + " orders: " + r;
            assertEquals(5040, r.orders, text);
            assertEquals(List.of(), first(r.notBack), "not back; " + text);
            assertEquals(List.of(), first(r.wrongName), text);
            assertEquals(List.of(), first(r.asking), "certificates are asked for without end; " + text);
            assertEquals(List.of(), first(r.old), "a replaced value stays LIVE; " + text);
            if (every == 5) assertEquals(List.of(), first(r.wrongSession), text);
        }
    }

    /** Its last DATA and the first DATA of the next session come on one topic: none of them is read with the names of the other session. */
    @Test void theLastDataOfADeviceIsNotReadWithTheNamesOfItsNextBirth() throws Exception {
        for (int every : new int[] {5, 170}) for (int last : new int[] {2, 5, 40, 252}) {
            Rebirth r = Rebirth.withItsData(last, every);
            r.all();
            String text = every + " ms, last " + last + ", " + r.orders + " orders: " + r;
            assertEquals(840, r.orders, text);
            assertEquals(List.of(), first(r.wrongName), text);
            assertEquals(List.of(), first(r.stays), "a wrong name stays; " + text);
            assertEquals(List.of(), first(r.old), "a replaced value stays LIVE; " + text);
            assertEquals(List.of(), first(r.notBack), "not back; " + text);
            assertEquals(List.of(), first(r.asking), "certificates are asked for without end; " + text);
        }
    }

    private static void check(Rebirth r, boolean never) {
        r.all();
        String text = r.orders + " orders: " + r;
        assertTrue(r.orders >= 2520, text);
        assertEquals(List.of(), first(r.unexplained), "wrong though the NBIRTH came; " + text);
        assertEquals(List.of(), first(r.stays), "a wrong name stays; " + text);
        assertEquals(List.of(), first(r.old), "a replaced value stays LIVE; " + text);
        assertEquals(List.of(), first(r.notBack), "not back; " + text);
        assertEquals(List.of(), first(r.asking), "certificates are asked for without end; " + text);
        if (!never) return;
        assertEquals(List.of(), first(r.wrongName), text);
        assertEquals(List.of(), first(r.wrongSession), text);
        assertEquals(List.of(), first(r.back), "an earlier value after a later one; " + text);
    }

    private static List<String> first(List<String> orders) {
        return orders.stream().sorted().limit(3).toList();
    }
}
