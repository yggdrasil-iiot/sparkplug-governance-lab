package yggdrasil.sparkplug.uns;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Date;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.Metric.MetricBuilder;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.eclipse.tahu.message.model.SparkplugBPayload.SparkplugBPayloadBuilder;
import org.junit.jupiter.api.Test;

/**
 * Births with changing names, reported by exception, mixed at random with lost connections, bridge restarts, lost
 * messages (not the NBIRTH: without it {@code seq} cannot tell two sessions apart) and the certificates of the broker. Whatever the order: a value the newest birth the bridge has received
 * names is never cleared, and once all is quiet nothing is left that the last births, when received, do not name. Seeds are fixed;
 * {@code -Dvanish.model.seeds=<n>} runs more.
 */
class JsonBridgeVanishModelTest {

    private static final long VANISH = 2000;
    private static final String CERTIFICATES = "$sparkplug/certificates/";
    private static final String NODE = "_node";

    /** One birth: its order over the whole run, the NBIRTH it follows, and its names. */
    private record Birth(int order, int session, Set<String> names) { }

    private record Message(String topic, SparkplugBPayload payload, Birth birth) { }

    /** @param kept sent for a subscription; one sent for a new birth is not read outside a recovery (contract §10.2) */
    private record Certificate(Message message, boolean kept) { }

    private static final class Run {
        final Random random;
        final boolean loss, late;
        long now;
        long edgeClock = 1_000_000;
        int seq, order, session;
        int seen;   // the newest session of which any NBIRTH came, also a certificate that may not be read
        final Map<String, Birth> born = new HashMap<>();         // what the edge has born; a device is absent when it is dead
        final Map<String, Birth> received = new HashMap<>();     // the newest birth the bridge has received
        final Map<String, Birth> possible = new HashMap<>();     // the same with certificates it may or may not have read
        final Deque<Message> live = new ArrayDeque<>();
        final Map<String, Deque<Certificate>> certificates = new HashMap<>();   // a topic keeps its order, topics do not
        final List<Message> recent = new ArrayList<>();
        final Map<String, Message> kept = new HashMap<>();
        final Map<String, String> retained = new HashMap<>();
        final List<String> log = new ArrayList<>();
        boolean connected = true;
        JsonBridgeCore core = core();

        Run(long seed, boolean loss, boolean late) {
            this.late = late;
            random = new Random(seed);
            this.loss = loss;
        }

        JsonBridgeCore core() {
            return new JsonBridgeCore("G1", () -> now, 16, 500, VANISH, Map.of());
        }

        Set<String> some(Set<String> of) {
            Set<String> names = new TreeSet<>();
            for (String n : of) if (random.nextInt(2) == 0) names.add(n);
            return names;
        }

        void send(String type, String device, Set<String> names) throws Exception {
            edgeClock += 1 + random.nextInt(20);
            boolean nbirth = type.equals("NBIRTH");
            if (nbirth) seq = 0;
            SparkplugBPayloadBuilder b = new SparkplugBPayloadBuilder().setTimestamp(new Date(edgeClock)).setSeq((long) (seq++ & 0xFF));
            if (nbirth) b.addMetric(new MetricBuilder("bdSeq", MetricDataType.Int64, (long) session).createMetric());
            long alias = random.nextInt(3);
            for (String n : names) {
                MetricBuilder metric = new MetricBuilder(n, MetricDataType.Double, (double) order);
                if (type.endsWith("BIRTH")) metric.alias((device.equals(NODE) ? 100 : 200) + (alias++ + n.charAt(0)) % 3);   // other aliases in each birth
                b.addMetric(metric.createMetric());
            }
            String topic = "spBv1.0/G1/" + type + "/E1" + (device.equals(NODE) ? "" : "/" + device);
            Birth birth = null;
            if (type.endsWith("BIRTH")) {
                if (nbirth) {
                    session++;
                    born.clear();
                }
                birth = new Birth(++order, session, names);
                born.put(device, birth);
            } else if (type.equals("DDEATH")) born.remove(device);
            Message m = new Message(topic, b.createPayload(), birth);
            boolean lost = !connected || loss && random.nextInt(12) == 0 && !nbirth;
            log.add("edge " + topic + " seq " + m.payload().getSeq() + " t" + edgeClock + " " + names + (lost ? " LOST" : ""));
            if (!lost) live.add(m);
            recent.add(m);   // the edge's last two messages
            if (recent.size() > 2) recent.remove(0);
            if (birth != null) {
                kept.put(topic, m);
                if (connected) certificates.computeIfAbsent(topic, k -> new ArrayDeque<>()).add(new Certificate(m, false));
            }
        }

        void edge() throws Exception {
            Set<String> all = Set.of("A", "B", "C");
            int x = random.nextInt(12);
            if (session == 0 || x == 0) send("NBIRTH", NODE, some(all));
            else if (x < 4) send("DBIRTH", "D1", some(all));
            else if (x == 4 && born.containsKey("D1")) send("DDEATH", "D1", Set.of());
            else if (x < 8) send("NDATA", NODE, some(born.get(NODE).names()));
            else if (born.containsKey("D1")) send("DDATA", "D1", some(born.get("D1").names()));
        }

        void receive(Message m, boolean certificate, boolean read) throws Exception {
            log.add("bridge " + (certificate ? "CERT " : "") + m.topic() + " seq " + m.payload().getSeq() + " t" + m.payload().getTimestamp().getTime());
            String device = m.topic().endsWith("/D1") ? "D1" : NODE;
            if (m.birth() != null && device.equals(NODE)) seen = Math.max(seen, m.birth().session());
            if (m.birth() != null) possible.merge(device, m.birth(), (a, b) -> a.order() > b.order() ? a : b);
            if (m.birth() != null && read) received.merge(device, m.birth(), (a, b) -> a.order() > b.order() ? a : b);
            take(core.onMessage((certificate ? CERTIFICATES : "") + m.topic(), m.payload()));
        }

        void take(List<Publication> publications) {
            for (Publication p : publications) {
                if (p.topic().contains("/_status/")) continue;
                log.add("  => " + p.topic() + " " + p.json());
                if (!p.json().isEmpty()) {
                    retained.put(p.topic(), p.json());
                    continue;
                }
                retained.remove(p.topic());
                String[] t = p.topic().split("/");
                Birth birth = received.get(t[4]);
                boolean named = birth != null && birth.names().contains(t[5]) && possible.get(t[4]).names().contains(t[5]) && birth.session() >= seen;
                assertFalse(named, () -> "cleared " + p.topic() + " although the newest birth names it");
            }
        }

        boolean deliver() throws Exception {
            List<String> topics = new ArrayList<>(certificates.keySet());
            int i = random.nextInt(topics.size() + 1);
            if (i < topics.size()) {
                Deque<Certificate> q = certificates.get(topics.get(i));
                Certificate c = q.poll();
                if (q.isEmpty()) certificates.remove(topics.get(i));
                receive(c.message(), true, c.kept());
            } else if (!live.isEmpty()) {
                Message first = live.poll(), second = live.peek();
                if (late && second != null && !(first.topic() + second.topic()).contains("/NBIRTH/") && !second.topic().equals(first.topic()) && random.nextInt(6) == 0) {   // one of another topic overtakes it
                    live.poll();
                    live.addFirst(first);
                    first = second;
                }
                receive(first, false, true);
            }
            return !live.isEmpty() || !certificates.isEmpty();
        }

        void subscribe() {
            connected = true;
            certificates.clear();
            for (int i = 0; late && i < recent.size(); i++) live.add(recent.get(i));   // still on their way when the bridge subscribed
            kept.forEach((topic, m) -> certificates.put(topic, new ArrayDeque<>(List.of(new Certificate(m, true)))));
        }

        void tick(long millis) {
            now += millis;
            log.add("tick " + now);
            take(core.tick());
            if (connected && !core.drainCertificateRequests().isEmpty()) {
                kept.forEach((topic, m) -> certificates.computeIfAbsent(topic, k -> new ArrayDeque<>()).add(new Certificate(m, true)));
            }
        }

        void run() throws Exception {
            for (int i = 0, n = 10 + random.nextInt(60); i < n; i++) {
                int x = random.nextInt(20);
                if (x < 7) edge();
                else if (x < 14 && connected) deliver();
                else if (x < 16) tick(random.nextInt(4) == 0 ? VANISH / 2 : 100 + random.nextInt(600));
                else if (x == 16 && connected && (!late || live.isEmpty())) {
                    log.add("--- lost");
                    connected = false;
                    live.clear();
                    certificates.clear();
                    if (random.nextBoolean()) take(core.disconnected());
                } else if (x == 17 && !connected) {
                    log.add("--- reconnected");
                    boolean restart = random.nextInt(3) == 0;
                    if (restart) {
                        log.add("--- bridge restarted");
                        core = core();
                        received.clear();   // it knows only what it is sent from now on
                        possible.clear();
                        seen = 0;
                        take(core.restore(new HashMap<>(retained)));
                    } else take(core.reconnected());
                    subscribe();
                }
            }
            if (!connected) {
                log.add("--- reconnected");
                take(core.reconnected());
                subscribe();
            }
            while (session == 0) edge();
            send("NDATA", NODE, born.get(NODE).names());
            for (int i = 0; i < 16; i++) {   // quiet: no births, every device reports
                for (Map.Entry<String, Birth> e : born.entrySet()) {
                    Set<String> names = new TreeSet<>(e.getValue().names());
                    if (names.size() > 1) names.remove(names.iterator().next());   // one of them does not change
                    send(e.getKey().equals(NODE) ? "NDATA" : "DDATA", e.getKey(), names);
                }
                while (deliver()) { }
                tick(700);
            }
            if (late) return;   // a late message of the session before can leave its value: seq fits both (contract, known limit)
            for (String topic : retained.keySet()) {
                String[] t = topic.split("/");
                if (t.length < 6 || !born.containsKey(t[4]) || born.get(t[4]).names().isEmpty()) continue;
                if (received.get(t[4]) != born.get(t[4])) continue;   // lost: the bridge cannot know what it leaves out
                assertTrue(born.get(t[4]).names().contains(t[5]), () -> "left for ever: " + topic + " " + retained.get(topic));
            }
        }
    }

    private static void run(boolean loss, boolean late) {
        int seeds = Integer.getInteger("vanish.model.seeds", 4000), failed = 0;
        String first = "";
        for (int seed = 0; seed < seeds; seed++) {
            Run run = new Run(seed, loss, late);
            try {
                run.run();
            } catch (Throwable e) {
                if (failed++ == 0 || run.log.size() < first.lines().count()) first = "seed " + seed + ": " + e + "\n" + String.join("\n", run.log);
            }
        }
        assertEquals(0, failed, failed + " of " + seeds + " runs; the shortest: " + first);
    }

    @Test void namedValuesStayAndOthersGo() {
        run(false, false);
    }

    @Test void namedValuesStayAndOthersGo_withLostMessages() {
        run(true, false);
    }

    @Test void namedValuesStayAndOthersGo_withLateMessages() {
        run(false, true);
    }
}
