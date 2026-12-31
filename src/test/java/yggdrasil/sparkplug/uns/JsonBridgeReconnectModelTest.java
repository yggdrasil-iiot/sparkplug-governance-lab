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

import org.eclipse.tahu.message.model.Metric.MetricBuilder;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.eclipse.tahu.message.model.SparkplugBPayload.SparkplugBPayloadBuilder;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * One edge with one device, a broker that keeps certificates, and a bridge that loses the broker, at random (fixed
 * seeds). Two neighbouring messages of a session may change places, as in a clustered broker; after a reconnect the certificates arrive one by one,
 * in any order, between live messages. Every value is unique, so each LIVE value can be compared with what was sent:
 * its topic and its generation must be right, and once the certificates are in, the next value must be LIVE.
 * An NBIRTH or NDEATH may change places as well, and the last messages of an interruption may still arrive after it.
 */
class JsonBridgeReconnectModelTest {

    private static final String CERT = "$sparkplug/certificates/", NBIRTH = "spBv1.0/G1/NBIRTH/E1", DBIRTH = "spBv1.0/G1/DBIRTH/E1/D1";

    private record Message(String topic, SparkplugBPayload payload) { }

    private final Map<Long, String> sent = new HashMap<>();   // value -> topic and generation it belongs to
    private final Map<String, SparkplugBPayload> retained = new HashMap<>(), replaced = new HashMap<>();   // and the one before it
    private final Deque<Message> certificates = new ArrayDeque<>();
    private final List<String> log = new ArrayList<>();
    private Random random;
    private JsonBridgeCore core;
    private boolean connected, deviceAlive;
    private long now, session, bdSeq, seq, value;
    private String aliased, nodeAliased;
    private boolean reorder, sessionsToo, underWay;
    private final List<Message> lost = new ArrayList<>();         // the last ones sent while disconnected
    private final Deque<Message> arriving = new ArrayDeque<>();   // of those, the ones that still arrive
    private final java.util.Set<Long> announced = new java.util.HashSet<>();   // sessions whose NBIRTH or certificate has come since the reconnect
    private final Map<String, Long> newest = new HashMap<>();     // topic -> its last LIVE value
    private Message late;
    private boolean heard;   // a live message since the reconnect: before it, the bridge has no seq to compare with

    private void begin(int seed) throws Exception {
        random = new Random(seed);
        core = new JsonBridgeCore("G1", () -> now, JsonBridgeCore.DEFAULT_WINDOW_MESSAGES, JsonBridgeCore.DEFAULT_WINDOW_MILLIS);
        sent.clear();
        retained.clear();
        replaced.clear();
        certificates.clear();
        log.clear();
        lost.clear();
        arriving.clear();
        announced.clear();
        newest.clear();
        liveNow.clear();
        lastLive = 0;
        connected = true;
        late = null;
        now = 1000;
        bdSeq = -1;
        nbirth();
        dbirth();
    }

    private void publish(String topic, SparkplugBPayload payload) throws Exception {
        log.add((connected ? "" : "(lost) ") + topic + " seq " + payload.getSeq() + " at " + now);
        boolean birth = topic.equals(NBIRTH) || topic.equals(DBIRTH);
        if (birth && retained.containsKey(topic)) replaced.put(topic, retained.get(topic));
        if (birth) retained.put(topic, payload);
        if (!connected) {
            lost.add(new Message(topic, payload));
            if (lost.size() > 3) lost.remove(0);
            return;
        }
        while (!arriving.isEmpty()) arrive();
        if (birth && reorder && random.nextInt(3) == 0) {   // the broker may send the certificate before the birth, and before a message in between
            log.add(CERT + topic + " of " + now + " (before the birth)");
            deliver(CERT + topic, payload);
        }
        boolean session = topic.contains("NBIRTH") || topic.contains("NDEATH");
        if (late != null && late.topic().equals(topic)) flush();   // a topic keeps its order
        if ((!session || sessionsToo) && late == null && reorder && heard && random.nextInt(8) == 0) {
            late = new Message(topic, payload);
            log.add("  (arrives after the next one)");
        } else {
            if (session && !sessionsToo) flush();
            deliver(topic, payload);
            heard = true;
            flush();
        }
        if (birth) {   // the broker publishes the new certificate too; one of the same topic still under way is older
            certificates.removeIf(m -> m.topic().equals(CERT + topic));
            certificates.add(new Message(CERT + topic, payload));
        }
    }

    private void flush() throws Exception {
        Message m = late;
        late = null;
        if (m == null) return;
        log.add("  now " + m.topic() + " seq " + m.payload().getSeq());
        deliver(m.topic(), m.payload());
    }

    private void arrive() throws Exception {
        Message m = arriving.poll();
        if (m == null) return;
        log.add("  still arrives: " + m.topic() + " seq " + m.payload().getSeq());
        deliver(m.topic(), m.payload());
        heard = true;
    }

    private void deliver(String topic, SparkplugBPayload payload) throws Exception {
        if (topic.endsWith(NBIRTH)) announced.add(payload.getTimestamp().getTime());
        take(core.onMessage(topic, payload));
    }

    private void take(List<Publication> published) throws Exception {
        for (Publication p : published) {
            if (p.topic().contains("/_status/")) continue;
            JsonNode n = new ObjectMapper().readTree(p.json());
            if (p.topic().contains("/D1/")) {   // what the topic shows now, not the best it ever showed
                if ("LIVE".equals(n.path("state").asText())) liveNow.put(p.topic(), n.get("value").asLong());
                else liveNow.remove(p.topic());
                lastLive = liveNow.values().stream().mapToLong(v -> v).max().orElse(0);
            }
            if (!"LIVE".equals(n.path("state").asText())) continue;
            String truth = sent.get(n.get("value").asLong());
            if ((sessionsToo || underWay) && !announced.contains(Long.parseLong(truth.substring(truth.indexOf('@') + 1)))) continue;   // the bridge cannot know that session yet
            assertEquals(truth, p.topic() + " " + n.get("generation").asText(), () -> String.join("\n", log));
            Long before = newest.put(p.topic(), n.get("value").asLong());
            assertTrue(before == null || before <= n.get("value").asLong(), () -> "an older value is LIVE again: " + p + "\n" + String.join("\n", log));
        }
    }

    private long lastLive;
    private final Map<String, Long> liveNow = new HashMap<>();

    private SparkplugBPayloadBuilder payload() {
        return new SparkplugBPayloadBuilder().setTimestamp(new Date(now)).setSeq(seq++ & 0xFF);
    }

    private void nbirth() throws Exception {
        session = now;
        seq = 0;
        bdSeq = !sessionsToo && !underWay && random.nextInt(3) == 0 ? 0 : bdSeq + 1;   // 0: the process started again
        deviceAlive = false;
        publish(NBIRTH, payload().addMetric(new MetricBuilder("bdSeq", MetricDataType.Int64, bdSeq).createMetric())
                .addMetric(new MetricBuilder(nodeAliased = random.nextBoolean() ? "Speed" : "Load", MetricDataType.Int64, nextOfNode()).alias(7L).createMetric())
                .createPayload());
    }

    private long nextOfNode() {
        sent.put(++value, "uns/v1/G1/E1/_node/" + nodeAliased + " E1@" + session);
        return value;
    }

    private void ndata() throws Exception {
        MetricBuilder m = random.nextBoolean() ? new MetricBuilder(7L, MetricDataType.Int64, nextOfNode())
                : new MetricBuilder(nodeAliased, MetricDataType.Int64, nextOfNode());
        publish("spBv1.0/G1/NDATA/E1", payload().addMetric(m.createMetric()).createPayload());
    }

    private void dbirth() throws Exception {
        aliased = random.nextBoolean() ? "Pressure" : "Temperature";
        deviceAlive = true;
        publish(DBIRTH, payload().addMetric(new MetricBuilder(aliased, MetricDataType.Int64, next()).alias(7L).createMetric()).createPayload());
    }

    private long next() {
        sent.put(++value, "uns/v1/G1/E1/D1/" + aliased + " E1@" + session);
        return value;
    }

    private void ddata() throws Exception {
        MetricBuilder m = random.nextBoolean() ? new MetricBuilder(7L, MetricDataType.Int64, next())
                : new MetricBuilder(aliased, MetricDataType.Int64, next());
        publish("spBv1.0/G1/DDATA/E1/D1", payload().addMetric(m.createMetric()).createPayload());
    }

    private void ndeath() throws Exception {
        publish("spBv1.0/G1/NDEATH/E1", new SparkplugBPayloadBuilder().setTimestamp(new Date(session))
                .addMetric(new MetricBuilder("bdSeq", MetricDataType.Int64, bdSeq).createMetric()).createPayload());
    }

    private void reconnect() throws Exception {
        connected = true;
        heard = false;
        log.add("reconnected");
        take(core.reconnected());
        announced.clear();
        if (underWay) arriving.addAll(lost.subList(random.nextInt(lost.size() + 1), lost.size()));
        lost.clear();
        List<Message> all = new ArrayList<>();
        retained.forEach((t, p) -> all.add(new Message(CERT + t, p)));
        java.util.Collections.shuffle(all, random);
        certificates.clear();
        certificates.addAll(all);
        if (random.nextInt(3) > 0) return;
        List<String> order = new ArrayList<>();   // the broker still has some earlier ones, and sends the new ones after them
        for (String t : retained.keySet()) { order.add(t); if (replaced.containsKey(t)) order.add(t); }
        java.util.Collections.shuffle(order, random);
        java.util.Set<String> first = new java.util.HashSet<>();
        for (String t : order) {
            SparkplugBPayload p = first.add(t) && replaced.containsKey(t) ? replaced.get(t) : retained.get(t);
            log.add(CERT + t + " of " + p.getTimestamp().getTime() + " (at once)");
            deliver(CERT + t, p);
        }
        certificates.clear();
    }

    /** The bridge subscribes again: the broker sends its retained certificates once more. */
    private void answer() {
        if (connected && !core.drainCertificateRequests().isEmpty()) retained.forEach((t, p) -> certificates.add(new Message(CERT + t, p)));
    }

    private void certificate() throws Exception {
        answer();
        if (connected && random.nextBoolean()) arrive();
        Message m = certificates.poll();
        if (m == null || !connected) return;
        log.add(m.topic() + " of " + m.payload().getTimestamp().getTime());
        deliver(m.topic(), m.payload());
    }

    @Test void noValueIsLiveUnderAnotherNameOrGeneration_andValuesComeBack() throws Exception {
        run();
    }

    @Test void theSameWhenNeighboursChangePlaces() throws Exception {
        reorder = true;
        run();
    }

    @Test void theSameWhenAnNbirthOrNdeathChangesPlacesToo() throws Exception {
        reorder = sessionsToo = true;
        run();
    }

    @Test void theSameWhenTheLastMessagesOfAnInterruptionStillArrive() throws Exception {
        underWay = true;
        run();
    }

    private void run() throws Exception {
        for (int seed = 0; seed < 3000; seed++) {
            begin(seed);
            for (int step = 0; step < 60; step++) {
                now += random.nextInt(3);   // several messages can share a millisecond
                int r = random.nextInt(22);
                if (r < 6 && deviceAlive) ddata();
                else if (r < 8) dbirth();
                else if (r == 8 && deviceAlive) {
                    publish("spBv1.0/G1/DDEATH/E1/D1", payload().createPayload());
                    deviceAlive = false;
                } else if (r == 9) {
                    if (random.nextBoolean()) ndeath();
                    now += 1;
                    nbirth();
                } else if (r == 10) {
                    connected = false;
                    late = null;
                    arriving.clear();
                    log.add("disconnected");
                    if (random.nextBoolean()) {   // else the loss is noticed only when the connection is back
                        take(core.disconnected());
                        now += 1000;   // past the reorder window
                        take(core.tick());
                        assertEquals(0, lastLive, () -> String.join("\n", log));
                    }
                } else if (r < 13 && !connected) reconnect();
                else if (r > 19) ndata();
                else certificate();
            }
            if (!connected) reconnect();
            while (!arriving.isEmpty()) arrive();
            flush();
            boolean swap = reorder;
            reorder = false;   // settled: from here on everything arrives in order
            while (!certificates.isEmpty()) certificate();
            if (!deviceAlive) dbirth();
            now += 1;
            ddata();
            reorder = swap;
            now += JsonBridgeCore.DEFAULT_WINDOW_MILLIS;
            take(core.tick());   // a message lost before leaves a gap, which the window closes
            for (int i = 0; i < 2; i++) {   // the names after a gap are asked for twice
                answer();
                while (!certificates.isEmpty()) certificate();
            }
            int s = seed;
            assertEquals(value, lastLive, () -> "seed " + s + ": the value after recovery is not LIVE\n" + String.join("\n", log));
        }
    }
}
