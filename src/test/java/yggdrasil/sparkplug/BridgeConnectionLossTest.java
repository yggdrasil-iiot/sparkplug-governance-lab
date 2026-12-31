package yggdrasil.sparkplug;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;

import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.tahu.message.SparkplugBPayloadEncoder;
import org.eclipse.tahu.message.model.Metric.MetricBuilder;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.SparkplugBPayload.SparkplugBPayloadBuilder;
import org.junit.jupiter.api.Test;

/** The bridge's own MQTT connections, against a broker that speaks just enough MQTT 3.1.1 to lose them one at a time. */
class BridgeConnectionLossTest {

    private static final String RPM = "uns/v1/G1/E1/_node/Rpm", LIVE = "spBv1.0/G1/#", BRIDGE = "uns/v1/_bridge/b";

    @Test void valuesGoStaleWhileOnlyTheInputConnectionIsLost() throws Exception {
        try (MiniBroker broker = new MiniBroker()) {
            SparkplugToJsonBridge bridge = liveBridge(broker);
            try {
                broker.refuseSub = true;
                broker.cut("b-sub");
                await("STALE without the input connection", () -> broker.last(RPM).contains("\"state\":\"STALE\""));
                assertEquals(1, broker.connects.get("b-pub"));   // the other connection is not disturbed
            } finally {
                bridge.close();
            }
        }
    }

    /** Tahu reads a metric without a datatype as null. An exception in the callback would make the client close the connection. */
    @Test void aMetricWithoutADatatypeDoesNotEndTheConnection() throws Exception {
        try (MiniBroker broker = new MiniBroker()) {
            SparkplugToJsonBridge bridge = liveBridge(broker);
            try {
                broker.send("spBv1.0/G1/NDATA/E1", new SparkplugBPayloadEncoder().getBytes(new SparkplugBPayloadBuilder().setTimestamp(new Date()).setSeq(2L)
                        .addMetric(new MetricBuilder("Rpm", MetricDataType.Int32, 6).createMetric()).createPayload(), true));
                await("STALE: which value it carried is not known", () -> broker.last(RPM).contains("\"state\":\"STALE\""));
                broker.send("spBv1.0/G1/NDATA/E1", rpm(3, 7));
                await("the next sample", () -> broker.last(RPM).contains("\"value\":7") && broker.last(RPM).contains("\"state\":\"LIVE\""));
                assertEquals(1, broker.connects.get("b-sub"));
            } finally {
                bridge.close();
            }
        }
    }

    /** What it carried is not known, so nothing of its edge is current until it is reported again. */
    @Test void aMessageThatCannotBeDecodedMakesTheValuesOfItsEdgeStale() throws Exception {
        try (MiniBroker broker = new MiniBroker()) {
            SparkplugToJsonBridge bridge = liveBridge(broker);
            try {
                broker.send("spBv1.0/G1/NDATA/E1", new byte[] {(byte) 0xFF, 1, 2, 3});
                await("STALE", () -> broker.last(RPM).contains("\"state\":\"STALE\""));
                broker.send("spBv1.0/G1/NDATA/E1", rpm(2, 7));
                await("the next sample", () -> broker.last(RPM).contains("\"value\":7") && broker.last(RPM).contains("\"state\":\"LIVE\""));
                assertEquals(1, broker.connects.get("b-sub"));
            } finally {
                bridge.close();
            }
        }
    }

    /** No certificate can come while the connection is lost: the wait for it starts again with the new connection. */
    @Test void theWaitForTheCertificatesStartsWithTheNewConnection() throws Exception {
        String status = "uns/v1/G1/E1/_status/state";
        try (MiniBroker broker = new MiniBroker()) {
            SparkplugToJsonBridge bridge = liveBridge(broker, new SparkplugToJsonBridge("G1", "b", Map.of(),
                    new yggdrasil.sparkplug.uns.JsonBridgeCore.Settings(16, 500, 60_000, 1500, false)));
            try {
                broker.refuseSub = true;
                broker.cut("b-sub");
                await("the alarm", () -> broker.last(status).contains("\"overdue\":true"));
                broker.refuseSub = false;
                await("a new wait", () -> broker.last(status).contains("\"overdue\":false"));
            } finally {
                bridge.close();
            }
        }
    }

    /** The broker is away for long: what waits to be published does not grow with every attempt to connect. */
    @Test void failedAttemptsToConnectPublishNothing() throws Exception {
        String status = "uns/v1/G1/E1/_status/state";
        try (MiniBroker broker = new MiniBroker()) {
            SparkplugToJsonBridge bridge = liveBridge(broker);
            try {
                broker.refuseSub = true;
                broker.cut("b-sub");
                await("STALE", () -> broker.last(RPM).contains("\"state\":\"STALE\""));
                Thread.sleep(300);
                int before = broker.history(status).size();
                Thread.sleep(6000);
                assertEquals(before, broker.history(status).size());
            } finally {
                bridge.close();
            }
        }
    }

    @Test void aRefusedSubscriptionAfterAReconnectIsTriedAgain() throws Exception {
        try (MiniBroker broker = new MiniBroker()) {
            SparkplugToJsonBridge bridge = liveBridge(broker);
            try {
                broker.refuseSubscriptions = 2;
                broker.cut("b-sub");
                await("subscribed again", () -> broker.refuseSubscriptions == 0 && broker.subscribed);
                broker.send("spBv1.0/G1/NBIRTH/E1", birth(9000));
                broker.send("spBv1.0/G1/NDATA/E1", rpm(1, 7));
                await("LIVE in the new session", () -> broker.last(RPM).contains("\"value\":7,") && broker.last(RPM).contains("E1@9000"));
            } finally {
                bridge.close();
            }
        }
    }

    @Test void aSubscriptionWithoutAnAnswerIsGivenUpAndTriedAgain() throws Exception {
        try (MiniBroker broker = new MiniBroker()) {
            SparkplugToJsonBridge bridge = liveBridge(broker);
            try {
                broker.silentSubscriptions = 1;
                broker.cut("b-sub");
                await("subscribed again", () -> broker.silentSubscriptions == 0 && broker.subscribed);
                broker.send("spBv1.0/G1/NBIRTH/E1", birth(9000));
                broker.send("spBv1.0/G1/NDATA/E1", rpm(1, 7));
                await("LIVE in the new session", () -> broker.last(RPM).contains("E1@9000") && broker.last(RPM).contains("LIVE"));
            } finally {
                bridge.close();
            }
        }
    }

    @Test void aPublishWithoutAnAnswerIsSentAgainOnANewConnection() throws Exception {
        try (MiniBroker broker = new MiniBroker()) {
            SparkplugToJsonBridge bridge = liveBridge(broker);
            try {
                broker.silentPublishes = 1;
                broker.send("spBv1.0/G1/NDATA/E1", rpm(2, 6));
                broker.send("spBv1.0/G1/NDATA/E1", rpm(3, 7));
                await("the later value and online", () -> broker.last(RPM).contains("\"value\":7,") && broker.last(BRIDGE).contains("true")
                        && broker.connects.get("b-pub") == 2);
                assertTrue(broker.history(RPM).stream().anyMatch(v -> v.contains("\"value\":6,")));
            } finally {
                bridge.close();
            }
        }
    }

    @Test void aConnectionLostWhileTheRetainedOutputIsReadIsReadAgainBeforeOnline() throws Exception {
        try (MiniBroker broker = new MiniBroker()) {
            broker.cutOnRestore = 2;
            SparkplugToJsonBridge bridge = liveBridge(broker);
            try {
                assertEquals(3, broker.connects.get("b-sub"));
                assertEquals(1, broker.history(BRIDGE).size());
                assertEquals(0, broker.cutOnRestore);
            } finally {
                bridge.close();
            }
        }
    }

    @Test void aRefusedCertificateRequestIsTriedAgain() throws Exception {
        try (MiniBroker broker = new MiniBroker()) {
            SparkplugToJsonBridge bridge = liveBridge(broker);
            try {
                broker.refuseRequests = 3;
                for (int seq = 2; seq < 40; seq++) broker.send("spBv1.0/G1/NDATA/E1", rpm(seq, seq));
                broker.send("spBv1.0/G1/NDATA/E1", rpm(1, 1));   // starts again without an NBIRTH
                await("both certificate filters", () -> broker.granted.contains("$sparkplug/certificates/spBv1.0/G1/NBIRTH/E1")
                        && broker.granted.contains("$sparkplug/certificates/spBv1.0/G1/DBIRTH/E1/+"));
                assertEquals(1, broker.connects.get("b-sub"));
            } finally {
                bridge.close();
            }
        }
    }

    @Test void aRefusedCertificateRequestOutlivesAReconnect() throws Exception {
        try (MiniBroker broker = new MiniBroker()) {
            broker.refuseCertificates = true;
            SparkplugToJsonBridge bridge = liveBridge(broker);
            try {
                for (int seq = 2; seq < 40; seq++) broker.send("spBv1.0/G1/NDATA/E1", rpm(seq, seq));
                broker.send("spBv1.0/G1/NDATA/E1", rpm(1, 1));
                await("a refused request", () -> broker.refusedRequests > 0);
                int before = broker.connects.get("b-sub");   // more than one when the start had to be tried again
                broker.cut("b-sub");
                await("live topics only", () -> broker.connects.get("b-sub") > before && broker.subscribed);
                broker.refuseCertificates = false;
                await("the request", () -> broker.granted.contains("$sparkplug/certificates/spBv1.0/G1/NBIRTH/E1"));
            } finally {
                bridge.close();
            }
        }
    }

    @Test void aStaleValueOvertakesTheLiveOnesThatWaitForThePublishConnection() throws Exception {
        try (MiniBroker broker = new MiniBroker()) {
            SparkplugToJsonBridge bridge = liveBridge(broker);
            try {
                broker.refusePub = true;
                broker.cut("b-pub");
                broker.send("spBv1.0/G1/NDATA/E1", rpm(2, 6));
                broker.send("spBv1.0/G1/NDATA/E1", rpm(3, 7));
                Thread.sleep(300);   // both wait now
                broker.refuseSub = true;
                broker.cut("b-sub");
                Thread.sleep(300);
                int before = broker.history(RPM).size();
                broker.refusePub = false;
                await("online", () -> broker.connects.get("b-pub") == 2 && broker.history(BRIDGE).size() == 2);
                List<String> sent = broker.history(RPM).subList(before, broker.history(RPM).size());
                assertEquals(1, sent.size(), sent.toString());
                assertTrue(sent.get(0).contains("STALE") && sent.get(0).contains("\"value\":7,"), sent.toString());
            } finally {
                bridge.close();
            }
        }
    }

    /** What was taken comes out in order; what was not taken is not passed off as current. */
    @Test void inputStopsWhileTooMuchWaitsForThePublishConnection() throws Exception {
        try (MiniBroker broker = new MiniBroker()) {
            SparkplugToJsonBridge bridge = liveBridge(broker);
            bridge.maxBacklog = 5;
            try {
                broker.refusePub = true;
                broker.cut("b-pub");
                Socket input = broker.links.get("b-sub");
                await("the publish connection lost", () -> {
                    try { broker.send("spBv1.0/G1/NDATA/E1", rpm(new Date(1001), 1, 0)); } catch (Exception e) { return false; }   // a late one behind the last changes nothing
                    return Thread.getAllStackTraces().keySet().stream().noneMatch(t -> t.getName().equals("b-pub-discard"));
                });
                for (int i = 2; i <= 6; i++) broker.send("spBv1.0/G1/NDATA/E1", rpm(i, i * 10));
                await("the input connection given up", input::isClosed);
                Thread.sleep(2500);
                assertEquals(1, broker.connects.get("b-sub"));   // and not opened again
                int before = broker.history(RPM).size();
                broker.refusePub = false;
                await("both connections", () -> broker.connects.get("b-pub") == 2 && broker.connects.get("b-sub") == 2 && broker.subscribed);
                List<String> sent = broker.history(RPM).subList(before, broker.history(RPM).size());
                assertEquals(1, sent.size(), sent.toString());
                assertTrue(sent.get(0).contains("STALE") && sent.get(0).contains("\"value\":60,"), sent.toString());
                broker.send("spBv1.0/G1/NBIRTH/E1", birth(2000));
                broker.send("spBv1.0/G1/NDATA/E1", rpm(1, 70));
                await("LIVE again", () -> broker.last(RPM).contains("\"value\":70,") && broker.last(RPM).contains("LIVE"));
            } finally {
                bridge.close();
            }
        }
    }

    /** The backlog gets full between the decision to connect and the connection. */
    @Test void aConnectionThatIsNoLongerWantedIsNotOpened() throws Exception {
        try (MiniBroker broker = new MiniBroker()) {
            java.util.concurrent.atomic.AtomicInteger asked = new java.util.concurrent.atomic.AtomicInteger();
            java.util.concurrent.atomic.AtomicBoolean opened = new java.util.concurrent.atomic.AtomicBoolean();
            MqttLink link = new MqttLink("tcp://127.0.0.1:" + broker.server.getLocalPort(), "b-x", new MqttConnectOptions(), 2, new Object(), new MqttLink.Work() {
                @Override public void opened() { opened.set(true); }
                @Override public boolean wanted() { return asked.incrementAndGet() == 1; }
            });
            try {
                link.start(1);
                assertTrue(asked.get() >= 2);
                assertTrue(!opened.get() && !broker.connects.containsKey("b-x"));
            } finally {
                link.close();
            }
        }
    }

    @Test void aBrokerThatRefusesOnlyTheCertificatesIsStillFollowed() throws Exception {
        try (MiniBroker broker = new MiniBroker()) {
            broker.refuseCertificates = true;
            liveBridge(broker).close();
            assertEquals(1, broker.connects.get("b-sub"));
        }
    }

    @Test void aMessageOfAConnectionGivenUpDoesNotArrive() throws Exception {
        try (MiniBroker broker = new MiniBroker()) {
            Object lock = new Object();
            List<String> arrived = new CopyOnWriteArrayList<>();
            MqttLink link = new MqttLink("tcp://127.0.0.1:" + broker.server.getLocalPort(), "b-sub", new MqttConnectOptions(), 1, lock, new MqttLink.Work() {
                @Override public void opened() { }
                @Override public void arrived(String topic, MqttMessage m) { arrived.add(topic); }
            });
            link.start(1);
            broker.send("first", new byte[0]);
            await("the first message", () -> arrived.contains("first"));
            synchronized (lock) {
                broker.send("late", new byte[0]);   // waits for the lock
                broker.silentPublishes = 1;
                assertThrows(MqttException.class, () -> link.publish("x", new byte[0], 1, false));   // no answer: given up
            }
            await("a new connection", () -> broker.connects.get("b-sub") == 2);
            broker.send("next", new byte[0]);
            await("the next message", () -> arrived.contains("next"));
            assertEquals(List.of("first", "next"), arrived);
            link.close();
        }
    }

    @Test void closingWhileReconnectingEndsBothConnections() throws Exception {
        try (MiniBroker broker = new MiniBroker()) {
            SparkplugToJsonBridge bridge = liveBridge(broker);
            broker.silentConnects = true;
            broker.cut("b-sub");
            Thread.sleep(1500);   // now waits for a CONNACK
            bridge.close();
            assertTrue(broker.last(BRIDGE).contains("false"));
            await("no thread of the bridge left", () -> Thread.getAllStackTraces().keySet().stream().noneMatch(t -> t.getName().startsWith("b-")));
        }
    }

    private static SparkplugToJsonBridge liveBridge(MiniBroker broker) throws Exception {
        return liveBridge(broker, new SparkplugToJsonBridge("G1", "b"));
    }

    private static SparkplugToJsonBridge liveBridge(MiniBroker broker, SparkplugToJsonBridge bridge) throws Exception {
        bridge.waitSeconds = 1;
        bridge.connect("tcp://127.0.0.1:" + broker.server.getLocalPort());
        broker.send("spBv1.0/G1/NBIRTH/E1", birth(1000));
        broker.send("spBv1.0/G1/NDATA/E1", rpm(1, 5));
        await("LIVE", () -> broker.last(RPM).contains("\"state\":\"LIVE\""));
        return bridge;
    }

    private static byte[] birth(long time) throws Exception {
        return new SparkplugBPayloadEncoder().getBytes(new SparkplugBPayloadBuilder().setTimestamp(new Date(time)).setSeq(0L)
                .addMetric(new MetricBuilder("bdSeq", MetricDataType.Int64, 0L).createMetric()).createPayload(), false);
    }

    private static byte[] rpm(long seq, int value) throws Exception {
        return rpm(new Date(), seq, value);
    }

    private static byte[] rpm(Date time, long seq, int value) throws Exception {
        return new SparkplugBPayloadEncoder().getBytes(new SparkplugBPayloadBuilder().setTimestamp(time).setSeq(seq)
                .addMetric(new MetricBuilder("Rpm", MetricDataType.Int32, value).createMetric()).createPayload(), false);
    }

    private static void await(String what, BooleanSupplier done) throws Exception {
        for (long end = System.nanoTime() + 15_000_000_000L; !done.getAsBoolean(); Thread.sleep(20)) {
            assertTrue(System.nanoTime() < end, "not seen in 15 s: " + what);
        }
    }

    /** Accepts every client, records what is published and grants subscriptions; it delivers only what {@link #send} is given. */
    private static final class MiniBroker implements AutoCloseable {
        final ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        final Map<String, Socket> links = new ConcurrentHashMap<>();
        final List<String[]> published = new CopyOnWriteArrayList<>();
        final Map<String, Integer> connects = new ConcurrentHashMap<>();
        final List<String> granted = new CopyOnWriteArrayList<>();
        volatile boolean refuseSub, refusePub, subscribed, silentConnects, refuseCertificates;
        volatile int refuseSubscriptions, silentSubscriptions, silentPublishes, refuseRequests, refusedRequests, cutOnRestore;

        MiniBroker() throws IOException {
            daemon(() -> { while (true) { Socket s = server.accept(); daemon(() -> { serve(s); return null; }); } });
        }

        private static void daemon(java.util.concurrent.Callable<?> work) {
            Thread t = new Thread(() -> { try { work.call(); } catch (Exception closed) { /* the connection or the test ended */ } });
            t.setDaemon(true);
            t.start();
        }

        String last(String topic) {
            String json = "";
            for (String[] p : published) if (p[0].equals(topic)) json = p[1];
            return json;
        }

        List<String> history(String topic) {
            return published.stream().filter(p -> p[0].equals(topic)).map(p -> p[1]).toList();
        }

        void cut(String client) throws IOException {
            subscribed = false;
            links.remove(client).close();
        }

        void send(String topic, byte[] payload) throws IOException {
            ByteArrayOutputStream body = new ByteArrayOutputStream();
            byte[] t = topic.getBytes(StandardCharsets.UTF_8);
            body.write(t.length >> 8);
            body.write(t.length);
            body.write(t);
            body.write(payload);
            write(links.get("b-sub"), 0x30, body.toByteArray());
        }

        private static void write(Socket s, int type, byte[] body) throws IOException {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            out.write(type);
            int n = body.length;
            do { out.write(n > 127 ? n % 128 | 0x80 : n); n /= 128; } while (n > 0);
            out.write(body);
            synchronized (s) { s.getOutputStream().write(out.toByteArray()); }
        }

        private void serve(Socket s) throws IOException {
            try (s) {
                DataInputStream in = new DataInputStream(s.getInputStream());
                while (true) {
                    int head = in.readUnsignedByte(), length = 0, shift = 0, b;
                    do { b = in.readUnsignedByte(); length |= (b & 0x7F) << shift; shift += 7; } while (b > 127);
                    byte[] body = in.readNBytes(length);
                    switch (head >> 4) {
                        case 1 -> {   // CONNECT: the client id follows the 10-byte header
                            String client = text(body, 10);
                            if (refuseSub && client.endsWith("-sub") || refusePub && client.endsWith("-pub")) return;
                            if (silentConnects) continue;
                            links.put(client, s);
                            connects.merge(client, 1, Integer::sum);
                            write(s, 0x20, new byte[] {0, 0});
                        }
                        case 3 -> {   // PUBLISH, QoS 1
                            String topic = text(body, 0);
                            int at = 2 + topic.length();
                            if (silentPublishes > 0) { silentPublishes--; continue; }
                            published.add(new String[] {topic, new String(body, at + 2, body.length - at - 2, StandardCharsets.UTF_8)});
                            write(s, 0x40, new byte[] {body[at], body[at + 1]});
                        }
                        case 8 -> {   // SUBSCRIBE
                            List<String> filters = new ArrayList<>();
                            for (int at = 2; at < body.length; at += 3 + filters.get(filters.size() - 1).length()) filters.add(text(body, at));
                            byte[] ack = new byte[2 + filters.size()];
                            ack[0] = body[0];
                            ack[1] = body[1];
                            boolean live = filters.contains(LIVE), request = filters.size() == 1 && filters.get(0).startsWith("$");
                            if (live && silentSubscriptions > 0) { silentSubscriptions--; continue; }
                            if (filters.get(0).startsWith("uns/") && cutOnRestore > 0) { cutOnRestore--; return; }
                            boolean refuse = live && refuseSubscriptions > 0 || request && refuseRequests > 0;
                            if (request && refuse) refuseRequests--;
                            if (request && refuseCertificates) refusedRequests++;
                            for (int i = 0; i < filters.size(); i++) ack[2 + i] = (byte) (refuse || refuseCertificates && filters.get(i).startsWith("$") ? 0x80 : 1);
                            if (live && refuse) refuseSubscriptions--;
                            if (!refuse) for (int i = 0; i < filters.size(); i++) if (ack[2 + i] == 1) granted.add(filters.get(i));
                            write(s, 0x90, ack);
                            if (live && !refuse) subscribed = true;
                        }
                        case 10 -> write(s, 0xB0, new byte[] {body[0], body[1]});
                        case 12 -> write(s, 0xD0, new byte[0]);
                        case 14 -> { return; }
                        default -> { }
                    }
                }
            }
        }

        private static String text(byte[] b, int at) {
            return new String(b, at + 2, (b[at] & 0xFF) << 8 | b[at + 1] & 0xFF, StandardCharsets.UTF_8);
        }

        @Override public void close() throws IOException {
            server.close();
            for (Socket s : links.values()) s.close();
        }
    }
}
