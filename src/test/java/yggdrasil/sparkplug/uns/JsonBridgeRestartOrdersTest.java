package yggdrasil.sparkplug.uns;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.Metric.MetricBuilder;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Orders of arrival around quick restarts of an edge that once showed a wrong name, session or old value, or did not come
 * back. Each is replayed as it was recorded (restart-orders.txt). Every value is sent once, so it tells its name and session.
 *
 * <p>A line is: time of arrival, topic, stamp, seq, metrics, and the session that sent it. A metric is name#alias=value;
 * one sent by its alias only has the name that is meant after a colon.
 *
 * <p>In those that are called "settles" a value is wrong for a moment, until a later message tells; it must not stay, but it may
 * be STALE at the end: no broker certificate gives the names. Those that also say "comes back" may not.
 */
class JsonBridgeRestartOrdersTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    @TestFactory Stream<DynamicTest> showNothingWrongAndComeBack() throws IOException {
        Map<String, List<String>> orders = new LinkedHashMap<>();
        try (InputStream in = getClass().getResourceAsStream("/restart-orders.txt")) {
            List<String> order = null;
            for (String line : new String(in.readAllBytes(), StandardCharsets.UTF_8).lines().toList()) {
                if (line.startsWith("== ")) orders.put(line.substring(3), order = new ArrayList<>());
                else if (!line.isBlank() && !line.startsWith("#")) order.add(line);
            }
        }
        assertTrue(!orders.isEmpty());
        return orders.entrySet().stream().map(e -> DynamicTest.dynamicTest(e.getKey(), () -> new Replay().run(e.getValue(), e.getKey().startsWith("settles"), !e.getKey().startsWith("settles") || e.getKey().contains("comes back"))));
    }

    private static final class Replay {
        private long now;
        private final JsonBridgeCore core = new JsonBridgeCore("G1", () -> now, 16, 500);
        private final Map<Long, String> names = new HashMap<>(), sessions = new HashMap<>();
        private final Map<String, Long> live = new HashMap<>(), newest = new HashMap<>(), wanted = new HashMap<>();
        private final List<String> wrong = new ArrayList<>();
        private final Map<String, String> wrongNow = new HashMap<>();

        void run(List<String> order, boolean settles, boolean comesBack) throws Exception {
            boolean quiet = false;
            for (String line : order) {
                String[] f = line.split(" ");
                until(Long.parseLong(f[0]));
                switch (f[1]) {
                    case "disconnected" -> check(core.disconnected());
                    case "reconnected" -> check(core.reconnected());
                    case "quiet" -> {
                        quiet = true;
                        if (settles) wrong.clear();
                        wrong.addAll(wrongNow.values());
                        live.forEach((name, value) -> { if (value < newest.getOrDefault(name, 0L)) wrong.add(now + " " + name + " stays at the old value " + value); });
                    }
                    default -> message(f, quiet);
                }
            }
            until(now + 3000);
            assertEquals(List.of(), wrong);
            Map<String, Long> back = new HashMap<>(live), due = new HashMap<>(wanted);
            back.keySet().retainAll(wanted.keySet());
            if (!comesBack) due.keySet().retainAll(back.keySet());
            assertEquals(due, back, "the values are current again");
        }

        private void until(long time) throws Exception {
            if (now == 0) now = time;
            while (now < time) {
                now = Math.min(time, (now / 100 + 1) * 100);
                check(core.tick());
            }
        }

        private void message(String[] f, boolean quiet) throws Exception {
            boolean certificate = f[1].equals("certificate");
            String[] topic = f[2].split("/");
            String device = topic.length > 2 ? topic[2] : "_node";
            List<Metric> metrics = new ArrayList<>();
            for (int i = 5; i < f.length; i++) {
                if (f[i].startsWith("@")) continue;
                String[] m = f[i].split("[=:]"), id = m[0].split("#");
                long value = Long.parseLong(m[1]);
                MetricBuilder b = id[0].isEmpty() ? new MetricBuilder(Long.valueOf(id[1]), MetricDataType.Int64, value) : new MetricBuilder(id[0], MetricDataType.Int64, value);
                if (!id[0].isEmpty() && id.length > 1) b.alias(Long.valueOf(id[1]));
                metrics.add(b.timestamp(null).createMetric());
                if (id[0].equals("bdSeq")) continue;
                String name = device + "/" + (id[0].isEmpty() ? m[2] : id[0]);
                names.put(value, name);
                sessions.put(value, topic[1] + f[f.length - 1]);
                if (!certificate) newest.merge(name, value, Math::max);
                if (quiet && !certificate) wanted.put(name, value);
            }
            Long seq = f[4].equals("-") ? null : Long.valueOf(f[4]);
            check(core.onMessage((certificate ? JsonBridgeCore.CERTIFICATES : "") + "spBv1.0/G1/" + f[2], new SparkplugBPayload(new Date(Long.parseLong(f[3])), metrics, seq, null, null)));
        }

        private void check(List<Publication> out) throws Exception {
            for (Publication p : out) {
                String[] topic = p.topic().split("/");
                if (topic[topic.length - 1].equals("_status")) continue;
                String name = topic[topic.length - 2] + "/" + topic[topic.length - 1];
                live.remove(name);
                wrongNow.remove(name);
                if (p.json() == null || p.json().isEmpty()) continue;
                JsonNode n = JSON.readTree(p.json());
                if (!n.path("state").asText().equals("LIVE")) continue;
                long value = n.path("value").asLong();
                live.put(name, value);
                if (!name.equals(names.get(value))) wrongNow.put(name, now + " " + value + " as " + name + ", is " + names.get(value));
                else if (!n.path("generation").asText().equals(sessions.get(value))) wrongNow.put(name, now + " " + value + " in " + n.path("generation").asText() + ", is of " + sessions.get(value));
                if (wrongNow.containsKey(name)) wrong.add(wrongNow.get(name));
            }
        }
    }
}
