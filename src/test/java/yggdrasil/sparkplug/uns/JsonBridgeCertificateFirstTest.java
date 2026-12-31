package yggdrasil.sparkplug.uns;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.TreeMap;

import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.Metric.MetricBuilder;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.junit.jupiter.api.Test;

/**
 * An aware broker sends the certificate of a birth before the birth itself, and often before the live messages that were
 * published earlier (HiveMQ CE with the aware extension: 7,983 of 8,000 came first, by up to 19 ms). These are the histories of
 * quick restarts where all live messages come in order, but the certificates that early: every one with up to so many
 * messages in each session, stamped in one millisecond, within the 5 ms that stamps may be off, or apart. No value may be LIVE
 * under a wrong name or session at any time, and 1.1 s after the last message all values of the last session are LIVE.
 */
class JsonBridgeCertificateFirstTest {

    /** How the bridge knows the first session. */
    enum Start { LIVE, JUST_BORN, FROM_CERTIFICATES, FROM_CERTIFICATES_THEN_DATA, RECONNECTED, READING_AGAIN }

    private static final String[] MESSAGES = {"DBIRTH D1", "DBIRTH D2", "DDEATH D1", "DDEATH D2", "DDATA D1", "DDATA D2", "NDATA"};

    private final List<String> failed = Collections.synchronizedList(new ArrayList<>());

    @Test void twoSessions() {
        for (Start start : Start.values()) if (start != Start.READING_AGAIN) for (int lead : new int[] {1, 19}) for (int[] gaps : new int[][] {{0, 3}, {0, 50}}) {
            histories(2).parallelStream().forEach(first -> histories(1).forEach(second -> each(start, lead, gaps, List.of(first, second))));
        }
        assertEquals(List.of(), failed.stream().sorted().limit(5).toList(), failed.size() + " histories");
    }

    @Test void threeSessions() {
        for (Start start : Start.values()) if (start != Start.READING_AGAIN) for (int lead : new int[] {1, 19}) for (int[] gaps : new int[][] {{0, 3}, {0, 50}}) {
            histories(1).parallelStream().forEach(first -> histories(1).forEach(second -> histories(1).forEach(third -> each(start, lead, gaps, List.of(first, second, third)))));
        }
        assertEquals(List.of(), failed.stream().sorted().limit(5).toList(), failed.size() + " histories");
    }

    /** The bridge reads the kept certificates again while births are under way: they come in the order of the broker, here the NBIRTH before the DBIRTHs. */
    @Test void keptCertificatesReadAgainMeanwhile() {
        for (int lead : new int[] {1, 19}) for (int[] gaps : new int[][] {{0, 3}, {0, 50}}) {
            histories(2).parallelStream().forEach(first -> histories(1).forEach(second -> each(Start.READING_AGAIN, lead, gaps, List.of(first, second))));
        }
        assertEquals(List.of(), failed.stream().sorted().limit(5).toList(), failed.size() + " histories");
    }

    private static List<List<String>> histories(int most) {
        List<List<String>> all = new ArrayList<>(List.of(List.of()));
        for (int from = 0, n = 0; n < most; n++) {
            int to = all.size();
            for (List<String> h : List.copyOf(all.subList(from, to))) for (String m : MESSAGES) {
                List<String> longer = new ArrayList<>(h);
                longer.add(m);
                all.add(longer);
            }
            from = to;
        }
        return all;
    }

    private void each(Start start, int lead, int[] gaps, List<List<String>> sessions) {
        int places = sessions.stream().mapToInt(List::size).sum() + sessions.size() - 1;
        for (boolean ndeath : new boolean[] {false, true}) for (int code = 0; code < 1 << places; code++) {
            try {
                Edge e = new Edge(start, lead);
                int left = code, bdSeq = 0;
                for (List<String> session : sessions) {
                    if (session != sessions.get(0) || bdSeq > 0) {
                        e.time += gaps[left & 1];
                        left >>= 1;
                        if (ndeath) e.ndeath(bdSeq - 1);
                        e.nbirth(bdSeq);
                    }
                    bdSeq++;
                    for (String m : session) {
                        e.time += gaps[left & 1];
                        left >>= 1;
                        e.message(m);
                    }
                }
                String wrong = e.end();
                if (!wrong.isEmpty()) failed.add(start + ", certificates " + lead + " ms ahead:" + e.sent + " -> " + wrong);
            } catch (Exception x) {
                throw new IllegalStateException(sessions.toString(), x);
            }
        }
    }

    private record Due(long at, int number, String topic, SparkplugBPayload payload) { }

    private static final class Edge {
        private long now = 100_000, time = now, session, value;
        private final int lead;
        private int number, seq;
        private final boolean again;
        private boolean away;   // the bridge gets no live message
        private final JsonBridgeCore core = new JsonBridgeCore("G1", () -> now, 16, 500);
        private final PriorityQueue<Due> due = new PriorityQueue<>((a, b) -> a.at != b.at ? Long.compare(a.at, b.at) : Integer.compare(a.number, b.number));
        private final Map<String, SparkplugBPayload> kept = new LinkedHashMap<>();
        private final Map<String, String[]> names = new HashMap<>();
        private final Map<Long, String> of = new HashMap<>();   // value -> its name and session
        private final Map<String, Long> current = new TreeMap<>(), live = new TreeMap<>();
        private final StringBuilder sent = new StringBuilder(), wrong = new StringBuilder();

        Edge(Start start, int lead) throws Exception {
            this.lead = lead;
            again = start == Start.READING_AGAIN;
            away = start == Start.FROM_CERTIFICATES || start == Start.FROM_CERTIFICATES_THEN_DATA;
            nbirth(0);
            if (start != Start.JUST_BORN) {
                time += 10;
                message("DBIRTH D1");
                time += 10;
                message("DBIRTH D2");
            }
            until(time += 40);
            away = false;
            if (start == Start.RECONNECTED) {
                check(core.disconnected());
                check(core.reconnected());
                for (var k : List.copyOf(kept.entrySet())) check(core.onMessage(k.getKey(), k.getValue()));
                answer();
            }
            if (start == Start.FROM_CERTIFICATES_THEN_DATA || start == Start.RECONNECTED) message("NDATA");
            time += 100;
            sent.setLength(0);
        }

        static Metric metric(String name, Long alias, long value) throws Exception {
            MetricBuilder b = name == null ? new MetricBuilder(alias, MetricDataType.Int64, value) : new MetricBuilder(name, MetricDataType.Int64, value);
            return (name == null || alias == null ? b : b.alias(alias)).timestamp(null).createMetric();
        }

        String certificate(String topic) { return JsonBridgeCore.CERTIFICATES + "spBv1.0/G1/" + topic; }

        SparkplugBPayload payload(Integer seq, List<Metric> metrics) {
            return new SparkplugBPayload(new Date(time), metrics, seq == null ? null : (long) seq, null, null);
        }

        /** With an alias too it names it; every value is sent once. */
        Metric value(String device, String name, Long alias) throws Exception {
            of.put(++value, device + "/" + name + " E1@" + session);
            current.put(device + "/" + name, value);
            return metric(name, alias, value);
        }

        void nbirth(int bdSeq) throws Exception {
            session = time;
            seq = 0;
            names.clear();
            current.clear();
            send("NBIRTH/E1", payload(0, List.of(metric("bdSeq", null, bdSeq), value("_node", "Rpm", null))));
        }

        void ndeath(int bdSeq) throws Exception { send("NDEATH/E1", payload(null, List.of(metric("bdSeq", null, bdSeq)))); }

        void message(String what) throws Exception {
            String[] w = what.split(" ");
            String type = w[0], device = w.length > 1 ? w[1] : null;
            List<Metric> metrics = new ArrayList<>();
            if (type.equals("NDATA")) metrics.add(value("_node", "Rpm", null));
            else if (type.equals("DBIRTH")) {
                String[] order = session == 100_000 ? new String[] {"A", "B"} : new String[] {"B", "A"};   // the next sessions swap the names
                names.put(device, order);
                for (int i = 0; i < 2; i++) metrics.add(value(device, order[i], i + 1L));
            } else if (type.equals("DDEATH")) {
                names.remove(device);
                current.keySet().removeIf(k -> k.startsWith(device));
            } else if (names.containsKey(device)) {
                value(device, names.get(device)[0], null);
                metrics.add(metric(null, 1L, value));
            } else return;   // no DDATA before the DBIRTH
            send(type + "/E1" + (device == null ? "" : "/" + device), payload(++seq, metrics));
        }

        private void send(String topic, SparkplugBPayload p) {
            until(time - 1);
            sent.append(' ').append(topic).append(':').append(p.getSeq()).append('@').append(time - 100_000);
            if (topic.contains("BIRTH")) due.add(new Due(time, number++, certificate(topic), p));
            if (!away) due.add(new Due(time + lead, number++, "spBv1.0/G1/" + topic, p));
        }

        private void until(long to) {
            while (!due.isEmpty() && due.peek().at <= to) {
                Due d = due.poll();
                ticks(d.at);
                if (d.topic.startsWith(JsonBridgeCore.CERTIFICATES)) kept.put(d.topic, d.payload);
                if (again && d.topic.startsWith(JsonBridgeCore.CERTIFICATES)) {   // it was kept just before the bridge subscribed again
                    List<String> topics = new ArrayList<>(kept.keySet());
                    topics.sort(Collections.reverseOrder());   // NBIRTH first
                    for (String topic : topics) check(core.onMessage(topic, kept.get(topic)));
                } else check(core.onMessage(d.topic, d.payload));
                answer();
            }
            ticks(to);
        }

        private void ticks(long to) {
            while (now < to) {
                now = Math.min(to, (now / 100 + 1) * 100);
                check(core.tick());
                answer();
            }
        }

        private void answer() {
            if (!core.drainCertificateRequests().isEmpty()) for (var k : List.copyOf(kept.entrySet())) check(core.onMessage(k.getKey(), k.getValue()));
        }

        private void check(List<Publication> out) {
            for (Publication p : out) {
                if (p.topic().contains("_status")) continue;
                String[] t = p.topic().split("/");
                String name = t[t.length - 2] + "/" + t[t.length - 1];
                live.remove(name);
                if (p.json() == null || !p.json().contains("\"state\":\"LIVE\"")) continue;
                long v = Long.parseLong(p.json().replaceAll(".*\"value\":(\\d+).*", "$1"));
                live.put(name, v);
                String shown = name + " " + p.json().replaceAll(".*\"generation\":\"([^\"]*)\".*", "$1");
                if (!shown.equals(of.get(v))) wrong.append(shown).append(" shows the one of ").append(of.get(v)).append("; ");
            }
        }

        String end() {
            until(time + lead + 1100);
            return wrong + (live.equals(current) ? "" : "LIVE " + live + ", sent " + current);
        }
    }
}
