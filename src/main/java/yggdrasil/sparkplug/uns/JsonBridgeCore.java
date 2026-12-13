package yggdrasil.sparkplug.uns;

import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.LongSupplier;

import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.PropertySet;
import org.eclipse.tahu.message.model.PropertyValue;
import org.eclipse.tahu.message.model.SparkplugBPayload;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * Pure core of the Sparkplug to JSON bridge: one decoded Sparkplug message in, the JSON messages to publish out.
 * Implements the first slice of the UNS JSON bridge output contract v1 (docs/uns-json-bridge-contract.md):
 * <ul>
 *   <li>topics {@code uns/v1/{group}/{edge}/{device|_node}/{metricPath}}, value messages and {@code _status};</li>
 *   <li>a bridge-assigned generation per NBIRTH (edge + NBIRTH payload timestamp; bdSeq restarts at 0);</li>
 *   <li>NDEATH and DDEATH republish values as STALE, and DATA is rejected until the next birth;</li>
 *   <li>NDEATH whose bdSeq differs from the current NBIRTH is ignored as a late Will;</li>
 *   <li>seq ordering per edge: duplicates and late messages are dropped, messages ahead of the expected seq wait
 *       in a short reorder window, and a gap still open when the window ends marks the edge's LIVE values
 *       STALE ({@code SEQ_GAP}); later samples bring each metric back to LIVE;</li>
 *   <li>control and definition metrics, historical values and v1-unsupported types are not published;</li>
 *   <li>the SHA-256 of {@code governed_definition} is reported, but every edge runs as the {@code generic} profile:
 *       no allowed digest set, nothing is blocked.</li>
 * </ul>
 * Not yet implemented: detecting a seq reset without a birth (scenario 9), recovery from aware certificates after a
 * bridge restart, digest judgement, governed profiles, and clearing metrics that vanish from a new birth.
 * The caller publishes the returned messages in order ({@code _status} comes before values) and calls
 * {@link #tick()} periodically so a gap is declared even when the edge goes quiet.
 */
public final class JsonBridgeCore {

    public static final String ROOT = "uns/v1/";
    public static final String NODE = "_node";
    static final String GOVERNED_DEFINITION = "governed_definition";
    private static final ObjectMapper JSON = new ObjectMapper();

    /** Default reorder window: a bridge choice, not taken from the Sparkplug specification. */
    public static final int DEFAULT_WINDOW_MESSAGES = 16;
    public static final long DEFAULT_WINDOW_MILLIS = 500;

    private final String group;
    private final LongSupplier clock;
    private final int windowMessages;
    private final long windowMillis;
    private final Map<String, EdgeState> edges = new HashMap<>();
    private long untimedBirths;

    public JsonBridgeCore(String group) {
        this(group, System::currentTimeMillis, DEFAULT_WINDOW_MESSAGES, DEFAULT_WINDOW_MILLIS);
    }

    /**
     * @param windowMessages a gap is declared when more than this many messages wait behind it
     * @param windowMillis   a gap is declared when the oldest waiting message has waited this long
     */
    public JsonBridgeCore(String group, LongSupplier clock, int windowMessages, long windowMillis) {
        if (windowMessages < 1 || windowMessages > 127) throw new IllegalArgumentException("windowMessages must be 1..127");
        this.group = group;
        this.clock = clock;
        this.windowMessages = windowMessages;
        this.windowMillis = windowMillis;
    }

    /** Topic of the bridge's own status; the MQTT client sets {@link #bridgeStatusJson(boolean) false} as its Will. */
    public static String bridgeStatusTopic(String bridgeId) {
        return ROOT + "_bridge/" + bridgeId;
    }

    public static String bridgeStatusJson(boolean online) {
        ObjectNode n = JSON.createObjectNode();
        n.put("v", 1);
        n.put("online", online);
        return write(n);
    }

    public String statusTopic(String edge) {
        return ROOT + group + "/" + edge + "/_status/state";
    }

    public String valueTopic(String edge, String device, String metric) {
        return ROOT + group + "/" + edge + "/" + device + "/" + metric;
    }

    /** Handles one Sparkplug message; returns nothing for topics outside this group, commands and STATE. */
    public synchronized List<Publication> onMessage(String topic, SparkplugBPayload payload) {
        String[] p = topic.split("/");
        if (p.length < 4 || !"spBv1.0".equals(p[0]) || !group.equals(p[1])) return List.of();
        String type = p[2], edge = p[3];
        String device = p.length >= 5 ? p[4] : NODE;
        if (device.startsWith("_") && p.length >= 5) return List.of();   // reserved device IDs cannot come from input
        switch (type) {
            case "NBIRTH": return nbirth(edge, payload);
            case "NDEATH": return ndeath(edge, payload);
            case "DBIRTH": case "NDATA": case "DDATA": case "DDEATH": return sequenced(edge, type, device, payload);
            default: return List.of();
        }
    }

    /** Declares gaps whose reorder window has run out; call periodically (the MQTT wrapper does). */
    public synchronized List<Publication> tick() {
        List<Publication> out = new ArrayList<>();
        for (Map.Entry<String, EdgeState> e : edges.entrySet()) out.addAll(expire(e.getKey(), e.getValue()));
        return out;
    }

    /**
     * Orders the seq-carrying messages of one edge. seq runs 0..255 and wraps; the distance from the expected seq,
     * modulo 256, decides: 0 is next, 1..127 is ahead (wait in the window), 128..255 is a duplicate or a message
     * that arrived after its gap was declared (drop). A message without seq cannot be ordered and is applied as is.
     */
    private List<Publication> sequenced(String edge, String type, String device, SparkplugBPayload payload) {
        EdgeState s = edges.get(edge);
        if (s == null || !s.online) return List.of();   // no accepted NBIRTH: reject
        List<Publication> out = new ArrayList<>(expire(edge, s));
        if (payload.getSeq() == null) {
            out.addAll(apply(edge, type, device, payload));
            return out;
        }
        int seq = (int) (payload.getSeq() & 0xFF);
        int distance = (seq - s.expectedSeq) & 0xFF;
        if (distance == 0) {
            out.addAll(apply(edge, type, device, payload));
            s.expectedSeq = (seq + 1) & 0xFF;
            out.addAll(drain(edge, s));
        } else if (distance < 128 && !s.pending.containsKey(seq)) {
            s.pending.put(seq, new Pending(type, device, payload, clock.getAsLong()));
            if (s.pending.size() > windowMessages) out.addAll(gap(edge, s));
        }
        return out;
    }

    private List<Publication> expire(String edge, EdgeState s) {
        if (s.pending.isEmpty()) return List.of();
        long oldest = s.pending.values().stream().mapToLong(Pending::arrivedAt).min().getAsLong();
        return clock.getAsLong() - oldest >= windowMillis ? gap(edge, s) : List.of();
    }

    /** The missing messages are not coming: their contents are unknown, so every LIVE value of the edge goes STALE. */
    private List<Publication> gap(String edge, EdgeState s) {
        s.seqGaps++;
        List<Publication> out = new ArrayList<>();
        out.add(status(edge, s));
        out.addAll(stale(s, null, "SEQ_GAP", true));
        int nearest = s.pending.keySet().stream().min((a, b) -> Integer.compare((a - s.expectedSeq) & 0xFF, (b - s.expectedSeq) & 0xFF)).get();
        s.expectedSeq = nearest;
        out.addAll(drain(edge, s));
        return out;
    }

    private List<Publication> drain(String edge, EdgeState s) {
        List<Publication> out = new ArrayList<>();
        Pending next;
        while ((next = s.pending.remove(s.expectedSeq)) != null) {
            out.addAll(apply(edge, next.type(), next.device(), next.payload()));
            s.expectedSeq = (s.expectedSeq + 1) & 0xFF;
        }
        return out;
    }

    private List<Publication> apply(String edge, String type, String device, SparkplugBPayload payload) {
        switch (type) {
            case "DBIRTH": return dbirth(edge, device, payload);
            case "DDEATH": return ddeath(edge, device);
            default: return data(edge, device, payload);
        }
    }

    private List<Publication> nbirth(String edge, SparkplugBPayload payload) {
        EdgeState s = new EdgeState();
        s.generation = edge + "@" + (payload.getTimestamp() != null
                ? Long.toString(payload.getTimestamp().getTime())
                : "untimed-" + (++untimedBirths));
        s.online = true;
        s.expectedSeq = payload.getSeq() != null ? (int) ((payload.getSeq() + 1) & 0xFF) : 1;
        EdgeState previous = edges.put(edge, s);
        if (previous != null) s.values.putAll(previous.values);
        for (Metric m : payload.getMetrics()) {
            if ("bdSeq".equals(m.getName()) && m.getValue() instanceof Number) s.bdSeq = ((Number) m.getValue()).longValue();
            if (GOVERNED_DEFINITION.equals(m.getName())) s.definitionSha256 = sha256(m.getValue());
        }
        List<Publication> out = new ArrayList<>();
        out.add(status(edge, s));
        out.addAll(values(edge, NODE, s, payload, true));
        return out;
    }

    private List<Publication> dbirth(String edge, String device, SparkplugBPayload payload) {
        EdgeState s = edges.get(edge);
        if (s == null || !s.online) return List.of();
        s.deadDevices.remove(device);
        s.aliases.keySet().removeIf(k -> k.startsWith(device + "#"));
        return values(edge, device, s, payload, true);
    }

    private List<Publication> data(String edge, String device, SparkplugBPayload payload) {
        EdgeState s = edges.get(edge);
        if (s == null || !s.online || s.deadDevices.contains(device)) return List.of();   // no accepted birth: reject
        return values(edge, device, s, payload, false);
    }

    private List<Publication> ndeath(String edge, SparkplugBPayload payload) {
        EdgeState s = edges.get(edge);
        if (s == null || !s.online) return List.of();
        Long deathBdSeq = null;
        for (Metric m : payload.getMetrics()) {
            if ("bdSeq".equals(m.getName()) && m.getValue() instanceof Number) deathBdSeq = ((Number) m.getValue()).longValue();
        }
        if (deathBdSeq != null && s.bdSeq != null && !deathBdSeq.equals(s.bdSeq)) return List.of();   // late Will of an earlier session
        s.online = false;
        s.pending.clear();   // messages still waiting for a gap belong to the session that just ended
        List<Publication> out = new ArrayList<>();
        out.add(status(edge, s));
        out.addAll(stale(s, null, "NDEATH", false));
        return out;
    }

    private List<Publication> ddeath(String edge, String device) {
        EdgeState s = edges.get(edge);
        if (s == null || !s.online) return List.of();
        s.deadDevices.add(device);
        return stale(s, device, "DDEATH", false);
    }

    private List<Publication> values(String edge, String device, EdgeState s, SparkplugBPayload payload, boolean birth) {
        List<Publication> out = new ArrayList<>();
        for (Metric m : payload.getMetrics()) {
            String name = m.getName();
            if (m.getAlias() != null) {
                String key = device + "#" + m.getAlias();
                if (name != null && !name.isEmpty()) {
                    if (birth) s.aliases.put(key, name);
                } else {
                    name = s.aliases.get(key);
                }
            }
            if (name == null || name.isEmpty() || excluded(name)) continue;
            if (Boolean.TRUE.equals(m.getIsHistorical())) continue;   // must not overwrite the retained current value
            if (!JsonValues.supported(m.getDataType())) continue;
            if (name.contains("+") || name.contains("#")) continue;   // not a valid MQTT topic level

            ObjectNode n = JSON.createObjectNode();
            n.put("v", 1);
            n.set("value", Boolean.TRUE.equals(m.getIsNull()) ? JSON.nullNode() : JsonValues.encode(m.getDataType(), m.getValue()));
            n.put("datatype", m.getDataType().getType());
            if (m.getTimestamp() != null) n.put("sourceTime", m.getTimestamp().getTime());
            Number server = property(m, "ua_server_timestamp");
            if (server != null) n.put("serverTime", server.longValue());
            Number quality = property(m, "Quality");
            if (quality != null) n.put("quality", quality.intValue());
            Number status = property(m, "ua_statuscode");
            if (status != null) n.put("uaStatusCode", status.longValue());
            n.put("state", "LIVE");
            n.put("generation", s.generation);
            if (payload.getSeq() != null) n.put("seq", payload.getSeq());
            if (s.definitionSha256 != null) n.put("definitionSha256", s.definitionSha256);

            String topic = valueTopic(edge, device, name);
            s.values.put(topic, new Value(device, n));
            out.add(Publication.retained(topic, write(n)));
        }
        return out;
    }

    /**
     * Republishes the last value of each topic as STALE: same value and quality, no seq (no DATA carried it).
     * With {@code liveOnly}, values already STALE keep their earlier reason (a SEQ_GAP does not hide a DDEATH).
     */
    private List<Publication> stale(EdgeState s, String onlyDevice, String reason, boolean liveOnly) {
        List<Publication> out = new ArrayList<>();
        for (Map.Entry<String, Value> e : s.values.entrySet()) {
            if (onlyDevice != null && !onlyDevice.equals(e.getValue().device())) continue;
            if (liveOnly && !"LIVE".equals(e.getValue().message().path("state").asText())) continue;
            ObjectNode n = e.getValue().message().deepCopy();
            n.remove("seq");
            n.remove("staleReason");
            ObjectNode ordered = JSON.createObjectNode();
            n.fields().forEachRemaining(f -> {
                ordered.set(f.getKey(), "state".equals(f.getKey()) ? JSON.getNodeFactory().textNode("STALE") : f.getValue());
                if ("state".equals(f.getKey())) ordered.put("staleReason", reason);
            });
            e.setValue(new Value(e.getValue().device(), ordered));
            out.add(Publication.retained(e.getKey(), write(ordered)));
        }
        return out;
    }

    private Publication status(String edge, EdgeState s) {
        ObjectNode n = JSON.createObjectNode();
        n.put("v", 1);
        n.put("profile", "generic");
        n.put("online", s.online);
        n.put("ready", s.online);
        n.put("generation", s.generation);
        if (s.bdSeq != null) n.put("bdSeq", s.bdSeq);
        ObjectNode def = n.putObject("definition");
        if (s.definitionSha256 != null) def.put("observedSha256", s.definitionSha256);
        def.putArray("allowed");
        def.put("result", s.definitionSha256 == null ? "MISSING" : "UNCONFIGURED");
        ObjectNode counters = n.putObject("counters");
        counters.put("seqGaps", s.seqGaps);
        counters.put("rejectedSamples", 0);
        counters.put("notInBirth", 0);
        return Publication.retained(statusTopic(edge), write(n));
    }

    static boolean excluded(String name) {
        return name.startsWith("_types_/") || name.startsWith("Node Control/")
                || name.equals("bdSeq") || name.equals(GOVERNED_DEFINITION);
    }

    private static Number property(Metric m, String name) {
        PropertySet props = m.getProperties();
        if (props == null) return null;
        PropertyValue<?> v = props.getPropertyValue(name);
        return v != null && v.getValue() instanceof Number ? (Number) v.getValue() : null;
    }

    private static String sha256(Object value) {
        byte[] bytes = value instanceof byte[] ? (byte[]) value
                : value == null ? new byte[0] : value.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String write(JsonNode n) {
        try {
            return JSON.writeValueAsString(n);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private record Value(String device, ObjectNode message) { }

    private record Pending(String type, String device, SparkplugBPayload payload, long arrivedAt) { }

    private static final class EdgeState {
        String generation;
        Long bdSeq;
        boolean online;
        String definitionSha256;
        final Map<String, String> aliases = new HashMap<>();
        final Map<String, Value> values = new LinkedHashMap<>();
        final Set<String> deadDevices = new HashSet<>();
        int expectedSeq;
        long seqGaps;
        final Map<Integer, Pending> pending = new HashMap<>();
    }
}
