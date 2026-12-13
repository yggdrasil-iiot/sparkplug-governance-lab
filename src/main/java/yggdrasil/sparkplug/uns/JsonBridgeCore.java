package yggdrasil.sparkplug.uns;

import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Date;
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
 *   <li>a seq far outside the reorder window (far behind, or a stream restarting at 0 or 1) is a suspected reset
 *       without a birth: the edge goes STALE ({@code SEQ_GAP}), DATA is dropped and the edge's aware certificates
 *       are requested; the certificate NBIRTH keeps or replaces the generation and the next live DATA sets the
 *       seq baseline;</li>
 *   <li>bridge restart and reconnect: retained output is republished STALE ({@code BRIDGE_RESTART}), the
 *       generation comes back from the certificate NBIRTH, DBIRTH certificates older than it are discarded,
 *       {@code online} stays unconfirmed and values stay STALE until live traffic arrives;</li>
 *   <li>control and definition metrics, historical values and v1-unsupported types are not published;</li>
 *   <li>the SHA-256 of {@code governed_definition} is reported, but every edge runs as the {@code generic} profile:
 *       no allowed digest set, nothing is blocked.</li>
 * </ul>
 * Not yet implemented: digest judgement, governed profiles, and clearing metrics that vanish from a new birth.
 * The caller publishes the returned messages in order ({@code _status} comes before values), calls
 * {@link #tick()} periodically so a gap is declared even when the edge goes quiet, and subscribes again to the
 * filters {@link #drainCertificateRequests()} returns so the broker resends the retained certificates.
 */
public final class JsonBridgeCore {

    public static final String ROOT = "uns/v1/";
    public static final String NODE = "_node";
    public static final String CERTIFICATES = "$sparkplug/certificates/";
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
    private final Set<String> certificateRequests = new java.util.LinkedHashSet<>();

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

    /** Filter for all certificates of this group; the wrapper subscribes to it before the live topics. */
    public String certificateFilter() {
        return CERTIFICATES + "spBv1.0/" + group + "/#";
    }

    /**
     * Topic filters whose retained certificates the core is waiting for (edges with a suspected seq reset).
     * Subscribing to a filter again makes the broker resend its retained messages.
     */
    public synchronized List<String> drainCertificateRequests() {
        List<String> out = new ArrayList<>();
        for (String edge : certificateRequests) {
            out.add(CERTIFICATES + "spBv1.0/" + group + "/NBIRTH/" + edge);
            out.add(CERTIFICATES + "spBv1.0/" + group + "/DBIRTH/" + edge + "/+");
        }
        certificateRequests.clear();
        return out;
    }

    /**
     * Bridge restart, step 1 and 2 of contract §5: takes the retained messages found under
     * {@code uns/v1/{group}/#} and returns, per edge, its {@code _status} (online unconfirmed, not ready) and then
     * its LIVE values republished as STALE ({@code BRIDGE_RESTART}). Values already STALE keep their reason.
     * Call it once, before any Sparkplug message; edges then wait for their certificate NBIRTH.
     */
    public synchronized List<Publication> restore(Map<String, String> retained) {
        String prefix = ROOT + group + "/";
        Map<String, List<Map.Entry<String, ObjectNode>>> valuesByEdge = new LinkedHashMap<>();
        for (Map.Entry<String, String> e : retained.entrySet()) {
            if (!e.getKey().startsWith(prefix) || e.getValue() == null || e.getValue().isEmpty()) continue;
            String[] p = e.getKey().substring(prefix.length()).split("/", 3);
            if (p.length < 3) continue;
            JsonNode n;
            try {
                n = JSON.readTree(e.getValue());
            } catch (JsonProcessingException ex) {
                continue;   // not bridge output
            }
            if (!(n instanceof ObjectNode) || n.path("v").asInt() != 1) continue;
            EdgeState s = edges.computeIfAbsent(p[0], k -> placeholder());
            if ("_status".equals(p[1])) {
                if (!"state".equals(p[2])) continue;
                if (n.hasNonNull("generation")) s.generation = n.get("generation").asText();
                if (n.hasNonNull("bdSeq")) s.bdSeq = n.get("bdSeq").asLong();
                if (n.path("definition").hasNonNull("observedSha256")) s.definitionSha256 = n.path("definition").get("observedSha256").asText();
                s.seqGaps = n.path("counters").path("seqGaps").asLong();
            } else {
                valuesByEdge.computeIfAbsent(p[0], k -> new ArrayList<>()).add(Map.entry(e.getKey(), (ObjectNode) n));
            }
        }
        List<Publication> out = new ArrayList<>();
        for (Map.Entry<String, EdgeState> e : edges.entrySet()) {
            EdgeState s = e.getValue();
            for (Map.Entry<String, ObjectNode> v : valuesByEdge.getOrDefault(e.getKey(), List.of())) {
                String device = v.getKey().substring(prefix.length()).split("/", 3)[1];
                s.values.put(v.getKey(), new Value(device, v.getValue()));
            }
            out.add(status(e.getKey(), s));
            out.addAll(stale(s, null, "BRIDGE_RESTART", true));
        }
        return out;
    }

    /**
     * Broker connection lost and regained (contract §5: handled like a restart): every LIVE value goes STALE
     * ({@code BRIDGE_RESTART}), {@code online} becomes unconfirmed, and each edge waits for its certificate NBIRTH.
     * The caller subscribes to {@link #certificateFilter()} and the live topics again afterwards.
     */
    public synchronized List<Publication> reconnected() {
        List<Publication> out = new ArrayList<>();
        for (Map.Entry<String, EdgeState> e : edges.entrySet()) {
            EdgeState s = e.getValue();
            s.confirmed = false;
            s.acceptCertificates = true;
            s.awaitingCertificate = false;
            s.expectedSeq = -1;
            s.pending.clear();
            s.certNbirth = null;
            s.certDbirths.clear();
            out.add(status(e.getKey(), s));
            out.addAll(stale(s, null, "BRIDGE_RESTART", true));
        }
        return out;
    }

    private static EdgeState placeholder() {
        EdgeState s = new EdgeState();
        s.confirmed = false;
        s.acceptCertificates = true;
        s.expectedSeq = -1;
        return s;
    }

    /** Handles one Sparkplug message; returns nothing for topics outside this group, commands and STATE. */
    public synchronized List<Publication> onMessage(String topic, SparkplugBPayload payload) {
        if (topic.startsWith(CERTIFICATES)) return certificate(topic.substring(CERTIFICATES.length()), payload);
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
        if (s == null || !s.online || s.awaitingCertificate) return List.of();   // no accepted birth: reject
        List<Publication> out = new ArrayList<>(expire(edge, s));
        if (!s.confirmed || s.awaitingData) {   // first live message after certificate recovery
            s.confirmed = true;
            s.awaitingData = false;
            s.acceptCertificates = false;
            out.add(status(edge, s));
        }
        if (payload.getSeq() == null) {
            out.addAll(apply(edge, type, device, payload));
            return out;
        }
        int seq = (int) (payload.getSeq() & 0xFF);
        if (s.expectedSeq < 0) s.expectedSeq = seq;   // baseline from live DATA, not from the certificate's seq
        int distance = (seq - s.expectedSeq) & 0xFF;
        if (distance == 0) {
            out.addAll(apply(edge, type, device, payload));
            s.expectedSeq = (seq + 1) & 0xFF;
            out.addAll(drain(edge, s));
        } else if (resetSuspected(seq, distance)) {
            out.addAll(suspectReset(edge, s));
        } else if (distance < 128 && !s.pending.containsKey(seq)) {
            s.pending.put(seq, new Pending(type, device, payload, clock.getAsLong()));
            if (s.pending.size() > windowMessages) out.addAll(gap(edge, s));
        }
        return out;
    }

    /**
     * A seq that no reorder window explains: far behind the expected seq, or a stream starting again at 0 or 1
     * well ahead of it. Either means the edge may have restarted and its NBIRTH was lost.
     */
    private boolean resetSuspected(int seq, int distance) {
        return distance >= 128 ? 256 - distance > windowMessages : seq <= 1 && distance > windowMessages;
    }

    /**
     * Generation uncertain (contract §5): the edge's LIVE values go STALE, its DATA is dropped and its retained
     * certificates are requested; the certificate NBIRTH decides whether the generation stays or changes.
     */
    private List<Publication> suspectReset(String edge, EdgeState s) {
        s.seqGaps++;
        s.awaitingCertificate = true;
        s.acceptCertificates = true;
        s.pending.clear();
        s.certNbirth = null;
        s.certDbirths.clear();
        certificateRequests.add(edge);
        List<Publication> out = new ArrayList<>();
        out.add(status(edge, s));
        out.addAll(stale(s, null, "SEQ_GAP", true));
        return out;
    }

    /**
     * An aware certificate ({@code $sparkplug/certificates/spBv1.0/{group}/NBIRTH|DBIRTH/{edge}[/{device}]}).
     * Used only while an edge recovers (bridge start, reconnect, suspected reset); otherwise the live birth that
     * the certificate mirrors has been handled already. A certificate carries no proof the edge is online.
     */
    private List<Publication> certificate(String rest, SparkplugBPayload payload) {
        String[] p = rest.split("/");
        if (p.length < 4 || !"spBv1.0".equals(p[0]) || !group.equals(p[1])) return List.of();
        String type = p[2], edge = p[3];
        EdgeState s = edges.get(edge);
        if (s != null && !s.acceptCertificates) return List.of();
        if (s == null) {
            s = placeholder();
            edges.put(edge, s);
        }
        if ("DBIRTH".equals(type) && p.length >= 5 && !p[4].startsWith("_")) {
            s.certDbirths.put(p[4], payload);
            applyCertificateDbirths(s);   // held until the certificate NBIRTH is known
            return List.of();
        }
        if (!"NBIRTH".equals(type) || p.length != 4) return List.of();
        String generation = generation(edge, payload);
        if (!generation.equals(s.generation)) {   // a newer session than the one the bridge knew
            s.generation = generation;
            s.bdSeq = null;
            s.definitionSha256 = null;
            s.aliases.clear();
            s.deadDevices.clear();
            for (Metric m : payload.getMetrics()) {
                if ("bdSeq".equals(m.getName()) && m.getValue() instanceof Number) s.bdSeq = ((Number) m.getValue()).longValue();
                if (GOVERNED_DEFINITION.equals(m.getName())) s.definitionSha256 = sha256(m.getValue());
            }
        }
        s.online = true;
        s.awaitingCertificate = false;
        s.awaitingData = true;
        s.expectedSeq = -1;
        s.certNbirth = payload;
        applyCertificateDbirths(s);
        return List.of(status(edge, s));
    }

    /** Applies the DBIRTH certificates held for an edge once its certificate NBIRTH is known. */
    private void applyCertificateDbirths(EdgeState s) {
        if (s.certNbirth == null) return;
        Date nbirthTime = s.certNbirth.getTimestamp();
        for (Map.Entry<String, SparkplugBPayload> e : s.certDbirths.entrySet()) {
            String device = e.getKey();
            Date t = e.getValue().getTimestamp();
            if (nbirthTime != null && t != null && t.before(nbirthTime)) {
                s.deadDevices.add(device);   // an earlier session's DBIRTH: this session has not born the device
                continue;
            }
            s.deadDevices.remove(device);
            s.aliases.keySet().removeIf(k -> k.startsWith(device + "#"));
            for (Metric m : e.getValue().getMetrics()) {
                if (m.getAlias() != null && m.getName() != null && !m.getName().isEmpty()) s.aliases.put(device + "#" + m.getAlias(), m.getName());
            }
        }
        s.certDbirths.clear();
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
        s.generation = generation(edge, payload);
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

    private String generation(String edge, SparkplugBPayload nbirth) {
        return edge + "@" + (nbirth.getTimestamp() != null
                ? Long.toString(nbirth.getTimestamp().getTime())
                : "untimed-" + (++untimedBirths));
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
        s.confirmed = true;
        s.awaitingCertificate = false;
        s.acceptCertificates = false;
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
        if (s.confirmed) n.put("online", s.online);
        else n.putNull("online");   // only certificates seen since the bridge (re)connected: not proof of life
        n.put("ready", s.online && s.confirmed && !s.awaitingCertificate && !s.awaitingData);
        if (s.generation != null) n.put("generation", s.generation);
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
        int expectedSeq;   // -1: no baseline yet, taken from the next live DATA
        long seqGaps;
        final Map<Integer, Pending> pending = new HashMap<>();
        boolean confirmed = true;              // a live message was seen since the bridge (re)connected
        boolean awaitingCertificate;           // suspected seq reset: DATA dropped until the certificate NBIRTH
        boolean acceptCertificates;            // recovering: certificates are applied, not ignored
        boolean awaitingData;                  // generation from a certificate: values STALE until live DATA
        SparkplugBPayload certNbirth;
        final Map<String, SparkplugBPayload> certDbirths = new LinkedHashMap<>();
    }
}
