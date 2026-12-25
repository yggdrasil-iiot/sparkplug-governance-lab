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
import org.eclipse.tahu.message.model.PropertyDataType;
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
 *   <li>while an edge waits for its certificate NBIRTH (seq reset suspected, restart, reconnect), its
 *       {@code _status} carries {@code recovery} ({@code since}, {@code overdue}); after {@code recoveryMillis}
 *       {@link #tick()} republishes it with {@code overdue} true, and the field goes once the edge recovers; an
 *       edge last known offline (NDEATH, or a retained {@code online} false at restart) starts no recovery;</li>
 *   <li>NDATA or DDATA without an accepted birth (an edge the bridge has no state for, an edge offline and not
 *       recovering, a device after DDEATH) is still rejected and counted in {@code dataWithoutBirth}; {@code _status}
 *       is republished at most once per {@link #STATUS_INTERVAL_MILLIS}, and {@link #tick()} sends a deferred one;</li>
 *   <li>control and definition metrics, historical values and v1-unsupported types are not published;</li>
 *   <li>Q-wire v1 explicit missing readings: value {@code null} with {@code missing_reason} next to it;</li>
 *   <li>input profiles from configuration ({@link EdgeProfile}, {@code generic} by default) and digest judgement of
 *       {@code governed_definition} against the allowed set: a {@code governed} edge whose definition is not
 *       VERIFIED has its new values blocked and its earlier values republished STALE ({@code DIGEST_MISMATCH});
 *       {@code governed} samples need valid {@code Quality} and {@code ua_statuscode} ({@code MISSING_METADATA},
 *       {@code rejectedSamples}) and a name and type declared in a birth or in the definition ({@code notInBirth}).</li>
 *   <li>metrics and devices that vanish from a new birth: a value topic a DBIRTH leaves out, or one of an earlier
 *       generation that no birth declares and no sample refreshes within {@code vanishMillis} of the new
 *       generation, is republished STALE ({@code NOT_IN_BIRTH}) and cleared with an empty retained message
 *       {@code vanishMillis} later unless a sample brings it back.</li>
 *   <li>nothing of a device whose birth, live or certificate, or DATA carries {@code record_kind}: Muninn's joining
 *       results (docs/contracts/upstream/q-wire-event-v2.md, a draft) are events, never current values.</li>
 * </ul>
 * Optional ({@link Settings#quarantine()}): the values a {@code governed} edge has blocked go, non-retained, to
 * {@code uns/v1/_quarantine/{group}/{edge}/{device|_node}/{metricPath}} with state {@code QUARANTINED}.
 * The caller publishes the returned messages in order ({@code _status} comes before values), calls
 * {@link #tick()} periodically so a gap is declared even when the edge goes quiet, and subscribes again to the
 * filters {@link #drainCertificateRequests()} returns so the broker resends the retained certificates.
 */
public final class JsonBridgeCore {

    public static final String ROOT = "uns/v1/";
    public static final String NODE = "_node";
    public static final String CERTIFICATES = "$sparkplug/certificates/";
    static final String GOVERNED_DEFINITION = "governed_definition";
    /**
     * Q-wire v1 (docs/contracts/upstream/q-wire.md, W1 and W2): the String property of an explicit missing reading,
     * written under the same name next to its null value. A metric that carries it is missing even if it also has a
     * value, and an unknown reason is still missing; the raw string is kept.
     */
    static final String MISSING_REASON = "missing_reason";
    /** Q-wire event v2: the property that marks a device of joining results (E2, E19). */
    static final String RECORD_KIND = "record_kind";
    private static final ObjectMapper JSON = new ObjectMapper();

    /** Default reorder window: a bridge choice, not taken from the Sparkplug specification. */
    public static final int DEFAULT_WINDOW_MESSAGES = 16;
    public static final long DEFAULT_WINDOW_MILLIS = 500;
    /** Default wait before a vanished metric is marked and again before it is cleared: a bridge choice. */
    public static final long DEFAULT_VANISH_MILLIS = 60_000;
    /** Default time an edge may wait for its certificate NBIRTH before the recovery is reported overdue: a bridge choice. */
    public static final long DEFAULT_RECOVERY_MILLIS = 30_000;
    /** Least time between two {@code _status} messages that only report more DATA without a birth: a bridge choice. */
    public static final long STATUS_INTERVAL_MILLIS = 1_000;

    private final String group;
    private final LongSupplier clock;
    private final int windowMessages;
    private final long windowMillis;
    private final long vanishMillis;
    private final long recoveryMillis;
    private final boolean quarantine;
    private final Map<String, EdgeState> edges = new HashMap<>();
    private long untimedBirths;
    private final Set<String> certificateRequests = new java.util.LinkedHashSet<>();
    private final Map<String, EdgeProfile> profiles;

    public JsonBridgeCore(String group) {
        this(group, Map.of());
    }

    /** @param profiles input profile per edge; an edge not listed runs as {@code generic} */
    public JsonBridgeCore(String group, Map<String, EdgeProfile> profiles) {
        this(group, System::currentTimeMillis, DEFAULT_WINDOW_MESSAGES, DEFAULT_WINDOW_MILLIS, profiles);
    }

    public JsonBridgeCore(String group, LongSupplier clock, int windowMessages, long windowMillis) {
        this(group, clock, windowMessages, windowMillis, Map.of());
    }

    /**
     * @param windowMessages a gap is declared when more than this many messages wait behind it
     * @param windowMillis   a gap is declared when the oldest waiting message has waited this long
     */
    public JsonBridgeCore(String group, LongSupplier clock, int windowMessages, long windowMillis, Map<String, EdgeProfile> profiles) {
        this(group, clock, windowMessages, windowMillis, DEFAULT_VANISH_MILLIS, profiles);
    }

    /** @param vanishMillis how long an earlier generation's metric may stay unconfirmed, and how long a vanished one stays STALE before it is cleared */
    public JsonBridgeCore(String group, LongSupplier clock, int windowMessages, long windowMillis, long vanishMillis, Map<String, EdgeProfile> profiles) {
        this(group, clock, windowMessages, windowMillis, vanishMillis, DEFAULT_RECOVERY_MILLIS, profiles);
    }

    /**
     * @param recoveryMillis how long an edge may wait for its certificate NBIRTH (seq reset suspected, bridge
     *                       restart, broker reconnect) before {@link #tick()} reports the recovery overdue
     */
    public JsonBridgeCore(String group, LongSupplier clock, int windowMessages, long windowMillis, long vanishMillis,
                          long recoveryMillis, Map<String, EdgeProfile> profiles) {
        this(group, clock, new Settings(windowMessages, windowMillis, vanishMillis, recoveryMillis, false), profiles);
    }

    public JsonBridgeCore(String group, LongSupplier clock, Settings settings, Map<String, EdgeProfile> profiles) {
        this.recoveryMillis = settings.recoveryMillis();
        this.vanishMillis = settings.vanishMillis();
        this.windowMessages = settings.windowMessages();
        this.windowMillis = settings.windowMillis();
        this.quarantine = settings.quarantine();
        this.profiles = Map.copyOf(profiles);
        this.group = group;
        this.clock = clock;
    }

    /**
     * Bridge settings; every value is a bridge choice, not taken from the contract or the Sparkplug specification.
     *
     * @param windowMessages a gap is declared when more than this many messages wait behind it (1..127)
     * @param windowMillis   a gap is declared when the oldest waiting message has waited this long
     * @param vanishMillis   how long an earlier generation's metric may stay unconfirmed, and how long a vanished
     *                       one stays STALE before it is cleared
     * @param recoveryMillis how long an edge may wait for its certificate NBIRTH before the recovery is overdue
     * @param quarantine     publish the values a {@code governed} edge has blocked to the non-retained quarantine
     *                       topic ({@link #quarantineTopic}) instead of dropping them (contract §6, optional)
     */
    public record Settings(int windowMessages, long windowMillis, long vanishMillis, long recoveryMillis, boolean quarantine) {

        public static final Settings DEFAULTS = new Settings(DEFAULT_WINDOW_MESSAGES, DEFAULT_WINDOW_MILLIS,
                DEFAULT_VANISH_MILLIS, DEFAULT_RECOVERY_MILLIS, false);

        public Settings {
            if (windowMessages < 1 || windowMessages > 127) throw new IllegalArgumentException("windowMessages must be 1..127");
            if (windowMillis <= 0) throw new IllegalArgumentException("windowMillis must be positive");
            if (vanishMillis <= 0) throw new IllegalArgumentException("vanishMillis must be positive");
            if (recoveryMillis <= 0) throw new IllegalArgumentException("recoveryMillis must be positive");
        }

        public Settings withWindowMessages(int messages) {
            return new Settings(messages, windowMillis, vanishMillis, recoveryMillis, quarantine);
        }

        public Settings withWindowMillis(long millis) {
            return new Settings(windowMessages, millis, vanishMillis, recoveryMillis, quarantine);
        }

        public Settings withVanishMillis(long millis) {
            return new Settings(windowMessages, windowMillis, millis, recoveryMillis, quarantine);
        }

        public Settings withRecoveryMillis(long millis) {
            return new Settings(windowMessages, windowMillis, vanishMillis, millis, quarantine);
        }

        public Settings withQuarantine(boolean on) {
            return new Settings(windowMessages, windowMillis, vanishMillis, recoveryMillis, on);
        }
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

    /** Non-retained topic for the values a {@code governed} edge has blocked (contract §6, optional). */
    public String quarantineTopic(String edge, String device, String metric) {
        return ROOT + "_quarantine/" + group + "/" + edge + "/" + device + "/" + metric;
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
                s.knownOffline = n.path("online").isBoolean() && !n.get("online").asBoolean();   // NDEATH before the restart
                if (n.path("definition").hasNonNull("observedSha256")) s.definitionSha256 = n.path("definition").get("observedSha256").asText();
                s.seqGaps = n.path("counters").path("seqGaps").asLong();
                s.rejectedSamples = n.path("counters").path("rejectedSamples").asLong();
                s.notInBirth = n.path("counters").path("notInBirth").asLong();
                s.dataWithoutBirth = n.path("counters").path("dataWithoutBirth").asLong();
                judge(p[0], s, null);   // members come with the certificate NBIRTH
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
            if (!s.knownOffline) startRecovery(s);   // an edge already offline is not waiting to recover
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
            s.knownOffline = s.knownOffline || (s.confirmed && !s.online);   // NDEATH seen and no live message since
            s.confirmed = false;
            s.acceptCertificates = true;
            s.awaitingCertificate = false;
            s.expectedSeq = -1;
            s.pending.clear();
            s.certNbirth = null;
            s.certDbirths.clear();
            if (s.knownOffline) endRecovery(s);
            else startRecovery(s);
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

    /**
     * Declares gaps whose reorder window has run out, marks and clears vanished metrics, and reports a recovery
     * that has waited {@code recoveryMillis} for its certificate as overdue; call periodically (the MQTT wrapper does).
     */
    public synchronized List<Publication> tick() {
        List<Publication> out = new ArrayList<>();
        for (Map.Entry<String, EdgeState> e : edges.entrySet()) {
            out.addAll(expire(e.getKey(), e.getValue()));
            out.addAll(vanish(e.getValue()));
            EdgeState s = e.getValue();
            if (s.recoverySince >= 0 && !s.recoveryOverdue && clock.getAsLong() - s.recoverySince >= recoveryMillis) {
                s.recoveryOverdue = true;   // contract §5: not recovered in time, raise the alarm level
                out.add(status(e.getKey(), s));
            }
            if (s.statusPending && clock.getAsLong() - s.statusAt >= STATUS_INTERVAL_MILLIS) out.add(status(e.getKey(), s));
        }
        return out;
    }

    /** The edge starts waiting for its certificate NBIRTH (or a live NBIRTH). */
    private void startRecovery(EdgeState s) {
        s.recoverySince = clock.getAsLong();
        s.recoveryOverdue = false;
    }

    private static void endRecovery(EdgeState s) {
        s.recoverySince = -1;
        s.recoveryOverdue = false;
    }

    /**
     * Orders the seq-carrying messages of one edge. seq runs 0..255 and wraps; the distance from the expected seq,
     * modulo 256, decides: 0 is next, 1..127 is ahead (wait in the window), 128..255 is a duplicate or a message
     * that arrived after its gap was declared (drop). A message without seq cannot be ordered and is applied as is.
     */
    private List<Publication> sequenced(String edge, String type, String device, SparkplugBPayload payload) {
        EdgeState s = edges.get(edge);
        if (s == null || !s.online || s.awaitingCertificate) {   // no accepted birth: reject
            boolean data = "NDATA".equals(type) || "DDATA".equals(type);
            if (data && (s == null || s.recoverySince < 0)) return dataWithoutBirth(edge, s);   // a recovery reports itself
            return List.of();
        }
        List<Publication> out = new ArrayList<>(expire(edge, s));
        if (!s.confirmed || s.awaitingData) {   // first live message after certificate recovery
            s.confirmed = true;
            s.knownOffline = false;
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
        startRecovery(s);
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
            s.declared.clear();
            s.joining.clear();
            for (Metric m : payload.getMetrics()) {
                if ("bdSeq".equals(m.getName()) && m.getValue() instanceof Number) s.bdSeq = ((Number) m.getValue()).longValue();
            }
            candidates(s);
        }
        Object definition = definition(payload);
        s.definitionSha256 = definition == null ? null : sha256(definition);
        boolean wasBlocked = s.blocked;
        judge(edge, s, definition);
        s.online = true;
        s.awaitingCertificate = false;
        s.awaitingData = true;
        endRecovery(s);
        s.expectedSeq = -1;
        s.certNbirth = payload;
        applyCertificateDbirths(s);
        List<Publication> out = new ArrayList<>();
        out.add(status(edge, s));
        if (s.blocked && !wasBlocked) out.addAll(stale(s, null, "DIGEST_MISMATCH", false));
        return out;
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
            joining(s, device, e.getValue(), true);
            s.aliases.keySet().removeIf(k -> k.startsWith(device + "#"));
            Map<String, String> declared = s.declared.computeIfAbsent(device, k -> new HashMap<>());
            declared.clear();
            for (Metric m : e.getValue().getMetrics()) {
                if (m.getAlias() != null && m.getName() != null && !m.getName().isEmpty()) s.aliases.put(device + "#" + m.getAlias(), m.getName());
                if (m.getName() != null && !m.getName().isEmpty() && m.getDataType() != null) declared.put(m.getName(), m.getDataType().toString());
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
        if (previous != null) {
            s.values.putAll(previous.values);
            s.rejectedSamples = previous.rejectedSamples;
            s.notInBirth = previous.notInBirth;
            s.dataWithoutBirth = previous.dataWithoutBirth;
            s.statusAt = previous.statusAt;
            s.vanished.putAll(previous.vanished);
        }
        candidates(s);
        for (Metric m : payload.getMetrics()) {
            if ("bdSeq".equals(m.getName()) && m.getValue() instanceof Number) s.bdSeq = ((Number) m.getValue()).longValue();
        }
        Object definition = definition(payload);
        if (definition != null) s.definitionSha256 = sha256(definition);
        judge(edge, s, definition);
        List<Publication> out = new ArrayList<>();
        out.add(status(edge, s));
        if (s.blocked) {   // earlier values keep their definitionSha256; this generation publishes nothing
            out.addAll(stale(s, null, "DIGEST_MISMATCH", false));
            if (quarantine) out.addAll(values(edge, NODE, s, payload, true, true));
            return out;
        }
        out.addAll(counted(edge, s, values(edge, NODE, s, payload, true)));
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
        s.declared.remove(device);
        if (s.blocked) return quarantine ? values(edge, device, s, payload, true, true) : List.of();
        List<Publication> out = counted(edge, s, values(edge, device, s, payload, true));
        Set<String> declared = s.declared.getOrDefault(device, Map.of()).keySet();
        for (Map.Entry<String, Value> e : new ArrayList<>(s.values.entrySet())) {   // left out of this DBIRTH: vanished
            if (!device.equals(e.getValue().device()) || s.vanished.containsKey(e.getKey())) continue;
            String name = e.getKey().substring(valueTopic(edge, device, "").length());
            if (!declared.contains(name)) out.addAll(markVanished(s, e.getKey()));
        }
        return out;
    }

    /** At a new generation, every value of an earlier one must be declared or refreshed within {@code vanishMillis}. */
    private void candidates(EdgeState s) {
        s.candidates.clear();
        long deadline = clock.getAsLong() + vanishMillis;
        for (Map.Entry<String, Value> e : s.values.entrySet()) {
            if (s.vanished.containsKey(e.getKey())) continue;
            if (!s.generation.equals(e.getValue().message().path("generation").asText())) s.candidates.put(e.getKey(), deadline);
        }
    }

    private List<Publication> markVanished(EdgeState s, String topic) {
        s.candidates.remove(topic);
        s.vanished.put(topic, clock.getAsLong() + vanishMillis);
        Value v = s.values.get(topic);
        EdgeState one = new EdgeState();
        one.values.put(topic, v);
        List<Publication> out = stale(one, null, "NOT_IN_BIRTH", false);
        s.values.put(topic, one.values.get(topic));
        return out;
    }

    /**
     * Marks the earlier generation's values nothing confirmed in time, and clears vanished topics whose wait is over.
     * Nothing is marked while the edge is offline, recovering or blocked: its values then say why already.
     */
    private List<Publication> vanish(EdgeState s) {
        List<Publication> out = new ArrayList<>();
        long now = clock.getAsLong();
        boolean active = s.online && s.confirmed && !s.awaitingCertificate && !s.awaitingData && !s.blocked;
        if (active) {
            for (Map.Entry<String, Long> e : new ArrayList<>(s.candidates.entrySet())) {
                if (e.getValue() <= now && s.values.containsKey(e.getKey())) out.addAll(markVanished(s, e.getKey()));
            }
        }
        for (Map.Entry<String, Long> e : new ArrayList<>(s.vanished.entrySet())) {
            if (e.getValue() > now) continue;
            s.vanished.remove(e.getKey());
            s.values.remove(e.getKey());
            out.add(Publication.clear(e.getKey()));
        }
        return out;
    }

    private List<Publication> data(String edge, String device, SparkplugBPayload payload) {
        EdgeState s = edges.get(edge);
        if (s == null || !s.online) return List.of();   // no accepted birth: reject
        if (s.deadDevices.contains(device)) return dataWithoutBirth(edge, s);   // device after DDEATH, not born again
        if (s.blocked) {   // governed and not VERIFIED: this generation's values are blocked
            return quarantine ? values(edge, device, s, payload, false, true) : List.of();
        }
        return counted(edge, s, values(edge, device, s, payload, false));
    }

    /** {@code _status} first when a sample of this message was rejected, so the counters are current. */
    private List<Publication> counted(String edge, EdgeState s, List<Publication> values) {
        if (!s.countersChanged) return values;
        s.countersChanged = false;
        List<Publication> out = new ArrayList<>();
        out.add(status(edge, s));
        out.addAll(values);
        return out;
    }

    /**
     * DATA rejected for want of an accepted birth: counted in {@code dataWithoutBirth}. {@code _status} goes out now
     * unless one went out less than {@link #STATUS_INTERVAL_MILLIS} ago; {@link #tick()} then sends it later.
     * An edge the bridge has no state for gets one (online unconfirmed), so its {@code _status} can report it.
     */
    private List<Publication> dataWithoutBirth(String edge, EdgeState s) {
        if (s == null) {
            s = placeholder();
            edges.put(edge, s);
        }
        s.dataWithoutBirth++;
        if (s.statusAt != Long.MIN_VALUE && clock.getAsLong() - s.statusAt < STATUS_INTERVAL_MILLIS) {
            s.statusPending = true;
            return List.of();
        }
        return List.of(status(edge, s));
    }

    /** The {@code governed_definition} value of an NBIRTH, or null. */
    private static Object definition(SparkplugBPayload nbirth) {
        for (Metric m : nbirth.getMetrics()) if (GOVERNED_DEFINITION.equals(m.getName())) return m.getValue();
        return null;
    }

    /**
     * Digest judgement (contract §6): MISSING without a definition, UNCONFIGURED without an allowed set, else
     * VERIFIED or MISMATCH. With registry re-verification on ({@link EdgeProfile#checksRegistry()}), an allowed
     * digest is VERIFIED only while its registry pair still verifies, and MISMATCH otherwise. A {@code governed} edge is blocked unless VERIFIED. For a VERIFIED definition the
     * members (name and type) are read so DATA names no birth declared can be checked; {@code definition} is
     * null when only the digest is known (restart), and the members then come with the certificate NBIRTH.
     */
    private void judge(String edge, EdgeState s, Object definition) {
        EdgeProfile profile = profiles.getOrDefault(edge, EdgeProfile.DEFAULT);
        s.registry = null;
        if (s.definitionSha256 == null) s.result = "MISSING";
        else if (profile.allowed().isEmpty()) s.result = "UNCONFIGURED";
        else if (!profile.allowed().contains(s.definitionSha256)) s.result = "MISMATCH";
        else if (profile.checksRegistry()) {   // the registry pair must still verify, read again at every judgement
            boolean ok = profile.registryVerifies(s.definitionSha256);
            s.registry = ok ? "VERIFIED" : "FAILED";
            s.result = ok ? "VERIFIED" : "MISMATCH";
        } else s.result = "VERIFIED";
        s.blocked = profile.governed() && !"VERIFIED".equals(s.result);
        s.members.clear();
        if (definition instanceof byte[] && "VERIFIED".equals(s.result)) {
            try {
                for (JsonNode m : JSON.readTree((byte[]) definition).path("members")) {
                    if (m.hasNonNull("name") && m.hasNonNull("type")) s.members.put(m.get("name").asText(), m.get("type").asText());
                }
            } catch (java.io.IOException e) {
                // a verified definition that is not JSON declares no members: undeclared DATA names are rejected
            }
        }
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
        endRecovery(s);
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
        return values(edge, device, s, payload, birth, false);
    }

    /**
     * With {@code quarantined}, the values of a blocked generation go non-retained to the quarantine topic: no
     * metadata or birth check (nothing is counted), and the retained output and its bookkeeping stay untouched.
     */
    private List<Publication> values(String edge, String device, EdgeState s, SparkplugBPayload payload, boolean birth,
                                     boolean quarantined) {
        List<Publication> out = new ArrayList<>();
        if (joining(s, device, payload, birth)) {   // events: nothing is published, and earlier values are withdrawn
            for (Map.Entry<String, Value> e : quarantined ? List.<Map.Entry<String, Value>>of() : new ArrayList<>(s.values.entrySet())) {
                if (device.equals(e.getValue().device()) && !s.vanished.containsKey(e.getKey())) out.addAll(markVanished(s, e.getKey()));
            }
            return out;
        }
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
            if (birth && m.getDataType() != null) s.declared.computeIfAbsent(device, k -> new HashMap<>()).put(name, m.getDataType().toString());
            if (!JsonValues.supported(m.getDataType())) continue;
            if (name.contains("+") || name.contains("#")) continue;   // not a valid MQTT topic level
            String topic = valueTopic(edge, device, name);
            PropertyValue<?> reason = m.getProperties() == null ? null : m.getProperties().getPropertyValue(MISSING_REASON);
            boolean missing = Boolean.TRUE.equals(m.getIsNull()) || reason != null;   // a reason on a value: fail closed
            if (!quarantined && profiles.getOrDefault(edge, EdgeProfile.DEFAULT).governed()) {
                String type = m.getDataType().toString();
                String declaredType = s.declared.getOrDefault(device, Map.of()).get(name);
                if (!type.equals(declaredType) && !type.equals(s.members.get(name))) {   // name and type in no birth and not in the definition
                    s.notInBirth++;
                    s.countersChanged = true;
                    continue;
                }
                // Q-wire W3: a missing reading carries Quality and ua_statuscode only when a status was received; without
                // them it is still published as missing (W5, W6) rather than refused and replaced by the previous value.
                if (!(missing && noStatus(m)) && !validMetadata(m)) {
                    s.rejectedSamples++;
                    s.countersChanged = true;
                    out.addAll(staleOne(s, topic, "MISSING_METADATA"));
                    continue;
                }
            }

            ObjectNode n = JSON.createObjectNode();
            n.put("v", 1);
            n.set("value", missing ? JSON.nullNode() : JsonValues.encode(m.getDataType(), m.getValue()));
            if (reason != null && reason.getValue() != null) n.put(MISSING_REASON, reason.getValue().toString());   // raw, known or not
            n.put("datatype", m.getDataType().getType());
            if (m.getTimestamp() != null) n.put("sourceTime", m.getTimestamp().getTime());
            Number server = property(m, "ua_server_timestamp");
            if (server != null) n.put("serverTime", server.longValue());
            Number quality = property(m, "Quality");
            if (quality != null) n.put("quality", quality.intValue());
            Number status = property(m, "ua_statuscode");
            if (status != null) n.put("uaStatusCode", status.longValue());
            n.put("state", quarantined ? "QUARANTINED" : "LIVE");
            if (quarantined) n.put("quarantineReason", "DIGEST_MISMATCH");
            n.put("generation", s.generation);
            if (payload.getSeq() != null) n.put("seq", payload.getSeq());
            if (s.definitionSha256 != null) n.put("definitionSha256", s.definitionSha256);
            if (quarantined) {
                out.add(Publication.nonRetained(quarantineTopic(edge, device, name), write(n)));
                continue;
            }

            s.values.put(topic, new Value(device, n));
            s.candidates.remove(topic);   // confirmed in this generation
            s.vanished.remove(topic);     // back before it was cleared
            out.add(Publication.retained(topic, write(n)));
        }
        return out;
    }

    /** Whether the device sends joining results: a message with {@code record_kind} says so until a birth without it. */
    private static boolean joining(EdgeState s, String device, SparkplugBPayload payload, boolean birth) {
        boolean marked = payload.getMetrics().stream()
                .anyMatch(m -> m.getProperties() != null && m.getProperties().getPropertyValue(RECORD_KIND) != null);
        if (marked) s.joining.add(device);
        else if (birth) s.joining.remove(device);
        return s.joining.contains(device);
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

    /** The last value of one topic, if it is LIVE, republished as STALE with {@code reason}. */
    private List<Publication> staleOne(EdgeState s, String topic, String reason) {
        Value v = s.values.get(topic);
        if (v == null || !"LIVE".equals(v.message().path("state").asText())) return List.of();
        EdgeState one = new EdgeState();
        one.values.put(topic, v);
        List<Publication> out = stale(one, null, reason, true);
        s.values.put(topic, one.values.get(topic));
        return out;
    }

    /** Neither {@code Quality} nor {@code ua_statuscode} is present: no status was received (Q-wire W3). */
    static boolean noStatus(Metric m) {
        PropertySet props = m.getProperties();
        return props == null || (props.getPropertyValue("Quality") == null && props.getPropertyValue("ua_statuscode") == null);
    }

    /** {@code Quality} is an Int32 of 192, 0 or 500 and {@code ua_statuscode} a UInt32 (contract §2 and §3). */
    static boolean validMetadata(Metric m) {
        PropertySet props = m.getProperties();
        if (props == null) return false;
        PropertyValue<?> q = props.getPropertyValue("Quality");
        PropertyValue<?> c = props.getPropertyValue("ua_statuscode");
        if (q == null || c == null || !PropertyDataType.Int32.equals(q.getType()) || !PropertyDataType.UInt32.equals(c.getType())) return false;
        if (!(q.getValue() instanceof Number) || !(c.getValue() instanceof Number)) return false;
        int quality = ((Number) q.getValue()).intValue();
        long code = ((Number) c.getValue()).longValue();
        return (quality == 192 || quality == 0 || quality == 500) && code >= 0 && code <= 0xFFFFFFFFL;
    }

    private Publication status(String edge, EdgeState s) {
        s.statusAt = clock.getAsLong();
        s.statusPending = false;
        ObjectNode n = JSON.createObjectNode();
        n.put("v", 1);
        EdgeProfile profile = profiles.getOrDefault(edge, EdgeProfile.DEFAULT);
        n.put("profile", profile.name());
        if (s.confirmed) n.put("online", s.online);
        else n.putNull("online");   // only certificates seen since the bridge (re)connected: not proof of life
        n.put("ready", s.online && s.confirmed && !s.awaitingCertificate && !s.awaitingData && !s.blocked);
        if (s.generation != null) n.put("generation", s.generation);
        if (s.bdSeq != null) n.put("bdSeq", s.bdSeq);
        ObjectNode def = n.putObject("definition");
        if (s.definitionSha256 != null) def.put("observedSha256", s.definitionSha256);
        profile.allowed().stream().sorted().forEach(def.putArray("allowed")::add);
        def.put("result", s.result != null ? s.result : s.definitionSha256 == null ? "MISSING" : "UNCONFIGURED");
        if (profile.ref() != null) def.put("ref", profile.ref());
        if (profile.version() != null) def.put("version", profile.version());
        if (s.registry != null) def.put("registry", s.registry);
        if (s.recoverySince >= 0) {   // waiting for the certificate NBIRTH; overdue once recoveryMillis passed
            ObjectNode recovery = n.putObject("recovery");
            recovery.put("since", s.recoverySince);
            recovery.put("overdue", s.recoveryOverdue);
        }
        ObjectNode counters = n.putObject("counters");
        counters.put("seqGaps", s.seqGaps);
        counters.put("rejectedSamples", s.rejectedSamples);
        counters.put("notInBirth", s.notInBirth);
        counters.put("dataWithoutBirth", s.dataWithoutBirth);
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
        final Set<String> joining = new HashSet<>();   // devices of joining results: nothing of them is published
        int expectedSeq;   // -1: no baseline yet, taken from the next live DATA
        long seqGaps;
        final Map<Integer, Pending> pending = new HashMap<>();
        boolean confirmed = true;              // a live message was seen since the bridge (re)connected
        boolean awaitingCertificate;           // suspected seq reset: DATA dropped until the certificate NBIRTH
        boolean acceptCertificates;            // recovering: certificates are applied, not ignored
        boolean awaitingData;                  // generation from a certificate: values STALE until live DATA
        SparkplugBPayload certNbirth;
        final Map<String, SparkplugBPayload> certDbirths = new LinkedHashMap<>();
        String result;                          // digest judgement (§6)
        String registry;                        // registry re-verification of an allowed digest: VERIFIED, FAILED; null when not run
        boolean blocked;                        // governed and not VERIFIED: new values are not published
        final Map<String, String> members = new HashMap<>();                 // VERIFIED definition: name -> type
        final Map<String, Map<String, String>> declared = new HashMap<>();  // device -> name -> type, from births
        long rejectedSamples;
        long notInBirth;
        boolean countersChanged;
        final Map<String, Long> candidates = new HashMap<>();   // earlier generation's topic -> deadline to be confirmed
        final Map<String, Long> vanished = new HashMap<>();     // STALE (NOT_IN_BIRTH) topic -> time it is cleared
        boolean knownOffline;                   // last known offline (NDEATH, or retained online false at restart), no live message since
        long recoverySince = -1;                // waiting for the certificate NBIRTH since; -1 when not recovering
        boolean recoveryOverdue;                // recoveryMillis passed without it (contract §5 alarm)
        long dataWithoutBirth;                  // NDATA/DDATA rejected for want of an accepted birth, outside a recovery
        long statusAt = Long.MIN_VALUE;         // bridge clock of the last _status; MIN_VALUE before the first
        boolean statusPending;                  // a counter changed since then and waits for STATUS_INTERVAL_MILLIS
    }
}
