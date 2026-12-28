package yggdrasil.sparkplug.uns;

import java.security.MessageDigest;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Date;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.LongSupplier;
import java.util.regex.Pattern;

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
 *       results (docs/contracts/upstream/q-wire-event-v2.md, a draft) are events, never current values;</li>
 *   <li>no value of a DDATA that breaks W22 of Q-wire v2 (docs/contracts/upstream/q-wire-v2.md): it is counted in
 *       {@code malformedMessages} and its seq still counts.</li>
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
    private static final int LEFT_GENERATIONS = 32;
    private static final int CLOCK_SET_BACK = 2;
    /** Messages older than the known session that go on for this long are not late ones: the edge's clock was set back. */
    static final long CLOCK_CHANGE_MILLIS = 5000;
    static final String GOVERNED_DEFINITION = "governed_definition";
    /**
     * Q-wire v1 (docs/contracts/upstream/q-wire.md, W1 and W2): the String property of an explicit missing reading,
     * written under the same name next to its null value. A metric that carries it is missing even if it also has a
     * value, and an unknown reason is still missing; the raw string is kept.
     */
    static final String MISSING_REASON = "missing_reason";
    /** Q-wire event v2: the property that marks a device of joining results (E2, E19). */
    static final String RECORD_KIND = "record_kind";
    /** Q-wire v2: the properties of a numbered DDATA. */
    static final String SAMPLE_STREAM = "sample_stream", SAMPLE_SEQ = "sample_seq", DEFINITION_SHA256 = "definition_sha256",
            SAMPLED_AT = "sampled_at";
    static final long MAX_SAMPLE_SEQ = (1L << 53) - 1;
    private static final Pattern UUID = Pattern.compile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");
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
                s.malformedMessages = n.path("counters").path("malformedMessages").asLong();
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
                if ("NOT_IN_BIRTH".equals(v.getValue().path("staleReason").asText())) s.vanished.put(v.getKey(), clock.getAsLong() + vanishMillis);
            }
            if (!s.knownOffline) startRecovery(s);   // an edge already offline is not waiting to recover
            out.add(status(e.getKey(), s));
            out.addAll(stale(s, null, "BRIDGE_RESTART", true));
        }
        return out;
    }

    /**
     * The input connection is lost: no edge can be followed until {@link #reconnected()}, so its values go STALE now
     * and messages waiting in the reorder window do not go out LIVE when the window ends.
     */
    public synchronized List<Publication> disconnected() {
        return unfollowed();
    }

    /**
     * Broker connection regained (contract §5: handled like a restart): every LIVE value goes STALE
     * ({@code BRIDGE_RESTART}), {@code online} becomes unconfirmed, and each edge waits for its certificate NBIRTH.
     * The wait starts here also after {@link #disconnected()}: no certificate could arrive before.
     * The caller subscribes to {@link #certificateFilter()} and the live topics again afterwards.
     */
    public synchronized List<Publication> reconnected() {
        return unfollowed();
    }

    private List<Publication> unfollowed() {
        List<Publication> out = new ArrayList<>();
        for (Map.Entry<String, EdgeState> e : edges.entrySet()) {
            EdgeState s = e.getValue();
            s.knownOffline = s.knownOffline || (s.confirmed && !s.online);   // NDEATH seen and no live message since
            s.confirmed = false;
            s.acceptCertificates = true;
            s.awaitingCertificate = true;   // the edge may have restarted meanwhile: no DATA with the birth known before
            s.expectedSeq = -1;
            s.pending.clear();
            s.forgetDevices();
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
        s.awaitingCertificate = true;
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
        if (s == null && ("DBIRTH".equals(type) || "DDEATH".equals(type))) {   // its certificates may still come
            s = placeholder();
            edges.put(edge, s);
        }
        if (s == null || !s.online || s.awaitingCertificate) {   // no accepted birth: reject
            if (s != null && s.acceptCertificates) {
                seen(s, payload);
                if (!NODE.equals(device)) hold(s, type, device, payload);
                if (ofOlderSession(s, payload)) return olderSession(edge, s, type, device, payload);
                if ("DBIRTH".equals(type)) return declaredAgain(edge, s, device, payload);
            }
            boolean data = "NDATA".equals(type) || "DDATA".equals(type);
            if (data && (s == null || s.recoverySince < 0)) return dataWithoutBirth(edge, s);   // a recovery reports itself
            return List.of();
        }
        if (ofOlderSession(s, payload)) return olderSession(edge, s, type, device, payload);
        if (s.olderNbirth != null && s.olderFollows) return beforeSession(edge, s);   // it cannot be told yet which of the two sent it
        List<Publication> out = new ArrayList<>();
        if (s.boundary != null && payload.getTimestamp() != null) {
            boolean before = payload.getTimestamp().before(s.boundary);
            if (!before) {
                s.beforeSince = -1;
                s.passedOver.clear();
            } else if (s.beforeSince < 0) s.beforeSince = clock.getAsLong();
            if (before && clock.getAsLong() - s.beforeSince < CLOCK_CHANGE_MILLIS) {
                if (!NODE.equals(device) && !type.endsWith("DATA")) {
                    Pending other = s.passedOver.get(device);
                    // of another topic, so it can come after one sent later; time alone does not tell across the change
                    if (other == null || notAhead(other.payload(), payload)) s.passedOver.put(device, new Pending(type, device, payload, 0));
                }
                return beforeSession(edge, s);
            }
            if (before) {   // they go on: the edge's clock was set back
                s.boundary = null;
                s.beforeSince = -1;
                s.expectedSeq = -1;
                s.pending.clear();
                for (Pending w : s.passedOver.values()) out.addAll(overtaken(edge, s, w.type(), w.device(), w.payload()));
                s.passedOver.clear();
            }
        }
        if (s.certNbirth != null) seen(s, payload);
        out.addAll(expire(edge, s));
        if (!s.confirmed || s.awaitingData) {   // first live message after certificate recovery
            s.confirmed = true;
            s.proven = true;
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
            s.lastApplied = payload;
            out.addAll(apply(edge, type, device, payload));
            s.expectedSeq = (seq + 1) & 0xFF;
            out.addAll(drain(edge, s));
        } else if (resetSuspected(seq, distance)) {
            out.addAll(suspectReset(edge, s));
            if (!NODE.equals(device)) hold(s, type, device, payload);
            if ("DBIRTH".equals(type)) out.addAll(declaredAgain(edge, s, device, payload));
        } else if (distance < 128 && !s.pending.containsKey(seq)) {
            s.pending.put(seq, new Pending(type, device, payload, clock.getAsLong()));
            if ("DBIRTH".equals(type)) out.addAll(declaredAgain(edge, s, device, payload));   // it may never be applied
            if (s.pending.size() > windowMessages) out.addAll(gap(edge, s));
        } else if (distance >= 128 && s.certNbirth != null) {
            out.addAll(late(edge, s, type, device, payload));
        } else {
            out.addAll(dropped(edge, s, type, device, payload));
        }
        return out;
    }

    /**
     * A message behind the expected seq in a session known from its certificate: the first live message took the baseline
     * and may have overtaken it. Its values are not current, but a birth or death newer than what is known still counts, and what was
     * published with the names before it is withdrawn.
     */
    private List<Publication> late(String edge, EdgeState s, String type, String device, SparkplugBPayload payload) {
        if (NODE.equals(device)) return List.of();
        return newer(s, device, payload) ? overtaken(edge, s, type, device, payload) : dropped(edge, s, type, device, payload);
    }

    /** A DBIRTH that is not applied still names its values if it is newer than the known one: its NBIRTH was lost, or its DDEATH came first. */
    private List<Publication> dropped(String edge, EdgeState s, String type, String device, SparkplugBPayload payload) {
        SparkplugBPayload birth = s.births.get(device);
        boolean counts = "DBIRTH".equals(type) && payload.getTimestamp() != null && payload.getTimestamp().getTime() >= generationTime(s)
                && (birth == null || after(payload, birth));
        return counts ? declaredAgain(edge, s, device, payload) : List.of();
    }

    /** Whether a birth or death was sent after what is known of the device. */
    private static boolean newer(EdgeState s, String device, SparkplugBPayload payload) {
        SparkplugBPayload live = s.lastLive.get(device), birth = s.births.get(device);
        return payload.getTimestamp() != null && (live == null || after(payload, live)) && (birth == null || after(payload, birth));
    }

    /** Applies a device's DBIRTH or DDEATH after messages that were sent later: only what it says about the device counts. */
    private List<Publication> overtaken(String edge, EdgeState s, String type, String device, SparkplugBPayload payload) {
        if ("DDEATH".equals(type)) return ddeath(edge, device, payload);
        if (!"DBIRTH".equals(type)) return List.of();
        Map<String, String> before = names(s, device);
        born(s, device, payload);
        declare(s, device, payload);
        joining(s, device, payload, true);
        List<Publication> out = new ArrayList<>(declaredAgain(edge, s, device, payload));
        if (s.blocked) return out;
        if (!before.equals(names(s, device))) out.addAll(stale(s, device, "BRIDGE_RESTART", true));   // read with the names of the birth before
        out.addAll(leftOut(edge, s, device));
        return out;
    }

    private static Map<String, String> names(EdgeState s, String device) {
        Map<String, String> names = new HashMap<>(s.aliases);
        names.keySet().removeIf(k -> !k.startsWith(device + "#"));
        return names;
    }

    /**
     * Whether the edge started again with its clock set back while the bridge was away: the broker's certificate NBIRTH is
     * then older than the known session, like one the broker still had of a session before it. It is of the new session
     * when it came after the known session's certificate, as a topic keeps its order (a message may still have been sent
     * before it, so one that both sessions could have sent has to wait); when the messages lie between the two and go on;
     * or when the known session's certificate does not come in time.
     */
    private boolean ofOlderSession(EdgeState s, SparkplugBPayload payload) {
        if (s.olderNbirth == null || payload.getTimestamp() == null || payload.getTimestamp().before(s.olderNbirth.getTimestamp())) return false;
        long now = clock.getAsLong();
        if (payload.getTimestamp().getTime() >= generationTime(s)) {
            s.betweenSince = -1;
            return s.olderFollows ? now - s.olderAt >= CLOCK_CHANGE_MILLIS : !s.certified && now - s.olderAt >= recoveryMillis;
        }
        if (s.betweenSince < 0) s.betweenSince = now;
        return s.olderFollows || now - s.betweenSince >= CLOCK_CHANGE_MILLIS;
    }

    /** Goes on with the session of the older certificate, whose clock was set back. */
    private List<Publication> olderSession(String edge, EdgeState s, String type, String device, SparkplugBPayload payload) {
        s.clockBackUntil = Math.max(s.clockBackUntil, generationTime(s));
        String before = s.generation;
        List<Publication> out = new ArrayList<>(open(edge, s, s.olderNbirth));
        s.expectedSeq = -1;   // this message was not published yet
        // What is known of the devices may be of the session before, and time does not tell: ask for their certificates again.
        s.forgetNames();
        s.lastLive.clear();
        s.heldDeaths.clear();
        s.deaths.clear();
        s.passedDeath.clear();
        s.deadDevices.clear();
        s.certified = false;
        if (!s.asked) s.insteadOf = before;   // once: the second time the answer has shown both, in their order
        s.asked = true;
        certificateRequests.add(edge);
        out.addAll(sequenced(edge, type, device, payload));
        return out;
    }

    /**
     * A message older than the certificate NBIRTH that opened the session: a late one of the session before, or the
     * edge's clock was set back. It is not applied, and nothing stays LIVE until a message of this session arrives or
     * such messages have come for {@link #CLOCK_CHANGE_MILLIS}.
     */
    private List<Publication> beforeSession(String edge, EdgeState s) {
        if (s.awaitingData) return List.of();
        s.awaitingData = true;
        s.confirmed = false;
        List<Publication> out = new ArrayList<>();
        out.add(status(edge, s));
        out.addAll(stale(s, null, "BRIDGE_RESTART", true));
        return out;
    }

    /**
     * A live DBIRTH or DDEATH of an edge that waits for its certificate NBIRTH: held until the session is known, and
     * then applied like a DBIRTH certificate. It is newer than any certificate the broker had when it arrived.
     * A DBIRTH without a time could belong to an earlier session and is not held; a DDEATH without one is (fail closed).
     */
    private static void hold(EdgeState s, String type, String device, SparkplugBPayload payload) {
        SparkplugBPayload held = s.lastLive.get(device);
        Date at = payload.getTimestamp();
        if (held != null && at != null && held.getTimestamp() != null && after(held, payload)) return;   // late: a newer one is held
        if ("DBIRTH".equals(type) && at == null) {
            s.certDbirths.remove(device);   // the names held before it may no longer hold
            s.lastLive.put(device, payload);   // and no certificate can be told to be newer
            return;
        }
        if ("DBIRTH".equals(type)) {
            awaitCertificate(s, device, payload);
            s.certDbirths.getOrDefault(device, new ArrayDeque<>()).removeIf(b -> notAhead(b, payload));
            queue(s.certDbirths, device, payload);
        }
        else if ("DDEATH".equals(type)) s.certDbirths.getOrDefault(device, new ArrayDeque<>()).removeIf(b -> !after(b, payload));
        else return;
        s.lastLive.put(device, payload);
        s.forgetDeath(device);
        if ("DDEATH".equals(type)) s.heldDeaths.add(device);
        else {
            s.heldDeaths.remove(device);
            s.deadDevices.remove(device);
        }
    }

    /** Adds a birth to those of its device, in the order they were sent; one that is there already is not added again. */
    private static void queue(Map<String, Deque<SparkplugBPayload>> births, String device, SparkplugBPayload birth) {
        List<SparkplugBPayload> all = new ArrayList<>(births.getOrDefault(device, new ArrayDeque<>()));
        int at = all.size();
        while (at > 0 && birth.getTimestamp() != null && all.get(at - 1).getTimestamp() != null && !after(birth, all.get(at - 1))) at--;
        if (at < all.size() && !after(all.get(at), birth)) return;
        all.add(at, birth);
        births.put(device, new ArrayDeque<>(all));
    }

    private static boolean ahead(SparkplugBPayload p, SparkplugBPayload other) {
        long distance = (p.getSeq() - other.getSeq()) & 0xFF;
        return distance > 0 && distance < 128;
    }

    /** Whether a device message was sent after another one: by time, and in the same millisecond by seq. Unknown is yes. */
    private static boolean after(SparkplugBPayload p, SparkplugBPayload other) {
        Date a = p.getTimestamp(), b = other.getTimestamp();
        if (a == null || b == null) return true;
        if (!a.equals(b) || p.getSeq() == null || other.getSeq() == null) return a.after(b);
        return ahead(p, other);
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
        s.forgetDevices();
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
        // After the first live message a DBIRTH certificate is still taken when the session came from a certificate too:
        // the broker sends the certificates one by one, and the device may not be born live again for a long time.
        // The same goes for the NBIRTH of a newer session: the broker may first have sent the one of the session before.
        boolean late = s != null && s.online && !s.awaitingCertificate && s.certNbirth != null
                && ("DBIRTH".equals(type) || payload.getTimestamp() != null && payload.getTimestamp().getTime() != generationTime(s));
        if (s != null && !s.acceptCertificates && !late) {
            return "DBIRTH".equals(type) && p.length >= 5 ? dropped(edge, s, type, p[4], payload) : List.of();
        }
        if (s == null) {
            s = placeholder();
            edges.put(edge, s);
        }
        if ("DBIRTH".equals(type) && p.length >= 5 && !p[4].startsWith("_")) {
            s.lastCertificate.put(p[4], payload);
            SparkplugBPayload live = s.lastLive.get(p[4]), awaited = s.uncertified.get(p[4]);
            if (same(awaited, payload)) s.uncertified.remove(p[4]);
            else if (awaited != null) return dropped(edge, s, type, p[4], payload);   // of a birth before the live one, unless its own never comes
            if (same(live, payload)) {
                // The certificate of the live DBIRTH: those that came before it on this topic are of births before it.
                for (var births : List.of(s.certDbirths, s.ahead)) births.getOrDefault(p[4], new ArrayDeque<>()).removeIf(b -> b != live);
                return List.of();
            }
            if (live != null && (payload.getTimestamp() == null || live.getTimestamp() == null || !after(payload, live))) {
                // not of the birth that is known, but the device may have been born and have died in this session
                boolean diedSince = s.deadDevices.contains(p[4]) && s.certNbirth != null && payload.getTimestamp() != null
                        && payload.getTimestamp().getTime() >= generationTime(s);
                return diedSince ? declaredAgain(edge, s, p[4], payload) : List.of();
            }
            SparkplugBPayload known = s.doubted.contains(p[4]) ? null : s.births.get(p[4]);
            if (same(known, payload)) {   // again: those that came before it are of births before it
                for (var births : List.of(s.certDbirths, s.ahead)) births.getOrDefault(p[4], new ArrayDeque<>()).removeIf(b -> b != live);
                return List.of();
            }
            if (live != null && known != null && !after(payload, known)) return List.of();
            boolean earlier = known != null && !after(payload, known);
            s.heldDeaths.remove(p[4]);
            if (payload.getTimestamp() != null) {   // their arrival orders them, whatever the clock did
                for (var births : List.of(s.certDbirths, s.ahead)) {
                    earlier |= births.getOrDefault(p[4], new ArrayDeque<>()).removeIf(b -> b != live && b.getTimestamp() != null && after(b, payload));
                }
            }
            if (earlier && !s.askedOrder) {   // the clock was set back, or the broker mixed the two up: the one it keeps is the last
                s.askedOrder = true;
                certificateRequests.add(edge);
            }
            queue(s.certDbirths, p[4], payload);
            applyCertificateDbirths(s);   // held until the certificate NBIRTH is known
            return declaredAgain(edge, s, p[4], payload);   // now: the device may send nothing for long
        }
        if (!"NBIRTH".equals(type) || p.length != 4) return List.of();
        String generation = generation(edge, payload);
        boolean ordered = s.certified && !generation.equals(s.generation);   // after the known session's, so of a later one
        boolean older = payload.getTimestamp() != null && payload.getTimestamp().getTime() < generationTime(s);
        // Seen live and replaced by a later session, whatever its time. A known session never seen live says nothing about an older one.
        if (s.left.contains(generation) && !ordered && (s.proven || !older) && !generation.equals(s.insteadOf)) return List.of();
        if (older) {   // of a session before the known one
            s.olderNbirth = payload;   // or the edge's clock was set back: its messages tell
            s.olderAt = clock.getAsLong();
            s.betweenSince = -1;
            s.olderFollows = ordered;
            return List.of();
        }
        List<Publication> out = open(edge, s, payload);
        s.certified = true;
        return out;
    }

    /** The certificate NBIRTH of the known session or of one that follows it: goes on with that session. */
    private List<Publication> open(String edge, EdgeState s, SparkplugBPayload payload) {
        String generation = generation(edge, payload);
        s.olderNbirth = null;
        s.insteadOf = null;
        s.left.remove(generation);
        if (s.diedWaiting) {
            if (generation.equals(s.generation)) return List.of();   // the certificate of the session that died
            s.diedWaiting = false;
            s.confirmed = false;   // a newer session, not known to be online
        }
        if (!generation.equals(s.generation)) {   // a newer session than the one the bridge knew
            if (s.generation != null && s.proven) s.leave(s.generation);
            s.generation = generation;
            s.boundary = payload.getTimestamp();
            s.passedOver.clear();
            s.beforeSince = -1;
            s.proven = false;
            s.bdSeq = null;
            s.definitionSha256 = null;
            s.aliases.clear();
            carryBirths(s, payload.getTimestamp());
            s.passedDeath.forEach((device, births) -> births.forEach(b -> queue(s.certDbirths, device, b)));
            s.passedDeath.clear();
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
        // Go on after this session's messages that came before its certificate. The expected seq and the reorder window
        // are this session's already if the last message applied in order was.
        if (s.awaitingCertificate || s.lastApplied == null || sentBefore(s.lastApplied, payload.getTimestamp())) {
            boolean seen = s.lastSeen != null && !sentBefore(s.lastSeen, payload.getTimestamp());
            s.expectedSeq = seen ? (int) ((s.lastSeen.getSeq() + 1) & 0xFF) : -1;
            for (Pending w : s.pending.values()) {   // passed over: only what they say about a device still counts
                if (!sentBefore(w.payload(), payload.getTimestamp()) && !NODE.equals(w.device())) hold(s, w.type(), w.device(), w.payload());
            }
            s.pending.clear();
        } else {
            s.pending.values().removeIf(w -> sentBefore(w.payload(), payload.getTimestamp()));
        }
        s.awaitingCertificate = false;
        s.awaitingData = true;
        endRecovery(s);
        s.certNbirth = payload;
        declare(s, NODE, payload);
        applyCertificateDbirths(s);
        List<Publication> out = new ArrayList<>();
        out.add(status(edge, s));
        if (s.blocked && !wasBlocked) out.addAll(stale(s, null, "DIGEST_MISMATCH", false));
        else out.addAll(stale(s, null, "BRIDGE_RESTART", true));   // LIVE only when this session is newer than the one followed so far
        out.addAll(declaredAgain(edge, s, NODE, payload));
        s.ahead.forEach((device, births) -> {
            if (!births.isEmpty()) out.addAll(declaredAgain(edge, s, device, births.peekLast()));
        });
        for (String device : s.deadDevices) {   // born and dead in this session before its certificate NBIRTH came
            SparkplugBPayload b = s.lastCertificate.get(device);
            if (b != null && b.getTimestamp() != null && b.getTimestamp().getTime() >= generationTime(s)) out.addAll(declaredAgain(edge, s, device, b));
        }
        if (s.heldNdeaths.contains(s.bdSeq)) out.addAll(died(edge, s));   // it was this session's
        s.heldNdeaths.clear();
        return out;
    }

    private static void seen(EdgeState s, SparkplugBPayload payload) {
        if (payload.getSeq() != null && (s.lastSeen == null || after(payload, s.lastSeen))) s.lastSeen = payload;
    }

    /** A newer session is found in the certificates: keeps the device births and deaths that were sent after its NBIRTH. */
    private static void carryBirths(EdgeState s, Date nbirth) {
        Set<String> dead = new HashSet<>(s.deadDevices);
        s.deadDevices.clear();
        for (String device : dead) {
            SparkplugBPayload death = s.lastLive.get(device);
            if (death != null && !sentBefore(death, nbirth)) s.deadDevices.add(device);
        }
        for (Map.Entry<String, SparkplugBPayload> e : s.births.entrySet()) {
            s.ahead.computeIfAbsent(e.getKey(), k -> new ArrayDeque<>()).addFirst(e.getValue());
        }
        s.births.clear();
        s.ahead.forEach((device, births) -> {
            if (births.removeIf(b -> sentBefore(b, nbirth)) && births.isEmpty()) s.deadDevices.add(device);   // not born in this session
        });
    }

    private static boolean sentBefore(SparkplugBPayload p, Date nbirth) {
        return p.getTimestamp() == null || nbirth == null || p.getTimestamp().before(nbirth);
    }

    /** Takes the names, types and aliases of a birth certificate; its values are not current and are not published. */
    private static void declare(EdgeState s, String device, SparkplugBPayload birth) {
        s.aliases.keySet().removeIf(k -> k.startsWith(device + "#"));
        Map<String, String> declared = s.declared.computeIfAbsent(device, k -> new HashMap<>());
        declared.clear();
        for (Metric m : birth.getMetrics()) {
            if (m.getName() == null || m.getName().isEmpty()) continue;
            if (m.getAlias() != null) s.aliases.put(device + "#" + m.getAlias(), m.getName());
            if (m.getDataType() != null) declared.put(m.getName(), m.getDataType().toString());
        }
    }

    /**
     * Applies the device's birth certificates once DATA sent after them arrives. The broker can send the certificate ahead
     * of messages the bridge still waits for, and those carry the aliases of the birth before it.
     */
    private static void bornBefore(EdgeState s, String device, SparkplugBPayload payload) {
        Deque<SparkplugBPayload> births = s.ahead.getOrDefault(device, new ArrayDeque<>());
        while (!births.isEmpty()) {
            SparkplugBPayload birth = births.peekFirst();
            boolean known = s.births.containsKey(device) || s.deadDevices.contains(device);
            int order = order(payload, birth);
            if (order < 0 || order == 0 && known) return;
            births.removeFirst();
            if (order == CLOCK_SET_BACK && known) continue;   // of before the change: says nothing against what came after it
            if (order == CLOCK_SET_BACK) s.doubted.add(device);
            else s.doubted.remove(device);
            s.deadDevices.remove(device);
            joining(s, device, birth, true);
            declare(s, device, birth);
            s.births.put(device, birth);
        }
    }

    /**
     * DATA against a birth certificate: negative when it was sent before the birth, positive when after, 0 when neither
     * time nor seq tells. {@link #CLOCK_SET_BACK}: later by seq but earlier by time, so the clock was set back in between,
     * in this session or before it.
     */
    private static int order(SparkplugBPayload data, SparkplugBPayload birth) {
        Date a = data.getTimestamp(), b = birth.getTimestamp();
        int time = a == null || b == null ? 0 : a.compareTo(b);
        long ahead = data.getSeq() == null || birth.getSeq() == null ? 0 : (data.getSeq() - birth.getSeq()) & 0xFF;
        int seq = ahead == 0 ? 0 : ahead < 128 ? 1 : -1;
        if (time < 0 && seq > 0) return CLOCK_SET_BACK;
        return time != 0 ? time : seq;
    }

    /** A live DBIRTH or DDEATH was applied: a certificate that is not newer says nothing any more. */
    private static void live(EdgeState s, String device, SparkplugBPayload payload) {
        s.lastLive.put(device, payload);
        s.forgetDeath(device);
        s.ahead.getOrDefault(device, new ArrayDeque<>()).removeIf(birth -> notAhead(birth, payload));
    }

    /**
     * Notes a live DBIRTH whose certificate has not come yet. The certificates of a topic come in the order they were made,
     * so until it comes every other one is of a birth before this one, whatever its time.
     */
    private static void awaitCertificate(EdgeState s, String device, SparkplugBPayload payload) {
        boolean here = same(s.births.get(device), payload);
        for (var births : List.of(s.certDbirths, s.ahead)) {
            for (SparkplugBPayload b : births.getOrDefault(device, new ArrayDeque<>())) here |= same(b, payload);
        }
        if (same(s.lastCertificate.get(device), payload)) {   // it came just before: the others are of births before it
            for (var births : List.of(s.certDbirths, s.ahead)) births.getOrDefault(device, new ArrayDeque<>()).removeIf(b -> !same(b, payload));
        }
        if (here) s.uncertified.remove(device);
        else s.uncertified.put(device, payload);
    }

    private static boolean same(SparkplugBPayload a, SparkplugBPayload b) {
        return a != null && b != null && a.getSeq() != null && a.getSeq().equals(b.getSeq())
                && a.getTimestamp() != null && a.getTimestamp().equals(b.getTimestamp());
    }

    /** Whether a birth certificate that is here before a live DBIRTH or DDEATH is not of a later birth: by time, or of before a clock change. */
    private static boolean notAhead(SparkplugBPayload birth, SparkplugBPayload live) {
        return birth.getTimestamp() == null || live.getTimestamp() == null || !after(birth, live)
                || birth.getSeq() != null && live.getSeq() != null && !ahead(birth, live);
    }

    /** Sorts the DBIRTH certificates held for an edge once its certificate NBIRTH is known: {@link #bornBefore} applies them. */
    private void applyCertificateDbirths(EdgeState s) {
        if (s.certNbirth == null) return;
        Date nbirthTime = s.certNbirth.getTimestamp();
        for (Map.Entry<String, Deque<SparkplugBPayload>> e : s.certDbirths.entrySet()) {
            String device = e.getKey();
            boolean had = !e.getValue().isEmpty();
            Death death = s.deaths.get(device);
            if (death != null && death.counts(s.generation)) {
                e.getValue().removeIf(b -> {
                    boolean passed = !after(b, death.payload());
                    if (passed) queue(s.passedDeath, device, b);
                    return passed;
                });
            }
            e.getValue().removeIf(b -> nbirthTime != null && b.getTimestamp() != null && b.getTimestamp().before(nbirthTime));
            if (had && e.getValue().isEmpty() && !s.births.containsKey(device) && s.ahead.getOrDefault(device, new ArrayDeque<>()).isEmpty()) {
                s.deadDevices.add(device);   // an earlier session's DBIRTH: this session has not born the device
                continue;
            }
            for (SparkplugBPayload b : e.getValue()) queue(s.ahead, device, b);
        }
        s.certDbirths.clear();
        s.deaths.forEach((device, death) -> {
            if (death.generation() == null && !sentBefore(death.payload(), nbirthTime) && !s.births.containsKey(device)) s.deadDevices.add(device);
        });
        for (String device : s.heldDeaths) {
            Date t = s.lastLive.get(device).getTimestamp();
            if (nbirthTime == null || t == null || !t.before(nbirthTime)) s.deadDevices.add(device);
        }
        s.heldDeaths.clear();
    }

    private List<Publication> expire(String edge, EdgeState s) {
        long now = clock.getAsLong();
        if (s.pending.isEmpty() || s.beforeSince >= 0 && now - s.beforeSince < CLOCK_CHANGE_MILLIS) return List.of();   // which session goes on?
        long oldest = s.pending.values().stream().mapToLong(Pending::arrivedAt).min().getAsLong();
        if (now - oldest < windowMillis) return List.of();
        List<Publication> out = gap(edge, s);
        if (s.beforeSince >= 0) out.addAll(stale(s, null, "BRIDGE_RESTART", true));   // no message of this session since
        return out;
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
            s.lastApplied = next.payload();
            out.addAll(apply(edge, next.type(), next.device(), next.payload()));
            s.expectedSeq = (s.expectedSeq + 1) & 0xFF;
        }
        return out;
    }

    private List<Publication> apply(String edge, String type, String device, SparkplugBPayload payload) {
        switch (type) {
            case "DBIRTH": return dbirth(edge, device, payload);
            case "DDEATH": return ddeath(edge, device, payload);
            default: return data(edge, device, payload, "DDATA".equals(type));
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
            s.malformedMessages = previous.malformedMessages;
            s.statusAt = previous.statusAt;
            s.vanished.putAll(previous.vanished);
            s.left.addAll(previous.left);
            if (previous.generation != null && !previous.generation.equals(s.generation) && previous.proven) {
                s.leave(previous.generation);
                s.clockBackUntil = generationTime(previous);
            }
            s.clockBackUntil = Math.max(s.clockBackUntil, previous.clockBackUntil);
            s.left.remove(s.generation);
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
            declaredAgain(edge, s, NODE, payload);   // published just now
            if (quarantine) out.addAll(values(edge, NODE, s, payload, true, true));
            return out;
        }
        out.addAll(counted(edge, s, values(edge, NODE, s, payload, true)));
        out.addAll(declaredAgain(edge, s, NODE, payload));
        return out;
    }

    private String generation(String edge, SparkplugBPayload nbirth) {
        return edge + "@" + (nbirth.getTimestamp() != null
                ? Long.toString(nbirth.getTimestamp().getTime())
                : "untimed-" + (++untimedBirths));
    }

    /** The NBIRTH time in the known generation; the lowest value without one. */
    private static long generationTime(EdgeState s) {
        String time = s.generation == null ? "" : s.generation.substring(s.generation.lastIndexOf('@') + 1);
        try {
            return Long.parseLong(time);
        } catch (NumberFormatException e) {
            return Long.MIN_VALUE;   // untimed
        }
    }

    private List<Publication> dbirth(String edge, String device, SparkplugBPayload payload) {
        EdgeState s = edges.get(edge);
        if (s == null || !s.online) return List.of();
        born(s, device, payload);
        s.aliases.keySet().removeIf(k -> k.startsWith(device + "#"));
        s.declared.remove(device);
        joining(s, device, payload, true);   // known also when the edge is blocked: data() does not judge such a device
        if (s.blocked) {
            List<Publication> out = new ArrayList<>(declaredAgain(edge, s, device, payload));
            if (quarantine) out.addAll(values(edge, device, s, payload, true, true));
            return out;
        }
        List<Publication> out = counted(edge, s, values(edge, device, s, payload, true));
        out.addAll(declaredAgain(edge, s, device, payload));   // of the values not published above
        out.addAll(leftOut(edge, s, device));
        return out;
    }

    private static void born(EdgeState s, String device, SparkplugBPayload payload) {
        awaitCertificate(s, device, payload);
        live(s, device, payload);
        s.doubted.remove(device);
        s.births.put(device, payload);
        s.deadDevices.remove(device);
    }

    /** The names of the device's birth and of its last certificate that is here already, for DATA still to come. */
    private static Set<String> namesDeclared(EdgeState s, String device) {
        Set<String> declared = new HashSet<>(s.declared.getOrDefault(device, Map.of()).keySet());
        SparkplugBPayload next = s.ahead.getOrDefault(device, new ArrayDeque<>()).peekLast();
        if (next != null) for (Metric m : next.getMetrics()) declared.add(m.getName());
        return declared;
    }

    /** Withdraws the values of a device that its birth does not name. */
    private List<Publication> leftOut(String edge, EdgeState s, String device) {
        List<Publication> out = new ArrayList<>();
        Set<String> declared = namesDeclared(s, device);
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

    /** A birth names these values, whether it could publish them or not: they do not vanish. */
    private List<Publication> declaredAgain(String edge, EdgeState s, String device, SparkplugBPayload birth) {
        if (s.joining.contains(device)) return List.of();
        List<Publication> out = new ArrayList<>();
        for (Metric m : birth.getMetrics()) {
            if (m.getName() == null) continue;
            String topic = valueTopic(edge, device, m.getName());
            boolean candidate = s.candidates.remove(topic) != null, vanished = s.vanished.remove(topic) != null;
            if (!s.values.containsKey(topic)) continue;
            // a candidate still LIVE is a value of the generation before that this birth did not replace
            if (!vanished && !(candidate && "LIVE".equals(s.values.get(topic).message().path("state").asText()))) continue;
            EdgeState one = new EdgeState();
            one.values.put(topic, s.values.get(topic));
            out.addAll(stale(one, null, s.blocked ? "DIGEST_MISMATCH" : "BRIDGE_RESTART", false));   // no longer NOT_IN_BIRTH
            s.values.put(topic, one.values.get(topic));
        }
        return out;
    }

    /** A birth known from its certificate only: a value it leaves out must be refreshed within {@code vanishMillis} too. */
    private void undeclared(String edge, EdgeState s, String device) {
        Set<String> declared = namesDeclared(s, device);
        String prefix = valueTopic(edge, device, "");
        for (Map.Entry<String, Value> e : s.values.entrySet()) {
            if (!device.equals(e.getValue().device()) || s.vanished.containsKey(e.getKey())) continue;
            if (!declared.contains(e.getKey().substring(prefix.length()))) s.candidates.putIfAbsent(e.getKey(), clock.getAsLong() + vanishMillis);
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
            if (e.getValue() > now || s.values.containsKey(e.getKey()) && passedOverNames(s, e.getKey())) continue;
            s.vanished.remove(e.getKey());
            s.values.remove(e.getKey());
            out.add(Publication.clear(e.getKey()));
        }
        return out;
    }

    /** Whether a DBIRTH names the value that is either late or, when the edge's clock was set back, the newest: not known yet. */
    private static boolean passedOverNames(EdgeState s, String topic) {
        String device = s.values.get(topic).device();
        Pending w = s.passedOver.get(device);
        return w != null && w.payload().getMetrics().stream()
                .anyMatch(m -> m.getName() != null && topic.endsWith("/" + device + "/" + m.getName()));
    }

    /** @param ddata a DDATA, the only message type Q-wire v2 numbers */
    private List<Publication> data(String edge, String device, SparkplugBPayload payload, boolean ddata) {
        EdgeState s = edges.get(edge);
        if (s == null || !s.online) return List.of();   // no accepted birth: reject
        Map<String, String> before = names(s, device);
        SparkplugBPayload birth = s.births.get(device);
        bornBefore(s, device, payload);
        List<Publication> out = new ArrayList<>();
        if (s.births.get(device) != birth) undeclared(edge, s, device);   // declaredAgain() ran when the certificate came
        if (!s.blocked && !before.equals(names(s, device))) {
            List<Publication> withdrawn = stale(s, device, "BRIDGE_RESTART", true);   // may be read with the names of the birth before
            out.addAll(withdrawn);
            if (!withdrawn.isEmpty()) out.addAll(leftOut(edge, s, device));
        }
        out.addAll(data(edge, device, s, payload, ddata));
        return out;
    }

    private List<Publication> data(String edge, String device, EdgeState s, SparkplugBPayload payload, boolean ddata) {
        if (s.deadDevices.contains(device)) return dataWithoutBirth(edge, s);   // device after DDEATH, not born again
        if (ddata && !s.joining.contains(device) && malformed(edge, s, payload.getMetrics())) {
            s.malformedMessages++;   // before anything else: the message changes nothing but this counter
            return List.of(status(edge, s));
        }
        joining(s, device, payload, false);   // known also when the edge is blocked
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
        if (s == null) return List.of();
        Long deathBdSeq = null;
        for (Metric m : payload.getMetrics()) {
            if ("bdSeq".equals(m.getName()) && m.getValue() instanceof Number) deathBdSeq = ((Number) m.getValue()).longValue();
        }
        boolean known = deathBdSeq == null || deathBdSeq.equals(s.bdSeq) || s.bdSeq == null && !s.awaitingCertificate;
        // of another session: a late Will of an earlier one, or of one whose certificate the bridge still waits for
        if (!known && (s.awaitingCertificate || s.acceptCertificates)) s.heldNdeaths.add(deathBdSeq);
        if (!known || !s.online && !s.awaitingCertificate) return List.of();
        return died(edge, s);
    }

    private List<Publication> died(String edge, EdgeState s) {
        s.online = false;
        s.confirmed = true;
        s.diedWaiting = s.awaitingCertificate;         // the session known before a reconnect may have ended long ago:
        s.acceptCertificates = s.awaitingCertificate;  // the certificate of a newer one is still wanted
        s.awaitingCertificate = false;
        endRecovery(s);
        s.pending.clear();   // messages still waiting for a gap belong to the session that just ended
        List<Publication> out = new ArrayList<>();
        out.add(status(edge, s));
        out.addAll(stale(s, null, "NDEATH", false));
        return out;
    }

    private List<Publication> ddeath(String edge, String device, SparkplugBPayload payload) {
        EdgeState s = edges.get(edge);
        if (s == null || !s.online) return List.of();
        live(s, device, payload);
        s.births.remove(device);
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
            if (historical(m)) continue;   // must not overwrite the retained current value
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

    /**
     * W22 of Q-wire v2: whether a numbered DDATA contradicts itself. A v2 property makes a message numbered.
     * {@code is_historical} alone does so only on a {@code governed} edge, because it is also a plain Sparkplug field.
     */
    private boolean malformed(String edge, EdgeState s, List<Metric> metrics) {
        boolean governed = profiles.getOrDefault(edge, EdgeProfile.DEFAULT).governed();
        boolean numbered = metrics.stream().anyMatch(m -> governed && historical(m) || has(m, SAMPLE_STREAM)
                || has(m, SAMPLE_SEQ) || has(m, DEFINITION_SHA256) || has(m, SAMPLED_AT));
        if (!numbered) return false;
        if (!(common(metrics, SAMPLE_STREAM, PropertyDataType.String) instanceof String stream) || !UUID.matcher(stream).matches()) return true;
        if (!(common(metrics, SAMPLE_SEQ, PropertyDataType.Int64) instanceof Long seq) || seq < 0 || seq > MAX_SAMPLE_SEQ) return true;
        boolean replayed = historical(metrics.get(0));
        if (metrics.stream().anyMatch(m -> historical(m) != replayed)) return true;
        return replayed && (s.definitionSha256 == null
                || !s.definitionSha256.equals(common(metrics, DEFINITION_SHA256, PropertyDataType.String)));
    }

    private static boolean historical(Metric m) {
        return Boolean.TRUE.equals(m.getIsHistorical());
    }

    private static boolean has(Metric m, String property) {
        return m.getProperties() != null && m.getProperties().getPropertyValue(property) != null;
    }

    /** The value of a property that every metric carries with this type and the same value, else null. */
    private static Object common(List<Metric> metrics, String property, PropertyDataType type) {
        Object first = null;
        for (Metric m : metrics) {
            if (!has(m, property)) return null;
            PropertyValue<?> v = m.getProperties().getPropertyValue(property);
            if (!type.equals(v.getType()) || v.getValue() == null || first != null && !first.equals(v.getValue())) return null;
            first = v.getValue();
        }
        return first;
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
        counters.put("malformedMessages", s.malformedMessages);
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

    /** A DDEATH and the generation it was applied in; null when another wait began before its session was known. */
    private record Death(String generation, SparkplugBPayload payload) {
        boolean counts(String current) {
            return generation == null || generation.equals(current);
        }
    }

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
        boolean awaitingCertificate;           // restart, reconnect or suspected seq reset: DATA dropped until the certificate NBIRTH
        boolean acceptCertificates;            // recovering: certificates are applied, not ignored
        boolean awaitingData;                  // generation from a certificate: values STALE until live DATA
        SparkplugBPayload certNbirth;
        final Map<String, Deque<SparkplugBPayload>> certDbirths = new LinkedHashMap<>();   // and live ones that came while waiting
        final Map<String, SparkplugBPayload> lastLive = new HashMap<>();   // device -> its last live DBIRTH or DDEATH
        final Map<String, Deque<SparkplugBPayload>> ahead = new HashMap<>();   // device -> birth certificates for the DATA sent after them
        final Map<String, Death> deaths = new HashMap<>();      // devices whose DDEATH was applied before the current wait began
        final Map<String, Deque<SparkplugBPayload>> passedDeath = new HashMap<>();   // certificates not newer than it: of a later session, they count
        final Set<String> heldDeaths = new HashSet<>();         // devices whose DDEATH is to be applied after the certificate NBIRTH
        final Set<String> left = new java.util.LinkedHashSet<>();   // the last generations before this one: none comes back
        final Map<String, SparkplugBPayload> lastCertificate = new HashMap<>();   // the last DBIRTH certificate that came
        final Map<String, SparkplugBPayload> uncertified = new HashMap<>();   // live DBIRTHs whose certificate has not come yet
        final Set<String> doubted = new HashSet<>();            // devices whose names come from a certificate of before a clock change
        final Map<String, SparkplugBPayload> births = new HashMap<>();     // device -> the birth its names come from
        Date boundary;                          // time of the certificate NBIRTH that opened this session in this recovery
        SparkplugBPayload olderNbirth;          // a certificate NBIRTH older than the known session
        long clockBackUntil;                    // latest start of a session before one whose clock was set back
        String insteadOf;                       // the generation left for olderNbirth: its certificate in the answer means the bridge was wrong
        boolean askedOrder;                     // the certificates were asked for because a DBIRTH came after a later one
        boolean asked;                          // the certificates were asked for because of olderNbirth
        final Map<String, Pending> passedOver = new LinkedHashMap<>();   // last DBIRTH or DDEATH of each device older than the boundary
        boolean olderFollows;                   // it came after the known session's
        boolean certified;                      // the known session's certificate came since the certificates were last asked for
        long olderAt;                           // when it came
        long betweenSince = -1;                 // messages with a time between the two sessions have come since
        long beforeSince = -1;                  // messages older than it have come since
        boolean proven = true;                  // a live message of this generation was seen
        SparkplugBPayload lastSeen;             // the last live message since the recovery began
        SparkplugBPayload lastApplied;          // the last one applied in seq order
        final Set<Long> heldNdeaths = new HashSet<>();          // bdSeq of NDEATHs that came while waiting and are not the known session's
        boolean diedWaiting;                    // the known session died while waiting: a newer certificate is still taken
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
        long malformedMessages;                 // DDATA that breaks W22 of Q-wire v2
        long statusAt = Long.MIN_VALUE;         // bridge clock of the last _status; MIN_VALUE before the first
        boolean statusPending;                  // a counter changed since then and waits for STATUS_INTERVAL_MILLIS

        void forgetDeath(String device) {
            deaths.remove(device);
            passedDeath.remove(device);
        }

        void leave(String earlier) {
            left.add(earlier);
            if (left.size() > LEFT_GENERATIONS) left.remove(left.iterator().next());
        }

        /** A new wait for certificates starts: a device may have been born again unseen, but a DDEATH still counts. */
        void forgetNames() {
            aliases.keySet().removeIf(k -> !k.startsWith(NODE + "#"));   // an NBIRTH, live or certificate, sets the node's
            ahead.clear();
            births.clear();
            doubted.clear();
            uncertified.clear();
            lastCertificate.clear();
            certDbirths.clear();
        }

        void forgetDevices() {
            forgetNames();
            // A DDEATH applied so far still counts in its session, against certificates that are not newer. What comes live from
            // now on was sent after it, and in another session it says nothing.
            for (String device : deadDevices) {
                if (lastLive.containsKey(device)) deaths.put(device, new Death(generation, lastLive.get(device)));
            }
            for (String device : heldDeaths) deaths.put(device, new Death(null, lastLive.get(device)));
            certNbirth = null;
            heldDeaths.clear();
            lastLive.clear();
            passedDeath.clear();
            heldNdeaths.clear();   // an edge that starts again repeats its bdSeq: it may not be this session's any more
            boundary = null;
            olderNbirth = null;
            insteadOf = null;
            asked = false;
            askedOrder = false;
            passedOver.clear();
            certified = false;
            beforeSince = -1;
            lastSeen = null;
            lastApplied = null;
            diedWaiting = false;
        }
    }
}
