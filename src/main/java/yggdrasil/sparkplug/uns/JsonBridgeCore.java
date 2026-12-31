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
 *       {@code malformedMessages} and its seq still counts;</li>
 *   <li>a message with a metric that names nothing (Tahu loses name and alias of one without a datatype) is counted
 *       there too: its other metrics are applied, and in DATA every other value of the device goes STALE.</li>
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
    private static final int UNDECIDED = 3;
    /** Messages older than the known session that go on for this long are not late ones: the edge's clock was set back. */
    static final long CLOCK_CHANGE_MILLIS = 5000;

    /** So many messages older than the session are kept at most until it is known whether the clock was set back. */
    static final int MAX_EARLY = 1000;
    /** So long a late NBIRTH waits for the certificate that tells whether its session is the last: they are asked for once a second. */
    private static final long UNSETTLED_MILLIS = 3_000;
    /** The stamps of messages that follow each other may be this far from their order. */
    private static final long STAMP_MILLIS = 5;
    private static final int FIRST_SEQS = 5;           // the seqs up to this one are among the first messages of a session
    private static final int NO_SEQ = -2;

    /** So many births of one device wait at most for the DATA sent after them. */
    static final int MAX_BIRTHS = 32;
    /** How many DBIRTHs of a device are kept to tell the order of two that were stamped together. */
    /** So many DDATA of one device wait at most for its names to be confirmed after a gap. */
    static final int MAX_UNNAMED = 256;
    /** A {@link Pending} whose message is known to have been sent, but is not applied: its place in the seq is a gap. */
    private static final String LOST = "LOST";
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
    private boolean certificates;   // one has come: the broker is Sparkplug aware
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
                s.value(v.getKey(), new Value(device, v.getValue(), null));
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
            judge(e.getKey()).disconnected();
            s.knownOffline = s.knownOffline || (s.confirmed && !s.online);   // NDEATH seen and no live message since
            s.confirmed = false;
            s.bornNow = false;
            s.acceptCertificates = true;
            s.cut = true;
            s.awaitingCertificate = true;   // the edge may have restarted meanwhile: no DATA with the birth known before
            s.expectedSeq = -1;
            s.pending.clear();
            s.forgetDevices();
            s.named.clear();   // a device may have been born again unseen; the certificates come again
            s.arrived.clear();
            if (s.knownOffline) endRecovery(s);
            else startRecovery(s);
            out.add(status(e.getKey(), s));
            out.addAll(stale(s, null, "BRIDGE_RESTART", true));
        }
        return out;
    }

    private final Map<String, SessionJudge> judges = new HashMap<>();

    private SessionJudge judge(String edge) {
        SessionJudge judge = judges.computeIfAbsent(edge, k -> new SessionJudge((int) STAMP_MILLIS, windowMessages, windowMillis, 96, clock));
        EdgeState s = edges.get(edge);
        if (s != null) s.judge = judge;
        return judge;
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
    public synchronized List<Publication> onMessage(String topic, SparkplugBPayload received) {
        SparkplugBPayload payload = readable(received);
        List<Publication> out = handle(topic, payload);
        String[] p = (topic.startsWith(CERTIFICATES) ? topic.substring(CERTIFICATES.length()) : topic).split("/");
        EdgeState s = p.length < 4 || !group.equals(p[1]) ? null : edges.get(p[3]);
        if (s != null && (s.expectedSeq >= 0 || !out.isEmpty())) out = replaced(s, out);   // else no value changed: tick() looks at what came
        if (s != null) out = proven(p[3], s, out);
        return s == null || !s.unsettled ? out : unsettled(s, out);
    }

    /** The decoder leaves null for a metric without a datatype, name and alias lost: here it is one without a name. */
    private static SparkplugBPayload readable(SparkplugBPayload p) {
        if (p.getMetrics() == null || p.getMetrics().stream().noneMatch(java.util.Objects::isNull)) return p;
        List<Metric> all = new ArrayList<>(p.getMetrics());
        all.replaceAll(m -> m == null ? new Metric() : m);
        return new SparkplugBPayload(p.getTimestamp(), all, p.getSeq(), p.getUuid(), p.getBody());
    }

    private static boolean unreadable(Metric m) {
        return m.getAlias() == null && (m.getName() == null || m.getName().isEmpty());
    }

    private static final java.util.Set<String> TYPES = java.util.Set.of("NBIRTH", "NDEATH", "DBIRTH", "NDATA", "DDATA", "DDEATH");

    /** A message of this topic could not be handled: what it replaced is not known, so no value of its edge is current. */
    public synchronized List<Publication> failed(String topic) {
        String[] p = (topic.startsWith(CERTIFICATES) ? topic.substring(CERTIFICATES.length()) : topic).split("/");
        EdgeState s = p.length < 4 || !group.equals(p[1]) || !TYPES.contains(p[2]) ? null : edges.get(p[3]);   // the others are not looked at
        return s == null ? List.of() : failed(p[3], s);
    }

    private List<Publication> failed(String edge, EdgeState s) {
        s.malformedMessages++;
        List<Publication> out = new ArrayList<>();
        if (s.generation != null) out.add(status(edge, s));
        out.addAll(stale(s, null, "SEQ_GAP", true));
        java.util.Set<String> said = new java.util.HashSet<>();
        for (Publication p : out) said.add(p.topic());
        s.values.forEach((topic, v) -> {   // what the failed step had changed was not published
            if (said.add(topic)) out.add(Publication.retained(topic, write(v.message())));
        });
        return out;
    }

    /**
     * The last check before anything goes out: a value is LIVE only while nothing is against it ({@link SessionJudge#against}).
     * One that something is against goes STALE, and comes back when that is known to be of another session, or in its turn.
     */
    private List<Publication> proven(String edge, EdgeState s, List<Publication> published) {
        boolean nothing = judge(edge).nothingDoubtful();   // a session that just began has no judge yet
        if (nothing && s.allProven && s.doubtful.isEmpty()) return published;
        s.allProven = nothing;
        List<Publication> out = new ArrayList<>(published);
        Map<SparkplugBPayload, List<SessionJudge.Receipt>> against = new java.util.IdentityHashMap<>();
        for (String topic : List.copyOf(s.values.keySet())) {
            Value v = s.values.get(topic);
            if (v.from() == null || !"LIVE".equals(v.message().path("state").asText())) continue;
            if (s.generation != null && !s.generation.equals(v.message().path("generation").asText())) {
                out.removeIf(p -> p.topic().equals(topic));   // of a session before
                out.addAll(staleOne(s, topic, "BRIDGE_RESTART"));
                continue;
            }
            List<SessionJudge.Receipt> doubts = against.computeIfAbsent(v.from(), from -> against(s, from));
            if (doubts.isEmpty()) continue;
            out.removeIf(p -> p.topic().equals(topic));
            out.addAll(staleOne(s, topic, "BRIDGE_RESTART"));
            s.doubtful.put(topic, new Doubt(v, s.values.get(topic), doubts));
        }
        for (String topic : List.copyOf(s.doubtful.keySet())) {
            Doubt d = s.doubtful.get(topic);
            if (s.values.get(topic) != d.shown()) s.doubtful.remove(topic);   // replaced, or STALE for another reason
            else if (d.against().stream().noneMatch(x -> s.judge.stillAgainst(x, d.value().from())) && against(s, d.value().from()).isEmpty()) {
                s.doubtful.remove(topic);
                s.values.put(topic, d.value());
                out.removeIf(p -> p.topic().equals(topic));
                out.add(Publication.retained(topic, write(d.value().message())));
            }
        }
        return out;
    }

    /** One that still waits in the window is not against anything yet: it has its time first. */
    private static List<SessionJudge.Receipt> against(EdgeState s, SparkplugBPayload value) {
        return s.judge.against(value, x -> s.pending.values().stream().anyMatch(w -> x.is(w.payload())));
    }

    /** While it is not known whether the session is the last one its values go out STALE; they come back when it is ({@link #settled}). */
    private List<Publication> unsettled(EdgeState s, List<Publication> published) {
        List<Publication> out = new ArrayList<>(published);
        out.removeIf(p -> s.values.containsKey(p.topic()) && p.json().contains("\"state\":\"LIVE\""));
        Map<String, Value> was = new LinkedHashMap<>(s.suspended);
        for (String topic : List.copyOf(s.values.keySet())) {
            Value current = s.values.get(topic);
            List<Publication> withdrawn = staleOne(s, topic, "BRIDGE_RESTART");
            if (!withdrawn.isEmpty() && s.generation.equals(current.message().path("generation").asText())) was.put(topic, current);
            out.addAll(withdrawn);
        }
        s.suspended.putAll(was);
        return out;
    }

    /** The last certificate NBIRTH is of this session: its clock was set back. */
    private List<Publication> settled(String edge, EdgeState s) {
        s.unsettled = false;
        s.announced = null;
        if (s.unsettledFrom != null) s.leave(s.unsettledFrom);
        List<Publication> out = new ArrayList<>();
        out.add(status(edge, s));
        out.addAll(restored(s));
        return out;
    }

    private List<Publication> handle(String topic, SparkplugBPayload payload) {
        if (topic.startsWith(CERTIFICATES)) return certificate(topic.substring(CERTIFICATES.length()), payload);
        String[] p = topic.split("/");
        if (p.length < 4 || !"spBv1.0".equals(p[0]) || !group.equals(p[1])) return List.of();
        String type = p[2], edge = p[3];
        String device = p.length >= 5 ? p[4] : NODE;
        if (device.startsWith("_") && p.length >= 5) return List.of();   // reserved device IDs cannot come from input
        switch (type) {
            case "NBIRTH": return nbirth(edge, payload);
            case "NDEATH": return ndeath(edge, payload);
            case "DBIRTH": case "NDATA": case "DDATA": case "DDEATH":
                EdgeState s = edges.get(edge);
                if (s == null) {   // its certificates may still come, or its NBIRTH
                    s = placeholder();
                    edges.put(edge, s);
                }
                if ("DBIRTH".equals(type)) judge(edge).born(false, device, payload);
                judge(edge).received(type, device, payload, false);
                s.arrived(new Pending(type, device, payload, clock.getAsLong()), windowMessages);
                if (payload.getSeq() != null && payload.getTimestamp() != null && !s.hasApplied(device, payload))
                    s.unapplied(new Pending(type, device, payload, clock.getAsLong()), windowMessages);
                return sequenced(edge, type, device, payload);
            default: return List.of();
        }
    }

    /**
     * Declares gaps whose reorder window has run out, marks and clears vanished metrics, and reports a recovery
     * that has waited {@code recoveryMillis} for its certificate as overdue; call periodically (the MQTT wrapper does).
     */
    public synchronized List<Publication> tick() {
        List<Publication> all = new ArrayList<>();
        for (Map.Entry<String, EdgeState> e : List.copyOf(edges.entrySet())) {
            try {
                all.addAll(tick(e));
                e.getValue().tickFailed = false;
            } catch (RuntimeException x) {   // the other edges go on; this one shows nothing that it cannot follow
                boolean live = e.getValue().values.values().stream().anyMatch(v -> "LIVE".equals(v.message().path("state").asText()));
                if (live || !e.getValue().tickFailed) all.addAll(failed(e.getKey(), e.getValue()));   // once, while it goes on failing
                e.getValue().tickFailed = true;
            }
        }
        return all;
    }

    private List<Publication> tick(Map.Entry<String, EdgeState> e) {
            List<Publication> out = new ArrayList<>();
            if (e.getValue().announced != null && clock.getAsLong() - e.getValue().announcedAt >= (e.getValue().unsettled ? UNSETTLED_MILLIS : windowMillis)) {
                out.addAll(suspectReset(e.getKey(), e.getValue()));   // the live NBIRTH was lost
            }
            else if (e.getValue().next != null && clock.getAsLong() - e.getValue().nextAt >= windowMillis) out.addAll(suspectReset(e.getKey(), e.getValue()));
            out.addAll(inItsPlace(e.getKey(), e.getValue()));
            out.addAll(expire(e.getKey(), e.getValue()));
            out.addAll(waitedTooLong(e.getValue()));
            e.getValue().waitsSince.keySet().retainAll(e.getValue().unnamed);
            e.getValue().waitsSince.forEach((device, since) -> {   // the answer came before it was waited for
                if (clock.getAsLong() - since >= CLOCK_CHANGE_MILLIS && e.getValue().askedAgain.add(device)) certificateRequests.add(e.getKey());
            });
            out.addAll(suspend(e.getKey(), e.getValue()));
            out.addAll(vanish(e.getValue()));
            EdgeState s = e.getValue();
            if (s.recoverySince >= 0 && !s.recoveryOverdue && clock.getAsLong() - s.recoverySince >= recoveryMillis) {
                s.recoveryOverdue = true;   // contract §5: not recovered in time, raise the alarm level
                out.add(status(e.getKey(), s));
            }
            if (s.statusPending && clock.getAsLong() - s.statusAt >= STATUS_INTERVAL_MILLIS) out.add(status(e.getKey(), s));
            out = proven(e.getKey(), s, replaced(s, out));
            return s.unsettled ? unsettled(s, out) : out;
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
        if (s != null && (s.expectedSeq < 0 || s.awaitingCertificate)) waited(s, payload);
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
        if (ofReplaced(s, type, device, payload)) return List.of();
        if (ofAnnounced(s, payload)) {   // not shown before the NBIRTH that is to come: nbirth() takes it, unless it is one of the last of this session
            if (stillOfThis(s, payload, s.announcedFirst)) passed(edge, s, device, payload);
            return List.of();
        }
        if (s.next != null && !sentBefore(payload, s.next)) {
            return List.of();
        }   // like that one
        if (ofOlderSession(s, payload)) return olderSession(edge, s, type, device, payload);
        if (s.olderNbirth != null && s.olderFollows) return beforeSession(edge, s);   // it cannot be told yet which of the two sent it
        List<Publication> out = new ArrayList<>();
        if (s.boundary != null && payload.getTimestamp() != null) {
            boolean before = payload.getTimestamp().before(s.boundary) && !stampedBeforeNbirth(s, payload);
            if (before && s.confirmed && !s.awaitingData && s.expectedSeq >= 0) return early(edge, s, type, device, payload);
            if (!before) {
                s.beforeSince = -1;
                List<Pending> first = s.passedOver.values().stream().filter(w -> "DBIRTH".equals(w.type()) && firstOf(w.payload(), s.boundary) && newer(s, w.device(), w.payload())).toList();
                s.passedOver.clear();
                for (Pending w : first) {   // the clock was not set back: it was stamped just before the NBIRTH, and may name what follows
                    s.unnamed.add(w.device());
                    certificateRequests.add(edge);
                    out.addAll(overtaken(edge, s, w.type(), w.device(), w.payload()));
                }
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
                s.clockChanged = true;
                judge(edge).clockSetBack();
                s.unapplied.clear();   // time does not tell any more
                s.beforeSince = -1;
                s.expectedSeq = -1;
                s.pending.clear();
                for (Pending w : s.passedOver.values()) out.addAll(overtaken(edge, s, w.type(), w.device(), w.payload()));
                s.passedOver.clear();
            }
        }
        if (s.certNbirth != null) seen(s, payload);
        if (payload.getSeq() != null && s.expectedSeq >= 0 && judge(edge).displaces(payload)) s.expectedSeq = (int) (payload.getSeq() & 0xFF);   // this one is the one with its seq
        if (!"DBIRTH".equals(type) && payload.getSeq() != null && s.expectedSeq >= 0 && ofNext(s, payload)) {
            nextFrom(s, payload);
            certificateRequests.add(edge);
            return out;   // nbirth() takes it
        }
        if ("DBIRTH".equals(type) && payload.getSeq() != null && s.expectedSeq >= 0 && ((payload.getSeq() - s.expectedSeq) & 0xFF) < 128 && ofNext(s, payload)) {
            nextFrom(s, payload);
            certificateRequests.add(edge);
            out.addAll(dropped(edge, s, type, device, payload));   // it still tells the names of what follows it
            return out;
        }
        if (s.expectedSeq < 0 && payload.getSeq() != null && (judge(edge).maybeBefore(payload)
                || s.certNbirth != null && orOfBefore(s, payload) && !inWindow(s.certNbirth.getSeq() == null ? 0 : s.certNbirth.getSeq(), payload))) return out;   // only one that is surely of this session tells where it goes on
        s.pending.values().removeIf(w -> !LOST.equals(w.type()) && outOfTurn(s, w.payload()));   // this one may be what tells
        out.addAll(expire(edge, s));
        if (s.unproven && payload.getSeq() != null && (orOfBefore(s, payload) || judge(edge).maybeBefore(payload))) return out;   // after a gap only one that is surely of this session tells where it goes on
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
        if (s.expectedSeq < 0) {
            List<Pending> first = heldBack(edge, s, seq);
            s.expectedSeq = (seq - first.size()) & 0xFF;   // baseline from live DATA, not from the certificate's seq
            s.recent.clear();
            if (s.judge != null) s.judge.appliedNothing();
            if (missedWhileWaiting(s, seq)) out.addAll(unseen(edge, s));
            s.unbroken = !s.gapDeclared && s.certNbirth != null && s.certNbirth.getSeq() != null && seq == (int) ((s.certNbirth.getSeq() + 1) & 0xFF);
            for (Pending w : first) {
                s.applied(w.payload(), w.device());
                s.lastAppliedAt = clock.getAsLong();
                out.addAll(apply(edge, w.type(), w.device(), w.payload()));
                if (certificates && "DBIRTH".equals(w.type())) {   // its certificate confirms the names
                    s.unnamed.add(w.device());
                    certificateRequests.add(edge);
                }
                s.expectedSeq = (s.expectedSeq + 1) & 0xFF;
            }
            s.seqKnown = s.expectedSeq;
        }
        int distance = (seq - s.expectedSeq) & 0xFF;
        boolean behind = distance >= 128 && behindGoOn(s, seq);
        if (distance >= 128 && (behind || s.recent.stream().anyMatch(m -> outOfTurn(s, m)))) {
            s.lastApplied = null;   // of the session before, like all that was applied
            s.recent.clear();
            if (s.judge != null) s.judge.appliedNothing();
            s.followedTo = null;
            if (!certificates && s.bornLive && !behind) {   // its NBIRTH came, and no certificate will come to tell: the next one that is surely of it does
                s.seqGaps++;
                s.countersChanged = true;
                s.gapDeclared = true;
                s.expectedSeq = -1;
                s.pending.clear();
                out.addAll(stale(s, null, "SEQ_GAP", true));
                return out;
            }
            out.addAll(suspectReset(edge, s));
            return out;
        }
        if (distance > windowMessages && distance < 128 && orOfBefore(s, payload)) {   // together with the NBIRTH, and too far ahead: most likely of the session before
            return out;
        }
        if (distance < 128 && ofNextSession(s, seq, payload)) return out;   // nbirth() takes it when its NBIRTH comes
        Pending held = distance < 128 ? s.pending.get(seq) : null;
        if (held != null && !LOST.equals(held.type()) && !same(held.payload(), payload) && orOfBefore(s, held.payload()) && !orOfBefore(s, payload)) {
            s.pending.remove(seq);   // only this one is surely of this session
        } else if (held != null && !LOST.equals(held.type()) && ofEither(s, held.payload())) {   // a second one with its seq: one is of the session before
            if (ofEither(s, payload)) {
                s.pending.put(seq, new Pending(LOST, device, new SparkplugBPayload(payload.getTimestamp(), List.of(), payload.getSeq(), null, null), held.arrivedAt()));
                return out;
            }
            s.pending.remove(seq);
        }
        if (distance < 128 && outOfTurn(s, payload)) return out;
        if (distance == 0 && !(judge(edge).inOrder(payload) && judge(edge).mayBeThis(payload)) && (doubtful(s, seq, payload) || ofEither(s, payload) || !judge(edge).mayBeThis(payload) || judge(edge).laterOfTwo(payload))) {
            s.pending.put(seq, new Pending(type, device, payload, clock.getAsLong()));
            return out;
        }
        if (distance == 0) {
            s.behindRun = 0;
            s.unproven = false;
            out.addAll(notEarly(s));   // the session goes on without them
            s.pending.remove(seq);
            s.applied(payload, device);
            s.lastAppliedAt = clock.getAsLong();
            out.addAll(apply(edge, type, device, payload));
            s.expectedSeq = (seq + 1) & 0xFF;
            s.seqKnown = s.expectedSeq;
            out.addAll(drain(edge, s));
        } else if (resetSuspected(seq, distance)) {
            out.addAll(suspectReset(edge, s));
            if (!NODE.equals(device)) hold(s, type, device, payload);
            if ("DBIRTH".equals(type)) out.addAll(declaredAgain(edge, s, device, payload));
        } else if (distance < 128 && (!s.pending.containsKey(seq) || LOST.equals(s.pending.get(seq).type()))) {
            s.pending.put(seq, new Pending(type, device, payload, clock.getAsLong()));
            if ("DBIRTH".equals(type)) out.addAll(declaredAgain(edge, s, device, payload));   // it may never be applied
            if (s.pending.size() > windowMessages) out.addAll(goOn(edge, s));
        } else if (distance >= 128) {
            out.addAll(late(edge, s, type, device, payload));
        } else {
            out.addAll(dropped(edge, s, type, device, payload));
        }
        return out;
    }

    /**
     * A DBIRTH came with the seq of a message that was applied and may be of the session before: it has that one's place, or it is of the
     * next session. The NBIRTH of that one would have come within the time that messages may be late.
     */
    private List<Publication> inItsPlace(String edge, EdgeState s) {
        List<Publication> out = new ArrayList<>();
        for (Pending w : List.copyOf(s.contested.values())) {
            if (clock.getAsLong() - w.arrivedAt() < windowMillis) continue;
            s.contested.remove(w.device());
            SessionJudge.Receipt rival = s.awaitingCertificate || s.next != null ? null : judge(edge).rival(w.payload());
            if (rival == null) continue;
            judge(edge).replaced(rival, w.payload());
            if (rival.type.equals("DBIRTH") && !rival.device.equals(w.device())) out.addAll(notBorn(edge, s, rival));
            out.addAll(bornLate(edge, s, w.device(), w.payload()));
        }
        return out;
    }

    /** Applies a DBIRTH after messages that were sent later: those of its device have its names, and their values stay the current ones. */
    private List<Publication> bornLate(String edge, EdgeState s, String device, SparkplugBPayload payload) {
        if (!newer(s, device, payload) && !same(s.births.get(device), payload)) return List.of();   // its names may be known already
        Set<SparkplugBPayload> since = new java.util.LinkedHashSet<>();
        for (Pending w : s.waiting.getOrDefault(device, new ArrayDeque<>())) since.add(w.payload());
        for (SparkplugBPayload m : s.recent) if (device.equals(s.deviceOf.get(m))) since.add(m);
        List<Publication> out = new ArrayList<>(apply(edge, "DBIRTH", device, payload));
        for (SparkplugBPayload m : since) if (after(s, m, payload)) out.addAll(data(edge, device, m, true));
        return out;
    }

    /** A DBIRTH that was applied is of the session before: its names do not count, and the one that came after it on its topic does. */
    private List<Publication> notBorn(String edge, EdgeState s, SessionJudge.Receipt birth) {
        SessionJudge.Receipt other = judge(edge).bornInstead(birth);
        if (other != null) return bornLate(edge, s, other.device, other.payload);
        if (!same(s.births.get(birth.device), birth.payload)) return List.of();
        s.births.remove(birth.device);
        s.lastLive.remove(birth.device);
        s.aliases.keySet().removeIf(k -> k.startsWith(birth.device + "#"));
        s.unnamed.add(birth.device);
        certificateRequests.add(edge);
        return stale(s, birth.device, "BRIDGE_RESTART", true);
    }

    /** The messages right before the first one that is surely of this session, held back because the session before may have sent them: here they have their turn. */
    private List<Pending> heldBack(String edge, EdgeState s, int seq) {
        java.util.LinkedList<Pending> out = new java.util.LinkedList<>();
        while (out.size() < windowMessages) {
            int before = (seq - out.size() - 1) & 0xFF;
            List<Pending> here = s.arrived.stream().filter(w -> !LOST.equals(w.type()) && w.payload().getSeq() != null && (w.payload().getSeq() & 0xFF) == before && judge(edge).mayBeThis(w.payload())).toList();
            if (here.size() != 1 || !judge(edge).maybeBefore(here.get(0).payload()) || here.get(0).payload().getTimestamp().getTime() < generationTime(s)) return out;
            out.addFirst(here.get(0));
        }
        return out;
    }

    /**
     * A message behind the expected seq: its gap was declared, or the first live message after a recovery took the baseline
     * and had overtaken it. Its values are not current, but a birth or death newer than what is known still counts, and what was
     * published with the names before it is withdrawn.
     */
    private List<Publication> late(String edge, EdgeState s, String type, String device, SparkplugBPayload payload) {
        if (NODE.equals(device)) return List.of();
        if ("DBIRTH".equals(type) && newer(s, device, payload) && s.recent.stream().anyMatch(m -> payload.getSeq().equals(m.getSeq()) && !same(m, payload))) {
            // another one had its seq: it is of the next session, whose NBIRTH is still under way, and late DATA of this one may follow
            if (ofNext(s, payload)) nextFrom(s, payload);
            else if (judge(edge).rival(payload) != null) s.contested.put(device, new Pending(type, device, payload, clock.getAsLong()));
            s.unnamed.add(device);
            certificateRequests.add(edge);
            List<Publication> out = new ArrayList<>(declaredAgain(edge, s, device, payload));
            out.addAll(stale(s, device, "BRIDGE_RESTART", true));
            return out;
        }
        return newer(s, device, payload) ? overtaken(edge, s, type, device, payload) : dropped(edge, s, type, device, payload);
    }

    /** A DBIRTH that is not applied still names its values if it is newer than the known one: its NBIRTH was lost, or its DDEATH came first. */
    private List<Publication> dropped(String edge, EdgeState s, String type, String device, SparkplugBPayload payload) {
        SparkplugBPayload birth = s.births.get(device);
        boolean counts = "DBIRTH".equals(type) && payload.getTimestamp() != null && payload.getTimestamp().getTime() >= generationTime(s)
                && (birth == null || after(s, payload, birth));
        return counts ? declaredAgain(edge, s, device, payload) : List.of();
    }

    /** Whether a birth or death was sent after what is known of the device. */
    private static boolean newer(EdgeState s, String device, SparkplugBPayload payload) {
        SparkplugBPayload live = s.lastLive.get(device), birth = s.births.get(device);
        return payload.getTimestamp() != null && (live == null || after(s, payload, live)) && (birth == null || after(s, payload, birth));
    }

    /** Applies a device's DBIRTH or DDEATH after messages that were sent later: only what it says about the device counts. */
    private List<Publication> overtaken(String edge, EdgeState s, String type, String device, SparkplugBPayload payload) {
        if ("DDEATH".equals(type)) return ddeath(edge, device, payload);
        if (!"DBIRTH".equals(type)) return List.of();
        Map<String, String> before = names(s, device);
        boolean unnamed = s.unnamed.contains(device);
        Deque<Pending> waiting = s.waiting.get(device);
        born(s, device, payload);
        if (unnamed) s.unnamed.add(device);   // another one may be lost: its certificate still tells
        if (waiting != null) {
            waiting.removeIf(w -> !after(s, w.payload(), payload));
            if (!waiting.isEmpty()) s.waiting.put(device, waiting);
        }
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
     * Whether messages behind the expected seq keep coming, one after the other: late ones end soon, so the seq was taken
     * from a message of the session before, and the edge has started again.
     */
    private boolean behindGoOn(EdgeState s, int seq) {
        if (s.behindRun == 0 || seq != s.behindNext) {
            s.behindRun = 0;
            s.behindSince = clock.getAsLong();
        }
        s.behindRun++;
        s.behindNext = (seq + 1) & 0xFF;
        if (s.behindRun < 3 || clock.getAsLong() - s.behindSince < windowMillis) return false;
        s.behindRun = 0;
        return true;
    }

    /**
     * Whether a message goes on with the seq of the session that a certificate has just ended: with the clock set back its
     * time may fit the new session.
     */
    private boolean ofReplaced(EdgeState s, String type, String device, SparkplugBPayload payload) {
        if (s.replacedSeq < 0 || !s.awaitingData || payload.getSeq() == null || (payload.getSeq() & 0xFF) != s.replacedSeq) return false;
        long first = s.certNbirth.getSeq() == null ? 0 : s.certNbirth.getSeq();
        SparkplugBPayload certificate = s.replacedNames.get(device);   // came before the one of the new NBIRTH
        boolean certified = "DBIRTH".equals(type) && certificate != null && payload.getSeq().equals(certificate.getSeq())
                && payload.getTimestamp() != null && payload.getTimestamp().equals(certificate.getTimestamp());
        if (!certified && (clock.getAsLong() - s.replacedAt >= windowMillis || ((s.replacedSeq - first) & 0xFF) <= windowMessages)) return false;   // may be one of the first of the new session
        s.replacedSeq = (s.replacedSeq + 1) & 0xFF;
        s.expectedSeq = -1;   // what was applied before the certificate was of that session too
        s.lastApplied = null;
        return true;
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
     * A message older than the NBIRTH of a session that is followed live: a late one of the session before, which must not
     * take the place of this session's message with the same seq, or the edge's clock was set back. It waits: this session's
     * next message ends it ({@link #notEarly}), and when such
     * messages have come for {@link #CLOCK_CHANGE_MILLIS} the clock was set back and all of them count.
     */
    private List<Publication> early(String edge, EdgeState s, String type, String device, SparkplugBPayload payload) {
        long now = clock.getAsLong();
        if (s.early.isEmpty()) s.earlySince = now;
        if (s.early.size() >= MAX_EARLY) return suspectReset(edge, s);   // some would be lost unseen
        s.early.add(new Pending(type, device, payload, now));
        if (now - s.earlySince < CLOCK_CHANGE_MILLIS) return List.of();
        List<Pending> all = List.copyOf(s.early);
        List<Publication> out = new ArrayList<>(notEarly(s));
        s.boundary = null;
        s.clockChanged = true;
        judge(edge).clockSetBack();
        s.unapplied.clear();   // time does not tell any more
        for (Pending w : all) out.addAll(sequenced(edge, w.type(), w.device(), w.payload()));
        return out;
    }

    /** The early messages wait no longer, and the values {@link #suspend} withdrew are the current ones after all. */
    private List<Publication> notEarly(EdgeState s) {
        s.early.clear();
        return restored(s);
    }

    private List<Publication> restored(EdgeState s) {
        List<Publication> out = new ArrayList<>();
        s.suspended.forEach((topic, was) -> {
            s.values.put(topic, was);
            out.add(Publication.retained(topic, write(was.message())));
        });
        s.suspended.clear();
        return out;
    }

    /** Nothing has come since an early message that may be this session's next one: until then its values are not known to be current. */
    private List<Publication> suspend(String edge, EdgeState s) {
        if (s.early.isEmpty() || !s.suspended.isEmpty() || clock.getAsLong() - s.earlySince < CLOCK_CHANGE_MILLIS) return List.of();
        Map<String, Value> was = new LinkedHashMap<>();
        List<Publication> out = new ArrayList<>();
        for (Pending w : s.early) {
            Long seq = w.payload().getSeq();
            if (seq != null && ((seq - s.expectedSeq) & 0xFF) > windowMessages) continue;   // not of this session
            Set<String> topics = new HashSet<>();
            for (Metric m : w.payload().getMetrics()) {
                String name = m.getName() != null && !m.getName().isEmpty() ? m.getName() : s.aliases.get(w.device() + "#" + m.getAlias());
                if (name != null) topics.add(valueTopic(edge, w.device(), name));
            }
            for (Map.Entry<String, Value> v : new ArrayList<>(s.values.entrySet())) {
                boolean concerned = w.type().endsWith("DATA") ? topics.contains(v.getKey()) : w.device().equals(v.getValue().device());
                if (!concerned || was.containsKey(v.getKey())) continue;
                Value current = v.getValue();   // the entry changes with the map
                List<Publication> withdrawn = staleOne(s, v.getKey(), "SEQ_GAP");
                if (!withdrawn.isEmpty()) was.put(v.getKey(), current);
                out.addAll(withdrawn);
            }
        }
        s.suspended.putAll(was);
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
        boolean sameTopic = "DBIRTH".equals(type) && !s.heldDeaths.contains(device) && !s.deadDevices.contains(device);   // then it was sent later, whatever its stamp
        if (held != null && at != null && held.getTimestamp() != null && !sameTopic) {
            // of the two stamped together the later one is no message of a next session when it is the DDEATH: that needs a DBIRTH first
            boolean deathLast = "DDEATH".equals(type) ? at.after(held.getTimestamp()) : held.getTimestamp().after(at);
            if (deathLast && closeBy(held, payload) ? ahead(held, payload) : after(held, payload)) return;   // late: a newer one is held
        }
        if ("DBIRTH".equals(type) && at == null) {
            s.certDbirths.remove(device);   // the names held before it may no longer hold
            s.lastLive.put(device, payload);   // and no certificate can be told to be newer
            return;
        }
        if ("DBIRTH".equals(type)) {
            awaitCertificate(s, device, payload);
            s.certDbirths.getOrDefault(device, new ArrayDeque<>()).removeIf(b -> notAhead(b, payload));
            queue(s, s.certDbirths, device, payload);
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
    private static void queue(EdgeState s, Map<String, Deque<SparkplugBPayload>> births, String device, SparkplugBPayload birth) {
        List<SparkplugBPayload> all = new ArrayList<>(births.getOrDefault(device, new ArrayDeque<>()));
        int at = all.size();
        while (at > 0 && birth.getTimestamp() != null && all.get(at - 1).getTimestamp() != null && !bornAfter(s, birth, all.get(at - 1))) at--;
        if (at < all.size() && !bornAfter(s, all.get(at), birth)) return;
        all.add(at, birth);
        if (all.size() > MAX_BIRTHS) all.remove(0);
        births.put(device, new ArrayDeque<>(all));
    }

    private static boolean ahead(SparkplugBPayload p, SparkplugBPayload other) {
        long distance = (p.getSeq() - other.getSeq()) & 0xFF;
        return distance > 0 && distance < 128;
    }

    /** Whether a device message was sent after another one: by time, and in the same millisecond by seq. Unknown is yes. */
    static boolean after(SparkplugBPayload p, SparkplugBPayload other) {
        Date a = p.getTimestamp(), b = other.getTimestamp();
        if (a == null || b == null) return true;
        if (stampedTogether(p, other)) return ahead(p, other);
        if (!a.equals(b) || p.getSeq() == null || other.getSeq() == null) return a.after(b);
        return ahead(p, other);
    }

    /** {@link #after(SparkplugBPayload, SparkplugBPayload)}; two that were sent since the NBIRTH of a session that is followed live are of that session. */
    private static boolean after(EdgeState s, SparkplugBPayload p, SparkplugBPayload other) {
        Boolean arrived = s.judge == null ? null : s.judge.bornLater(p, other);
        if (arrived != null) return arrived;
        boolean live = s.online && s.confirmed && !s.awaitingData && !s.awaitingCertificate && generationTime(s) != Long.MIN_VALUE;
        return live && since(s, p) && since(s, other) && closeBy(p, other) ? ahead(p, other) : after(p, other);
    }

    /** {@link #after(SparkplugBPayload, SparkplugBPayload)} for two births of one device, which may be of two sessions. */
    private static boolean bornAfter(EdgeState s, SparkplugBPayload p, SparkplugBPayload other) {
        Boolean arrived = s.judge == null ? null : s.judge.bornLater(p, other);
        return arrived != null ? arrived : after(p, other);
    }

    private static boolean since(EdgeState s, SparkplugBPayload p) {
        Date nbirth = new Date(generationTime(s));
        return !sentBefore(p, nbirth) || p.getTimestamp() != null && firstOf(p, nbirth);
    }

    /** Close by seq and by time: the edge may have stamped the two in another order than it numbered them, so seq tells. */
    private static boolean closeBy(SparkplugBPayload p, SparkplugBPayload other) {
        if (p.getSeq() == null || other.getSeq() == null || Math.abs(p.getTimestamp().getTime() - other.getTimestamp().getTime()) > STAMP_MILLIS) return false;
        long distance = (p.getSeq() - other.getSeq()) & 0xFF;
        return distance != 0 && Math.min(distance, 256 - distance) <= DEFAULT_WINDOW_MESSAGES;
    }

    /** {@link #closeBy}, but not when the one stamped later is among the first of its session: the other may be of the session before. */
    private static boolean stampedTogether(SparkplugBPayload p, SparkplugBPayload other) {
        return closeBy(p, other) && ((p.getTimestamp().after(other.getTimestamp()) ? p : other).getSeq() & 0xFF) > FIRST_SEQS;
    }

    /** The next message after an NBIRTH, stamped just before it, unless the session before still has one with this seq to come. */
    private boolean stampedBeforeNbirth(EdgeState s, SparkplugBPayload payload) {
        return payload.getSeq() != null && payload.getSeq() == s.expectedSeq && s.expectedSeq > 0 && s.expectedSeq <= FIRST_SEQS
                && s.boundary.getTime() - payload.getTimestamp().getTime() <= STAMP_MILLIS
                && !toCome(s.seqBefore, payload);
    }

    /** Stamped in the millisecond of the NBIRTH, with a seq that the session before may have sent as well: it waits for another one with that seq. */
    private boolean ofEither(EdgeState s, SparkplugBPayload payload) {
        return s.judge != null && s.judge.withTheNbirth(payload);
    }

    /** Another message had its seq, and it was sent later, after all that were applied: it is of the next session, whose NBIRTH is still under way. */
    private boolean ofNext(EdgeState s, SparkplugBPayload payload) {
        if (s.cut || s.judge == null) return false;   // so many may have been missed that the seqs went round
        Pending waits = s.pending.get((int) (payload.getSeq() & 0xFF));
        return s.judge.startsNext(payload, waits != null && !LOST.equals(waits.type()) && !ofEither(s, waits.payload()) && !orOfBefore(s, waits.payload()) && sentEarlier(waits.payload(), payload));
    }

    /** What was sent from this message on is not of this session: also not what waits already. */
    private void nextFrom(EdgeState s, SparkplugBPayload payload) {
        if (s.next == null) s.nextAt = clock.getAsLong();
        if (s.next == null || payload.getTimestamp().before(s.next)) s.next = payload.getTimestamp();
        s.pending.values().removeIf(w -> !LOST.equals(w.type()) && !sentBefore(w.payload(), s.next));
    }

    /** Like {@link #ofEither} for one stamped just after the NBIRTH, where the seqs before it are missing: it is as likely the last one of the session before. */
    private boolean orOfBefore(EdgeState s, SparkplugBPayload payload) {
        return s.judge != null && s.judge.eitherBefore(payload);
    }

    /** Stamped before the NBIRTH, but not by more than the stamps of a session may be out of order. */
    private static boolean justBefore(EdgeState s, SparkplugBPayload payload) {
        if (s.boundary == null || payload.getTimestamp() == null) return false;
        long before = generationTime(s) - payload.getTimestamp().getTime();
        return before > 0 && before <= STAMP_MILLIS;
    }

    /** Whether one that may be of the session before most likely is: one with a seq before it in this session was sent later. */
    private boolean outOfTurn(EdgeState s, SparkplugBPayload payload) {
        return s.judge != null && s.judge.ratherBefore(payload);
    }

    /** Whether a session that goes on with this seq may have sent the message; one of which no seq is known may. */
    private boolean toCome(int seq, SparkplugBPayload payload) {
        return seq != NO_SEQ && ((payload.getSeq() - seq) & 0xFF) <= windowMessages;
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
        Set<Long> ended = s.unsettled ? Set.copyOf(s.heldNdeaths) : Set.of();   // it may be the last session's
        if (s.unsettled) s.proven = false;   // the certificate that decides may be of before this NBIRTH: its session may still come back
        s.forgetDevices();
        s.heldNdeaths.addAll(ended);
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
        certificates = true;
        if (p.length == 4 || !p[4].startsWith("_")) {
            EdgeState of = edges.get(p[3]);
            judge(p[3]).received(p[2], p.length > 4 ? p[4] : NODE, payload, true, of == null || of.awaitingCertificate || !of.confirmed || of.awaitingData);
        }
        if (!"DBIRTH".equals(p[2]) || p.length < 5 || p[4].startsWith("_")) return certificate(p, payload);
        EdgeState s = edges.computeIfAbsent(p[3], k -> placeholder());
        boolean again = !judge(p[3]).born(true, p[4], payload);
        if (payload.getTimestamp() != null) s.named.put(p[4], payload);   // a topic keeps its order: the last one is the newest
        if (s.online && !s.awaitingCertificate && s.expectedSeq >= 0 && payload.getSeq() != null && payload.getTimestamp() != null
                && !again && !s.clockChanged && !same(s.births.get(p[4]), payload) && ofNext(s, payload)) nextFrom(s, payload);   // before its live DBIRTH
        SparkplugBPayload awaited = s.uncertified.get(p[4]);
        // After a gap a later one than the one that is waited for: that one is lost, and so may the DBIRTH of this one be.
        boolean next = awaited != null && s.gapDeclared && !s.clockChanged && payload.getTimestamp() != null && after(s, payload, awaited);
        if (next || same(awaited, payload)) s.uncertified.remove(p[4]);
        // It may have been on its way before the gap, and not be the last: ask once more. Without a seq or a time any second one counts.
        SparkplugBPayload first = s.unnamed.contains(p[4]) ? s.confirming.put(p[4], payload) : payload;
        boolean before = first == null || first != payload && !same(first, payload) && payload.getSeq() != null && payload.getTimestamp() != null;
        if (before) certificateRequests.add(p[3]);
        boolean waits = s.unnamed.contains(p[4]);
        if (payload.getTimestamp() == null) {   // nothing orders it: it confirms the names that it repeats, and no others
            before |= !sameNames(s.births.get(p[4]), payload);
        }
        List<Publication> out = new ArrayList<>(certificate(p, payload));
        if (!waits && s.unnamed.contains(p[4])) {   // this very one is in doubt
            s.confirming.put(p[4], payload);
            before = true;
        }
        if (!before && !s.uncertified.containsKey(p[4])) out.addAll(named(p[3], s, p[4]));   // else it is of a birth before the last live one
        return out;
    }

    private List<Publication> certificate(String[] p, SparkplugBPayload payload) {
        String type = p[2], edge = p[3];
        EdgeState s = edges.get(edge);
        if (s != null && "NBIRTH".equals(type) && payload.getTimestamp() != null && payload.getTimestamp().getTime() == generationTime(s)) {
            Long next = bdSeq(payload);   // another session with the stamp of the followed one: an NDEATH of the first is not of this one
            if (next != null && s.bdSeq != null && !next.equals(s.bdSeq) && ((next - s.bdSeq) & 0xFF) < 128) s.bdSeq = next;
        }
        // After the first live message a DBIRTH certificate is still taken when the session came from a certificate too:
        // the broker sends the certificates one by one, and the device may not be born live again for a long time.
        // The same goes for the NBIRTH of a newer session: the broker may first have sent the one of the session before.
        if (s != null && s.unsettled && "NBIRTH".equals(type) && payload.getTimestamp() != null) {
            if (payload.getTimestamp().getTime() == generationTime(s)) return settled(edge, s);
            if (payload.getTimestamp().equals(s.announced)) {   // the late NBIRTH was of a session before it
                List<Publication> out = suspectReset(edge, s);
                out.addAll(certificate(p, payload));
                return out;
            }
        }
        boolean late = s != null && s.online && !s.awaitingCertificate && s.certNbirth != null
                && ("DBIRTH".equals(type) || payload.getTimestamp() != null && payload.getTimestamp().getTime() != generationTime(s) && !stillToCome(s, payload));
        if (s != null && !s.acceptCertificates && !late) {
            if ("NBIRTH".equals(type) && payload.getTimestamp() != null && payload.getTimestamp().getTime() > generationTime(s)
                    && generationTime(s) != Long.MIN_VALUE && !s.left.contains(generation(edge, payload)) && (s.announced == null || payload.getTimestamp().after(s.announced))) {
                if (s.announced == null) s.announcedFirst = payload.getTimestamp();
                s.announced = payload.getTimestamp();   // its live NBIRTH is still under way, or lost
                EdgeState known = s;
                known.pending.values().removeIf(w -> !LOST.equals(w.type()) && ofAnnounced(known, w.payload()));   // nbirth() takes them
                s.announcedAt = clock.getAsLong();
            }
            if (!"DBIRTH".equals(type) || p.length < 5) return List.of();
            if (s.gapDeclared || s.askedFor.contains(p[4])) lostBirth(s, p[4], payload);
            return dropped(edge, s, type, p[4], payload);
        }
        if (s == null) {
            s = placeholder();
            edges.put(edge, s);
        }
        if ("DBIRTH".equals(type) && p.length >= 5 && !p[4].startsWith("_")) {
            s.lastCertificate.put(p[4], payload);
            SparkplugBPayload live = s.lastLive.get(p[4]), awaited = s.uncertified.get(p[4]);
            if (awaited != null) return dropped(edge, s, type, p[4], payload);   // of a birth before the live one, unless its own never comes
            if (same(live, payload)) {
                // The certificate of the live DBIRTH: those that came before it on this topic are of births before it.
                for (var births : List.of(s.certDbirths, s.ahead)) births.getOrDefault(p[4], new ArrayDeque<>()).removeIf(b -> b != live);
                return List.of();
            }
            if (live != null && (payload.getTimestamp() == null || live.getTimestamp() == null || !after(s, payload, live))) {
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
            if (live != null && known != null && !after(s, payload, known)) return List.of();
            boolean earlier = known != null && !after(s, payload, known);
            s.heldDeaths.remove(p[4]);
            EdgeState state = s;
            if (payload.getTimestamp() != null) {   // their arrival orders them, whatever the clock did
                for (var births : List.of(s.certDbirths, s.ahead)) {
                    earlier |= births.getOrDefault(p[4], new ArrayDeque<>()).removeIf(b -> b != live && b.getTimestamp() != null && bornAfter(state, b, payload));
                }
            }
            if (earlier && !s.askedOrder) {   // the clock was set back, or the broker mixed the two up: the one it keeps is the last
                s.askedOrder = true;
                certificateRequests.add(edge);
            }
            queue(s, s.certDbirths, p[4], payload);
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
            boolean setBack = s.generation != null && payload.getTimestamp() != null && payload.getTimestamp().getTime() < generationTime(s);
            if (setBack) {   // time does not tell, but what waits with a time of the session that ends was sent in it
                long ended = generationTime(s);
                s.unapplied.clear();
                s.pending.values().removeIf(w -> w.payload().getTimestamp() == null || w.payload().getTimestamp().getTime() >= ended);
            } else s.nextSession(s.unapplied);
            // One known from a certificate only may have ended before: then what was applied is of the new session.
            s.replacedSeq = s.bornNow && s.confirmed && s.online && !s.awaitingCertificate && !s.awaitingData ? s.expectedSeq : -1;
            s.replacedAt = clock.getAsLong();
            s.replacedNames = new HashMap<>(s.named);
            long first = payload.getSeq() == null ? 0 : payload.getSeq();
            if (s.replacedSeq >= 0 && ((s.replacedSeq - first) & 0xFF) > windowMessages) {   // what was applied is of the session before, whatever its time
                s.lastSeen = null;
                s.lastApplied = null;
            }
            s.seqBefore = s.seqToCome();
            s.missedBefore = java.util.Set.copyOf(s.missed);
            s.missed.clear();
            s.cutBefore = s.cut;
            judge(edge).follow(payload.getTimestamp(), s.seqBefore, s.cut, s.missedBefore, setBack);
            s.seqKnown = -1;
            s.next = null;
            s.contested.clear();
            s.foreseen.stream().filter(w -> ofNbirth(w.payload(), w.arrivedAt(), payload)).forEach(w -> s.unapplied(w, windowMessages));
            s.foreseen.clear();
            if (!setBack) for (SparkplugBPayload m : s.recent) {   // applied to the session before, but of this one: it may have replaced what this one declares
                if (ofNbirth(m, s.lastAppliedAt, payload)) s.unapplied(new Pending("", s.deviceOf.getOrDefault(m, NODE), m, s.lastAppliedAt), windowMessages);
            }
            s.recent.clear();
            if (s.judge != null) s.judge.appliedNothing();
            if (s.generation != null && s.proven) s.leave(s.generation);
            s.generation = generation;
            s.clockChanged = false;
            s.early.clear();
            s.unbroken = false;
            s.knowNames();
            s.lastData.clear();
            s.gapDeclared = false;
            s.followedTo = null;
            s.bornLive = false;
            s.bornNow = false;
            s.passedOver.clear();
            s.beforeSince = -1;
            s.proven = false;
            s.bdSeq = null;
            s.definitionSha256 = null;
            s.aliases.clear();
            carryBirths(s, payload.getTimestamp());
            s.passedDeath.forEach((device, births) -> births.forEach(b -> queue(s, s.certDbirths, device, b)));
            s.passedDeath.clear();
            s.declared.clear();
            s.joining.clear();
            for (Metric m : payload.getMetrics()) {
                if ("bdSeq".equals(m.getName()) && m.getValue() instanceof Number) s.bdSeq = ((Number) m.getValue()).longValue();
            }
            candidates(s);
        }
        // What was applied before a reconnect is known to be of this session too: nothing older than it is news.
        if (!s.clockChanged) s.boundary = s.followedTo != null && !sentBefore(s.followedTo, payload.getTimestamp()) ? s.followedTo.getTimestamp() : payload.getTimestamp();
        Object definition = definition(payload);
        s.definitionSha256 = definition == null ? null : sha256(definition);
        boolean wasBlocked = s.blocked;
        judge(edge, s, definition);
        if (!s.online) s.confirmed = false;   // a certificate does not tell that the edge is online
        s.online = true;
        // Go on after this session's messages that came before its certificate. The expected seq and the reorder window
        // are this session's already if the last message applied in order was.
        if (s.awaitingCertificate || s.lastApplied == null || sentBefore(s.lastApplied, payload.getTimestamp())) {
            int previousSeq = s.expectedSeq;
            boolean seen = s.lastSeen != null && !sentBefore(s.lastSeen, payload.getTimestamp()) && !orOfBefore(s, s.lastSeen);
            s.expectedSeq = seen ? (int) ((s.lastSeen.getSeq() + 1) & 0xFF) : -1;
            for (Pending w : inOrder(s.pending, previousSeq)) {   // passed over: only what they say about a device still counts
                if (!sentBefore(w.payload(), payload.getTimestamp()) && !NODE.equals(w.device())) hold(s, w.type(), w.device(), w.payload());
            }
            s.pending.clear();
        } else {
            s.pending.values().removeIf(w -> sentBefore(w.payload(), payload.getTimestamp()));
        }
        boolean missed = s.expectedSeq >= 0 && missedWhileWaiting(s, s.expectedSeq);
        s.awaitingCertificate = false;
        s.awaitingData = true;
        endRecovery(s);
        s.certNbirth = payload;
        declare(s, NODE, payload);
        applyCertificateDbirths(s);
        List<Publication> out = missed ? unseen(edge, s) : new ArrayList<>();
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

    private static List<Pending> inOrder(Map<Integer, Pending> pending, int from) {
        return pending.entrySet().stream().sorted(java.util.Comparator.comparingInt(e -> (e.getKey() - from) & 0xFF)).map(Map.Entry::getValue).toList();
    }

    /** Notes the seq of a message that came before the session was known: at most half a round of them. */
    private static void waited(EdgeState s, SparkplugBPayload payload) {
        if (payload.getSeq() == null) return;
        int seq = (int) (payload.getSeq() & 0xFF);
        s.waited.keySet().removeIf(q -> ((seq - q) & 0xFF) > 128 && ((q - seq) & 0xFF) > DEFAULT_WINDOW_MESSAGES);
        s.waited.put(seq, payload);
    }

    /** Whether one of the session is missing between those that came before it was known and the first one after that. */
    private static boolean missedWhileWaiting(EdgeState s, int seq) {
        long nbirth = generationTime(s);
        s.waited.remove(seq);
        s.waited.values().removeIf(p -> p.getTimestamp() != null && p.getTimestamp().getTime() < nbirth);
        int here = 0;
        while (here < s.waited.size() && s.waited.containsKey((seq - here - 1) & 0xFF)) here++;
        boolean missed = here < s.waited.size();
        s.waited.clear();
        return missed;
    }

    private static void seen(EdgeState s, SparkplugBPayload payload) {
        if (payload.getSeq() != null && (s.lastSeen == null || after(payload, s.lastSeen))) s.lastSeen = payload;
    }

    /** A newer session is found in the certificates: keeps the device births and deaths that were sent after its NBIRTH. */
    private void carryBirths(EdgeState s, Date nbirth) {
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
            if (births.removeIf(b -> sentBefore(b, nbirth) && (b.getTimestamp() == null || nbirth == null || !firstOf(b, nbirth))) && births.isEmpty()) s.deadDevices.add(device);   // not born in this session
            doubt(s, device, births, nbirth);
        });
    }

    private static boolean sentEarlier(SparkplugBPayload p, SparkplugBPayload other) {
        return p.getTimestamp() != null && other.getTimestamp() != null && p.getTimestamp().before(other.getTimestamp());
    }

    /** A birth stamped just before the NBIRTH may be of the session before: its certificate must come again. Without a time of the NBIRTH it would have to forever. */
    private void doubt(EdgeState s, String device, Deque<SparkplugBPayload> births, Date nbirth) {
        if (births.isEmpty() || nbirth == null || !sentBefore(births.peekLast(), nbirth) || births.peekLast().getTimestamp() == null || same(s.sure.get(device), births.peekLast())) return;
        s.unnamed.add(device);
        certificateRequests.add(s.generation.substring(0, s.generation.lastIndexOf('@')));
    }

    /** One of the first messages after an NBIRTH, stamped just before it. */
    private static boolean firstOf(SparkplugBPayload p, Date nbirth) {
        return p.getSeq() != null && p.getSeq() > 0 && p.getSeq() <= FIRST_SEQS && nbirth.getTime() - p.getTimestamp().getTime() <= STAMP_MILLIS;
    }

    static boolean sentBefore(SparkplugBPayload p, Date nbirth) {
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
        SparkplugBPayload applied = s.births.get(device);
        if (applied != null && s.judge != null) births.removeIf(b -> Boolean.TRUE.equals(s.judge.bornLater(applied, b)));   // it came after them on their topic: their certificate is late
        for (SparkplugBPayload last : List.copyOf(births)) {   // sent after this one, so after those before it too
            if (order(s, payload, last) == 1) while (births.peekFirst() != last) births.removeFirst();
        }
        while (!births.isEmpty()) {
            SparkplugBPayload birth = births.peekFirst();
            boolean known = s.births.containsKey(device) || s.deadDevices.contains(device);
            int order = order(s, payload, birth);
            if (order < 0 || order == 0 && known || order == UNDECIDED) return;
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
     * in this session or before it. {@link #UNDECIDED}: the birth may as well be of the next session.
     */
    private static int order(EdgeState s, SparkplugBPayload data, SparkplugBPayload birth) {
        Date a = data.getTimestamp(), b = birth.getTimestamp();
        int time = a == null || b == null ? 0 : a.compareTo(b);
        long ahead = data.getSeq() == null || birth.getSeq() == null ? 0 : (data.getSeq() - birth.getSeq()) & 0xFF;
        int seq = ahead == 0 ? 0 : ahead < 128 ? 1 : -1;
        if (a != null && b != null && Math.abs(a.getTime() - b.getTime()) <= STAMP_MILLIS && (time == 0 || closeBy(data, birth))) {
            // Stamped together, so seq tells, unless one that was applied has the seq of the birth, or a later one and was
            // sent before the birth: then the birth is of the next session. Within what stamps are off nothing tells.
            boolean undecided = seq > 0 && time < 0;
            if (seq > 0) for (SparkplugBPayload m : s.recent) {
                if (m == data || m.getTimestamp() == null || same(m, birth) || ahead(birth, m)) continue;
                if (m.getSeq().equals(birth.getSeq()) || b.getTime() - m.getTimestamp().getTime() > STAMP_MILLIS) return -1;
                undecided |= m.getTimestamp().before(b);
            }
            return undecided ? UNDECIDED : seq;
        }
        if (time < 0 && seq > 0) return CLOCK_SET_BACK;
        return time != 0 ? time : seq;
    }

    /** A live DBIRTH or DDEATH was applied: a certificate that is not newer says nothing any more. */
    private static void live(EdgeState s, String device, SparkplugBPayload payload) {
        s.lastLive.put(device, payload);
        s.askedAgain.remove(device);
        s.unnamed.remove(device);
        s.confirming.remove(device);
        s.sure.remove(device);
        s.waiting.remove(device);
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
        if (same(s.lastCertificate.get(device), payload) || same(s.named.get(device), payload)) {   // it came just before: the others are of births before it
            here = true;
            for (var births : List.of(s.certDbirths, s.ahead)) births.getOrDefault(device, new ArrayDeque<>()).removeIf(b -> !same(b, payload));
        }
        if (here) s.uncertified.remove(device);
        else s.uncertified.put(device, payload);
    }

    private static boolean sameNames(SparkplugBPayload a, SparkplugBPayload b) {
        return a != null && b != null && java.util.Objects.equals(a.getSeq(), b.getSeq()) && names(a).equals(names(b));
    }

    private static List<String> names(SparkplugBPayload birth) {
        return birth.getMetrics().stream().map(m -> m.getAlias() + " " + m.getName()).toList();
    }

    private static boolean same(SparkplugBPayload a, SparkplugBPayload b) {
        return a != null && b != null && java.util.Objects.equals(a.getSeq(), b.getSeq())
                && a.getTimestamp() != null && a.getTimestamp().equals(b.getTimestamp())
                && (a == b || !named(a) || !named(b) || declares(a).equals(declares(b)));
    }

    private static boolean named(SparkplugBPayload p) {
        return p.getMetrics().stream().anyMatch(m -> m.getName() != null && !m.getName().isEmpty() && m.getAlias() != null);
    }

    /** The names and aliases in a message: they tell two births of one time and seq apart. */
    private static List<String> declares(SparkplugBPayload p) {
        return p.getMetrics().stream().map(m -> m.getName() + "#" + m.getAlias()).toList();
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
                    boolean passed = !afterDeath(s, b, death.payload());
                    if (passed) queue(s, s.passedDeath, device, b);
                    return passed;
                });
            }
            e.getValue().removeIf(b -> nbirthTime != null && b.getTimestamp() != null && b.getTimestamp().before(nbirthTime) && !firstOf(b, nbirthTime));
            if (had && e.getValue().isEmpty() && !s.births.containsKey(device) && s.ahead.getOrDefault(device, new ArrayDeque<>()).isEmpty()) {
                s.deadDevices.add(device);   // an earlier session's DBIRTH: this session has not born the device
                continue;
            }
            for (SparkplugBPayload b : e.getValue()) queue(s, s.ahead, device, b);
            doubt(s, device, e.getValue(), nbirthTime);
        }
        s.certDbirths.clear();
        s.deaths.forEach((device, death) -> {
            if (death.generation() == null && !sentBefore(death.payload(), nbirthTime) && !s.births.containsKey(device)) s.deadDevices.add(device);
        });
        for (String device : s.heldDeaths) {
            if (!s.lastLive.containsKey(device)) continue;   // of the session before
            Date t = s.lastLive.get(device).getTimestamp();
            if (nbirthTime == null || t == null || !t.before(nbirthTime)) s.deadDevices.add(device);
            else s.lastLive.remove(device);
        }
        s.heldDeaths.clear();
    }

    private List<Publication> expire(String edge, EdgeState s) {
        long now = clock.getAsLong();
        if (s.pending.isEmpty() || s.beforeSince >= 0 && now - s.beforeSince < CLOCK_CHANGE_MILLIS) return List.of();   // which session goes on?
        long oldest = s.pending.values().stream().mapToLong(Pending::arrivedAt).min().getAsLong();
        if (now - oldest < windowMillis) return List.of();
        List<Publication> out = goOn(edge, s);
        if (s.beforeSince >= 0) out.addAll(stale(s, null, "BRIDGE_RESTART", true));   // no message of this session since
        return out;
    }

    /**
     * Seq and time disagree by more than the reorder window: a message that waits comes after this one by seq but was sent long
     * before it, so this one is of the next session, whose NBIRTH is still under way. One of the next session that waits already goes.
     */
    private boolean ofNextSession(EdgeState s, int seq, SparkplugBPayload payload) {
        s.pending.values().removeIf(w -> !LOST.equals(w.type()) && position(s, w) < ((seq - s.expectedSeq) & 0xFF) && sentLongBefore(payload, w.payload()));
        return s.pending.values().stream().anyMatch(w -> position(s, w) > ((seq - s.expectedSeq) & 0xFF) && sentLongBefore(w.payload(), payload));
    }

    private boolean sentLongBefore(SparkplugBPayload p, SparkplugBPayload other) {
        return sentEarlier(p, other) && other.getTimestamp().getTime() - p.getTimestamp().getTime() > windowMillis;
    }

    private static int position(EdgeState s, Pending w) {
        return (int) ((w.payload().getSeq() - s.expectedSeq) & 0xFF);
    }

    /** They disagree by less, but by more than stamps do: it may be of either session, so it waits for an NBIRTH like for a gap. */
    private static boolean doubtful(EdgeState s, int seq, SparkplugBPayload payload) {
        return s.pending.values().stream().anyMatch(w -> position(s, w) > ((seq - s.expectedSeq) & 0xFF) && sentEarlier(w.payload(), payload)
                && !stampedTogether(w.payload(), payload));
    }

    /** It may be of the next session, and has not waited for that one's NBIRTH as long as for a gap. */
    private boolean tooEarly(String edge, EdgeState s, Pending w) {
        return clock.getAsLong() - w.arrivedAt() < windowMillis && (s.pending.size() <= windowMessages && (!judge(edge).mayBeThis(w.payload()) || judge(edge).laterOfTwo(w.payload())) || doubtful(s, (int) (w.payload().getSeq() & 0xFF), w.payload())
                || s.pending.size() <= windowMessages && ofEither(s, w.payload()));   // without room it goes on: it is most likely of this session
    }

    /** The wait is over: goes on with the next message if it is here and only waited for an NBIRTH, else after a gap. */
    private List<Publication> goOn(String edge, EdgeState s) {
        Pending next = s.pending.get(s.expectedSeq);
        if (next == null || LOST.equals(next.type())) return gap(edge, s);
        if (!tooEarly(edge, s, next)) {
            List<Publication> out = new ArrayList<>(notEarly(s));   // the session goes on
            out.addAll(drain(edge, s));
            return out;
        }
        if (s.pending.size() <= windowMessages) return List.of();
        s.pending.remove(s.expectedSeq);   // no room to wait: nbirth() takes it if its NBIRTH comes
        return gap(edge, s);
    }

    /** The missing messages are not coming: their contents are unknown, so every LIVE value of the edge goes STALE. */
    private List<Publication> gap(String edge, EdgeState s) {
        List<Publication> out = unseen(edge, s);
        s.unproven = true;
        // Those that the session before may have sent are not published, and do not tell where this one goes on.
        List<Pending> either = s.pending.values().stream().filter(w -> !LOST.equals(w.type()) && (orOfBefore(s, w.payload()) || judge(edge).maybeBefore(w.payload())) && !came(s, (int) (w.payload().getSeq() & 0xFF))).toList();
        s.pending.values().removeAll(either);
        if (!either.isEmpty() && s.pending.values().stream().allMatch(w -> LOST.equals(w.type()))) {
            s.pending.clear();
            s.expectedSeq = -1;
            return out;
        }
        int nearest = s.pending.keySet().stream().min((a, b) -> Integer.compare((a - s.expectedSeq) & 0xFF, (b - s.expectedSeq) & 0xFF)).get();
        for (int q = s.expectedSeq; q != nearest && (q != 0 || q == s.expectedSeq); q = (q + 1) & 0xFF) s.missed(q, windowMessages);   // from 0 on they are as likely of a session after it
        s.expectedSeq = nearest;
        while (s.pending.containsKey(s.expectedSeq) && LOST.equals(s.pending.get(s.expectedSeq).type())) {
            Pending missed = s.pending.remove(s.expectedSeq);
            // It came, but before its NBIRTH and not in its turn. No other one with its seq did, or one of a session before: the last DBIRTH gives the names from there on.
            s.unapplied.getOrDefault(missed.device(), new java.util.LinkedList<>()).stream().filter(w -> "DBIRTH".equals(w.type()) && !w.another() && same(w.payload(), missed.payload()))
                    .toList().forEach(w -> lostBirth(s, w.device(), w.payload()));
            s.expectedSeq = (s.expectedSeq + 1) & 0xFF;
        }
        long goesOn = s.pending.values().stream().mapToLong(Pending::arrivedAt).max().orElse(0);
        s.early.removeIf(w -> w.arrivedAt() < goesOn);   // the session went on after them
        out.addAll(drain(edge, s));
        return out;
    }

    /** Messages were lost, and nothing tells which: no value is current, and the names may have changed. */
    private List<Publication> unseen(String edge, EdgeState s) {
        List<Publication> out = new ArrayList<>();
        s.seqGaps++;
        s.gapDeclared = true;
        s.unbroken = false;
        s.confirming.clear();
        if (certificates) {   // a DBIRTH may be among the lost ones, and the broker has certificates: ask which names hold
            s.unnamed.addAll(s.named.keySet());
            s.unnamed.addAll(s.births.keySet());   // a certificate may still be under way
            certificateRequests.add(edge);
        }
        s.unnamed.remove(NODE);
        s.waiting.clear();   // what is lost may have come after it
        out.add(status(edge, s));
        out.addAll(stale(s, null, "SEQ_GAP", true));
        return out;
    }

    /** After a gap a DBIRTH may be among the lost messages: its certificate gives the names for the DATA sent after it. */
    private static boolean lostBirth(EdgeState s, String device, SparkplugBPayload certificate) {
        SparkplugBPayload live = s.lastLive.get(device), known = s.births.get(device);
        if (certificate.getTimestamp() == null || certificate.getTimestamp().getTime() < generationTime(s) && !firstOf(certificate, new Date(generationTime(s)))
                || live != null && !after(s, certificate, live) || known != null && !after(s, certificate, known)) return false;
        Death death = s.deaths.get(device);
        if (death != null && death.counts(s.generation) && !afterDeath(s, certificate, death.payload())) return false;
        queue(s, s.ahead, device, certificate);
        return true;
    }

    private List<Publication> drain(String edge, EdgeState s) {
        List<Publication> out = new ArrayList<>();
        Pending next;
        while ((next = s.pending.get(s.expectedSeq)) != null && !LOST.equals(next.type()) && !tooEarly(edge, s, next)) {
            s.pending.remove(s.expectedSeq);
            s.applied(next.payload(), next.device());
            s.lastAppliedAt = clock.getAsLong();
            out.addAll(apply(edge, next.type(), next.device(), next.payload()));
            s.expectedSeq = (s.expectedSeq + 1) & 0xFF;
            s.seqKnown = s.expectedSeq;
        }
        return out;
    }

    private List<Publication> apply(String edge, String type, String device, SparkplugBPayload payload) {
        EdgeState applies = edges.get(edge);
        applies.arrived.removeIf(w -> w.payload() == payload);
        judge(edge).applied(payload);
        applies.unapplied.getOrDefault(device, new java.util.LinkedList<>()).removeIf(w -> same(w.payload(), payload));
        switch (type) {
            case "DBIRTH": return dbirth(edge, device, payload);
            case "DDEATH": return ddeath(edge, device, payload);
            default:
                edges.get(edge).lastData.put(device, payload);
                return data(edge, device, payload, "DDATA".equals(type));
        }
    }

    /**
     * The live NBIRTH of the session that is known already, from its certificate or from before a reconnect: it proves that
     * the edge is online, but what came after it stays, and its values do not replace later ones of the session.
     */
    private List<Publication> knownNbirth(String edge, EdgeState s, SparkplugBPayload payload) {
        if (!s.online && !s.awaitingCertificate) return List.of();   // it was followed already, and its NDEATH came
        List<Publication> out = new ArrayList<>();
        s.bornLive = true;   // it comes once: another one with this time is a new birth
        s.bornNow = true;
        if (s.awaitingCertificate) out.addAll(open(edge, s, payload));
        if (!s.online) return out;
        if (s.confirmed && !s.awaitingData) {
            // So many cannot have overtaken it: what was applied may be of the session before, with its clock ahead.
            if (!justAhead(s, payload)) return suspectReset(edge, s);
            return s.unbroken ? firstValues(edge, s, payload) : List.of();   // else one that was missed may have replaced them
        }
        boolean followed = s.beforeSince >= 0;
        s.confirmed = true;
        s.proven = true;
        s.knownOffline = false;
        s.awaitingData = false;
        s.acceptCertificates = false;
        if (!followed && payload.getSeq() != null) s.expectedSeq = (int) ((payload.getSeq() + 1) & 0xFF);
        out.add(status(edge, s));
        if (s.blocked) return out;
        out.addAll(firstValues(edge, s, payload));
        if (!followed) out.addAll(overtook(edge, s, payload, new ArrayList<>(s.arrived)));
        return out;
    }

    /** The values of a late live NBIRTH that no later message of the session has replaced. */
    private List<Publication> firstValues(String edge, EdgeState s, SparkplugBPayload payload) {
        if (s.blocked) return List.of();
        Map<String, Value> later = new HashMap<>(s.values);
        later.values().removeIf(v -> !NODE.equals(v.device()) || !s.generation.equals(v.message().path("generation").asText()));
        List<Metric> first = payload.getMetrics().stream().filter(m -> !later.containsKey(valueTopic(edge, NODE, String.valueOf(m.getName())))).toList();
        SparkplugBPayload rest = new SparkplugBPayload(payload.getTimestamp(), first, payload.getSeq(), payload.getUuid(), payload.getBody());
        judge(edge).copied(payload, rest);
        return counted(edge, s, values(edge, NODE, s, rest, true));
    }

    /** Whether what was applied last can have overtaken this NBIRTH; else it was of the session before, with its clock ahead. */
    private boolean justAhead(EdgeState s, SparkplugBPayload nbirth) {
        return nbirth.getSeq() != null && s.expectedSeq >= 0 && ((s.expectedSeq - nbirth.getSeq() - 1) & 0xFF) <= windowMessages;
    }

    static Long bdSeq(SparkplugBPayload payload) {
        for (Metric m : payload.getMetrics()) if ("bdSeq".equals(m.getName()) && m.getValue() instanceof Number n) return n.longValue();
        return null;
    }

    private List<Publication> nbirth(String edge, SparkplugBPayload payload) {
        judge(edge).received("NBIRTH", NODE, payload, false);
        boolean ended = certificates && judge(edge).endsWith(payload);   // what came live until now is of the session before
        EdgeState known = edges.get(edge);
        if (known != null && !known.bornLive && known.generation != null && payload.getTimestamp() != null && payload.getTimestamp().getTime() == generationTime(known)
                && java.util.Objects.equals(known.bdSeq, bdSeq(payload)) && (known.awaitingCertificate || known.online || known.proven && !known.diedWaiting) && !ended) {   // else the NDEATH was of the session before: an edge that starts again repeats its bdSeq
            return knownNbirth(edge, known, payload);
        }
        if (known != null && payload.getTimestamp() != null && payload.getTimestamp().getTime() < generationTime(known)
                && known.left.contains(generation(edge, payload))) return List.of();   // late: its session was followed from the certificate, and has ended
        if (known != null && known.unsettled && payload.getTimestamp() != null && generation(edge, payload).equals(known.unsettledFrom)) {
            List<Publication> out = suspectReset(edge, known);   // the session followed before goes on: later values of it are known
            out.addAll(open(edge, known, payload));
            known.bornLive = true;
            return out;
        }
        EdgeState s = new EdgeState();
        s.generation = generation(edge, payload);
        s.online = true;
        s.expectedSeq = payload.getSeq() != null ? (int) ((payload.getSeq() + 1) & 0xFF) : 1;
        s.seqKnown = s.expectedSeq;
        s.boundary = payload.getTimestamp();
        s.bornLive = true;
        s.bornNow = true;
        EdgeState previous = edges.put(edge, s);
        if (previous != null) {
            Date newer = previous.announced, certified = !certificates || previous.bornLive || generationTime(previous) == Long.MIN_VALUE ? null : new Date(generationTime(previous));   // known from its certificate
            if (newer == null || certified != null && certified.after(newer)) newer = certified;
            if (newer != null && payload.getTimestamp() != null && newer.after(payload.getTimestamp())) {   // the next one is still under way
                s.announced = newer;
                s.announcedFirst = newer;
                s.announcedAt = clock.getAsLong();
                s.unsettled = true;
                certificateRequests.add(edge);   // the broker keeps the one of the last session
            }
            s.seqBefore = previous.seqToCome();
            s.missedBefore = java.util.Set.copyOf(previous.missed);
            judge(edge).follow(payload.getTimestamp(), s.seqBefore, previous.cut, s.missedBefore, previous.generation != null && generationTime(s) < generationTime(previous));
            s.cutBefore = previous.cut;
            if (previous.generation == null || generationTime(s) > generationTime(previous)) s.nextSession(previous.unapplied);   // with the clock set back time does not tell
            s.endedAt = previous.endedAt;
            previous.values.forEach(s::value);
            s.rejectedSamples = previous.rejectedSamples;
            s.notInBirth = previous.notInBirth;
            s.dataWithoutBirth = previous.dataWithoutBirth;
            s.malformedMessages = previous.malformedMessages;
            s.statusAt = previous.statusAt;
            s.vanished.putAll(previous.vanished);
            s.left.addAll(previous.left);
            if (previous.generation != null && !previous.generation.equals(s.generation) && previous.proven) {
                if (s.unsettled) s.unsettledFrom = previous.generation;   // it may go on
                else s.leave(previous.generation);
            }
            s.left.remove(s.generation);
        }
        if (previous == null) judge(edge).follow(payload.getTimestamp(), NO_SEQ, false, Set.of(), false);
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
        } else {
            out.addAll(counted(edge, s, values(edge, NODE, s, payload, true)));
            out.addAll(declaredAgain(edge, s, NODE, payload));
            if (previous != null && generationTime(s) > generationTime(previous)
                    && (overtaking(previous.lastApplied, previous.lastAppliedAt, payload) && !payload.getTimestamp().equals(previous.lastApplied.getTimestamp()) || previous.arrived.stream().anyMatch(w -> LOST.equals(w.type()) && overtaking(w.payload(), w.arrivedAt(), payload)))) {
                out.addAll(stale(s, null, "SEQ_GAP", true));   // it may have replaced some of these values
            }
        }
        // A certificate that was faster than this NBIRTH; with the clock set back time does not tell.
        if (previous != null && (s.announced != null || generationTime(s) > generationTime(previous))) previous.named.forEach((device, birth) -> {
            if (sentBefore(birth, payload.getTimestamp())) return;
            s.named.put(device, birth);
            out.addAll(declaredAgain(edge, s, device, birth));
        });
        // With the clock set back time does not tell which session a message is of.
        if (previous != null && !ended && (previous.generation == null || generationTime(s) > generationTime(previous))
                && (previous.lastApplied == null || sentBefore(previous.lastApplied, payload.getTimestamp()) || !inWindow(payload.getSeq(), previous.lastApplied))) {
            List<Pending> came = new ArrayList<>(previous.arrived);
            previous.unapplied.values().forEach(all -> all.stream().filter(w -> "DBIRTH".equals(w.type()) && came.stream().noneMatch(a -> a.device().equals(w.device()) && same(a.payload(), w.payload()))).forEach(came::add));
            out.addAll(overtook(edge, s, payload, came));
        }
        if (previous != null && generationTime(s) > generationTime(previous)) for (SparkplugBPayload m : previous.recent) {
            if (ofNbirth(m, previous.lastAppliedAt, payload)) s.unapplied(new Pending("", previous.deviceOf.getOrDefault(m, NODE), m, previous.lastAppliedAt), windowMessages);
        }
        else if (previous != null && s.announced != null) for (SparkplugBPayload m : previous.recent) {   // applied to the session that is announced: its NBIRTH does not bring older values back
            if (!sentBefore(m, s.announced)) s.foreseen.add(new Pending("", previous.deviceOf.getOrDefault(m, NODE), m, previous.lastAppliedAt));
        }
        if (previous != null) previous.foreseen.stream().filter(w -> ofNbirth(w.payload(), w.arrivedAt(), payload)).forEach(w -> s.unapplied(w, windowMessages));
        // One that fitted the seq of the session before was applied there: its names come back with the certificates.
        if (previous != null && (previous.generation == null || generationTime(s) > generationTime(previous))
                && previous.births.entrySet().stream().anyMatch(b -> !sentBefore(b.getValue(), payload.getTimestamp()) && !s.births.containsKey(b.getKey()))) {
            s.certNbirth = payload;
            certificateRequests.add(edge);
        }
        return out;
    }

    /** Whether a message has one of the seqs that the window holds after this one. Without a seq it may have. */
    private boolean inWindow(Number seq, SparkplugBPayload p) {
        if (seq == null || p.getSeq() == null) return true;
        long ahead = (p.getSeq() - seq.longValue()) & 0xFF;
        return ahead > 0 && ahead <= windowMessages;
    }

    /** Whether a message that was applied before this NBIRTH came is of its session: sent after it, with a seq soon after its. */
    private boolean ofNbirth(SparkplugBPayload m, long appliedAt, SparkplugBPayload nbirth) {
        return m.getTimestamp() != null && nbirth.getTimestamp() != null && m.getTimestamp().after(nbirth.getTimestamp()) && overtaking(m, appliedAt, nbirth);
    }

    /**
     * A value is not current when a message of its device that was sent after the one that carried it has come and is not
     * applied, whatever the reason: it goes STALE. One that still waits in the window has its time first.
     */
    private List<Publication> replaced(EdgeState s, List<Publication> published) {
        if (s.unapplied.isEmpty()) return published;
        long born = generationTime(s), now = clock.getAsLong();
        List<Publication> out = new ArrayList<>(published);
        s.unapplied.forEach((device, all) -> {
            List<String> live = s.topics.getOrDefault(device, java.util.Set.of()).stream().filter(topic -> "LIVE".equals(s.values.get(topic).message().path("state").asText())).toList();
            if (live.isEmpty() && s.expectedSeq < 0) return;   // nothing to end, and no message is applied that tells more about these
            for (Pending w : List.copyOf(all)) {
                boolean before = w.payload().getTimestamp().getTime() < born;   // of a session before
                boolean another = !before && (w.another() || ofAnother(s, w));
                if (another && !w.another()) all.set(all.indexOf(w), w.another(true));
                int ahead = (int) ((w.payload().getSeq() - s.expectedSeq) & 0xFF);
                boolean passed = s.expectedSeq >= 0 && ahead >= 128;
                if (!before && !another && !passed && (now - w.arrivedAt() < windowMillis || s.pending.values().stream().anyMatch(p -> p.payload() == w.payload()))) continue;
                boolean ofThis = !before && !another && (passed || s.expectedSeq < 0 || ahead <= windowMessages);
                for (String topic : live) {
                    SparkplugBPayload from = s.values.get(topic).from();
                    if (!replaces(s, w.payload(), from) || !ofThis && from.getTimestamp().getTime() >= born) continue;   // one of a session before was replaced by either
                    List<Publication> stale = staleOne(s, topic, "SEQ_GAP");
                    if (!stale.isEmpty()) out.removeIf(p -> p.topic().equals(topic));
                    out.addAll(stale);
                }
                // Behind this session it may be of the next one. Once this one went past its time, what comes was sent after it.
                if (before || !another && passed && s.recent.stream().anyMatch(m -> m.getTimestamp() != null && !m.getTimestamp().before(w.payload().getTimestamp()))) all.remove(w);
            }
        });
        s.unapplied.values().removeIf(java.util.Collection::isEmpty);
        return out;
    }

    /** Whether it was sent after the message that carried a value: by time, unless their seqs tell that the clock was set back between them. */
    private static boolean replaces(EdgeState s, SparkplugBPayload message, SparkplugBPayload value) {
        if (value == null || value.getTimestamp() == null || same(message, value) || message.getTimestamp().before(value.getTimestamp())) return false;
        boolean seqBefore = value.getSeq() != null && ((value.getSeq() - message.getSeq()) & 0xFF) < 128;   // tells only for messages near each other
        return message.getTimestamp().equals(value.getTimestamp()) ? value.getSeq() != null && !seqBefore : !(seqBefore && s.recent.contains(value));
    }

    /** Whether it is of another session than this one: a different message had its seq, or its place in this one does not fit its time. */
    private boolean ofAnother(EdgeState s, Pending w) {
        return s.judge != null && s.judge.misfits(w.payload());
    }

    /** Whether all from the expected seq to this one came, applied or not: none of them is still on its way. */
    private static boolean came(EdgeState s, int seq) {
        for (int q = s.expectedSeq; q != seq; q = (q + 1) & 0xFF) {
            int here = q;
            if (!s.pending.containsKey(q) && s.unapplied.values().stream().flatMap(java.util.List::stream)
                    .noneMatch(w -> !w.another() && (w.payload().getSeq() & 0xFF) == here)) return false;
        }
        return true;
    }

    /** Whether the live NBIRTH of this certificate is still under way: it is of a session after the one that was born live here, and nothing sent after it came. */
    private static boolean stillToCome(EdgeState s, SparkplugBPayload nbirth) {
        return s.bornLive && nbirth.getTimestamp().getTime() > generationTime(s) && (s.lastSeen == null || !after(s.lastSeen, nbirth)) && (s.lastApplied == null || !after(s.lastApplied, nbirth));
    }

    /** Counts one of the last messages of a session that ends as applied, without its values: the NBIRTH that is announced replaces them. */
    private void passed(String edge, EdgeState s, String device, SparkplugBPayload payload) {
        if (payload.getSeq() == null || s.expectedSeq != (payload.getSeq() & 0xFF)) return;
        s.applied(payload, device);
        s.lastAppliedAt = clock.getAsLong();
        judge(edge).applied(payload);
        s.unapplied.values().forEach(all -> all.removeIf(w -> w.payload() == payload));
        s.expectedSeq = (s.expectedSeq + 1) & 0xFF;
        s.seqKnown = s.expectedSeq;
    }

    /** A certificate overtakes the live messages: while those come in order, one that was not sent after it is of the session that is followed. */
    private boolean stillOfThis(EdgeState s, SparkplugBPayload payload, Date next) {
        return s.bornLive && s.judge != null && s.judge.inTurn() && payload.getTimestamp() != null && !payload.getTimestamp().after(next);
    }

    /** Whether it is of the session whose NBIRTH is known from its certificate only. */
    private boolean ofAnnounced(EdgeState s, SparkplugBPayload payload) {
        return s.announced != null && (!sentBefore(payload, s.announcedFirst)
                || payload.getTimestamp() != null && firstOf(payload, s.announcedFirst));   // or it cannot be told yet: neither session gets it before the NBIRTH
    }

    /** Whether a message that is not kept came shortly before the NBIRTH of its session. */
    private boolean overtaking(SparkplugBPayload message, long arrivedAt, SparkplugBPayload nbirth) {
        if (message == null || message.getSeq() == null || nbirth.getSeq() == null) return false;
        long distance = (message.getSeq() - nbirth.getSeq()) & 0xFF;   // else it was stamped together with the NBIRTH
        if (distance == 0 || distance > windowMessages || sentBefore(message, nbirth.getTimestamp())) return false;
        // sent after the NBIRTH: the time tells, however late the NBIRTH comes
        return clock.getAsLong() - arrivedAt <= windowMillis || message.getTimestamp() != null && nbirth.getTimestamp() != null && message.getTimestamp().after(nbirth.getTimestamp());
    }

    /** Applies, in their order, the messages of a session that came shortly before its live NBIRTH and were not applied. */
    private List<Publication> overtook(String edge, EdgeState s, SparkplugBPayload nbirth, Iterable<Pending> arrived) {
        List<Publication> out = new ArrayList<>();
        Map<Integer, Pending> bySeq = new HashMap<>();
        List<Pending> ofNext = new ArrayList<>();
        for (Pending w : arrived) {
            Date t = w.payload().getTimestamp(), born = nbirth.getTimestamp();
            if (w.payload().getSeq() == null || t == null || born == null) continue;
            boolean first = t.before(born) && firstOf(w.payload(), born) && !toCome(s.seqBefore, w.payload());
            if (t.before(born) && !first) continue;
            if (first || w.arrivedAt() <= s.endedAt && t.equals(born)) {   // of either session
                // only in place of the next one: as a later one it would hold back those of this session
                if ((w.payload().getSeq() & 0xFF) == s.expectedSeq) s.pending.putIfAbsent(s.expectedSeq, new Pending(LOST, w.device(), new SparkplugBPayload(w.payload().getTimestamp(), List.of(), w.payload().getSeq(), null, null), clock.getAsLong()));
                continue;
            }
            bySeq.merge((int) (w.payload().getSeq() & 0xFF), w, (a, b) -> {   // one of them is of the session before
                int later = b.payload().getTimestamp().compareTo(a.payload().getTimestamp());
                Pending earlier = later > 0 ? a : b;
                boolean notBefore = s.seqBefore >= 0 && !s.cutBefore && !toCome(s.seqBefore, earlier.payload());   // the session before does not have this seq to come
                if (later != 0 && (notBefore || earlier.payload().getTimestamp().getTime() - born.getTime() > STAMP_MILLIS)) {   // both were sent after this NBIRTH: the later one is of the next session
                    ofNext.add(earlier == a ? b : a);
                    return earlier;
                }
                return later > 0 ? b : later < 0 ? a : new Pending(LOST, a.device(), new SparkplugBPayload(t, List.of(), a.payload().getSeq(), null, null), a.arrivedAt());
            });
        }
        for (Pending w : ofNext) {
            nextFrom(s, w.payload());
            certificateRequests.add(edge);
        }
        if (s.next != null) {   // its NBIRTH is still under way, and takes them
            for (Pending w : arrived) if (w.payload().getTimestamp() != null && !sentBefore(w.payload(), s.next) && !s.arrived.contains(w)) s.arrived(w, windowMessages);
        }
        Pending next;
        int seqNow = s.expectedSeq;
        while ((next = bySeq.get(seqNow)) != null && clock.getAsLong() - next.arrivedAt() <= windowMillis) {   // the first may have to wait
            bySeq.remove(seqNow);
            if (LOST.equals(next.type())) s.pending.putIfAbsent(seqNow, next);
            else out.addAll(sequenced(edge, next.type(), next.device(), next.payload()));
            seqNow = (seqNow + 1) & 0xFF;
        }
        // The ones between are still to come. These may be of the session before, with its clock set back, or of the next one: only
        // a DDEATH, which makes nothing LIVE, is applied then; the others make a gap, unless a message with their seq still comes.
        bySeq.forEach((seq, w) -> {
            if (((seq - s.expectedSeq) & 0xFF) > windowMessages) return;
            if ("DDEATH".equals(w.type()) || !orOfBefore(s, w.payload()) && !judge(edge).maybeBefore(w.payload())) s.pending.putIfAbsent(seq, "DDEATH".equals(w.type()) ? new Pending(w.type(), w.device(), w.payload(), clock.getAsLong())
                    : new Pending(LOST, w.device(), new SparkplugBPayload(w.payload().getTimestamp(), List.of(), w.payload().getSeq(), null, null), clock.getAsLong()));
        });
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
        s.suspended.remove(topic);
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
            s.forget(e.getKey());
            out.add(Publication.clear(e.getKey()));
        }
        return out;
    }

    /** Whether a DBIRTH names the value that is either late or, when the edge's clock was set back, the newest: not known yet. */
    private static boolean passedOverNames(EdgeState s, String topic) {
        String device = s.values.get(topic).device();
        List<Pending> undecided = new ArrayList<>(s.early);
        if (s.passedOver.containsKey(device)) undecided.add(s.passedOver.get(device));
        return undecided.stream().filter(w -> "DBIRTH".equals(w.type()) && device.equals(w.device())).flatMap(w -> w.payload().getMetrics().stream())
                .anyMatch(m -> m.getName() != null && topic.endsWith("/" + device + "/" + m.getName()));
    }

    /** @param ddata a DDATA, the only message type Q-wire v2 numbers */
    private List<Publication> data(String edge, String device, SparkplugBPayload payload, boolean ddata) {
        EdgeState s = edges.get(edge);
        if (s == null || !s.online) return List.of();   // no accepted birth: reject
        boolean unknown = s.unnamed.contains(device) || s.deadDevices.contains(device) || !s.births.containsKey(device);
        SparkplugBPayload last = !ddata || s.deadDevices.contains(device) ? null : s.unnamed.contains(device) ? judge(edge).longBornFor(device, payload) : judge(edge).lastBornFor(device, payload, s.births.get(device));
        if (last != null && !unknown && same(last, s.births.get(device))) last = null;   // the names that hold already
        if (ddata && (unknown || last != null)) {
            SparkplugBPayload birth = unknown ? judge(edge).namedBy(device, payload) : null;
            if (birth == null) birth = last;
            if (birth != null) {   // no other one can be lost: its certificate need not tell
                List<Publication> out = new ArrayList<>();
                if (!same(birth, s.births.get(device))) {
                    s.births.put(device, birth);
                    declare(s, device, birth);
                    undeclared(edge, s, device);
                    joining(s, device, birth, true);
                    out.addAll(declaredAgain(edge, s, device, birth));
                    out.addAll(stale(s, device, "BRIDGE_RESTART", true));
                }
                if (s.deadDevices.remove(device)) {   // that DDEATH was of the session before, or of the birth before this one
                    s.lastLive.remove(device);
                    s.deaths.remove(device);
                }
                s.ahead.remove(device);
                s.waiting.remove(device);   // sent before it, or with names that are not known
                s.unnamed.remove(device);
                s.confirming.remove(device);
                s.waitsSince.remove(device);
                s.askedAgain.remove(device);
                out.addAll(data(edge, device, payload, true));
                return out;
            }
        }
        if (ddata && s.bornLive && !s.blocked && !s.births.containsKey(device) && !s.ahead.containsKey(device) && !s.deadDevices.contains(device) && unknownAlias(s, device, payload)) {
            s.unnamed.add(device);   // its DBIRTH was lost, or was taken for one of the session before
            if (s.askedFor.add(device)) certificateRequests.add(edge);   // once: the answer may not name it either
        }
        if (ddata && s.unnamed.contains(device) && !s.deadDevices.contains(device)
                && (s.waiting.containsKey(device) || byAlias(payload))) {
            Deque<Pending> waiting = s.waiting.computeIfAbsent(device, k -> new ArrayDeque<>());
            waiting.addLast(new Pending("DDATA", device, payload, clock.getAsLong()));
            s.waitsSince.putIfAbsent(device, clock.getAsLong());
            if (waiting.size() <= MAX_UNNAMED) return List.of();
            waiting.removeFirst();
            return stale(s, device, "SEQ_GAP", true);   // one that its name made LIVE since the gap may be older
        }
        List<Publication> out = renamed(edge, s, device, payload);
        if (ddata && byAlias(payload) && undecided(s, device, payload)) {
            out.addAll(stale(s, device, "SEQ_GAP", true));   // which names it has is not known: a later one tells
            return out;
        }
        out.addAll(data(edge, device, s, payload, ddata));
        return out;
    }

    private static boolean undecided(EdgeState s, String device, SparkplugBPayload payload) {
        return s.ahead.getOrDefault(device, new ArrayDeque<>()).stream().anyMatch(b -> order(s, payload, b) == UNDECIDED);
    }

    /**
     * Whether a certificate that came in answer is most likely of the session after this DATA: it was made later, though its seq
     * is earlier. The clock may also have been set back in between, but then a later certificate or birth tells.
     */
    private static boolean ofNextSession(EdgeState s, SparkplugBPayload data, SparkplugBPayload certificate) {
        return !s.clockChanged && order(s, data, certificate) == CLOCK_SET_BACK && certificate.getTimestamp().getTime() - data.getTimestamp().getTime() < CLOCK_CHANGE_MILLIS;
    }

    private static boolean unknownAlias(EdgeState s, String device, SparkplugBPayload payload) {
        return payload.getMetrics().stream().anyMatch(m -> (m.getName() == null || m.getName().isEmpty()) && m.getAlias() != null && !s.aliases.containsKey(device + "#" + m.getAlias()));
    }

    private static boolean byAlias(SparkplugBPayload payload) {
        return payload.getMetrics().stream().anyMatch(m -> m.getName() == null || m.getName().isEmpty());
    }

    /** A value that its name made LIVE since the gap may be older than the DDATA that cannot be read yet. */
    private List<Publication> waitedTooLong(EdgeState s) {
        List<Publication> out = new ArrayList<>();
        s.waiting.forEach((device, waiting) -> {
            if (clock.getAsLong() - waiting.getFirst().arrivedAt() >= windowMillis) out.addAll(stale(s, device, "SEQ_GAP", true));
        });
        return out;
    }

    /** The certificate of a device came: its DDATA that waited since a gap are read with the names it confirms or changes. */
    private List<Publication> named(String edge, EdgeState s, String device) {
        List<Publication> out = new ArrayList<>();
        SparkplugBPayload last = s.lastData.get(device);
        if (last != null && s.online && !s.awaitingCertificate && !s.waiting.containsKey(device)) {
            out.addAll(renamed(edge, s, device, last));
            if (undecided(s, device, last)) out.addAll(stale(s, device, "SEQ_GAP", true));   // it may have been read with other names
        }
        if (s.births.containsKey(device) || s.ahead.containsKey(device)) s.askedAgain.remove(device);   // else the answer does not name it, and another one would not
        if (s.unnamed.remove(device)) s.sure.put(device, s.named.get(device));
        s.confirming.remove(device);
        Deque<Pending> waiting = s.waiting.remove(device);
        SparkplugBPayload certificate = s.named.get(device), birth = s.births.get(device);
        if (waiting != null && certificate != null && !same(certificate, birth)) {   // of those before it a DBIRTH that was lost too may have changed the names
            if (waiting.removeIf(w -> order(s, w.payload(), certificate) < 0 || ofNextSession(s, w.payload(), certificate))) out.addAll(stale(s, device, "SEQ_GAP", true));   // they replaced what a name made LIVE since the gap
        }
        if (waiting != null) for (Pending w : waiting) out.addAll(data(edge, device, w.payload(), true));
        return out;
    }

    /** Takes the names of the births sent before this DATA, and withdraws what may have been read with others. */
    private List<Publication> renamed(String edge, EdgeState s, String device, SparkplugBPayload payload) {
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
        return out;
    }

    private List<Publication> data(String edge, String device, EdgeState s, SparkplugBPayload payload, boolean ddata) {
        if (s.deadDevices.contains(device)) {   // device after DDEATH, not born again
            SparkplugBPayload death = s.lastLive.get(device);
            if (death == null && s.deaths.containsKey(device)) death = s.deaths.get(device).payload();   // a recovery came in between
            if (ddata && death != null && death.getSeq() != null && (orOfBefore(s, death) || justBefore(s, death)) && payload.getTimestamp() != null
                    && payload.getTimestamp().getTime() - generationTime(s) > STAMP_MILLIS) {   // it goes on: that DDEATH was of the session before
                s.deadDevices.remove(device);
                s.lastLive.remove(device);
                s.deaths.remove(device);
                s.unnamed.add(device);
                certificateRequests.add(edge);
            }
            if (ddata && s.deadDevices.contains(device) && judge(edge).bornSince(device, death, new Date(generationTime(s))) && !sentBefore(payload, new Date(generationTime(s)))) {
                s.deadDevices.remove(device);   // its DBIRTH came, only not in a place where it could be applied
                s.lastLive.remove(device);      // else its certificate says nothing new
                s.uncertified.remove(device);
                s.births.remove(device);
                s.unnamed.add(device);
                certificateRequests.add(edge);
            }
            if (ddata) judge(edge).unread(payload);
            return dataWithoutBirth(edge, s);
        }
        SparkplugBPayload namedBy = s.births.get(device);   // a birth names nothing that was sent before it, and its values are newer
        if (ddata && namedBy != null && !s.clockChanged && judge(edge).before(payload, namedBy)) {
            // One that came after the birth may also be newer, with the clock set back by less than messages may be late: a later one tells.
            return judge(edge).cameAfter(payload, namedBy) ? stale(s, device, "BRIDGE_RESTART", true) : List.of();
        }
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
        judge(edge).died(payload);
        Long deathBdSeq = null;
        for (Metric m : payload.getMetrics()) {
            if ("bdSeq".equals(m.getName()) && m.getValue() instanceof Number) deathBdSeq = ((Number) m.getValue()).longValue();
        }
        if (s.clockChanged || s.awaitingCertificate) {   // they may as well be of the session that ends here
            s.arrived.replaceAll(w -> new Pending(LOST, w.device(), w.payload(), w.arrivedAt()));   // not published, but not forgotten
        }
        boolean known = deathBdSeq == null || deathBdSeq.equals(s.bdSeq) || s.bdSeq == null && !s.awaitingCertificate;
        // of another session: a late Will of an earlier one, or of one whose certificate the bridge still waits for
        if (!known && (s.awaitingCertificate || s.acceptCertificates || s.unsettled) && s.heldNdeaths.size() < 256) s.heldNdeaths.add(deathBdSeq);
        if (!known || !s.online && !s.awaitingCertificate) return List.of();
        return died(edge, s);
    }

    private List<Publication> died(String edge, EdgeState s) {
        s.online = false;
        s.endedAt = clock.getAsLong();
        s.confirmed = true;
        s.diedWaiting = s.awaitingCertificate;         // the session known before a reconnect may have ended long ago:
        s.acceptCertificates = s.awaitingCertificate;  // the certificate of a newer one is still wanted
        s.awaitingCertificate = false;
        endRecovery(s);
        s.pending.clear();   // messages still waiting for a gap belong to the session that just ended
        s.early.clear();
        s.knowNames();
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

            s.value(topic, new Value(device, n, payload));
            s.candidates.remove(topic);   // confirmed in this generation
            s.vanished.remove(topic);     // back before it was cleared
            out.add(Publication.retained(topic, write(n)));
        }
        if (!quarantined && payload.getMetrics().stream().anyMatch(JsonBridgeCore::unreadable)) {
            s.malformedMessages++;
            s.countersChanged = true;
            for (String topic : List.copyOf(s.values.keySet())) {   // any of the others may be the one it was
                Value v = s.values.get(topic);
                if (!device.equals(v.device()) || v.from() == payload) continue;
                out.addAll(staleOne(s, topic, "MISSING_METADATA"));
                s.doubtful.remove(topic);   // else the one before comes back
            }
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
        s.suspended.values().removeIf(v -> onlyDevice == null || onlyDevice.equals(v.device()));   // not current any more, whatever comes next
        s.doubtful.values().removeIf(d -> onlyDevice == null || onlyDevice.equals(d.value().device()));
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
            e.setValue(new Value(e.getValue().device(), ordered, e.getValue().from()));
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
        n.put("ready", s.online && s.confirmed && !s.awaitingCertificate && !s.awaitingData && !s.blocked && !s.unsettled);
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

    /** {@code from}: the message that carried it; null when it was read back from the broker. */
    private record Value(String device, ObjectNode message, SparkplugBPayload from) { }

    /** A value that went STALE because of these messages, and as what it is shown meanwhile. */
    private record Doubt(Value value, Value shown, List<SessionJudge.Receipt> against) { }

    /** {@code another}: it is of another session than the one that is followed. */
    private record Pending(String type, String device, SparkplugBPayload payload, long arrivedAt, boolean another) {
        Pending(String type, String device, SparkplugBPayload payload, long arrivedAt) {
            this(type, device, payload, arrivedAt, false);
        }

        Pending another(boolean is) {
            return new Pending(type, device, payload, arrivedAt, is);
        }
    }

    /** Both sent since the NBIRTH of this session: stamped together, their seq tells. */
    private static boolean afterDeath(EdgeState s, SparkplugBPayload birth, SparkplugBPayload death) {
        if (birth.getTimestamp() == null || death.getTimestamp() == null) return after(birth, death);
        return since(s, birth) && since(s, death) && closeBy(birth, death) ? ahead(birth, death) : after(birth, death);
    }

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
        final Map<String, Doubt> doubtful = new LinkedHashMap<>();
        boolean allProven;                      // nothing was against any value: only what comes can change that
        final Map<String, java.util.Set<String>> topics = new HashMap<>();   // of the values, by device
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
        Date boundary;                          // time of this session's NBIRTH; null once its clock was set back
        int behindRun, behindNext;              // consecutive messages behind the expected seq, and the next of them
        long behindSince;
        int replacedSeq = -1;                   // next seq of the session followed live until a certificate ended it
        Map<String, SparkplugBPayload> replacedNames = Map.of();   // the DBIRTH certificates that came before it
        long replacedAt;                        // when that certificate came
        final Map<String, SparkplugBPayload> named = new HashMap<>();   // device -> its newest DBIRTH certificate, also one that was not taken
        final Map<String, SparkplugBPayload> lastData = new HashMap<>();   // device -> its DATA applied last
        SessionJudge judge;
        final Set<String> askedFor = new HashSet<>();   // devices whose names this session never had, and whose certificate was asked for
        final Set<String> askedAgain = new HashSet<>();   // of those: the ones whose certificate was asked for once more
        final Map<String, Long> waitsSince = new HashMap<>();   // devices whose DDATA wait for their names, and since when
        final Set<String> unnamed = new HashSet<>();   // devices whose names a lost DBIRTH may have changed, until their certificate comes again
        final Map<Integer, SparkplugBPayload> waited = new HashMap<>();      // seq of the messages that came before the session was known
        final Map<String, SparkplugBPayload> sure = new HashMap<>();         // the certificate that was confirmed last
        final Map<String, SparkplugBPayload> confirming = new HashMap<>();   // of those, the certificate that came last since the gap
        final Map<String, Deque<Pending>> waiting = new HashMap<>();   // their DDATA since then
        boolean unbroken;                       // every message since the NBIRTH was applied
        boolean unsettled;                      // its NBIRTH is older than the last certificate: late, or the clock was set back; the next certificate decides
        String unsettledFrom;                   // the generation that was followed before
        boolean tickFailed;                     // the timer could not go on with this edge the last time
        boolean gapDeclared;                    // a message of this session was lost
        SparkplugBPayload followedTo;           // the last message of this session applied before the current wait
        boolean bornNow;                        // its live NBIRTH came on this connection
        boolean bornLive;                       // its live NBIRTH came, not only the certificate
        Date announced;                         // time of a newer session's NBIRTH, known from its certificate before the live one came
        Date announcedFirst;                    // of the first such session, when more than one was announced
        long announcedAt;                       // when that certificate came
        Date next;                              // time of a message of the next session, known from its seq before the NBIRTH came
        long nextAt;                            // when it came
        final Map<String, Pending> contested = new LinkedHashMap<>();   // by device: a DBIRTH with the seq of an applied message, while it may be of the next session
        boolean clockChanged;                   // messages of this session older than its NBIRTH were seen
        final List<Pending> early = new ArrayList<>();   // such messages, while it is not known whether they are of this session
        long earlySince;                        // when the first of them came
        final Map<String, Value> suspended = new LinkedHashMap<>();   // values withdrawn because of them, as they were
        final java.util.LinkedList<Pending> arrived = new java.util.LinkedList<>();   // the last messages that were not applied: they may have overtaken an NBIRTH
        SparkplugBPayload olderNbirth;          // a certificate NBIRTH older than the known session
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
        final Map<String, java.util.LinkedList<Pending>> unapplied = new HashMap<>();   // by device: messages that came and are not applied
        final Map<SparkplugBPayload, String> deviceOf = new java.util.IdentityHashMap<>();   // of those in recent
        SparkplugBPayload lastApplied;          // the last one applied in seq order
        long lastAppliedAt;                     // when it was
        final Deque<SparkplugBPayload> recent = new ArrayDeque<>();          // the last ones applied since expectedSeq was taken, with a seq
        final List<Pending> foreseen = new ArrayList<>();   // applied to a session known from its certificate, before an earlier NBIRTH came
        int seqKnown = -1;                      // the last expectedSeq that was known
        boolean cut;                            // the connection was lost since the last message was applied: the session may have gone on
        boolean cutBefore;                      // the same for the session before
        boolean unproven;                       // a gap was declared, and nothing that is surely of this session came since
        final Deque<Integer> missed = new ArrayDeque<>();   // the last seqs that were given up
        java.util.Set<Integer> missedBefore = java.util.Set.of();   // those of the session before
        int seqBefore = NO_SEQ;                 // the seq the session before would have gone on with; -1: not known
        long endedAt = Long.MIN_VALUE;          // when the last NDEATH came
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
        long malformedMessages;                 // DDATA that breaks W22 of Q-wire v2, or a message with an unreadable metric
        long statusAt = Long.MIN_VALUE;         // bridge clock of the last _status; MIN_VALUE before the first
        boolean statusPending;                  // a counter changed since then and waits for STATUS_INTERVAL_MILLIS



        /** Those of another session than the one that ends now may be of the one that starts. */
        void nextSession(Map<String, java.util.LinkedList<Pending>> all) {
            all.values().forEach(list -> list.replaceAll(w -> w.another(false)));
            if (all != unapplied) unapplied.putAll(all);
        }

        void value(String topic, Value value) {
            values.put(topic, value);
            topics.computeIfAbsent(value.device(), k -> new java.util.LinkedHashSet<>()).add(topic);
        }

        void forget(String topic) {
            Value was = values.remove(topic);
            if (was != null) topics.computeIfPresent(was.device(), (k, all) -> all.remove(topic) && all.isEmpty() ? null : all);
        }

        boolean hasApplied(String device, SparkplugBPayload message) {
            return recent.stream().anyMatch(m -> same(m, message) && device.equals(deviceOf.get(m)));
        }

        void unapplied(Pending message, int most) {
            java.util.LinkedList<Pending> all = unapplied.computeIfAbsent(message.device(), k -> new java.util.LinkedList<>());
            all.addLast(message);
            if (all.size() > most) all.remove(all.stream().min(java.util.Comparator.comparing(w -> w.payload().getTimestamp())).get());   // the later ones say more
        }

        /** Notes a seq that was given up: its message may still come, also after the next NBIRTH. */
        void missed(int seq, int most) {
            missed.addLast(seq);
            if (missed.size() > most) missed.removeFirst();
        }

        /** Notes a message until it is applied: the last few that were not are kept. */
        void arrived(Pending message, int most) {
            arrived.addLast(message);
            if (arrived.size() > most) arrived.removeFirst();
        }

        /** Ends the wait for certificates after a gap without what waited for them. */
        void applied(SparkplugBPayload payload, String device) {
            recent.addLast(payload);
            deviceOf.put(payload, device);
            if (recent.size() > DEFAULT_WINDOW_MESSAGES) recent.removeFirst();
            deviceOf.keySet().retainAll(recent);
            lastApplied = payload;
            cut = false;
        }

        int seqToCome() { return generation == null ? NO_SEQ : expectedSeq >= 0 ? expectedSeq : seqKnown; }

        void knowNames() {
            unnamed.clear();
            confirming.clear();
            waiting.clear();
        }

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
            replacedSeq = -1;
            announced = null;
            next = null;
            contested.clear();
            early.clear();
            suspended.clear();
            behindRun = 0;
            waited.clear();
            sure.clear();
            knowNames();
            unsettled = false;
            unbroken = false;
            lastData.clear();
            replacedNames = Map.of();
            olderNbirth = null;
            insteadOf = null;
            asked = false;
            askedOrder = false;
            passedOver.clear();
            certified = false;
            beforeSince = -1;
            lastSeen = null;
            if (lastApplied != null) followedTo = lastApplied;
            lastApplied = null;
            diedWaiting = false;
        }
    }
}
