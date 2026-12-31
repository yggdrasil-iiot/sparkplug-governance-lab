package yggdrasil.sparkplug;

import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.tahu.message.SparkplugBPayloadDecoder;
import org.eclipse.tahu.message.model.SparkplugBPayload;

import yggdrasil.sparkplug.uns.EdgeProfile;
import yggdrasil.sparkplug.uns.JsonBridgeCore;
import yggdrasil.sparkplug.uns.Publication;

/**
 * Sparkplug (protobuf) to plain-JSON UNS bridge (ADR-0004).
 * Subscribes to spBv1.0/{group}/#, decodes, and publishes the messages that {@link JsonBridgeCore} returns:
 * retained QoS 1 JSON under uns/v1/{group}/{edge}/{device|_node}/{metricPath} plus a per-edge _status topic
 * (docs/uns-json-bridge-contract.md). All contract logic lives in the pure core; this class only wires MQTT.
 * The publish client carries a retained Will on uns/v1/_bridge/{bridgeId} so consumers can tell when the
 * bridge is gone and its retained LIVE values are no longer maintained.
 * A timer calls {@link JsonBridgeCore#tick()} so a seq gap is declared even when the edge goes quiet, and
 * subscribes again to the certificate filters the core asks for after a suspected seq reset.
 * On start the bridge reads its own retained output under uns/v1/{group}/#, republishes it STALE
 * (BRIDGE_RESTART), then subscribes to the aware certificates before the live topics (contract §5).
 * {@link MqttLink} opens a lost connection again; a new input connection is handled like a restart.
 * While the publish connection is lost, output waits in memory up to {@link #MAX_BACKLOG} messages; then the input
 * connection is given up as well, until what waits is out.
 * Never publishes NCMD or STATE.
 */
public class SparkplugToJsonBridge {

    /** Retained output is read until no message has arrived for this long (or {@link #RESTORE_MAX_MILLIS}). */
    static final long RESTORE_QUIET_MILLIS = 300;
    static final long RESTORE_MAX_MILLIS = 3000;
    /** At start, a connection lost while the retained output is read is tried again this often before connect() fails. */
    static final int START_ATTEMPTS = 5;

    /** So many messages may wait for the publish connection before the bridge stops taking input. */
    static final int MAX_BACKLOG = 100_000;

    int waitSeconds = MqttLink.WAIT_SECONDS;
    int maxBacklog = MAX_BACKLOG;

    private final String group;
    private final String bridgeId;
    private final JsonBridgeCore core;
    private final long windowMillis;   // the tick period follows the reorder window
    private MqttLink sub;   // subscribe-only client
    private MqttLink pub;   // publish-only client: publishing from the subscriber's callback thread through the same client deadlocks
    private final SparkplugBPayloadDecoder dec = new SparkplugBPayloadDecoder();
    private ScheduledExecutorService ticker;
    private volatile Map<String, String> restoring;   // non-null while the retained output is being read
    private volatile long lastRestoreArrival;
    private final Deque<Publication> backlog = new ArrayDeque<>();   // output not yet accepted by the pub client (guarded by core)
    private volatile boolean full;                                     // the backlog reached its limit and is not out yet: no input
    private boolean subscribed, followed;                              // to the live topics: now, and ever (link thread)
    private boolean restored;                                          // the retained output was read; no online:true before (guarded by core)
    private boolean announceOnline;                                    // publish online:true once the backlog is out (guarded by core)
    private int deferredLogged = -1;                                   // backlog size last reported, to log only changes
    private final Set<String> certificateRequests = new LinkedHashSet<>();   // not granted yet (guarded by core)
    private boolean closed;                                            // guarded by core

    public SparkplugToJsonBridge(String group) { this(group, "spb-json-bridge"); }

    public SparkplugToJsonBridge(String group, String bridgeId) {
        this(group, bridgeId, Map.of());
    }

    /** @param profiles input profile per edge ({@link EdgeProfile#load}); an edge not listed runs as generic */
    public SparkplugToJsonBridge(String group, String bridgeId, Map<String, EdgeProfile> profiles) {
        this(group, bridgeId, profiles, JsonBridgeCore.DEFAULT_RECOVERY_MILLIS);
    }

    /** @param recoveryMillis how long an edge may wait for its certificate NBIRTH before its recovery is reported overdue */
    public SparkplugToJsonBridge(String group, String bridgeId, Map<String, EdgeProfile> profiles, long recoveryMillis) {
        this(group, bridgeId, profiles, JsonBridgeCore.Settings.DEFAULTS.withRecoveryMillis(recoveryMillis));
    }

    /** @param settings reorder window, waits and the optional quarantine topic ({@link JsonBridgeCore.Settings}) */
    public SparkplugToJsonBridge(String group, String bridgeId, Map<String, EdgeProfile> profiles, JsonBridgeCore.Settings settings) {
        this.group = group;
        this.bridgeId = bridgeId;
        this.windowMillis = settings.windowMillis();
        this.core = new JsonBridgeCore(group, System::currentTimeMillis, settings, profiles);
    }

    public void connect(String broker) throws Exception {
        MqttConnectOptions will = new MqttConnectOptions();
        will.setWill(JsonBridgeCore.bridgeStatusTopic(bridgeId), utf8(JsonBridgeCore.bridgeStatusJson(false)), 1, true);
        MqttLink out = new MqttLink(broker, bridgeId + "-pub", will, waitSeconds, core, new MqttLink.Work() {
            @Override public void opened() { announce(); }
        });
        MqttLink in = new MqttLink(broker, bridgeId + "-sub", new MqttConnectOptions(), waitSeconds, core, new MqttLink.Work() {
            @Override public void opened() throws Exception { recover(); }
            @Override public void connected() throws Exception { follow(); }
            @Override public void lost() { if (restored) queue(core.disconnected()); }   // paho interrupts this thread: the timer sends it
            @Override public void arrived(String topic, MqttMessage m) { receive(topic, m); }
            @Override public boolean wanted() { return !full; }
        });
        synchronized (core) {
            pub = out;
            sub = in;
            if (closed) throw new IllegalStateException("closed");
        }
        try {
            out.start(1);
            in.start(START_ATTEMPTS);
        } catch (Exception e) {
            close();
            throw e;
        }
        synchronized (core) {
            if (closed) return;
            ticker = Executors.newSingleThreadScheduledExecutor(r -> { Thread t = new Thread(r, bridgeId + "-tick"); t.setDaemon(true); return t; });
            long period = Math.max(10, windowMillis / 5);
            ticker.scheduleAtFixedRate(this::tick, period, period, TimeUnit.MILLISECONDS);
        }
    }

    /**
     * A new input connection. The first time (contract §5, steps 1-2) the bridge's own retained output becomes STALE
     * before anything new; later, input was missed, which is handled like a restart from memory.
     */
    private void recover() throws Exception {
        subscribed = false;
        boolean first;
        synchronized (core) { first = !restored; }
        Map<String, String> retained = first ? readRetained() : Map.of();
        synchronized (core) {
            publish(first ? core.restore(retained) : core.reconnected());
            restored = true;
        }
        if (first) announce();
        System.out.println("[BRIDGE] " + (first ? "restored " + retained.size() + " retained topics" : "reconnected: values STALE (BRIDGE_RESTART)"));
    }

    /**
     * Steps 3-4: certificates first, then the live topics. Clean session: the broker resends the certificates each time.
     * Refused live topics are asked for again every second, except at start: then {@link #connect} fails.
     */
    private void follow() throws Exception {
        if (!subscribed) {
            String[] filters = {core.certificateFilter(), "spBv1.0/" + group + "/#"};
            boolean[] granted = sub.subscribe(filters);
            if (!granted[1]) {
                if (!followed) throw new IllegalStateException("the broker refused " + filters[1]);
                System.out.println("[BRIDGE] the broker refused " + filters[1] + " (trying again)");
                return;
            }
            if (granted[0]) synchronized (core) { certificateRequests.clear(); }   // it brings them all
            else System.out.println("[BRIDGE] the broker refused " + filters[0] + ": recovery needs live births");
            subscribed = followed = true;
            System.out.println("[BRIDGE] subscribed " + filters[0] + " and " + filters[1] + " -> " + JsonBridgeCore.ROOT + group + "/...");
        }
        requestCertificates();
    }

    private Map<String, String> readRetained() throws Exception {
        String own = JsonBridgeCore.ROOT + group + "/#";
        Map<String, String> retained = Collections.synchronizedMap(new LinkedHashMap<>());
        long started = System.currentTimeMillis();
        lastRestoreArrival = started;
        restoring = retained;
        try {
            if (!sub.subscribe(own)[0]) throw new IllegalStateException("the broker refused " + own);
            while (System.currentTimeMillis() - lastRestoreArrival < RESTORE_QUIET_MILLIS
                    && System.currentTimeMillis() - started < RESTORE_MAX_MILLIS) Thread.sleep(20);
            sub.unsubscribe(own);   // fails when the connection was lost meanwhile: what was read may be incomplete
        } finally {
            restoring = null;
        }
        synchronized (retained) { return new LinkedHashMap<>(retained); }
    }

    /** The publish connection is new (its Will has marked the bridge offline): send the backlog, then online:true. */
    private void announce() {
        synchronized (core) {
            if (closed || !restored) return;   // not started: recover() announces it
            announceOnline = true;
            flush();
        }
    }

    /** Asks for the certificates of a suspected seq reset, again until the broker grants it: it then resends them. */
    private void requestCertificates() throws Exception {
        List<String> filters;
        synchronized (core) {
            certificateRequests.addAll(core.drainCertificateRequests());
            filters = List.copyOf(certificateRequests);
        }
        for (String filter : filters) {
            if (!sub.subscribe(filter)[0]) continue;
            synchronized (core) { certificateRequests.remove(filter); }
            System.out.println("[BRIDGE] suspected seq reset: requested " + filter);
        }
    }

    /** Graceful stop: marks the bridge offline (the Will covers a crash). */
    public void close() {
        synchronized (core) {
            if (closed) return;
            closed = true;
            if (ticker != null) ticker.shutdownNow();
        }
        if (sub != null) sub.close();
        if (pub != null) {
            try {
                synchronized (core) {   // after a tick that still runs
                    pub.publish(JsonBridgeCore.bridgeStatusTopic(bridgeId), utf8(JsonBridgeCore.bridgeStatusJson(false)), 1, true);
                }
            } catch (MqttException e) {
                // not connected: the Will has said it
            }
            pub.close();
        }
    }

    private void receive(String topic, MqttMessage m) {
        if (topic.startsWith(JsonBridgeCore.ROOT)) {
            Map<String, String> r = restoring;
            if (r != null && m.isRetained()) {
                r.put(topic, new String(m.getPayload(), StandardCharsets.UTF_8));
                lastRestoreArrival = System.currentTimeMillis();
            }
            return;
        }
        if (topic.contains("/NCMD/") || topic.contains("/DCMD/") || topic.contains("/STATE/")) return;
        SparkplugBPayload payload;
        try {
            payload = dec.buildFromByteArray(m.getPayload(), null);
        } catch (Exception e) {
            System.out.println("[BRIDGE] decode failed " + topic + ": " + e.getMessage());
            if (!topic.startsWith(JsonBridgeCore.CERTIFICATES)) publish(core.failed(topic));   // it may have replaced any value
            return;
        }
        List<Publication> out;
        try {
            out = core.onMessage(topic, payload);
        } catch (RuntimeException e) {   // thrown on, it would end the connection, and a retained certificate would end the next one too
            System.out.println("[BRIDGE] not handled " + topic + ": " + e);
            out = core.failed(topic);
        }
        publish(out);
    }

    private void tick() {
        try {
            synchronized (core) { publish(core.tick()); }   // also retries a backlog left by a failed publish
        } catch (Exception e) {
            System.out.println("[BRIDGE] tick failed: " + e.getMessage());
        }
    }

    /** Called under the core's lock, so output of the timer and of the callback never interleaves. */
    private void publish(List<Publication> outs) {
        queue(outs);
        flush();
        if (full || backlog.size() < maxBacklog) return;
        full = true;
        System.out.println("[BRIDGE] " + backlog.size() + " messages wait for the publish connection: input stopped until they are out");
        sub.drop();   // its values go STALE in the backlog, and the certificates bring the sessions back
    }

    /**
     * A STALE overtakes the LIVE values of its topic that still wait: sent late, they would show a value that is known
     * not to be current.
     */
    private void queue(List<Publication> outs) {
        Map<String, Integer> stale = new HashMap<>();   // topic -> its last STALE in outs
        for (int i = 0; i < outs.size(); i++) if (outs.get(i).json().contains(STALE)) stale.put(outs.get(i).topic(), i);
        if (!stale.isEmpty()) backlog.removeIf(p -> p.retained() && stale.containsKey(p.topic()));
        for (int i = 0; i < outs.size(); i++) {
            Publication out = outs.get(i);
            if (!out.retained() || i >= stale.getOrDefault(out.topic(), 0)) backlog.addLast(out);
        }
    }

    /** Sends the backlog in order via the separate pub client; stops at the first failure and keeps the rest. */
    private void flush() {
        if (closed) return;   // close() has said, or is about to say, online:false
        try {
            while (!backlog.isEmpty()) {
                Publication out = backlog.peekFirst();
                pub.publish(out.topic(), utf8(out.json()), out.qos(), out.retained());
                backlog.removeFirst();
                System.out.println("[BRIDGE] >> " + out.topic() + " = " + out.json());
            }
            deferredLogged = -1;
            full = false;
            if (announceOnline) {
                pub.publish(JsonBridgeCore.bridgeStatusTopic(bridgeId), utf8(JsonBridgeCore.bridgeStatusJson(true)), 1, true);
                announceOnline = false;
            }
        } catch (MqttException e) {
            if (backlog.size() != deferredLogged) System.out.println("[BRIDGE] publish deferred (" + backlog.size() + " waiting): " + e.getMessage());
            deferredLogged = backlog.size();
        }
    }

    private static final String STALE = "\"state\":\"STALE\"";   // in a string value the quotes would be escaped

    private static byte[] utf8(String s) { return s.getBytes(StandardCharsets.UTF_8); }
}
