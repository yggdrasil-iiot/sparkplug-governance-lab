package yggdrasil.sparkplug;

import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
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
 * A lost connection on either client is handled the same way after the automatic reconnect.
 * Never publishes NCMD or STATE.
 */
public class SparkplugToJsonBridge implements MqttCallbackExtended {

    /** Retained output is read until no message has arrived for this long (or {@link #RESTORE_MAX_MILLIS}). */
    static final long RESTORE_QUIET_MILLIS = 300;
    static final long RESTORE_MAX_MILLIS = 3000;
    /** paho runs a receiver, a sender and a callback task per client on this pool for as long as it is connected. */
    static final int MQTT_THREADS = 16;

    private final String group;
    private final String bridgeId;
    private final JsonBridgeCore core;
    private final long windowMillis;   // the tick period follows the reorder window
    private MqttClient sub;   // subscribe-only client
    private MqttClient pub;   // publish-only client — publishing from the subscriber's callback thread causes deadlock (same trap as rebirth/flush)
    private final SparkplugBPayloadDecoder dec = new SparkplugBPayloadDecoder();
    private ScheduledExecutorService ticker;
    private volatile Map<String, String> restoring;   // non-null while the retained output is being read
    private volatile long lastRestoreArrival;
    private final Deque<Publication> backlog = new ArrayDeque<>();   // output not yet accepted by the pub client (guarded by core)
    private boolean announceOnline;                                    // pub reconnected: publish online:true once the backlog is out
    private int deferredLogged = -1;                                   // backlog size last reported, to log only changes
    private ScheduledExecutorService mqttThreads;                      // paho's threads; daemon, so a reconnect leaves none behind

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
        String statusTopic = JsonBridgeCore.bridgeStatusTopic(bridgeId);
        ticker = Executors.newSingleThreadScheduledExecutor(r -> { Thread t = new Thread(r, bridgeId + "-tick"); t.setDaemon(true); return t; });
        mqttThreads = Executors.newScheduledThreadPool(MQTT_THREADS, r -> { Thread t = new Thread(r, bridgeId + "-mqtt"); t.setDaemon(true); return t; });
        MqttConnectOptions po = new MqttConnectOptions();
        po.setCleanSession(true);
        po.setAutomaticReconnect(true);
        po.setWill(statusTopic, utf8(JsonBridgeCore.bridgeStatusJson(false)), 1, true);
        pub = new MqttClient(broker, bridgeId + "-pub", new MemoryPersistence(), mqttThreads);
        pub.setCallback(new MqttCallbackExtended() {
            @Override public void connectComplete(boolean reconnect, String uri) { if (reconnect) ticker.execute(SparkplugToJsonBridge.this::republish); }
            @Override public void connectionLost(Throwable cause) { System.out.println("[BRIDGE] pub connection lost: " + cause.getMessage()); }
            @Override public void messageArrived(String topic, MqttMessage m) { }
            @Override public void deliveryComplete(IMqttDeliveryToken token) { }
        });
        pub.connect(po);

        MqttConnectOptions so = new MqttConnectOptions();
        so.setCleanSession(true);
        so.setAutomaticReconnect(true);
        sub = new MqttClient(broker, bridgeId + "-sub", new MemoryPersistence(), mqttThreads);
        sub.setCallback(this);
        sub.connect(so);

        // restart, steps 1-2: the bridge's own retained output becomes STALE (BRIDGE_RESTART) before anything new
        String own = JsonBridgeCore.ROOT + group + "/#";
        restoring = new LinkedHashMap<>();
        lastRestoreArrival = System.currentTimeMillis();
        long started = lastRestoreArrival;
        sub.subscribe(own, 1);
        while (System.currentTimeMillis() - lastRestoreArrival < RESTORE_QUIET_MILLIS
                && System.currentTimeMillis() - started < RESTORE_MAX_MILLIS) Thread.sleep(20);
        sub.unsubscribe(own);
        Map<String, String> retained = restoring;
        restoring = null;
        synchronized (core) {
            publish(core.restore(retained));
            announceOnline = true;
            flush();
        }

        // steps 3-4: certificates first, then the live topics; the seq baseline comes from the first live DATA
        subscribeSparkplug();
        long period = Math.max(10, windowMillis / 5);
        ticker.scheduleAtFixedRate(this::tick, period, period, TimeUnit.MILLISECONDS);
        System.out.println("[BRIDGE] restored " + retained.size() + " retained topics; subscribed " + core.certificateFilter()
                + " and spBv1.0/" + group + "/# -> " + JsonBridgeCore.ROOT + group + "/... (separate pub client)");
    }

    private void subscribeSparkplug() throws Exception {
        sub.subscribe(new String[] {core.certificateFilter(), "spBv1.0/" + group + "/#"}, new int[] {1, 1});
    }

    /**
     * After the subscriber reconnects, input was missed: handled like a restart (contract §5), on the ticker thread.
     * The STALE output goes to the backlog first, so it is not lost if the pub client is still reconnecting.
     */
    private void recover() {
        try {
            synchronized (core) { publish(core.reconnected()); }
            subscribeSparkplug();   // clean session: subscriptions are gone after a reconnect, and certificates are resent
            System.out.println("[BRIDGE] reconnected: values STALE (BRIDGE_RESTART), waiting for certificates");
        } catch (Exception e) {
            System.out.println("[BRIDGE] recovery failed: " + e.getMessage());
        }
    }

    /** After the pub client reconnects (its Will has marked the bridge offline): send the backlog, then online:true. */
    private void republish() {
        synchronized (core) {
            announceOnline = true;
            flush();
        }
    }

    /** Graceful stop: marks the bridge offline (the Will covers a crash). */
    public void close() throws Exception {
        if (ticker != null) ticker.shutdownNow();
        if (sub != null) { stop(sub); sub.close(); }
        if (pub != null) {
            if (pub.isConnected()) pub.publish(JsonBridgeCore.bridgeStatusTopic(bridgeId), utf8(JsonBridgeCore.bridgeStatusJson(false)), 1, true);
            stop(pub);
            pub.close();
        }
        if (mqttThreads != null) mqttThreads.shutdownNow();
    }

    /** Disconnects, or while an automatic reconnect is pending, stops it: its timer thread would keep the JVM alive. */
    private static void stop(MqttClient c) {
        try {
            c.disconnect();
        } catch (org.eclipse.paho.client.mqttv3.MqttException e) {
            // already disconnected; disconnect() has stopped the reconnect cycle before failing
        }
    }

    @Override public void connectionLost(Throwable cause) {
        System.out.println("[BRIDGE] connection lost: " + cause.getMessage() + " (reconnecting)");
    }

    @Override public void connectComplete(boolean reconnect, String uri) {
        if (reconnect) ticker.execute(this::recover);   // not on the callback thread: subscribing there deadlocks
    }

    @Override public void deliveryComplete(IMqttDeliveryToken token) { }

    @Override public void messageArrived(String topic, MqttMessage m) throws Exception {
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
            return;
        }
        synchronized (core) { publish(core.onMessage(topic, payload)); }
    }

    private void tick() {
        try {
            synchronized (core) { publish(core.tick()); }   // also retries a backlog left by a failed publish
            for (String filter : core.drainCertificateRequests()) {
                sub.subscribe(filter, 1);   // the broker resends the retained certificates
                System.out.println("[BRIDGE] suspected seq reset: requested " + filter);
            }
        } catch (Exception e) {
            System.out.println("[BRIDGE] tick failed: " + e.getMessage());
        }
    }

    /** Called under the core's lock, so output of the timer and of the callback never interleaves. */
    private void publish(List<Publication> outs) {
        backlog.addAll(outs);
        flush();
    }

    /** Sends the backlog in order via the separate pub client; stops at the first failure and keeps the rest. */
    private void flush() {
        try {
            while (!backlog.isEmpty()) {
                Publication out = backlog.peekFirst();
                pub.publish(out.topic(), utf8(out.json()), out.qos(), out.retained());
                backlog.removeFirst();
                System.out.println("[BRIDGE] >> " + out.topic() + " = " + out.json());
            }
            deferredLogged = -1;
            if (announceOnline) {
                pub.publish(JsonBridgeCore.bridgeStatusTopic(bridgeId), utf8(JsonBridgeCore.bridgeStatusJson(true)), 1, true);
                announceOnline = false;
            }
        } catch (org.eclipse.paho.client.mqttv3.MqttException e) {
            if (backlog.size() != deferredLogged) System.out.println("[BRIDGE] publish deferred (" + backlog.size() + " waiting): " + e.getMessage());
            deferredLogged = backlog.size();
        }
    }

    private static byte[] utf8(String s) { return s.getBytes(StandardCharsets.UTF_8); }
}
