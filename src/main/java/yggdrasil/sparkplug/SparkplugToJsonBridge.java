package yggdrasil.sparkplug;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.eclipse.tahu.message.SparkplugBPayloadDecoder;
import org.eclipse.tahu.message.model.SparkplugBPayload;

import yggdrasil.sparkplug.uns.JsonBridgeCore;
import yggdrasil.sparkplug.uns.Publication;

/**
 * Sparkplug (protobuf) to plain-JSON UNS bridge (ADR-0004).
 * Subscribes to spBv1.0/{group}/#, decodes, and publishes the messages that {@link JsonBridgeCore} returns:
 * retained QoS 1 JSON under uns/v1/{group}/{edge}/{device|_node}/{metricPath} plus a per-edge _status topic
 * (docs/uns-json-bridge-contract.md). All contract logic lives in the pure core; this class only wires MQTT.
 * The publish client carries a retained Will on uns/v1/_bridge/{bridgeId} so consumers can tell when the
 * bridge is gone and its retained LIVE values are no longer maintained.
 * A timer calls {@link JsonBridgeCore#tick()} so a seq gap is declared even when the edge goes quiet.
 * Never publishes NCMD or STATE. Recovery after a lost connection or a restart (aware certificates) is not
 * implemented yet: births seen before the bridge connected stay unknown until the edge sends a new one.
 */
public class SparkplugToJsonBridge implements MqttCallback {

    private final String group;
    private final String bridgeId;
    private final JsonBridgeCore core;
    private MqttClient sub;   // subscribe-only client
    private MqttClient pub;   // publish-only client — publishing from the subscriber's callback thread causes deadlock (same trap as rebirth/flush)
    private final SparkplugBPayloadDecoder dec = new SparkplugBPayloadDecoder();
    private ScheduledExecutorService ticker;

    public SparkplugToJsonBridge(String group) { this(group, "spb-json-bridge"); }

    public SparkplugToJsonBridge(String group, String bridgeId) {
        this.group = group;
        this.bridgeId = bridgeId;
        this.core = new JsonBridgeCore(group);
    }

    public void connect(String broker) throws Exception {
        String statusTopic = JsonBridgeCore.bridgeStatusTopic(bridgeId);
        MqttConnectOptions po = new MqttConnectOptions();
        po.setCleanSession(true);
        po.setWill(statusTopic, utf8(JsonBridgeCore.bridgeStatusJson(false)), 1, true);
        pub = new MqttClient(broker, bridgeId + "-pub", new MemoryPersistence());
        pub.connect(po);
        pub.publish(statusTopic, utf8(JsonBridgeCore.bridgeStatusJson(true)), 1, true);

        MqttConnectOptions so = new MqttConnectOptions();
        so.setCleanSession(true);
        sub = new MqttClient(broker, bridgeId + "-sub", new MemoryPersistence());
        sub.setCallback(this);
        sub.connect(so);
        sub.subscribe("spBv1.0/" + group + "/#", 1);
        ticker = Executors.newSingleThreadScheduledExecutor(r -> { Thread t = new Thread(r, bridgeId + "-tick"); t.setDaemon(true); return t; });
        long period = Math.max(10, JsonBridgeCore.DEFAULT_WINDOW_MILLIS / 5);
        ticker.scheduleAtFixedRate(this::tick, period, period, TimeUnit.MILLISECONDS);
        System.out.println("[BRIDGE] subscribed spBv1.0/" + group + "/# -> " + JsonBridgeCore.ROOT + group + "/... (separate pub client)");
    }

    /** Graceful stop: marks the bridge offline (the Will covers a crash). */
    public void close() throws Exception {
        if (ticker != null) ticker.shutdownNow();
        if (sub != null) { if (sub.isConnected()) sub.disconnect(); sub.close(); }
        if (pub != null) {
            if (pub.isConnected()) {
                pub.publish(JsonBridgeCore.bridgeStatusTopic(bridgeId), utf8(JsonBridgeCore.bridgeStatusJson(false)), 1, true);
                pub.disconnect();
            }
            pub.close();
        }
    }

    @Override public void connectionLost(Throwable cause) {
        System.out.println("[BRIDGE] connection lost: " + cause.getMessage() + " (restart recovery not implemented)");
    }

    @Override public void deliveryComplete(IMqttDeliveryToken token) { }

    @Override public void messageArrived(String topic, MqttMessage m) throws Exception {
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
            synchronized (core) { publish(core.tick()); }
        } catch (Exception e) {
            System.out.println("[BRIDGE] tick failed: " + e.getMessage());
        }
    }

    /** Called under the core's lock, so output of the timer and of the callback never interleaves. */
    private void publish(List<Publication> outs) throws Exception {
        for (Publication out : outs) {
            pub.publish(out.topic(), utf8(out.json()), out.qos(), out.retained());   // via the separate pub client
            System.out.println("[BRIDGE] >> " + out.topic() + " = " + out.json());
        }
    }

    private static byte[] utf8(String s) { return s.getBytes(StandardCharsets.UTF_8); }
}
