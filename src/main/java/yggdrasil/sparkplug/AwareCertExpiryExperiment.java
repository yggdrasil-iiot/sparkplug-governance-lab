package yggdrasil.sparkplug;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.eclipse.tahu.message.model.MetricDataType;

/**
 * Aware-certificate expiry experiment (follow-up to {@link AwareCertLifecycleExperiment}, ADR-0002 §3.3).
 *
 * Run against an aware broker whose extension config sets a short certificate expiry, e.g.
 * {@code sparkplug.systopic.msgExpiry=10} in hivemq-sparkplug-aware-extension/conf/config.properties
 * (the shipped default is 4294967296 s). The edge stays connected throughout:
 *   X1 NBIRTH + DBIRTH, then a fresh late subscriber every 2 s for -Dwindow seconds (default 16)
 *   X2 NDATA + DDATA (no rebirth), then a late subscriber
 *   X3 rebirth: NBIRTH + DBIRTH again (same bdSeq), then a late subscriber
 *
 * Broker URL: -Dbroker=tcp://host:port (default tcp://localhost:1883).
 */
public class AwareCertExpiryExperiment {

    static final String BROKER = System.getProperty("broker", "tcp://localhost:1883");
    static final int WINDOW_S = Integer.getInteger("window", 16);
    static final String GROUP = "Yggdrasil";
    static final String EDGE = "ExpiryEdge";

    public static void main(String[] args) throws Exception {
        System.out.println("broker=" + BROKER);
        MqttClient edge = new MqttClient(BROKER, "edge-" + GROUP + "-" + EDGE, new MemoryPersistence());
        MqttConnectOptions o = new MqttConnectOptions();
        o.setCleanSession(true);
        o.setWill(topic("NDEATH"), AwareCertLifecycleExperiment.encode(
                AwareCertLifecycleExperiment.payload(null, "bdSeq", MetricDataType.Int64, 0L)), 1, false);
        edge.connect(o);

        System.out.println("== X1: NBIRTH + DBIRTH, edge stays connected; late subscribers every 2 s");
        long born = System.nanoTime();
        birth(edge, "def-v1");
        for (int s = 2; s <= WINDOW_S; s += 2) {
            sleepUntil(born, s * 1000L);
            lateSubscriber("X1@" + s + "s", born, edge);
        }

        System.out.println("== X2: NDATA + DDATA without rebirth");
        edge.publish(topic("NDATA"), AwareCertLifecycleExperiment.encode(
                AwareCertLifecycleExperiment.payload(1L, "Load", MetricDataType.Double, 0.5)), 1, false);
        edge.publish(topic("DDATA") + "/D1", AwareCertLifecycleExperiment.encode(
                AwareCertLifecycleExperiment.payload(2L, "Temp", MetricDataType.Double, 21.0)), 1, false);
        Thread.sleep(1000);
        lateSubscriber("X2", born, edge);

        System.out.println("== X3: rebirth NBIRTH + DBIRTH (same bdSeq 0)");
        long reborn = System.nanoTime();
        birth(edge, "def-v1");
        Thread.sleep(1000);
        lateSubscriber("X3", reborn, edge);

        edge.disconnect();
        edge.close();
        System.out.println("=== AWARE CERT EXPIRY EXPERIMENT DONE ===");
        System.exit(0);
    }

    static String topic(String type) {
        return "spBv1.0/" + GROUP + "/" + type + "/" + EDGE;
    }

    static void birth(MqttClient c, String definition) throws Exception {
        c.publish(topic("NBIRTH"), AwareCertLifecycleExperiment.encode(AwareCertLifecycleExperiment.payload(0L,
                "governed_definition", MetricDataType.String, definition,
                "bdSeq", MetricDataType.Int64, 0L,
                "Node Control/Rebirth", MetricDataType.Boolean, false)), 1, false);
        c.publish(topic("DBIRTH") + "/D1", AwareCertLifecycleExperiment.encode(
                AwareCertLifecycleExperiment.payload(1L, "Temp", MetricDataType.Double, 20.5)), 1, false);
    }

    static void sleepUntil(long origin, long offsetMs) throws InterruptedException {
        long wait = offsetMs - (System.nanoTime() - origin) / 1_000_000;
        if (wait > 0) {
            Thread.sleep(wait);
        }
    }

    /** A fresh clean-session subscriber to this edge's certificates; prints what arrives within 1 s. */
    static void lateSubscriber(String label, long origin, MqttClient edge) throws Exception {
        List<String> received = Collections.synchronizedList(new ArrayList<>());
        MqttClient s = new MqttClient(BROKER, "late-expiry", new MemoryPersistence());
        s.setCallback(new MqttCallback() {
            public void connectionLost(Throwable cause) { }
            public void deliveryComplete(IMqttDeliveryToken token) { }
            public void messageArrived(String t, MqttMessage m) {
                received.add(t.substring(t.indexOf("/spBv1.0/") + 1));
            }
        });
        MqttConnectOptions o = new MqttConnectOptions();
        o.setCleanSession(true);
        s.connect(o);
        long at = (System.nanoTime() - origin) / 1_000_000;
        s.subscribe("$sparkplug/certificates/spBv1.0/" + GROUP + "/+/" + EDGE + "/#", 1);
        Thread.sleep(1000);
        System.out.println("  [" + label + "] subscribedAtMs=" + at + " edgeConnected=" + edge.isConnected()
                + " received=" + received.size() + " " + received);
        s.disconnect();
        s.close();
    }
}
