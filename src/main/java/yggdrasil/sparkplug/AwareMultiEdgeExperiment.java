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
 * Aware-certificate experiment with several edges (follow-up to {@link AwareCertLifecycleExperiment}, ADR-0002 §3.2).
 *
 * Measures whether certificates of different edges stay apart on a Sparkplug-aware broker:
 *   M1 three edges with the same device id D1: Yggdrasil/E1, Yggdrasil/E2 and Yggdrasil2/E1 (same edge id, other group)
 *   M2 Yggdrasil/E1 sends a graceful NDEATH and disconnects
 *   M3 Yggdrasil/E2 loses its connection, the broker publishes its Will NDEATH
 *   M4 Yggdrasil/E2 starts a new session (bdSeq 1) with NBIRTH only
 *   M5 late subscribers with narrower filters (one group's NBIRTHs, every group's E1 DBIRTHs)
 *   M6 N edges (default 50, -Dedges=n) of group Scale each send NBIRTH and a graceful NDEATH; one late subscriber
 *
 * Requires a fresh aware broker: docker compose -f docker-compose.yml -f docker-compose.aware.yml up -d --force-recreate
 * Broker URL: -Dbroker=tcp://host:port (default tcp://localhost:1883).
 */
public class AwareMultiEdgeExperiment {

    static final String BROKER = System.getProperty("broker", "tcp://localhost:1883");
    static final int SCALE_EDGES = Integer.getInteger("edges", 50);
    static final String CERTS = "$sparkplug/certificates/";

    public static void main(String[] args) throws Exception {
        System.out.println("broker=" + BROKER);

        System.out.println("== M1: Yggdrasil/E1, Yggdrasil/E2, Yggdrasil2/E1, each NBIRTH + DBIRTH(D1)");
        MqttClient y1 = connectEdge("Yggdrasil", "E1", 0);
        MqttClient y2 = connectEdge("Yggdrasil", "E2", 0);
        MqttClient z1 = connectEdge("Yggdrasil2", "E1", 0);
        birth(y1, "Yggdrasil", "E1", 0, "y1-v1", 20.5, true);
        birth(y2, "Yggdrasil", "E2", 0, "y2-v1", 30.5, true);
        birth(z1, "Yggdrasil2", "E1", 0, "z1-v1", 40.5, true);
        Thread.sleep(1000);
        lateSubscriber("M1", true, CERTS + "#");

        System.out.println("== M2: Yggdrasil/E1 graceful NDEATH(bdSeq 0), then disconnect");
        y1.publish(topic("Yggdrasil", "NDEATH", "E1"), AwareCertLifecycleExperiment.encode(
                AwareCertLifecycleExperiment.payload(null, "bdSeq", MetricDataType.Int64, 0L)), 1, false);
        y1.disconnect();
        y1.close();
        Thread.sleep(1000);
        lateSubscriber("M2", true, CERTS + "#");

        System.out.println("== M3: Yggdrasil/E2 connection lost -> broker publishes Will NDEATH(bdSeq 0)");
        y2.disconnectForcibly(0, 100, false);
        y2.close();
        Thread.sleep(2000);
        lateSubscriber("M3", true, CERTS + "#");

        System.out.println("== M4: Yggdrasil/E2 new session bdSeq 1, NBIRTH(y2-v2) without DBIRTH");
        y2 = connectEdge("Yggdrasil", "E2", 1);
        birth(y2, "Yggdrasil", "E2", 1, "y2-v2", 0, false);
        Thread.sleep(1000);
        lateSubscriber("M4", true, CERTS + "#");

        System.out.println("== M5: narrower filters");
        lateSubscriber("M5a", true, CERTS + "spBv1.0/Yggdrasil/NBIRTH/+");
        lateSubscriber("M5b", true, CERTS + "spBv1.0/+/DBIRTH/E1/+");

        System.out.println("== M6: " + SCALE_EDGES + " edges of group Scale, each NBIRTH then graceful NDEATH");
        for (int i = 0; i < SCALE_EDGES; i++) {
            String edge = String.format("S%03d", i);
            MqttClient c = connectEdge("Scale", edge, 0);
            birth(c, "Scale", edge, 0, edge + "-v1", 0, false);
            c.publish(topic("Scale", "NDEATH", edge), AwareCertLifecycleExperiment.encode(
                    AwareCertLifecycleExperiment.payload(null, "bdSeq", MetricDataType.Int64, 0L)), 1, false);
            c.disconnect();
            c.close();
        }
        Thread.sleep(1000);
        lateSubscriber("M6", false, CERTS + "spBv1.0/Scale/#");

        y2.disconnect();
        y2.close();
        z1.disconnect();
        z1.close();
        System.out.println("=== AWARE MULTI-EDGE EXPERIMENT DONE ===");
        System.exit(0);
    }

    static String topic(String group, String type, String edge) {
        return "spBv1.0/" + group + "/" + type + "/" + edge;
    }

    static MqttClient connectEdge(String group, String edge, long bdSeq) throws Exception {
        MqttClient c = new MqttClient(BROKER, "edge-" + group + "-" + edge, new MemoryPersistence());
        MqttConnectOptions o = new MqttConnectOptions();
        o.setCleanSession(true);
        o.setWill(topic(group, "NDEATH", edge), AwareCertLifecycleExperiment.encode(
                AwareCertLifecycleExperiment.payload(null, "bdSeq", MetricDataType.Int64, bdSeq)), 1, false);
        c.connect(o);
        return c;
    }

    static void birth(MqttClient c, String group, String edge, long bdSeq, String definition,
                      double temp, boolean withDevice) throws Exception {
        c.publish(topic(group, "NBIRTH", edge), AwareCertLifecycleExperiment.encode(AwareCertLifecycleExperiment.payload(0L,
                "governed_definition", MetricDataType.String, definition,
                "bdSeq", MetricDataType.Int64, bdSeq,
                "Node Control/Rebirth", MetricDataType.Boolean, false)), 1, false);
        if (withDevice) {
            c.publish(topic(group, "DBIRTH", edge) + "/D1", AwareCertLifecycleExperiment.encode(
                    AwareCertLifecycleExperiment.payload(1L, "Temp", MetricDataType.Double, temp)), 1, false);
        }
    }

    /** A fresh clean-session subscriber; prints each message (verbose) or only the count and arrival times. */
    static void lateSubscriber(String label, boolean verbose, String filter) throws Exception {
        List<String> received = Collections.synchronizedList(new ArrayList<>());
        long[] last = {0};
        MqttClient s = new MqttClient(BROKER, "late-multi-" + label, new MemoryPersistence());
        s.setCallback(new MqttCallback() {
            public void connectionLost(Throwable cause) { }
            public void deliveryComplete(IMqttDeliveryToken token) { }
            public void messageArrived(String t, MqttMessage m) {
                received.add(t);
                last[0] = System.nanoTime();
                if (verbose) {
                    System.out.println("  [" + label + "] retained=" + m.isRetained() + " " + t + " "
                            + AwareCertLifecycleExperiment.describe(m.getPayload()));
                }
            }
        });
        MqttConnectOptions o = new MqttConnectOptions();
        o.setCleanSession(true);
        s.connect(o);
        long start = System.nanoTime();
        s.subscribe(filter, 1);
        Thread.sleep(2500);
        long distinct = received.stream().distinct().count();
        String lastMs = received.isEmpty() ? "-" : String.valueOf((last[0] - start) / 1_000_000);
        System.out.println("  [" + label + "] filter=" + filter + " received=" + received.size()
                + " distinctTopics=" + distinct + " lastArrivalMs=" + lastMs);
        s.disconnect();
        s.close();
    }
}
