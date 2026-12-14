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
 * Aware-certificate broker restart experiment (follow-up to {@link AwareCertLifecycleExperiment}, ADR-0002 §3.4).
 *
 * Two modes, so that the broker can be restarted in between by the operator:
 *   seed  - an edge publishes NBIRTH + DBIRTH(D1) with the given definition, then drops its connection without
 *           NDEATH or DISCONNECT (the edge would normally reconnect and rebirth after a broker restart)
 *   check - a fresh clean-session subscriber prints the certificates it receives within 2.5 s
 * Usage: AwareCertRestartExperiment seed <definition> | check <label>
 *
 * Requires the aware broker: docker compose -f docker-compose.yml -f docker-compose.aware.yml up -d --force-recreate
 * Broker URL: -Dbroker=tcp://host:port (default tcp://localhost:1883).
 */
public class AwareCertRestartExperiment {

    static final String BROKER = System.getProperty("broker", "tcp://localhost:1883");
    static final String GROUP = "Yggdrasil";
    static final String EDGE = "RestartEdge";

    public static void main(String[] args) throws Exception {
        if (args.length != 2 || !(args[0].equals("seed") || args[0].equals("check"))) {
            System.err.println("usage: AwareCertRestartExperiment seed <definition> | check <label>");
            System.exit(2);
        }
        if (args[0].equals("seed")) {
            seed(args[1]);
        } else {
            check(args[1]);
        }
        System.exit(0);
    }

    static String topic(String type) {
        return "spBv1.0/" + GROUP + "/" + type + "/" + EDGE;
    }

    static void seed(String definition) throws Exception {
        MqttClient c = new MqttClient(BROKER, "edge-" + GROUP + "-" + EDGE, new MemoryPersistence());
        MqttConnectOptions o = new MqttConnectOptions();
        o.setCleanSession(true);
        c.connect(o);
        c.publish(topic("NBIRTH"), AwareCertLifecycleExperiment.encode(AwareCertLifecycleExperiment.payload(0L,
                "governed_definition", MetricDataType.String, definition,
                "bdSeq", MetricDataType.Int64, 0L,
                "Node Control/Rebirth", MetricDataType.Boolean, false)), 1, false);
        c.publish(topic("DBIRTH") + "/D1", AwareCertLifecycleExperiment.encode(
                AwareCertLifecycleExperiment.payload(1L, "Temp", MetricDataType.Double, 20.5)), 1, false);
        Thread.sleep(500);
        c.disconnectForcibly(0, 100, false);
        c.close();
        System.out.println("[seed] NBIRTH(" + definition + ") + DBIRTH published, connection dropped");
    }

    static void check(String label) throws Exception {
        List<String> received = Collections.synchronizedList(new ArrayList<>());
        MqttClient s = new MqttClient(BROKER, "late-restart", new MemoryPersistence());
        s.setCallback(new MqttCallback() {
            public void connectionLost(Throwable cause) { }
            public void deliveryComplete(IMqttDeliveryToken token) { }
            public void messageArrived(String t, MqttMessage m) {
                received.add(t);
                System.out.println("  [" + label + "] retained=" + m.isRetained() + " " + t + " "
                        + AwareCertLifecycleExperiment.describe(m.getPayload()));
            }
        });
        MqttConnectOptions o = new MqttConnectOptions();
        o.setCleanSession(true);
        s.connect(o);
        s.subscribe("$sparkplug/certificates/spBv1.0/" + GROUP + "/+/" + EDGE + "/#", 1);
        Thread.sleep(2500);
        System.out.println("  [" + label + "] received=" + received.size());
        s.disconnect();
        s.close();
    }
}
