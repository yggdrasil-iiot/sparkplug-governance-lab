package yggdrasil.sparkplug;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;

import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.eclipse.tahu.message.SparkplugBPayloadDecoder;
import org.eclipse.tahu.message.SparkplugBPayloadEncoder;
import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.Metric.MetricBuilder;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.eclipse.tahu.message.model.SparkplugBPayload.SparkplugBPayloadBuilder;

/**
 * Aware-certificate lifecycle experiment (follow-up to {@link LateJoinerExperiment}, ADR-0002).
 *
 * Measures what a late subscriber to {@code $sparkplug/certificates/#} receives across one edge's
 * session lifecycle on a Sparkplug-aware broker:
 *   S1 NBIRTH + DBIRTH + DDATA, edge silent       -> is DBIRTH stored? does the cert follow DDATA?
 *   S2 graceful NDEATH + disconnect               -> are the certs cleared? is NDEATH stored?
 *   S3 new session (bdSeq 1), NBIRTH only         -> does the new NBIRTH clear the old DBIRTH cert?
 *   S4 connection loss -> broker publishes the Will NDEATH
 *   S5 restarted process reusing bdSeq 0, NBIRTH + DBIRTH
 *
 * Requires the aware broker: docker compose -f docker-compose.yml -f docker-compose.aware.yml up -d --force-recreate
 * Broker URL: -Dbroker=tcp://host:port (default tcp://localhost:1883).
 */
public class AwareCertLifecycleExperiment {

    static final String BROKER = System.getProperty("broker", "tcp://localhost:1883");
    static final String GROUP = "Yggdrasil";
    static final String EDGE = "CertEdge";
    static final String DEVICE = "D1";

    public static void main(String[] args) throws Exception {
        System.out.println("broker=" + BROKER);

        System.out.println("== S1: NBIRTH(bdSeq 0, def-v1) + DBIRTH(Temp=20.5) + DDATA(Temp=21.0), edge stays silent");
        MqttClient edge = connectEdge(0);
        birth(edge, 0, "def-v1", true);
        edge.publish(topic("DDATA") + "/" + DEVICE, encode(payload(2L, "Temp", MetricDataType.Double, 21.0)), 0, false);
        Thread.sleep(1000);
        lateSubscriber("S1");

        System.out.println("== S2: graceful NDEATH(bdSeq 0), then disconnect");
        edge.publish(topic("NDEATH"), encode(payload(null, "bdSeq", MetricDataType.Int64, 0L)), 1, false);
        edge.disconnect();
        edge.close();
        Thread.sleep(1000);
        lateSubscriber("S2");

        System.out.println("== S3: new session bdSeq 1, NBIRTH(def-v2) without DBIRTH");
        edge = connectEdge(1);
        birth(edge, 1, "def-v2", false);
        Thread.sleep(1000);
        lateSubscriber("S3");

        System.out.println("== S4: connection lost without DISCONNECT -> broker publishes Will NDEATH(bdSeq 1)");
        edge.disconnectForcibly(0, 100, false);
        edge.close();
        Thread.sleep(2000);
        lateSubscriber("S4");

        System.out.println("== S5: restarted process reuses bdSeq 0, NBIRTH(def-v3) + DBIRTH");
        edge = connectEdge(0);
        birth(edge, 0, "def-v3", true);
        Thread.sleep(1000);
        lateSubscriber("S5");
        edge.disconnect();
        edge.close();

        System.out.println("=== AWARE CERT LIFECYCLE EXPERIMENT DONE ===");
        System.exit(0);
    }

    static String topic(String type) {
        return "spBv1.0/" + GROUP + "/" + type + "/" + EDGE;
    }

    static byte[] encode(SparkplugBPayload p) throws Exception {
        return new SparkplugBPayloadEncoder().getBytes(p, false);
    }

    /** Builds a payload from (name, type, value) triples; seq is omitted when null (NDEATH). */
    static SparkplugBPayload payload(Long seq, Object... metrics) {
        SparkplugBPayloadBuilder b = new SparkplugBPayloadBuilder().setTimestamp(new Date());
        if (seq != null) {
            b.setSeq(seq);
        }
        for (int i = 0; i < metrics.length; i += 3) {
            try {
                b.addMetric(new MetricBuilder((String) metrics[i], (MetricDataType) metrics[i + 1], metrics[i + 2]).createMetric());
            } catch (Exception e) {
                throw new IllegalArgumentException(e);
            }
        }
        return b.createPayload();
    }

    static MqttClient connectEdge(long bdSeq) throws Exception {
        MqttClient c = new MqttClient(BROKER, "edge-" + GROUP + "-" + EDGE, new MemoryPersistence());
        MqttConnectOptions o = new MqttConnectOptions();
        o.setCleanSession(true);
        o.setWill(topic("NDEATH"), encode(payload(null, "bdSeq", MetricDataType.Int64, bdSeq)), 1, false);
        c.connect(o);
        return c;
    }

    static void birth(MqttClient c, long bdSeq, String definition, boolean withDevice) throws Exception {
        c.publish(topic("NBIRTH"), encode(payload(0L,
                "governed_definition", MetricDataType.String, definition,
                "bdSeq", MetricDataType.Int64, bdSeq,
                "Node Control/Rebirth", MetricDataType.Boolean, false)), 0, false);
        if (withDevice) {
            c.publish(topic("DBIRTH") + "/" + DEVICE, encode(payload(1L, "Temp", MetricDataType.Double, 20.5)), 0, false);
        }
    }

    /** A fresh clean-session subscriber that prints everything delivered within 2.5 s. */
    static void lateSubscriber(String label) throws Exception {
        List<String> received = Collections.synchronizedList(new ArrayList<>());
        MqttClient s = new MqttClient(BROKER, "late-" + label, new MemoryPersistence());
        s.setCallback(new MqttCallback() {
            public void connectionLost(Throwable cause) { }
            public void deliveryComplete(IMqttDeliveryToken token) { }
            public void messageArrived(String t, MqttMessage m) {
                received.add(t);
                System.out.println("  [" + label + "] retained=" + m.isRetained() + " " + t + " " + describe(m.getPayload()));
            }
        });
        MqttConnectOptions o = new MqttConnectOptions();
        o.setCleanSession(true);
        s.connect(o);
        s.subscribe(new String[] {"$sparkplug/certificates/#", "spBv1.0/" + GROUP + "/#"}, new int[] {1, 1});
        Thread.sleep(2500);
        System.out.println("  [" + label + "] received=" + received.size());
        s.disconnect();
        s.close();
    }

    static String describe(byte[] bytes) {
        try {
            SparkplugBPayload p = new SparkplugBPayloadDecoder().buildFromByteArray(bytes, null);
            StringBuilder sb = new StringBuilder();
            for (Metric m : p.getMetrics()) {
                sb.append(m.getName()).append('=').append(m.getValue()).append(' ');
            }
            Long ts = p.getTimestamp() == null ? null : p.getTimestamp().getTime();
            return "ts=" + ts + " seq=" + p.getSeq() + " metrics[" + sb.toString().trim() + "]";
        } catch (Exception e) {
            return "undecodable " + bytes.length + " B";
        }
    }
}
