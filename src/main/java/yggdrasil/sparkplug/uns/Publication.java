package yggdrasil.sparkplug.uns;

/** One MQTT message the bridge must publish. The contract publishes everything retained at QoS 1. */
public record Publication(String topic, String json, boolean retained, int qos) {

    static Publication retained(String topic, String json) {
        return new Publication(topic, json, true, 1);
    }
}
