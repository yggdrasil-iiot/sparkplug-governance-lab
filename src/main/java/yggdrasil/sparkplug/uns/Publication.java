package yggdrasil.sparkplug.uns;

/**
 * One MQTT message the bridge must publish. The contract publishes its output retained at QoS 1; only the optional
 * quarantine topic is not retained.
 */
public record Publication(String topic, String json, boolean retained, int qos) {

    static Publication retained(String topic, String json) {
        return new Publication(topic, json, true, 1);
    }

    static Publication nonRetained(String topic, String json) {
        return new Publication(topic, json, false, 1);
    }

    /** An empty retained message: the broker drops the topic's retained value. */
    static Publication clear(String topic) {
        return new Publication(topic, "", true, 1);
    }
}
