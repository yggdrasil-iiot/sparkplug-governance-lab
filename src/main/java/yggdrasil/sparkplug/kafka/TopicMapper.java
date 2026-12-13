package yggdrasil.sparkplug.kafka;

import java.util.Set;
import java.util.regex.Pattern;

/**
 * Maps a Sparkplug topic to an ISA-95 address and Kafka topic/key (pure, no I/O).
 * Follows namespace-standard §2: group_id = "Ent:Site:Area", edge_node_id = "Line:Cell", device optional.
 * Key = metric identity → log-compacted topic = last-known-value store (RBE ↔ compaction isomorphism).
 * The key head is the device_id, or the reserved {@code _node} for node-level metrics (the same logical
 * identifier as the JSON bridge, uns-json-bridge-contract §4/§9); device IDs starting with '_' are reserved
 * (namespace-standard §3) and refused, so a node key can never equal a device key.
 * Every level name must match namespace-standard §3 ({@code [A-Za-z0-9_-]+}); {@link UnsAddress} checks this when
 * it is built, so an address that breaks it, or a device named like the reserved {@code _node}, cannot exist.
 */
public final class TopicMapper {

    /** One level name of namespace-standard §3: no '.', so two addresses never share a Kafka topic by accident. */
    static final Pattern LEVEL = Pattern.compile("[A-Za-z0-9_-]+");
    private static final Set<String> NODE_TYPES = Set.of("NBIRTH", "NDEATH", "NDATA", "NCMD");
    private static final Set<String> DEVICE_TYPES = Set.of("DBIRTH", "DDEATH", "DDATA", "DCMD");

    /**
     * An ISA-95 address. {@code device} is null for node-level metrics; when present it may have ':'-separated
     * levels (namespace-standard §3) and must not start with '_'.
     */
    public record UnsAddress(String enterprise, String site, String area,
                             String line, String cell, String device) {
        public UnsAddress {
            for (String s : new String[]{enterprise, site, area, line, cell}) level(s);
            if (device != null) {
                if (device.startsWith("_"))
                    throw new IllegalArgumentException("device_id starting with '_' is reserved: " + device);
                for (String s : device.split(":", -1)) level(s);
            }
        }
    }

    /** Key head for node-level metrics; reserved, never a device_id. */
    public static final String NODE = "_node";

    private static void level(String s) {
        if (s == null || s.isEmpty()) throw new IllegalArgumentException("Empty identifier");
        if (!LEVEL.matcher(s).matches())
            throw new IllegalArgumentException("Identifier contains forbidden character: '" + s + "'");
    }

    /**
     * Parses {@code spBv1.0/{group}/{type}/{edge}[/{device}]}: the namespace and message type must be Sparkplug's,
     * node types take exactly four segments and device types five, and no segment may be empty.
     */
    public UnsAddress map(String sparkplugTopic) {
        String[] p = sparkplugTopic.split("/", -1);
        if (p.length < 4 || !"spBv1.0".equals(p[0]))
            throw new IllegalArgumentException("Malformed Sparkplug topic: " + sparkplugTopic);
        boolean node = NODE_TYPES.contains(p[2]);
        if (!node && !DEVICE_TYPES.contains(p[2]))
            throw new IllegalArgumentException("Unknown Sparkplug message type: " + p[2]);
        if (p.length != (node ? 4 : 5))
            throw new IllegalArgumentException("Wrong segment count for " + p[2] + ": " + sparkplugTopic);
        String[] g = p[1].split(":", -1);
        if (g.length != 3) throw new IllegalArgumentException("group_id must be Ent:Site:Area format: " + p[1]);
        String[] e = p[3].split(":", -1);
        if (e.length != 2) throw new IllegalArgumentException("edge_node_id must be Line:Cell format: " + p[3]);
        return new UnsAddress(g[0], g[1], g[2], e[0], e[1], node ? null : p[4]);
    }

    public String kafkaTopic(UnsAddress a) {
        return "uns." + a.enterprise() + "." + a.site() + "." + a.area() + "." + a.line() + "." + a.cell();
    }

    public String recordKey(UnsAddress a, String metricPath) {
        String head = (a.device() != null) ? a.device() : NODE;
        return head + "/" + metricPath;
    }

    /**
     * Key in the shared DLQ topic: the source Kafka topic before the record key, because the DLQ holds every
     * line and cell and node keys ({@code _node/...}) repeat across cells. A Kafka topic name has no '/'.
     */
    public String dlqKey(UnsAddress a, String metricPath) {
        return kafkaTopic(a) + "/" + recordKey(a, metricPath);
    }
}
