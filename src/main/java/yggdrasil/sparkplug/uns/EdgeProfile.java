package yggdrasil.sparkplug.uns;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Input profile of one edge, fixed in the bridge configuration and never inferred from input
 * (docs/uns-json-bridge-contract.md §3 and §6). {@code governed} needs an allowed digest set; {@code generic}
 * records the digest judgement without blocking. {@code ref} and {@code version} come from configuration only.
 */
public record EdgeProfile(String name, Set<String> allowed, String ref, String version) {

    public static final String GOVERNED = "governed";
    public static final String GENERIC = "generic";
    public static final EdgeProfile DEFAULT = new EdgeProfile(GENERIC, Set.of(), null, null);

    public EdgeProfile {
        if (!GOVERNED.equals(name) && !GENERIC.equals(name)) throw new IllegalArgumentException("profile must be governed or generic: " + name);
        Set<String> lower = new LinkedHashSet<>();
        for (String d : allowed) lower.add(d.toLowerCase(Locale.ROOT));
        allowed = Set.copyOf(lower);
    }

    public static EdgeProfile governed(Set<String> allowed, String ref, String version) {
        return new EdgeProfile(GOVERNED, allowed, ref, version);
    }

    public boolean governed() {
        return GOVERNED.equals(name);
    }

    /**
     * Reads a bridge configuration file: {@code {"edges": {"<edge>": {"profile": "governed", "allowed": [...],
     * "manifests": [...], "ref": "...", "version": "..."}}}}. Each manifest path (relative to the file) is a
     * {@code manifest.json} of the same registry Muninn verifies against; its {@code contentSha256} joins the
     * allowed set, and the first manifest supplies {@code ref} and {@code version} when the entry leaves them out.
     */
    public static Map<String, EdgeProfile> load(Path file) throws IOException {
        ObjectMapper json = new ObjectMapper();
        JsonNode edges = json.readTree(file.toFile()).path("edges");
        Map<String, EdgeProfile> out = new LinkedHashMap<>();
        for (Map.Entry<String, JsonNode> e : (Iterable<Map.Entry<String, JsonNode>>) edges::fields) {
            JsonNode c = e.getValue();
            Set<String> allowed = new LinkedHashSet<>();
            c.path("allowed").forEach(d -> allowed.add(d.asText()));
            String ref = c.hasNonNull("ref") ? c.get("ref").asText() : null;
            String version = c.hasNonNull("version") ? c.get("version").asText() : null;
            for (JsonNode m : c.path("manifests")) {
                Path p = file.toAbsolutePath().getParent().resolve(m.asText());
                JsonNode manifest = json.readTree(Files.readAllBytes(p));
                String sha = manifest.path("contentSha256").asText("");
                if (!sha.matches("[0-9a-fA-F]{64}")) throw new IOException("no contentSha256 in " + p);
                allowed.add(sha);
                if (ref == null && manifest.hasNonNull("ref")) ref = manifest.get("ref").asText();
                if (version == null && manifest.hasNonNull("version")) version = manifest.get("version").asText();
            }
            out.put(e.getKey(), new EdgeProfile(c.path("profile").asText(GENERIC), allowed, ref, version));
        }
        return out;
    }
}
