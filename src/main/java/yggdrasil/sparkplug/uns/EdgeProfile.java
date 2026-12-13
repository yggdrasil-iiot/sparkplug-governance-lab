package yggdrasil.sparkplug.uns;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Input profile of one edge, fixed in the bridge configuration and never inferred from input
 * (docs/uns-json-bridge-contract.md §3 and §6). {@code governed} needs an allowed digest set; {@code generic}
 * records the digest judgement without blocking. {@code ref} and {@code version} come from configuration only.
 * {@code registry} maps an allowed digest to the registry directories ({@code recipe/<ref>/<version>/}) whose pair
 * must still verify for the digest to be VERIFIED; it is empty unless re-verification is on (§6, optional).
 */
public record EdgeProfile(String name, Set<String> allowed, String ref, String version, Map<String, List<Path>> registry) {

    /** Canonical file of a registry pair; the name is opaque, the bytes are the definition (as Muninn reads it). */
    public static final String CANONICAL = "recipe-setpoints.yaml";
    public static final String MANIFEST = "manifest.json";

    public static final String GOVERNED = "governed";
    public static final String GENERIC = "generic";
    public static final EdgeProfile DEFAULT = new EdgeProfile(GENERIC, Set.of(), null, null);

    public EdgeProfile {
        if (!GOVERNED.equals(name) && !GENERIC.equals(name)) throw new IllegalArgumentException("profile must be governed or generic: " + name);
        Set<String> lower = new LinkedHashSet<>();
        for (String d : allowed) lower.add(d.toLowerCase(Locale.ROOT));
        allowed = Set.copyOf(lower);
        Map<String, List<Path>> dirs = new LinkedHashMap<>();
        for (Map.Entry<String, List<Path>> e : registry.entrySet()) {
            String digest = e.getKey().toLowerCase(Locale.ROOT);
            if (!allowed.contains(digest)) throw new IllegalArgumentException("registry digest not in the allowed set: " + digest);
            dirs.computeIfAbsent(digest, k -> new ArrayList<>()).addAll(e.getValue());
        }
        if (!dirs.isEmpty() && !dirs.keySet().equals(allowed)) throw new IllegalArgumentException("with registry re-verification every allowed digest needs a registry pair");
        Map<String, List<Path>> copy = new LinkedHashMap<>();
        dirs.forEach((k, v) -> copy.put(k, List.copyOf(v)));
        registry = Map.copyOf(copy);
    }

    public EdgeProfile(String name, Set<String> allowed, String ref, String version) {
        this(name, allowed, ref, version, Map.of());
    }

    public static EdgeProfile governed(Set<String> allowed, String ref, String version) {
        return new EdgeProfile(GOVERNED, allowed, ref, version);
    }

    public boolean governed() {
        return GOVERNED.equals(name);
    }

    /** Whether an allowed digest is re-verified against the mounted registry at every judgement. */
    public boolean checksRegistry() {
        return !registry.isEmpty();
    }

    /** True when at least one registry pair of {@code digest} still verifies (see {@link #pairVerifies}). */
    public boolean registryVerifies(String digest) {
        for (Path dir : registry.getOrDefault(digest.toLowerCase(Locale.ROOT), List.of())) {
            if (pairVerifies(dir, digest.toLowerCase(Locale.ROOT))) return true;
        }
        return false;
    }

    /**
     * The registry pair in {@code dir} verifies when the SHA-256 of its canonical bytes equals the manifest's
     * {@code contentSha256} exactly (as Muninn's provenance check compares them) and equals {@code digest}.
     * A missing or unreadable file does not verify.
     */
    static boolean pairVerifies(Path dir, String digest) {
        try {
            String computed = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(dir.resolve(CANONICAL))));
            String declared = new ObjectMapper().readTree(Files.readAllBytes(dir.resolve(MANIFEST))).path("contentSha256").asText("");
            return computed.equals(declared) && computed.equals(digest);
        } catch (IOException | RuntimeException e) {
            return false;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * Reads a bridge configuration file: {@code {"edges": {"<edge>": {"profile": "governed", "allowed": [...],
     * "manifests": [...], "ref": "...", "version": "..."}}}}. Each manifest path (relative to the file) is a
     * {@code manifest.json} of the same registry Muninn verifies against; its {@code contentSha256} joins the
     * allowed set, and the first manifest supplies {@code ref} and {@code version} when the entry leaves them out.
     * With {@code "verifyRegistry": true} every allowed digest must come from a manifest (no {@code allowed} list),
     * each pair (the manifest and its sibling {@value #CANONICAL}) must verify now, and the bridge verifies it again
     * at every judgement.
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
            boolean verify = c.path("verifyRegistry").asBoolean(false);
            if (verify && !allowed.isEmpty()) throw new IOException(e.getKey() + ": verifyRegistry takes digests from manifests only, not from allowed");
            if (verify && c.path("manifests").isEmpty()) throw new IOException(e.getKey() + ": verifyRegistry needs manifests");
            Map<String, List<Path>> registry = new LinkedHashMap<>();
            for (JsonNode m : c.path("manifests")) {
                Path p = file.toAbsolutePath().getParent().resolve(m.asText());
                JsonNode manifest = json.readTree(Files.readAllBytes(p));
                String sha = manifest.path("contentSha256").asText("");
                if (!sha.matches("[0-9a-fA-F]{64}")) throw new IOException("no contentSha256 in " + p);
                allowed.add(sha);
                if (verify) {
                    if (!MANIFEST.equals(p.getFileName().toString())) throw new IOException("verifyRegistry needs a " + MANIFEST + ": " + p);
                    if (!pairVerifies(p.getParent(), sha)) throw new IOException("registry pair does not verify: " + p.getParent());
                    registry.computeIfAbsent(sha, k -> new ArrayList<>()).add(p.getParent());
                }
                if (ref == null && manifest.hasNonNull("ref")) ref = manifest.get("ref").asText();
                if (version == null && manifest.hasNonNull("version")) version = manifest.get("version").asText();
            }
            out.put(e.getKey(), new EdgeProfile(c.path("profile").asText(GENERIC), allowed, ref, version, registry));
        }
        return out;
    }
}
