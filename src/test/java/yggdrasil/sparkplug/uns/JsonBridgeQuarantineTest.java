package yggdrasil.sparkplug.uns;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Date;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.eclipse.tahu.message.SparkplugBPayloadDecoder;
import org.eclipse.tahu.message.SparkplugBPayloadEncoder;
import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.Metric.MetricBuilder;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.PropertyDataType;
import org.eclipse.tahu.message.model.PropertySet.PropertySetBuilder;
import org.eclipse.tahu.message.model.PropertyValue;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.eclipse.tahu.message.model.SparkplugBPayload.SparkplugBPayloadBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * The two optional items of docs/uns-json-bridge-contract.md §6: the non-retained quarantine topic for values a
 * {@code governed} edge has blocked, and re-verification of an allowed digest against the mounted registry pair
 * ({@code recipe-setpoints.yaml} and {@code manifest.json}). Every payload goes through the Tahu encoder and decoder.
 */
class JsonBridgeQuarantineTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String RPM = "uns/v1/G1/E1/_node/Rpm";
    private static final String Q_RPM = "uns/v1/_quarantine/G1/E1/_node/Rpm";
    private static final String STATUS = "uns/v1/G1/E1/_status/state";
    private static final byte[] DEF_A = "{\"templateRef\":\"line1-mixer\",\"version\":\"2.27.0\",\"members\":[{\"name\":\"Rpm\",\"type\":\"Int32\"}]}".getBytes(StandardCharsets.UTF_8);
    private static final byte[] DEF_B = "{\"templateRef\":\"line1-mixer\",\"version\":\"2.28.0\",\"members\":[{\"name\":\"Rpm\",\"type\":\"Int32\"}]}".getBytes(StandardCharsets.UTF_8);
    private static final String SHA_A = sha(DEF_A);
    private static final String SHA_B = sha(DEF_B);

    private JsonBridgeCore core;

    private static String sha(byte[] b) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(b));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private void bridge(boolean quarantine, EdgeProfile profile) {
        core = new JsonBridgeCore("G1", () -> 0, JsonBridgeCore.Settings.DEFAULTS.withQuarantine(quarantine), Map.of("E1", profile));
    }

    private static SparkplugBPayload wire(long ts, Long seq, Metric... metrics) throws Exception {
        SparkplugBPayloadBuilder b = new SparkplugBPayloadBuilder().setTimestamp(new Date(ts));
        if (seq != null) b.setSeq(seq);
        for (Metric m : metrics) b.addMetric(m);
        byte[] bytes = new SparkplugBPayloadEncoder().getBytes(b.createPayload(), false);
        return new SparkplugBPayloadDecoder().buildFromByteArray(bytes, null);
    }

    private static Metric sample(String name, Integer quality, Long alias, int v) throws Exception {
        PropertySetBuilder p = new PropertySetBuilder();
        if (quality != null) p.addProperty("Quality", new PropertyValue<>(PropertyDataType.Int32, quality));
        p.addProperty("ua_statuscode", new PropertyValue<>(PropertyDataType.UInt32, 0L));
        MetricBuilder m = new MetricBuilder(name, MetricDataType.Int32, v).properties(p.createPropertySet()).timestamp(null);
        if (alias != null) m.alias(alias);
        return m.createMetric();
    }

    private static Metric rpm(int v) throws Exception {
        return sample("Rpm", 192, null, v);
    }

    private List<Publication> nbirth(long ts, byte[] definition, Metric... metrics) throws Exception {
        List<Metric> all = new ArrayList<>();
        all.add(new MetricBuilder("bdSeq", MetricDataType.Int64, 0L).timestamp(null).createMetric());
        if (definition != null) all.add(new MetricBuilder("governed_definition", MetricDataType.Bytes, definition).timestamp(null).createMetric());
        all.addAll(List.of(metrics));
        return core.onMessage("spBv1.0/G1/NBIRTH/E1", wire(ts, 0L, all.toArray(new Metric[0])));
    }

    private List<Publication> ndata(long seq, Metric... metrics) throws Exception {
        return core.onMessage("spBv1.0/G1/NDATA/E1", wire(5000, seq, metrics));
    }

    private static Publication only(List<Publication> ps, String topic) {
        Publication hit = null;
        for (Publication p : ps) {
            if (!p.topic().equals(topic)) continue;
            assertNull(hit, "more than one publication on " + topic);
            hit = p;
        }
        assertNotNull(hit, "no publication on " + topic + " in " + ps);
        return hit;
    }

    private static JsonNode json(Publication p) throws Exception {
        return JSON.readTree(p.json());
    }

    private static boolean quarantined(List<Publication> ps) {
        return ps.stream().anyMatch(p -> p.topic().startsWith("uns/v1/_quarantine/"));
    }

    // ---- quarantine topic ---------------------------------------------------------------------

    @Test void quarantineOff_blockedValuesGoNowhere() throws Exception {
        bridge(false, EdgeProfile.governed(Set.of(SHA_A), null, null));
        nbirth(1000, DEF_A, rpm(1));
        List<Publication> out = new ArrayList<>(nbirth(2000, DEF_B, rpm(2)));
        out.addAll(ndata(1, rpm(3)));
        assertFalse(quarantined(out), "off by default");
        assertEquals("DIGEST_MISMATCH", json(only(out, RPM)).get("staleReason").asText());
    }

    @Test void quarantineOn_blockedBirthAndData_goNonRetained_andTheRetainedValueStaysStale() throws Exception {
        bridge(true, EdgeProfile.governed(Set.of(SHA_A), null, null));
        nbirth(1000, DEF_A, rpm(1));
        List<Publication> birth = nbirth(2000, DEF_B, rpm(2));

        JsonNode stale = json(only(birth, RPM));
        assertEquals("STALE", stale.get("state").asText());
        assertEquals(1, stale.get("value").asInt(), "retained output keeps the last accepted value");
        assertEquals(SHA_A, stale.get("definitionSha256").asText());
        Publication q = only(birth, Q_RPM);
        assertFalse(q.retained(), "quarantine is not retained");
        assertEquals(1, q.qos());
        JsonNode n = json(q);
        assertEquals("QUARANTINED", n.get("state").asText());
        assertEquals("DIGEST_MISMATCH", n.get("quarantineReason").asText());
        assertEquals(2, n.get("value").asInt());
        assertEquals(SHA_B, n.get("definitionSha256").asText(), "the digest the bridge refused");
        assertEquals("E1@2000", n.get("generation").asText());
        assertTrue(birth.indexOf(only(birth, STATUS)) < birth.indexOf(q), "_status first");

        List<Publication> data = ndata(1, rpm(3));
        assertEquals(1, data.size(), "no retained publication for a blocked generation");
        JsonNode d = json(only(data, Q_RPM));
        assertEquals(3, d.get("value").asInt());
        assertEquals(1, d.get("seq").asInt());
        assertEquals(192, d.get("quality").asInt());
    }

    @Test void quarantine_skipsTheMetadataCheck_andCountsNothing() throws Exception {
        bridge(true, EdgeProfile.governed(Set.of(SHA_A), null, null));
        nbirth(2000, DEF_B);
        List<Publication> out = ndata(1, sample("Rpm", null, null, 7), sample("Unknown", 192, null, 8));
        assertEquals(2, out.size(), out.toString());
        assertFalse(json(only(out, Q_RPM)).has("quality"), "no Quality made up");
        only(out, "uns/v1/_quarantine/G1/E1/_node/Unknown");
        JsonNode st = json(only(nbirth(3000, DEF_A), STATUS));
        assertEquals(0, st.get("counters").get("rejectedSamples").asInt());
        assertEquals(0, st.get("counters").get("notInBirth").asInt());
    }

    @Test void quarantine_deviceValues_resolveDbirthAliases() throws Exception {
        bridge(true, EdgeProfile.governed(Set.of(SHA_A), null, null));
        nbirth(2000, null);   // MISSING: blocked as well
        List<Publication> dbirth = core.onMessage("spBv1.0/G1/DBIRTH/E1/Mixer1", wire(2001, 1L, sample("Rpm", 192, 5L, 10)));
        assertEquals(10, json(only(dbirth, "uns/v1/_quarantine/G1/E1/Mixer1/Rpm")).get("value").asInt());
        Metric byAlias = new MetricBuilder(5L, MetricDataType.Int32, 11).timestamp(null).createMetric();
        List<Publication> ddata = core.onMessage("spBv1.0/G1/DDATA/E1/Mixer1", wire(2002, 2L, byAlias));
        assertEquals(11, json(only(ddata, "uns/v1/_quarantine/G1/E1/Mixer1/Rpm")).get("value").asInt());
    }

    @Test void quarantine_onlyForBlockedGovernedEdges() throws Exception {
        bridge(true, EdgeProfile.governed(Set.of(SHA_A), null, null));
        List<Publication> ok = new ArrayList<>(nbirth(1000, DEF_A, rpm(1)));
        ok.addAll(ndata(1, rpm(2)));
        assertFalse(quarantined(ok), "VERIFIED");
        assertEquals("LIVE", json(only(ok.subList(ok.size() - 1, ok.size()), RPM)).get("state").asText());

        bridge(true, new EdgeProfile("generic", Set.of(SHA_A), null, null));
        List<Publication> generic = new ArrayList<>(nbirth(1000, DEF_B, rpm(1)));
        generic.addAll(ndata(1, rpm(2)));
        assertFalse(quarantined(generic), "generic is never blocked");
    }

    // ---- registry re-verification -------------------------------------------------------------

    private static Path pair(Path root, String version, byte[] canonical, String contentSha256) throws Exception {
        Path dir = root.resolve("recipe/line1-mixer/" + version);
        Files.createDirectories(dir);
        Files.write(dir.resolve("recipe-setpoints.yaml"), canonical);
        Files.writeString(dir.resolve("manifest.json"),
                "{\"ref\":\"line1-mixer\",\"version\":\"" + version + "\",\"defRef\":\"line1-mixer-" + version + ".json\",\"contentSha256\":\"" + contentSha256 + "\"}");
        return dir;
    }

    private static Path config(Path root, String entry) throws Exception {
        Path f = root.resolve("bridge.json");
        Files.writeString(f, "{\"edges\":{\"E1\":" + entry + "}}");
        return f;
    }

    private static final String VERIFY = "{\"profile\":\"governed\",\"verifyRegistry\":true,\"manifests\":[\"recipe/line1-mixer/2.27.0/manifest.json\"]}";

    @Test void registry_verifiedPair_isVerified_andStatusSaysSo(@TempDir Path root) throws Exception {
        pair(root, "2.27.0", DEF_A, SHA_A);
        EdgeProfile p = EdgeProfile.load(config(root, VERIFY)).get("E1");
        assertTrue(p.checksRegistry());
        bridge(false, p);
        JsonNode def = json(only(nbirth(1000, DEF_A, rpm(1)), STATUS)).get("definition");
        assertEquals("VERIFIED", def.get("result").asText());
        assertEquals("VERIFIED", def.get("registry").asText());
        assertEquals("2.27.0", def.get("version").asText());
    }

    @Test void registry_tamperedAfterStart_blocksTheNextBirth_untilThePairVerifiesAgain(@TempDir Path root) throws Exception {
        Path dir = pair(root, "2.27.0", DEF_A, SHA_A);
        bridge(true, EdgeProfile.load(config(root, VERIFY)).get("E1"));
        nbirth(1000, DEF_A, rpm(1));

        Files.write(dir.resolve("recipe-setpoints.yaml"), DEF_B);   // canonical bytes no longer match the manifest
        List<Publication> out = nbirth(2000, DEF_A, rpm(2));
        JsonNode st = json(only(out, STATUS));
        assertEquals("MISMATCH", st.get("definition").get("result").asText());
        assertEquals("FAILED", st.get("definition").get("registry").asText());
        assertFalse(st.get("ready").asBoolean());
        assertEquals("DIGEST_MISMATCH", json(only(out, RPM)).get("staleReason").asText());
        assertEquals(2, json(only(out, Q_RPM)).get("value").asInt(), "blocked values go to quarantine when it is on");

        Files.delete(dir.resolve("manifest.json"));
        assertEquals("FAILED", json(only(nbirth(3000, DEF_A), STATUS)).get("definition").get("registry").asText(), "missing manifest");

        pair(root, "2.27.0", DEF_A, SHA_A.toUpperCase());
        assertEquals("FAILED", json(only(nbirth(3500, DEF_A), STATUS)).get("definition").get("registry").asText(),
                "manifest digest compared exactly, as Muninn does");

        pair(root, "2.27.0", DEF_A, SHA_A);   // restored
        JsonNode back = json(only(nbirth(4000, DEF_A, rpm(3)), STATUS)).get("definition");
        assertEquals("VERIFIED", back.get("result").asText());
        assertEquals("VERIFIED", back.get("registry").asText());
    }

    @Test void registry_isCheckedAgainAtRestart(@TempDir Path root) throws Exception {
        Path dir = pair(root, "2.27.0", DEF_A, SHA_A);
        bridge(false, EdgeProfile.load(config(root, VERIFY)).get("E1"));
        Files.write(dir.resolve("recipe-setpoints.yaml"), DEF_B);
        String retained = "{\"v\":1,\"online\":true,\"generation\":\"E1@1000\",\"definition\":{\"observedSha256\":\"" + SHA_A + "\"}}";
        JsonNode st = json(only(core.restore(Map.of(STATUS, retained)), STATUS));
        assertEquals("MISMATCH", st.get("definition").get("result").asText());
        assertEquals("FAILED", st.get("definition").get("registry").asText());
    }

    @Test void registry_off_addsNoField_andIgnoresTheCanonicalFile(@TempDir Path root) throws Exception {
        pair(root, "2.27.0", DEF_B, SHA_A);   // a pair that would not verify
        EdgeProfile p = EdgeProfile.load(config(root, "{\"profile\":\"governed\",\"manifests\":[\"recipe/line1-mixer/2.27.0/manifest.json\"]}")).get("E1");
        assertFalse(p.checksRegistry());
        bridge(false, p);
        JsonNode def = json(only(nbirth(1000, DEF_A), STATUS)).get("definition");
        assertEquals("VERIFIED", def.get("result").asText());
        assertFalse(def.has("registry"));
    }

    @Test void registry_loadRefusesWhatCannotBeReverified(@TempDir Path root) throws Exception {
        pair(root, "2.27.0", DEF_B, SHA_A);
        assertThrows(java.io.IOException.class, () -> EdgeProfile.load(config(root, VERIFY)), "pair does not verify now");

        pair(root, "2.27.0", DEF_A, SHA_A.toUpperCase());
        assertThrows(java.io.IOException.class, () -> EdgeProfile.load(config(root, VERIFY)), "digest compared exactly, as Muninn does");

        pair(root, "2.27.0", DEF_A, SHA_A);
        assertThrows(java.io.IOException.class, () -> EdgeProfile.load(config(root,
                "{\"profile\":\"governed\",\"verifyRegistry\":true,\"allowed\":[\"" + SHA_B + "\"],\"manifests\":[\"recipe/line1-mixer/2.27.0/manifest.json\"]}")),
                "a digest with no registry pair");
        assertThrows(java.io.IOException.class, () -> EdgeProfile.load(config(root, "{\"profile\":\"governed\",\"verifyRegistry\":true}")), "no manifests");
        Files.copy(root.resolve("recipe/line1-mixer/2.27.0/manifest.json"), root.resolve("recipe/line1-mixer/2.27.0/other.json"));
        assertThrows(java.io.IOException.class, () -> EdgeProfile.load(config(root,
                "{\"profile\":\"governed\",\"verifyRegistry\":true,\"manifests\":[\"recipe/line1-mixer/2.27.0/other.json\"]}")), "not a manifest.json");
        assertThrows(IllegalArgumentException.class, () -> new EdgeProfile("governed", Set.of(SHA_A), null, null, Map.of(SHA_B, List.of(root))));
    }

    @Test void registry_rollout_eachDigestNeedsItsOwnPair(@TempDir Path root) throws Exception {
        pair(root, "2.27.0", DEF_A, SHA_A);
        Path b = pair(root, "2.28.0", DEF_B, SHA_B);
        bridge(false, EdgeProfile.load(config(root, "{\"profile\":\"governed\",\"verifyRegistry\":true,\"manifests\":["
                + "\"recipe/line1-mixer/2.27.0/manifest.json\",\"recipe/line1-mixer/2.28.0/manifest.json\"]}")).get("E1"));
        assertEquals("VERIFIED", json(only(nbirth(1000, DEF_B), STATUS)).get("definition").get("result").asText());
        Files.write(b.resolve("recipe-setpoints.yaml"), DEF_A);
        assertEquals("MISMATCH", json(only(nbirth(2000, DEF_B), STATUS)).get("definition").get("result").asText(), "B's pair broke");
        assertEquals("VERIFIED", json(only(nbirth(3000, DEF_A), STATUS)).get("definition").get("result").asText(), "A's pair still verifies");
    }
}
