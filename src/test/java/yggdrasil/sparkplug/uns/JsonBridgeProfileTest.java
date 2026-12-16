package yggdrasil.sparkplug.uns;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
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
 * Input profiles and digest judgement: scenarios 15 to 18 of docs/uns-json-bridge-contract.md §8, the
 * {@code notInBirth} rule of §5 and the configuration file of §6. Every payload goes through the Tahu encoder
 * and decoder; the definitions are small JSON documents shaped like Muninn's governed UDT definition.
 */
class JsonBridgeProfileTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String RPM = "uns/v1/G1/E1/_node/Rpm";
    private static final String STATUS = "uns/v1/G1/E1/_status/state";
    private static final byte[] DEF_A = "{\"templateRef\":\"line1-mixer\",\"version\":\"2.27.0\",\"members\":[{\"name\":\"Rpm\",\"type\":\"Int32\"}]}".getBytes(StandardCharsets.UTF_8);
    private static final byte[] DEF_B = "{\"templateRef\":\"line1-mixer\",\"version\":\"2.28.0\",\"members\":[{\"name\":\"Rpm\",\"type\":\"Int32\"},{\"name\":\"Temp\",\"type\":\"Double\"}]}".getBytes(StandardCharsets.UTF_8);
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

    private void governed(String... allowed) {
        core = new JsonBridgeCore("G1", Map.of("E1", EdgeProfile.governed(Set.of(allowed), "line1-mixer", "2.27.0")));
    }

    private static SparkplugBPayload wire(long ts, Long seq, Metric... metrics) throws Exception {
        SparkplugBPayloadBuilder b = new SparkplugBPayloadBuilder().setTimestamp(new Date(ts));
        if (seq != null) b.setSeq(seq);
        for (Metric m : metrics) b.addMetric(m);
        byte[] bytes = new SparkplugBPayloadEncoder().getBytes(b.createPayload(), false);
        return new SparkplugBPayloadDecoder().buildFromByteArray(bytes, null);
    }

    /** A sample the way Muninn sends it: Quality (Int32) and ua_statuscode (UInt32) properties. */
    private static Metric sample(String name, MetricDataType type, Object v, Integer quality, Long statusCode) throws Exception {
        PropertySetBuilder p = new PropertySetBuilder();
        if (quality != null) p.addProperty("Quality", new PropertyValue<>(PropertyDataType.Int32, quality));
        if (statusCode != null) p.addProperty("ua_statuscode", new PropertyValue<>(PropertyDataType.UInt32, statusCode));
        return new MetricBuilder(name, type, v).properties(p.createPropertySet()).timestamp(null).createMetric();
    }

    private static Metric rpm(int v) throws Exception {
        return sample("Rpm", MetricDataType.Int32, v, 192, 0L);
    }

    private List<Publication> nbirth(long ts, byte[] definition) throws Exception {
        Metric bd = new MetricBuilder("bdSeq", MetricDataType.Int64, 0L).timestamp(null).createMetric();
        SparkplugBPayload p = definition == null ? wire(ts, 0L, bd)
                : wire(ts, 0L, new MetricBuilder("governed_definition", MetricDataType.Bytes, definition).timestamp(null).createMetric(), bd);
        return core.onMessage("spBv1.0/G1/NBIRTH/E1", p);
    }

    private List<Publication> ndata(long seq, Metric... metrics) throws Exception {
        return core.onMessage("spBv1.0/G1/NDATA/E1", wire(5000, seq, metrics));
    }

    private static JsonNode last(List<Publication> ps, String topic) throws Exception {
        Publication hit = null;
        for (Publication p : ps) if (p.topic().equals(topic)) hit = p;
        assertNotNull(hit, "no publication on " + topic + " in " + ps);
        return JSON.readTree(hit.json());
    }

    // ---- scenario 15: digest outside the allowed set ------------------------------------------

    @Test void scenario15_digestOutsideTheSet_blocksNewValues_andMarksEarlierOnesStale() throws Exception {
        governed(SHA_A);
        nbirth(1000, DEF_A);
        ndata(1, rpm(10));
        List<Publication> out = nbirth(2000, DEF_B);   // rebirth with a definition the bridge does not allow

        JsonNode st = last(out, STATUS);
        assertEquals(STATUS, out.get(0).topic(), "_status goes first");
        assertEquals("governed", st.get("profile").asText());
        assertEquals("MISMATCH", st.get("definition").get("result").asText());
        assertEquals(SHA_B, st.get("definition").get("observedSha256").asText());
        assertEquals(List.of(SHA_A), List.of(st.get("definition").get("allowed").get(0).asText()));
        assertEquals("line1-mixer", st.get("definition").get("ref").asText());
        assertEquals("2.27.0", st.get("definition").get("version").asText());
        assertFalse(st.get("ready").asBoolean());
        JsonNode r = last(out, RPM);
        assertEquals("STALE", r.get("state").asText());
        assertEquals("DIGEST_MISMATCH", r.get("staleReason").asText());
        assertEquals(SHA_A, r.get("definitionSha256").asText(), "keeps the digest of the generation it came from");
        assertEquals("E1@1000", r.get("generation").asText());

        assertTrue(ndata(1, rpm(11)).isEmpty(), "new values of the blocked generation are not published");
    }

    @Test void scenario15_governedWithoutAnAllowedSet_isUnconfiguredAndBlocks() throws Exception {
        governed();
        JsonNode st = last(nbirth(1000, DEF_A), STATUS);
        assertEquals("UNCONFIGURED", st.get("definition").get("result").asText());
        assertTrue(ndata(1, rpm(10)).isEmpty());
    }

    @Test void governedNbirthWithoutADefinition_isMissingAndBlocks() throws Exception {
        governed(SHA_A);
        assertEquals("MISSING", last(nbirth(1000, null), STATUS).get("definition").get("result").asText());
        assertTrue(ndata(1, rpm(10)).isEmpty());
    }

    @Test void restartWithANewAllowedSet_judgesTheCertificateDefinition() throws Exception {
        governed(SHA_B);   // the bridge set changed; Muninn still runs definition A
        core.restore(Map.of(RPM, "{\"v\":1,\"value\":10,\"datatype\":\"Int32\",\"state\":\"LIVE\",\"generation\":\"E1@1000\",\"definitionSha256\":\"" + SHA_A + "\"}"));
        Metric def = new MetricBuilder("governed_definition", MetricDataType.Bytes, DEF_A).timestamp(null).createMetric();
        List<Publication> out = core.onMessage("$sparkplug/certificates/spBv1.0/G1/NBIRTH/E1",
                wire(1000, 0L, def, new MetricBuilder("bdSeq", MetricDataType.Int64, 0L).timestamp(null).createMetric()));
        assertEquals("MISMATCH", last(out, STATUS).get("definition").get("result").asText());
        assertEquals("DIGEST_MISMATCH", last(out, RPM).get("staleReason").asText());
        List<Publication> live = ndata(5, rpm(50));
        assertTrue(live.stream().noneMatch(p -> p.topic().equals(RPM)), "blocked after the restart too");
        JsonNode st = last(live, STATUS);
        assertTrue(st.get("online").asBoolean(), "live DATA still confirms the edge");
        assertFalse(st.get("ready").asBoolean());
    }

    // ---- scenario 16: rollout with the current and the next digest ----------------------------

    @Test void scenario16_rolloutWithBothDigests_opensTheNewGenerationVerifiedWithoutAGap() throws Exception {
        governed(SHA_A, SHA_B);
        assertEquals("VERIFIED", last(nbirth(1000, DEF_A), STATUS).get("definition").get("result").asText());
        ndata(1, rpm(10));
        List<Publication> out = nbirth(2000, DEF_B);
        JsonNode st = last(out, STATUS);
        assertEquals("VERIFIED", st.get("definition").get("result").asText());
        assertTrue(st.get("ready").asBoolean());
        assertTrue(out.stream().noneMatch(p -> p.json().contains("DIGEST_MISMATCH")));
        JsonNode r = last(ndata(1, rpm(20), sample("Temp", MetricDataType.Double, 21.5, 192, 0L)), "uns/v1/G1/E1/_node/Temp");
        assertEquals("LIVE", r.get("state").asText(), "Temp is a member of definition B");
        assertEquals(SHA_B, r.get("definitionSha256").asText());
    }

    // ---- scenario 17: governed sample without Quality -----------------------------------------

    @Test void scenario17_governedSampleWithoutQuality_isRejected_andTheLastValueGoesStale() throws Exception {
        governed(SHA_A);
        nbirth(1000, DEF_A);
        ndata(1, rpm(10));
        List<Publication> out = ndata(2, sample("Rpm", MetricDataType.Int32, 11, null, 0L));
        assertEquals(STATUS, out.get(0).topic(), "_status first: the counter changed");
        assertEquals(1, last(out, STATUS).get("counters").get("rejectedSamples").asInt());
        JsonNode r = last(out, RPM);
        assertEquals("STALE", r.get("state").asText());
        assertEquals("MISSING_METADATA", r.get("staleReason").asText());
        assertEquals(10, r.get("value").asInt(), "the rejected sample is not published");
        assertEquals("LIVE", last(ndata(3, rpm(12)), RPM).get("state").asText(), "a valid sample brings it back");
    }

    /** A Q-wire v1 missing reading: no value, the missing_reason String property, and only the status it received. */
    private static Metric missingSample(String name, MetricDataType type, String reason, Integer quality, Long statusCode) throws Exception {
        PropertySetBuilder p = new PropertySetBuilder();
        if (quality != null) p.addProperty("Quality", new PropertyValue<>(PropertyDataType.Int32, quality));
        if (statusCode != null) p.addProperty("ua_statuscode", new PropertyValue<>(PropertyDataType.UInt32, statusCode));
        p.addProperty("missing_reason", new PropertyValue<>(PropertyDataType.String, reason));
        return new MetricBuilder(name, type, null).properties(p.createPropertySet()).timestamp(null).createMetric();
    }

    @Test void governedMissingReadingWithoutStatus_isPublishedAsMissing_notReplacedByThePreviousValue() throws Exception {
        governed(SHA_A);
        nbirth(1000, DEF_A);
        ndata(1, rpm(10));
        List<Publication> out = ndata(2, missingSample("Rpm", MetricDataType.Int32, "read-failed", null, null));
        JsonNode r = last(out, RPM);
        assertTrue(r.get("value").isNull(), "W5: the previous value is not used any more");
        assertEquals("read-failed", r.get("missing_reason").asText());
        assertFalse(r.has("staleReason"), "not refused as MISSING_METADATA");
        assertTrue(out.stream().noneMatch(p -> p.topic().equals(STATUS)), "no counter changed: nothing was rejected");
    }

    @Test void governedMissingReadingWithMalformedStatus_isStillRejected() throws Exception {
        governed(SHA_A);
        nbirth(1000, DEF_A);
        ndata(1, rpm(10));
        List<Publication> out = ndata(2, missingSample("Rpm", MetricDataType.Int32, "value-absent", 77, 0x80000000L));
        assertEquals(1, last(out, STATUS).get("counters").get("rejectedSamples").asInt(), "Quality must be 192, 0 or 500");
        assertEquals("MISSING_METADATA", last(out, RPM).get("staleReason").asText());
    }

    @Test void governedSampleWithMalformedMetadata_isRejected() throws Exception {
        governed(SHA_A);
        nbirth(1000, DEF_A);
        assertEquals(1, last(ndata(1, sample("Rpm", MetricDataType.Int32, 10, 77, 0L)), STATUS).get("counters").get("rejectedSamples").asInt(),
                "Quality must be 192, 0 or 500");
        assertTrue(ndata(2, sample("Rpm", MetricDataType.Int32, 10, 192, null)).stream().noneMatch(p -> p.topic().equals(RPM)),
                "ua_statuscode missing");
    }

    // ---- notInBirth (§5) ----------------------------------------------------------------------

    @Test void governedDataNotInAnyBirthNorTheDefinition_isRejectedAndCounted() throws Exception {
        governed(SHA_A);
        nbirth(1000, DEF_A);
        List<Publication> out = ndata(1, sample("Pressure", MetricDataType.Double, 1.5, 192, 0L), rpm(10));
        assertEquals(1, last(out, STATUS).get("counters").get("notInBirth").asInt());
        assertTrue(out.stream().noneMatch(p -> p.topic().endsWith("/Pressure")));
        assertEquals("LIVE", last(out, RPM).get("state").asText(), "Rpm is a member of the definition");
        List<Publication> wrongType = ndata(2, sample("Rpm", MetricDataType.Double, 1.0, 192, 0L));
        assertEquals(2, last(wrongType, STATUS).get("counters").get("notInBirth").asInt(), "member name with another type");
    }

    @Test void governedDdataDeclaredInDbirth_isAccepted() throws Exception {
        governed(SHA_A);
        nbirth(1000, DEF_A);
        core.onMessage("spBv1.0/G1/DBIRTH/E1/D1", wire(1000, 1L, sample("Level", MetricDataType.Float, 1.0f, 192, 0L)));
        List<Publication> out = core.onMessage("spBv1.0/G1/DDATA/E1/D1", wire(5000, 2L, sample("Level", MetricDataType.Float, 2.0f, 192, 0L)));
        assertEquals("LIVE", last(out, "uns/v1/G1/E1/D1/Level").get("state").asText(), "declared by the DBIRTH");
    }

    // ---- scenario 18: generic publisher -------------------------------------------------------

    @Test void scenario18_genericPublisher_omitsMissingFields_andIsNeverBlocked() throws Exception {
        core = new JsonBridgeCore("G1", Map.of("E1", new EdgeProfile("generic", Set.of(SHA_A), null, null)));
        JsonNode st = last(nbirth(1000, DEF_B), STATUS);
        assertEquals("generic", st.get("profile").asText());
        assertEquals("MISMATCH", st.get("definition").get("result").asText(), "judged and recorded");
        assertTrue(st.get("ready").asBoolean(), "not blocked");
        JsonNode r = last(ndata(1, new MetricBuilder("Anything", MetricDataType.Int32, 5).timestamp(null).createMetric()), "uns/v1/G1/E1/_node/Anything");
        assertEquals("LIVE", r.get("state").asText());
        assertFalse(r.has("quality"), "no Quality 192 made up");
        assertFalse(r.has("uaStatusCode"));
        assertEquals(0, last(nbirth(3000, DEF_B), STATUS).get("counters").get("rejectedSamples").asInt());
    }

    // ---- configuration ------------------------------------------------------------------------

    @Test void configurationFile_takesTheAllowedSetFromManifests(@TempDir Path dir) throws Exception {
        Files.createDirectories(dir.resolve("recipe/line1-mixer/2.27.0"));
        Files.writeString(dir.resolve("recipe/line1-mixer/2.27.0/manifest.json"),
                "{\"ref\":\"line1-mixer\",\"version\":\"2.27.0\",\"defRef\":\"def.json\",\"contentSha256\":\"" + SHA_A.toUpperCase() + "\"}");
        Files.writeString(dir.resolve("bridge.json"),
                "{\"edges\":{\"E1\":{\"profile\":\"governed\",\"manifests\":[\"recipe/line1-mixer/2.27.0/manifest.json\"],\"allowed\":[\"" + SHA_B + "\"]}}}");
        EdgeProfile p = EdgeProfile.load(dir.resolve("bridge.json")).get("E1");
        assertTrue(p.governed());
        assertEquals(Set.of(SHA_A, SHA_B), p.allowed(), "manifest digest joins the explicit set, lower case");
        assertEquals("line1-mixer", p.ref());
        assertEquals("2.27.0", p.version());
        assertThrows(IllegalArgumentException.class, () -> new EdgeProfile("strict", Set.of(), null, null));
    }
}
