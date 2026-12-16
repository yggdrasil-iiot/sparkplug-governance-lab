package yggdrasil.sparkplug.uns;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Byte copies of contracts owned by other repositories (docs/contracts/upstream/pins.json). The JSON bridge follows
 * Muninn's Q-wire contract, which lives in Muninn's repository; this repository keeps a copy, and every copy must
 * still hash to its pin. CI also fetches the producer's file at the pinned commit and compares it with the pin.
 */
class ContractPinsTest {

    private static final Path UPSTREAM = Path.of("docs/contracts/upstream");

    @Test void everyCopyMatchesItsPin() throws Exception {
        JsonNode contracts = new ObjectMapper().readTree(UPSTREAM.resolve("pins.json").toFile()).path("contracts");
        assertTrue(contracts.isArray() && contracts.size() > 0, "pins.json lists no contract");
        for (JsonNode c : contracts) {
            String name = c.path("name").asText();
            assertTrue(c.path("commit").asText().matches("[0-9a-f]{40}"), "commit of " + name + " is not a full SHA");
            assertTrue(c.path("sha256").asText().matches("[0-9a-f]{64}"), "sha256 of " + name + " is not a SHA-256");
            Path copy = Path.of(c.path("copy").asText());
            assertTrue(Files.isRegularFile(copy), "missing copy " + copy);
            String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(copy)));
            assertEquals(c.path("sha256").asText(), hash, "copy of " + name + " differs from its pin");
        }
    }

    @Test void theQWireContractIsPinned() throws Exception {
        JsonNode contracts = new ObjectMapper().readTree(UPSTREAM.resolve("pins.json").toFile()).path("contracts");
        boolean found = false;
        for (JsonNode c : contracts) {
            if (!"q-wire".equals(c.path("name").asText())) continue;
            found = true;
            assertEquals("yggdrasil-iiot/muninn", c.path("producer").asText());
            assertEquals("docs/contracts/q-wire.md", c.path("path").asText());
        }
        assertTrue(found, "JsonBridgeCore implements Q-wire v1, so pins.json must list it");
    }
}
