package yggdrasil.sparkplug;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.junit.jupiter.api.Test;

import yggdrasil.sparkplug.uns.JsonBridgeCore;

/** Command line of {@link JsonBridgeMain}: positional arguments, {@code --recovery-millis} and {@code --quarantine}. */
class JsonBridgeMainArgsTest {

    @Test void positionalOnly_usesTheDefaults() {
        JsonBridgeMain.Args a = JsonBridgeMain.parse(new String[] {"tcp://h:1883", "G1", "b1"});
        assertEquals(List.of("tcp://h:1883", "G1", "b1"), a.positional());
        assertEquals(JsonBridgeCore.Settings.DEFAULTS, a.settings());
        assertFalse(a.settings().quarantine());
    }

    @Test void options_areReadInAnyPosition() {
        JsonBridgeMain.Args a = JsonBridgeMain.parse(new String[] {"tcp://h:1883", "--recovery-millis=5000", "G1", "b1", "--quarantine", "p.json"});
        assertEquals(List.of("tcp://h:1883", "G1", "b1", "p.json"), a.positional());
        assertEquals(5000, a.settings().recoveryMillis());
        assertTrue(a.settings().quarantine());
        assertEquals(JsonBridgeCore.DEFAULT_VANISH_MILLIS, a.settings().vanishMillis());
    }

    @Test void usageErrors_returnNull() {
        assertNull(JsonBridgeMain.parse(new String[] {"tcp://h:1883", "G1"}), "too few");
        assertNull(JsonBridgeMain.parse(new String[] {"a", "b", "c", "d", "e"}), "too many");
        assertNull(JsonBridgeMain.parse(new String[] {"--recovery-millis=0", "a", "b", "c"}), "not positive");
        assertNull(JsonBridgeMain.parse(new String[] {"--recovery-millis=x", "a", "b", "c"}), "not a number");
        assertNull(JsonBridgeMain.parse(new String[] {"--quarantine=yes", "a", "b", "c"}), "flag with a value");
        assertNull(JsonBridgeMain.parse(new String[] {"--vanish-millis=5", "a", "b", "c"}), "unknown option");
    }
}
