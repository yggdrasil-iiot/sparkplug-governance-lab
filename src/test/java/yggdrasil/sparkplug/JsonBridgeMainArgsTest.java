package yggdrasil.sparkplug;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.junit.jupiter.api.Test;

import yggdrasil.sparkplug.uns.JsonBridgeCore;

/** Command line of {@link JsonBridgeMain}: positional arguments, the wait options and {@code --quarantine}. */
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

    @Test void waitOptions_setTheReorderWindowAndTheVanishWait() {
        JsonBridgeMain.Args a = JsonBridgeMain.parse(new String[] {"--window-messages=32", "tcp://h:1883", "--window-millis=250",
                "G1", "--vanish-millis=120000", "b1"});
        assertEquals(List.of("tcp://h:1883", "G1", "b1"), a.positional());
        assertEquals(new JsonBridgeCore.Settings(32, 250, 120_000, JsonBridgeCore.DEFAULT_RECOVERY_MILLIS, false), a.settings());
        assertEquals(127, JsonBridgeMain.parse(new String[] {"--window-messages=127", "a", "b", "c"}).settings().windowMessages(), "upper bound");
        assertEquals(1, JsonBridgeMain.parse(new String[] {"--window-messages=1", "a", "b", "c"}).settings().windowMessages(), "lower bound");
    }

    @Test void usageErrors_returnNull() {
        assertNull(JsonBridgeMain.parse(new String[] {"tcp://h:1883", "G1"}), "too few");
        assertNull(JsonBridgeMain.parse(new String[] {"a", "b", "c", "d", "e"}), "too many");
        assertNull(JsonBridgeMain.parse(new String[] {"--recovery-millis=0", "a", "b", "c"}), "not positive");
        assertNull(JsonBridgeMain.parse(new String[] {"--recovery-millis=x", "a", "b", "c"}), "not a number");
        assertNull(JsonBridgeMain.parse(new String[] {"--quarantine=yes", "a", "b", "c"}), "flag with a value");
        assertNull(JsonBridgeMain.parse(new String[] {"--window-messages=128", "a", "b", "c"}), "window over 127 messages");
        assertNull(JsonBridgeMain.parse(new String[] {"--window-messages=4294967297", "a", "b", "c"}), "window beyond int");
        assertNull(JsonBridgeMain.parse(new String[] {"--window-millis=0", "a", "b", "c"}), "window millis not positive");
        assertNull(JsonBridgeMain.parse(new String[] {"--vanish-millis=-5", "a", "b", "c"}), "vanish not positive");
        assertNull(JsonBridgeMain.parse(new String[] {"--vanish-millis", "a", "b", "c"}), "option without its value");
        assertNull(JsonBridgeMain.parse(new String[] {"--reorder=5", "a", "b", "c"}), "unknown option");
    }
}
