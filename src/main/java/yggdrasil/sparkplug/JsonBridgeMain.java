package yggdrasil.sparkplug;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.function.BiFunction;

import yggdrasil.sparkplug.uns.EdgeProfile;
import yggdrasil.sparkplug.uns.JsonBridgeCore;

/**
 * Runs the Sparkplug-to-JSON bridge as a process until it is stopped.
 *
 * <pre>
 *   java yggdrasil.sparkplug.JsonBridgeMain [--window-messages=&lt;n&gt;] [--window-millis=&lt;n&gt;] [--vanish-millis=&lt;n&gt;]
 *       [--recovery-millis=&lt;n&gt;] [--quarantine] &lt;broker&gt; &lt;group&gt; &lt;bridgeId&gt; [&lt;profiles.json&gt;]
 * </pre>
 *
 * Without a configuration file every edge runs as {@code generic}; the file format is the one
 * {@link EdgeProfile#load(Path)} reads. {@code --recovery-millis} sets how long an edge may wait for its certificate
 * NBIRTH before its {@code _status} reports the recovery overdue (default
 * {@value JsonBridgeCore#DEFAULT_RECOVERY_MILLIS} ms). {@code --window-messages} (1..127, default
 * {@value JsonBridgeCore#DEFAULT_WINDOW_MESSAGES}) and {@code --window-millis} (default
 * {@value JsonBridgeCore#DEFAULT_WINDOW_MILLIS} ms) set the seq reorder window, and {@code --vanish-millis} (default
 * {@value JsonBridgeCore#DEFAULT_VANISH_MILLIS} ms) how long a vanished metric waits to be marked and again to be
 * cleared. {@code --quarantine} publishes the values a {@code governed} edge has blocked to the non-retained
 * quarantine topic. Options may stand in any position; each value must be a positive integer. Exit code 2 on a usage
 * error or an unreadable configuration.
 */
public final class JsonBridgeMain {

    static final String USAGE = "usage: JsonBridgeMain [--window-messages=<n>] [--window-millis=<n>] [--vanish-millis=<n>]"
            + " [--recovery-millis=<n>] [--quarantine] <broker> <group> <bridgeId> [<profiles.json>]";
    private static final String QUARANTINE = "--quarantine";
    /** Options taking a positive number, each applied to the settings parsed so far. */
    private static final Map<String, BiFunction<JsonBridgeCore.Settings, Long, JsonBridgeCore.Settings>> NUMBERS = Map.of(
            "--window-messages=", (s, v) -> s.withWindowMessages(v > Integer.MAX_VALUE ? 0 : v.intValue()),
            "--window-millis=", JsonBridgeCore.Settings::withWindowMillis,
            "--vanish-millis=", JsonBridgeCore.Settings::withVanishMillis,
            "--recovery-millis=", JsonBridgeCore.Settings::withRecoveryMillis);

    private JsonBridgeMain() {
    }

    /** Parsed command line: positional arguments and the bridge settings. */
    record Args(List<String> positional, JsonBridgeCore.Settings settings) { }

    /** @return the parsed arguments, or null on a usage error */
    static Args parse(String[] args) {
        List<String> positional = new ArrayList<>();
        JsonBridgeCore.Settings settings = JsonBridgeCore.Settings.DEFAULTS;
        for (String a : args) {
            String option = a.startsWith("--") && a.contains("=") ? a.substring(0, a.indexOf('=') + 1) : null;
            if (option != null && NUMBERS.containsKey(option)) {
                Long value = positive(a.substring(option.length()));
                if (value == null) return null;
                try {
                    settings = NUMBERS.get(option).apply(settings, value);
                } catch (IllegalArgumentException e) {
                    return null;   // out of range, e.g. a reorder window over 127 messages
                }
            } else if (a.equals(QUARANTINE)) {
                settings = settings.withQuarantine(true);
            } else if (a.startsWith("--")) {
                return null;
            } else {
                positional.add(a);
            }
        }
        if (positional.size() < 3 || positional.size() > 4) return null;
        return new Args(List.copyOf(positional), settings);
    }

    /** A positive number of milliseconds, or null. */
    private static Long positive(String text) {
        try {
            long v = Long.parseLong(text);
            return v > 0 ? v : null;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    public static void main(String[] argv) throws Exception {
        Args args = parse(argv);
        if (args == null) {
            System.err.println(USAGE);
            System.exit(2);
            return;
        }
        List<String> p = args.positional();
        final Map<String, EdgeProfile> profiles;
        try {
            profiles = p.size() == 4 ? EdgeProfile.load(Path.of(p.get(3))) : Map.of();
        } catch (Exception e) {
            System.err.println("[BRIDGE] cannot read " + p.get(3) + ": " + e.getMessage());
            System.exit(2);
            return;
        }
        JsonBridgeCore.Settings s = args.settings();
        SparkplugToJsonBridge bridge = new SparkplugToJsonBridge(p.get(1), p.get(2), profiles, s);
        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                bridge.close();
            } catch (Exception e) {
                System.err.println("[BRIDGE] close failed: " + e.getMessage());
            }
            stopped.countDown();
        }));
        bridge.connect(p.get(0));
        System.out.println("[BRIDGE] running: group " + p.get(1) + ", bridge " + p.get(2) + ", profiles " + profiles.keySet()
                + ", window " + s.windowMessages() + " messages / " + s.windowMillis() + " ms, vanish " + s.vanishMillis()
                + " ms, recovery " + s.recoveryMillis() + " ms, quarantine " + (s.quarantine() ? "on" : "off"));
        stopped.await();
    }
}
