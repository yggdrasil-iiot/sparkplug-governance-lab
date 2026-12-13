package yggdrasil.sparkplug;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

import yggdrasil.sparkplug.uns.EdgeProfile;
import yggdrasil.sparkplug.uns.JsonBridgeCore;

/**
 * Runs the Sparkplug-to-JSON bridge as a process until it is stopped.
 *
 * <pre>
 *   java yggdrasil.sparkplug.JsonBridgeMain [--recovery-millis=&lt;n&gt;] [--quarantine] &lt;broker&gt; &lt;group&gt; &lt;bridgeId&gt; [&lt;profiles.json&gt;]
 * </pre>
 *
 * Without a configuration file every edge runs as {@code generic}; the file format is the one
 * {@link EdgeProfile#load(Path)} reads. {@code --recovery-millis} sets how long an edge may wait for its certificate
 * NBIRTH before its {@code _status} reports the recovery overdue (default
 * {@value JsonBridgeCore#DEFAULT_RECOVERY_MILLIS} ms). {@code --quarantine} publishes the values a {@code governed}
 * edge has blocked to the non-retained quarantine topic. Options may stand in any position. Exit code 2 on a usage
 * error or an unreadable configuration.
 */
public final class JsonBridgeMain {

    static final String USAGE = "usage: JsonBridgeMain [--recovery-millis=<n>] [--quarantine] <broker> <group> <bridgeId> [<profiles.json>]";
    private static final String RECOVERY = "--recovery-millis=";
    private static final String QUARANTINE = "--quarantine";

    private JsonBridgeMain() {
    }

    /** Parsed command line: positional arguments and the bridge settings. */
    record Args(List<String> positional, JsonBridgeCore.Settings settings) { }

    /** @return the parsed arguments, or null on a usage error */
    static Args parse(String[] args) {
        List<String> positional = new ArrayList<>();
        JsonBridgeCore.Settings settings = JsonBridgeCore.Settings.DEFAULTS;
        for (String a : args) {
            if (a.startsWith(RECOVERY)) {
                Long millis = positive(a.substring(RECOVERY.length()));
                if (millis == null) return null;
                settings = settings.withRecoveryMillis(millis);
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
                + ", recovery " + s.recoveryMillis() + " ms, quarantine " + (s.quarantine() ? "on" : "off"));
        stopped.await();
    }
}
