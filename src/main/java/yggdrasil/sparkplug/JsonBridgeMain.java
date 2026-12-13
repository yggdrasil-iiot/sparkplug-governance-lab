package yggdrasil.sparkplug;

import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

import yggdrasil.sparkplug.uns.EdgeProfile;

/**
 * Runs the Sparkplug-to-JSON bridge as a process until it is stopped.
 *
 * <pre>
 *   java yggdrasil.sparkplug.JsonBridgeMain &lt;broker&gt; &lt;group&gt; &lt;bridgeId&gt; [&lt;profiles.json&gt;]
 * </pre>
 *
 * Without a configuration file every edge runs as {@code generic}; the file format is the one
 * {@link EdgeProfile#load(Path)} reads. Exit code 2 on a usage error or an unreadable configuration.
 */
public final class JsonBridgeMain {

    private JsonBridgeMain() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 4) {
            System.err.println("usage: JsonBridgeMain <broker> <group> <bridgeId> [<profiles.json>]");
            System.exit(2);
        }
        final Map<String, EdgeProfile> profiles;
        try {
            profiles = args.length == 4 ? EdgeProfile.load(Path.of(args[3])) : Map.of();
        } catch (Exception e) {
            System.err.println("[BRIDGE] cannot read " + args[3] + ": " + e.getMessage());
            System.exit(2);
            return;
        }
        SparkplugToJsonBridge bridge = new SparkplugToJsonBridge(args[1], args[2], profiles);
        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                bridge.close();
            } catch (Exception e) {
                System.err.println("[BRIDGE] close failed: " + e.getMessage());
            }
            stopped.countDown();
        }));
        bridge.connect(args[0]);
        System.out.println("[BRIDGE] running: group " + args[1] + ", bridge " + args[2] + ", profiles " + profiles.keySet());
        stopped.await();
    }
}
