package yggdrasil.sparkplug;

import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;

import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.junit.jupiter.api.Test;

/** A broker that accepts connections and closes them at once (starting up, or behind a proxy) must not use up the client's threads. */
class BridgeReconnectToClosingBrokerTest {

    @Test
    void attemptsThatAreClosedAtOnceFail_andTheClientStillConnectsAfterwards() throws Exception {
        AtomicBoolean ready = new AtomicBoolean();
        ScheduledExecutorService threads = Executors.newScheduledThreadPool(4, r -> { Thread t = new Thread(r); t.setDaemon(true); return t; });
        try (ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            Thread broker = new Thread(() -> serve(server, ready));
            broker.setDaemon(true);
            broker.start();
            String uri = "tcp://127.0.0.1:" + server.getLocalPort();
            MqttClient client = new MqttClient(uri, "closing-broker", new MemoryPersistence(), threads);
            client.setTimeToWait(5000);
            MqttConnectOptions options = new MqttConnectOptions();
            LateHangUpSockets.use(options, uri);
            for (int i = 0; i < 6; i++) {   // more attempts than the pool has threads
                MqttException e = assertThrows(MqttException.class, () -> client.connect(options));
                assertNotEquals(MqttException.REASON_CODE_CLIENT_TIMEOUT, e.getReasonCode(), "attempt " + i + " did not end");
            }
            ready.set(true);
            client.connect(options);
            assertTrue(client.isConnected());
            client.disconnectForcibly(0, 100, false);
            client.close();
        } finally {
            threads.shutdownNow();
        }
    }

    @Test
    void onlyPlainTcpGetsTheSocketFactory() {
        MqttConnectOptions plain = new MqttConnectOptions(), tls = new MqttConnectOptions();
        LateHangUpSockets.use(plain, "TCP://broker:1883");   // paho accepts the scheme in any case
        LateHangUpSockets.use(tls, "ssl://broker:8883");
        assertInstanceOf(LateHangUpSockets.class, plain.getSocketFactory());
        assertNull(tls.getSocketFactory());   // paho refuses a plain factory here
    }

    /** Until ready, closes each connection at once; then answers CONNECT with CONNACK (accepted). */
    private static void serve(ServerSocket server, AtomicBoolean ready) {
        while (true) {
            try {
                Socket s = server.accept();
                if (!ready.get()) { s.close(); continue; }
                s.getInputStream().read(new byte[1024]);
                s.getOutputStream().write(new byte[] {0x20, 2, 0, 0});
                s.getOutputStream().flush();
            } catch (IOException e) {
                return;
            }
        }
    }
}
