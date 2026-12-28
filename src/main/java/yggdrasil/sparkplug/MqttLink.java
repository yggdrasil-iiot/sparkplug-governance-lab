package yggdrasil.sparkplug;

import java.util.Arrays;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

/**
 * One MQTT connection that is opened again, every {@link #RETRY_MILLIS}, until {@link #close()}.
 * Paho 1.2.5's own automatic reconnect is not used: its delay is one static field for all clients, it does not notice
 * a broker that stops answering a SUBSCRIBE or PUBLISH, and a client stuck while connecting cannot connect again.
 * Here every wait is limited, a connection that fails is given up, and each attempt starts with a new client.
 */
final class MqttLink implements AutoCloseable {

    static final long RETRY_MILLIS = 1000;
    static final int WAIT_SECONDS = 10;
    private static final int THREADS = 8;   // a client needs a receiver, a sender, a callback, a connect and a ping task

    /** What to do with a connection; an exception from {@link #opened} or {@link #connected} gives it up. */
    interface Work {
        void opened() throws Exception;
        /** After each {@link #opened} and then every {@link #RETRY_MILLIS} while connected. */
        default void connected() throws Exception { }
        /**
         * Once per connection lost after its {@link #opened} (not for an attempt that failed), holding the lock, before
         * anything of a later one; must not wait or publish.
         */
        default void lost() { }
        /** While false no connection is opened; see {@link #drop()}. */
        default boolean wanted() { return true; }
        default void arrived(String topic, MqttMessage message) { }
    }

    private final String broker;
    private final String clientId;
    private final MqttConnectOptions options;
    private final int waitSeconds;   // for a CONNACK, SUBACK or PUBACK
    private final Object lock;
    private final Work work;
    private final ScheduledExecutorService keeper;
    private volatile Client current;
    private volatile Client ready;   // the connection whose opened() succeeded
    private volatile boolean closed;
    private String reported;

    private record Client(MqttClient mqtt, ScheduledThreadPoolExecutor threads) { }

    /** @param lock held while the current client changes and while {@code lost} and {@code arrived} run */
    MqttLink(String broker, String clientId, MqttConnectOptions options, int waitSeconds, Object lock, Work work) {
        this.broker = broker;
        this.clientId = clientId;
        this.options = options;
        this.waitSeconds = waitSeconds;
        this.lock = lock;
        this.work = work;
        keeper = daemon(clientId + "-link", 1);
        options.setCleanSession(true);
        options.setMqttVersion(MqttConnectOptions.MQTT_VERSION_3_1_1);   // else paho also tries 3.1, which cannot refuse a subscription, and may stay with it
        options.setAutomaticReconnect(false);
        options.setConnectionTimeout(waitSeconds);
        LateHangUpSockets.use(options, broker);
    }

    /** Opens the connection now, trying up to {@code attempts} times, and keeps it open from then on. */
    void start(int attempts) throws Exception {
        for (int i = 1; ; i++) {
            try {
                pass();
                break;
            } catch (Exception e) {
                if (closed || i >= attempts) throw e;
                System.out.println("[BRIDGE] " + clientId + ": " + e.getMessage() + " (trying again)");
                Thread.sleep(RETRY_MILLIS);
            }
        }
        synchronized (lock) {
            if (!closed) keeper.scheduleWithFixedDelay(this::keep, RETRY_MILLIS, RETRY_MILLIS, TimeUnit.MILLISECONDS);
        }
    }

    private void keep() {
        try {
            pass();
            reported = null;
        } catch (Exception e) {
            String what = String.valueOf(e.getMessage());
            if (!closed && !what.equals(reported)) System.out.println("[BRIDGE] " + clientId + ": " + what + " (trying again)");
            reported = what;   // one line per kind of failure, not one per second
        }
    }

    private void pass() throws Exception {
        if (!work.wanted()) return;
        Client c = current;
        if (c != null && !c.mqtt.isConnected()) {   // lost without a callback
            giveUp(c);
            c = null;
        }
        if (c == null) c = open();
        if (c == null) return;
        try {
            if (ready != c) {
                work.opened();
                ready = c;
            }
            work.connected();
        } catch (Exception e) {
            giveUp(c);
            throw e;
        }
    }

    /** @return null when no connection is wanted any more */
    private Client open() throws MqttException {
        ScheduledThreadPoolExecutor threads = daemon(clientId + "-mqtt", THREADS);
        Client c = new Client(new MqttClient(broker, clientId, new MemoryPersistence(), threads), threads);
        c.mqtt.setTimeToWait(waitSeconds * 1000L);
        c.mqtt.setCallback(new MqttCallback() {
            @Override public void connectionLost(Throwable cause) {
                System.out.println("[BRIDGE] " + clientId + " connection lost: " + cause.getMessage() + " (reconnecting)");
                giveUp(c);
            }
            @Override public void messageArrived(String topic, MqttMessage m) {
                synchronized (lock) { if (c == current) work.arrived(topic, m); }   // nothing of a connection given up
            }
            @Override public void deliveryComplete(IMqttDeliveryToken token) { }
        });
        synchronized (lock) {
            if (closed) {
                threads.shutdownNow();
                throw new IllegalStateException("closed");
            }
            if (!work.wanted()) {   // since pass() asked
                threads.shutdownNow();
                return null;
            }
            current = c;   // before connecting, so a loss right after it is not missed
        }
        try {
            c.mqtt.connect(options);
        } catch (MqttException e) {
            giveUp(c);
            throw e;
        }
        return c;
    }

    /** Ends a connection for good, if it is still the current one; the next pass opens another. */
    private void giveUp(Client c) {
        synchronized (lock) {
            if (c != current) return;
            current = null;
            if (c == ready) work.lost();
        }
        discard(c);
    }

    /** Gives up the current connection; another is opened as soon as {@link Work#wanted()}. */
    void drop() {
        synchronized (lock) {   // a connection being opened is either seen here, or asks wanted() after this
            if (current != null) giveUp(current);
        }
    }

    /** On a thread of its own: paho waits here for its threads, and they may wait for the lock or never end. */
    private void discard(Client c) {
        Thread t = new Thread(() -> {
            try {
                c.mqtt.disconnectForcibly(0, 1000, false);   // no DISCONNECT: the broker publishes the Will
            } catch (Exception e) {
                // not connected any more
            }
            try {   // a connect that still runs waits for its threads for ever once they are gone
                for (long end = System.nanoTime() + waitSeconds * 1_000_000_000L; c.threads.getActiveCount() > 0 && System.nanoTime() < end; ) Thread.sleep(20);
                c.mqtt.close(true);
            } catch (Exception e) {
                // paho still holds it; nothing of it is used again
            }
            c.threads.shutdownNow();
        }, clientId + "-discard");
        t.setDaemon(true);
        t.start();
    }

    /** Publishes and waits for the broker's answer; without one in time the connection is given up. */
    void publish(String topic, byte[] payload, int qos, boolean retained) throws MqttException {
        Client c = current;
        if (c == null || !c.mqtt.isConnected()) throw new MqttException(MqttException.REASON_CODE_CLIENT_NOT_CONNECTED);
        try {
            c.mqtt.publish(topic, payload, qos, retained);
        } catch (MqttException e) {
            giveUp(c);
            throw e;
        }
    }

    /** Subscribes at QoS 1 and returns, per filter, whether the broker granted it: paho does not report a refusal. */
    boolean[] subscribe(String... filters) throws MqttException {
        Client c = current;
        if (c == null) throw new MqttException(MqttException.REASON_CODE_CLIENT_NOT_CONNECTED);
        int[] qos = new int[filters.length];
        Arrays.fill(qos, 1);
        boolean[] granted = new boolean[filters.length];
        try {
            c.mqtt.subscribe(filters, qos);
        } catch (MqttException e) {
            if (e.getReasonCode() != MqttException.REASON_CODE_SUBSCRIBE_FAILED) throw e;   // a single filter is reported
            return granted;
        }
        for (int i = 0; i < qos.length; i++) granted[i] = qos[i] != 0x80;
        return granted;
    }

    void unsubscribe(String filter) throws MqttException {
        Client c = current;
        if (c == null) throw new MqttException(MqttException.REASON_CODE_CLIENT_NOT_CONNECTED);
        c.mqtt.unsubscribe(filter);
    }

    /** Stops keeping the connection and ends it with a DISCONNECT; never throws and never waits for a reconnect. */
    @Override public void close() {
        Client c;
        synchronized (lock) {
            closed = true;
            c = current;
            current = null;
        }
        keeper.shutdownNow();
        if (c == null) return;
        try {
            c.mqtt.disconnectForcibly(0, 1000, true);
        } catch (Exception e) {
            // not connected
        }
        discard(c);
    }

    private static ScheduledThreadPoolExecutor daemon(String name, int threads) {
        return new ScheduledThreadPoolExecutor(threads, r -> { Thread t = new Thread(r, name); t.setDaemon(true); return t; });
    }
}
