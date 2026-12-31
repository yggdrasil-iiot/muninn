package yggdrasil.muninn;

import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.BlockingQueue;
import java.util.function.Consumer;

import javax.net.ssl.SSLException;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.eclipse.tahu.message.SparkplugBPayloadDecoder;
import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.SparkplugBPayload;

/**
 * Paho v3 {@link EdgeSession.Transport}. Every CONNECT is a new clean session as
 * {@code muninn-edge-<edge>} with the session's NDEATH Will. Incoming messages are only translated
 * into {@link EdgeSession.Event}s on the queue — the session thread decides what they mean.
 */
public final class PahoTransport implements ReconnectSession.Link, MqttCallback {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String broker;
    private final String clientId;
    private final Consumer<EdgeSession.Event> events;
    private final Consumer<byte[]> confirmations;
    private final int keepAliveS;
    private final long publishLimitMs;
    private volatile MqttClient client;

    public PahoTransport(String broker, String edge, BlockingQueue<EdgeSession.Event> events) {
        this(broker, edge, events::add, c -> { }, MqttConnectOptions.KEEP_ALIVE_INTERVAL_DEFAULT, -1);
    }

    /**
     * @param confirmations  payloads of the store-confirmation topic, if the session subscribes to it
     * @param publishLimitMs how long one publish may block before it fails; -1 for no limit
     */
    PahoTransport(String broker, String edge, Consumer<EdgeSession.Event> events, Consumer<byte[]> confirmations,
            int keepAliveS, long publishLimitMs) {
        this.broker = broker;
        this.clientId = "muninn-edge-" + edge;
        this.events = events;
        this.confirmations = confirmations;
        this.keepAliveS = keepAliveS;
        this.publishLimitMs = publishLimitMs;
    }

    @Override
    public void connect(String willTopic, byte[] willPayload) throws Exception {
        MqttConnectOptions o = new MqttConnectOptions();
        o.setCleanSession(true);
        o.setWill(willTopic, willPayload, 1, false);
        o.setKeepAliveInterval(keepAliveS);
        // By default Paho answers a failed 3.1.1 CONNECT with a 3.1 one, which would repeat the bdSeq of the Will.
        o.setMqttVersion(MqttConnectOptions.MQTT_VERSION_3_1_1);
        LateHangUpSockets.use(o, broker);
        client = new MqttClient(broker, clientId, new MemoryPersistence());
        client.setCallback(this);
        try {
            client.connect(o);
        } catch (MqttException e) {
            throw reachedNoBroker(e) ? new EdgeSession.NotSent(e) : e;
        }
        client.setTimeToWait(publishLimitMs);
    }

    /**
     * Paho opens the socket, with TLS its handshake too, and then sends the CONNECT. A refused socket has its own reason. Under reason 0
     * with a cause come the other failures of the opening, but also an answer that cannot be parsed (an EOFException): so only the causes
     * that belong to a socket count. A socket that fails later has reason 32109.
     */
    static boolean reachedNoBroker(MqttException e) {
        Throwable c = e.getCause();
        return e.getReasonCode() == MqttException.REASON_CODE_SERVER_CONNECT_ERROR
                || e.getReasonCode() == MqttException.REASON_CODE_CLIENT_EXCEPTION
                && (c instanceof UnknownHostException || c instanceof SocketException || c instanceof SocketTimeoutException
                    || c instanceof SSLException);
    }

    @Override
    public void subscribe(String topicFilter) throws Exception {
        client.subscribe(topicFilter, 1);
    }

    @Override
    public void publish(String topic, byte[] payload, int qos) throws Exception {
        client.publish(topic, payload, qos, false);
    }

    @Override
    public void disconnect() throws Exception {
        if (client != null) {
            if (client.isConnected()) {
                client.disconnect();
            }
            client.close();
            client = null;
        }
    }

    @Override
    public void abandon() {
        MqttClient c = client;
        client = null;
        if (c == null) {
            return;
        }
        try {
            if (c.isConnected()) {
                c.disconnectForcibly(0, 500, false);
            }
        } catch (Exception e) {
            // The socket goes either way; close(true) below frees what is left.
        }
        try {
            c.close(true);
        } catch (Exception e) {
            System.out.println("[MUNINN] mqtt client not closed: " + e.getMessage());
        }
    }

    @Override
    public void messageArrived(String topic, MqttMessage m) {
        if (topic.startsWith("yggdrasil/stored/v1/")) {
            confirmations.accept(m.getPayload());
            return;
        }
        EdgeSession.Event e = translate(topic, m.getPayload());
        if (e != null) {
            events.accept(e);
        }
    }

    /** NCMD rebirth and host STATE become events; anything else is logged and dropped. */
    static EdgeSession.Event translate(String topic, byte[] payload) {
        String[] parts = topic.split("/");
        try {
            if (parts.length == 3 && "STATE".equals(parts[1])) {
                JsonNode s = MAPPER.readTree(new String(payload, StandardCharsets.UTF_8));
                if (s.path("online").isBoolean() && s.path("timestamp").canConvertToLong()) {
                    return new EdgeSession.HostState(s.path("online").asBoolean(), s.path("timestamp").asLong());
                }
            } else if (parts.length == 4 && "NCMD".equals(parts[2])) {
                SparkplugBPayload p = new SparkplugBPayloadDecoder().buildFromByteArray(payload, null);
                for (Metric metric : p.getMetrics()) {
                    if (SparkplugCodec.REBIRTH.equals(metric.getName()) && Boolean.TRUE.equals(metric.getValue())) {
                        return new EdgeSession.Rebirth();
                    }
                }
            }
        } catch (Exception ex) {
            System.out.println("[MUNINN] ignored malformed " + topic + ": " + ex.getMessage());
            return null;
        }
        System.out.println("[MUNINN] ignored " + topic);
        return null;
    }

    @Override
    public void connectionLost(Throwable cause) {
        System.out.println("[MUNINN] connection lost: " + cause.getMessage());
        events.accept(new EdgeSession.ConnectionLost(String.valueOf(cause.getMessage())));
    }

    @Override
    public void deliveryComplete(IMqttDeliveryToken token) {
        // no-op
    }
}
