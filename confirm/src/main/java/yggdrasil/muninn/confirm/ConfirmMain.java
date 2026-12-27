package yggdrasil.muninn.confirm;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

/**
 * Tells each edge which of its numbered samples reached Kafka.
 *
 * <pre>
 *   muninn-confirm --kafka host:9092 --mqtt tcp://host:1883 --lookback-ms N
 *     [--messages-topic ot.messages] [--dead-letter-topic ot.dead-letter]
 *     [--interval-ms 1000] [--refresh-ms 10000] [--client-id muninn-confirm]
 * </pre>
 * It reads the two topics from {@code lookback-ms} ago, commits no offsets and keeps no file: after a
 * restart it reads the same records again. It writes nothing to Kafka, and to MQTT only the
 * confirmation topics; it never sends an NCMD. While MQTT or Kafka is away it keeps trying. Exit 0 on
 * a stop signal, 1 on a failure it cannot wait out, 2 on wrong arguments.
 */
public final class ConfirmMain {

    private static final long PARTITIONS_MS = 60_000;

    private final Map<String, String> args;
    private final String messages;
    private final String deadLetters;
    private final long lookbackMs;
    private final StoredNumbers stored = new StoredNumbers();
    private final Set<TopicPartition> assigned = new HashSet<>();
    private volatile boolean stop;

    private MqttClient mqtt;
    private long mqttRetryAt;
    private long mqttWait = 1_000;

    ConfirmMain(Map<String, String> args) {
        this.args = args;
        this.messages = args.getOrDefault("messages-topic", "ot.messages");
        this.deadLetters = args.getOrDefault("dead-letter-topic", "ot.dead-letter");
        this.lookbackMs = Long.parseLong(args.get("lookback-ms"));
    }

    public static void main(String[] argv) {
        Map<String, String> a = new TreeMap<>();
        Set<String> known = Set.of("kafka", "mqtt", "lookback-ms", "messages-topic", "dead-letter-topic", "interval-ms",
                "refresh-ms", "client-id");
        for (int i = 0; i < argv.length; i += 2) {
            if (!argv[i].startsWith("--") || !known.contains(argv[i].substring(2)) || i + 1 >= argv.length) {
                usage("unexpected argument " + argv[i]);
            }
            a.put(argv[i].substring(2), argv[i + 1]);
        }
        if (!a.containsKey("kafka") || !a.containsKey("mqtt") || !a.containsKey("lookback-ms")) {
            usage("--kafka, --mqtt and --lookback-ms are required");
        }
        for (String k : List.of("lookback-ms", "interval-ms", "refresh-ms")) {
            if (a.containsKey(k) && !a.get(k).matches("[1-9][0-9]{0,15}")) {
                usage("--" + k + " needs a whole number above 0");
            }
        }
        ConfirmMain main = new ConfirmMain(a);
        CountDownLatch done = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            main.stop = true;
            try {
                done.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
        int code = 0;
        try {
            main.run();
        } catch (Exception e) {
            log("failed: " + e);
            code = 1;
        } finally {
            done.countDown();
        }
        if (code != 0) {
            Runtime.getRuntime().halt(code);
        }
    }

    private void run() throws Exception {
        long interval = Long.parseLong(args.getOrDefault("interval-ms", "1000"));
        long refresh = Long.parseLong(args.getOrDefault("refresh-ms", "10000"));
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, args.get("kafka"));
        p.put(ConsumerConfig.CLIENT_ID_CONFIG, args.getOrDefault("client-id", "muninn-confirm"));
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(p)) {
            long nextPartitions = 0;
            long nextSend = 0;
            long nextRefresh = 0;
            while (!stop) {
                long now = System.currentTimeMillis();
                if (now >= nextPartitions) {
                    boolean both = assign(consumer, now);
                    nextPartitions = now + (both ? PARTITIONS_MS : 1_000);
                }
                if (assigned.isEmpty()) {
                    Thread.sleep(200);
                } else {
                    for (ConsumerRecord<byte[], byte[]> r : consumer.poll(Duration.ofMillis(200))) {
                        apply(r);
                    }
                }
                now = System.currentTimeMillis();
                if (now >= nextSend) {
                    nextSend = now + interval;
                    stored.expire(now - lookbackMs);
                    boolean all = now >= nextRefresh;
                    if (send(all) && all) {
                        nextRefresh = now + refresh;
                    }
                }
            }
        } finally {
            dropMqtt();
        }
        log("stopped");
    }

    /** Takes up partitions not read yet; {@code true} once both topics exist. */
    private boolean assign(KafkaConsumer<byte[], byte[]> consumer, long now) {
        List<TopicPartition> fresh = new ArrayList<>();
        boolean both = true;
        for (String topic : List.of(messages, deadLetters)) {
            List<PartitionInfo> parts;
            try {
                parts = consumer.partitionsFor(topic, Duration.ofSeconds(5));
            } catch (org.apache.kafka.common.errors.TimeoutException e) {
                parts = null;
            }
            both &= parts != null && !parts.isEmpty();
            for (PartitionInfo i : parts == null ? List.<PartitionInfo>of() : parts) {
                TopicPartition tp = new TopicPartition(topic, i.partition());
                if (!assigned.contains(tp)) {
                    fresh.add(tp);
                }
            }
        }
        if (fresh.isEmpty()) {
            return both;
        }
        Map<TopicPartition, Long> since = new HashMap<>();
        fresh.forEach(tp -> since.put(tp, Math.max(0, now - lookbackMs)));
        Map<TopicPartition, OffsetAndTimestamp> at;
        Map<TopicPartition, Long> ends;
        try {
            ends = consumer.endOffsets(fresh);   // before the search, so a record written meanwhile is not skipped
            at = consumer.offsetsForTimes(since);
        } catch (org.apache.kafka.common.errors.TimeoutException e) {
            return false;
        }
        assigned.addAll(fresh);
        consumer.assign(assigned);   // keeps the position of the partitions it already had
        for (TopicPartition tp : fresh) {
            OffsetAndTimestamp o = at.get(tp);
            consumer.seek(tp, o == null ? ends.get(tp) : o.offset());
        }
        log("reading " + fresh.size() + " partitions of " + messages + " and " + deadLetters);
        return both;
    }

    private void apply(ConsumerRecord<byte[], byte[]> r) {
        if (r.value() == null) {
            return;
        }
        if (r.topic().equals(messages)) {
            stored.message(r.value(), r.timestamp());
        } else {
            stored.deadLetter(header(r, "forseti.reason"), header(r, "forseti.edge"), header(r, "forseti.device"),
                    r.value(), r.timestamp());
        }
    }

    private static String header(ConsumerRecord<byte[], byte[]> r, String name) {
        Header h = r.headers().lastHeader(name);
        return h == null || h.value() == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    /** {@code false} while MQTT is away; what was not sent stays pending. */
    private boolean send(boolean all) {
        long now = System.currentTimeMillis();
        try {
            if (mqtt == null || !mqtt.isConnected()) {
                if (now < mqttRetryAt) {
                    return false;
                }
                dropMqtt();
                connectMqtt();
            }
            for (StoredNumbers.Confirmation c : stored.pending(all)) {
                mqtt.publish(c.topic(), c.payload(), 1, false);
                stored.sent(c);
            }
            return true;
        } catch (MqttException e) {
            log("MQTT away: " + e);
            dropMqtt();
            mqttRetryAt = now + mqttWait;
            mqttWait = Math.min(30_000, mqttWait * 2);
            return false;
        }
    }

    void connectMqtt() throws MqttException {
        mqtt = new MqttClient(args.get("mqtt"), args.getOrDefault("client-id", "muninn-confirm"),
                new MemoryPersistence());
        MqttConnectOptions o = new MqttConnectOptions();
        o.setCleanSession(true);
        o.setConnectionTimeout(5);
        LateHangUpSockets.use(o, args.get("mqtt"));
        mqtt.connect(o);
        mqtt.setTimeToWait(5_000);
        mqttWait = 1_000;
        log("confirming on " + args.get("mqtt"));
    }

    void dropMqtt() {
        MqttClient c = mqtt;
        mqtt = null;
        if (c == null) {
            return;
        }
        try {
            if (c.isConnected()) {
                c.disconnectForcibly(500, 500);
            }
            c.close(true);
        } catch (MqttException e) {
            log("MQTT client not closed: " + e);
        }
    }

    private static void usage(String why) {
        System.err.println("muninn-confirm: " + why);
        System.err.println("  --kafka <host:port> --mqtt <url> --lookback-ms N [--messages-topic T] "
                + "[--dead-letter-topic T] [--interval-ms N] [--refresh-ms N] [--client-id id]");
        System.exit(2);
    }

    private static void log(String m) {
        System.out.println("[CONFIRM] " + m);
        System.out.flush();
    }
}
