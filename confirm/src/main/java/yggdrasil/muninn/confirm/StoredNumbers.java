package yggdrasil.muninn.confirm;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.eclipse.tahu.protobuf.SparkplugBProto;

/**
 * What Kafka holds of each sample stream, and the confirmation that says so
 * ({@code docs/contracts/store-confirmation.md}). It is fed the records of the bridge's message and
 * dead-letter topics and keeps nothing that cannot be read from Kafka again. It judges no sample: a
 * number is confirmed because its record is there, whatever the record says.
 */
final class StoredNumbers {

    static final int VERSION = 1;

    /** Ranges in one confirmation. A change sends the newest; the refresh sends all, in several messages. */
    static final int MAX_RANGES = 256;

    private static final long MAX_SEQ = (1L << 53) - 1;
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final class Stream {
        final String topic;
        final TreeMap<Long, Long> ranges = new TreeMap<>();
        Long unborn;
        long seenAt;
        boolean changed;

        Stream(String topic) {
            this.topic = topic;
        }
    }

    /** By edge, device and stream: the stream alone is unique, but a forged one must not cross devices. */
    private final Map<String, Stream> streams = new LinkedHashMap<>();

    /** A record of {@code ot.messages}; one without a sample number (Q-wire v1) says nothing here. */
    void message(byte[] value, long now) {
        JsonNode m;
        try {
            m = MAPPER.readTree(value);
        } catch (Exception e) {
            return;
        }
        JsonNode seq = m == null ? null : m.get("sampleSeq");
        if (seq == null || !seq.isIntegralNumber() || !seq.canConvertToLong() || seq.longValue() < 0
                || seq.longValue() > MAX_SEQ) {
            return;
        }
        Stream s = stream(m.path("edge").textValue(), m.path("device").textValue(), m.path("sampleStream").textValue(),
                now);
        if (s != null && add(s.ranges, seq.longValue())) {
            s.changed = true;
        }
    }

    /**
     * A record of {@code ot.dead-letter}. Only data refused for want of a birth matters: the edge then
     * has to be told, since nobody else will ask it for one.
     */
    void deadLetter(String reason, String edge, String device, byte[] raw, long now) {
        if (!"birthless".equals(reason) && !"missing-birth".equals(reason)) {
            return;
        }
        SparkplugBProto.Payload p;
        try {
            p = SparkplugBProto.Payload.parseFrom(raw);
        } catch (Exception e) {
            return;
        }
        if (!p.hasTimestamp() || p.getTimestamp() < 0 || p.getTimestamp() > MAX_SEQ || p.getMetricsCount() == 0) {
            return;
        }
        SparkplugBProto.Payload.PropertySet properties = p.getMetrics(0).getProperties();
        int i = properties.getKeysList().indexOf("sample_stream");
        Stream s = i < 0 || i >= properties.getValuesCount() ? null
                : stream(edge, device, properties.getValues(i).getStringValue(), now);
        if (s != null && (s.unborn == null || p.getTimestamp() > s.unborn)) {
            s.unborn = p.getTimestamp();
            s.changed = true;
        }
    }

    private Stream stream(String edge, String device, String id, long now) {
        if (!level(edge) || !level(device) || id == null
                || !id.matches("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")) {
            return null;
        }
        Stream s = streams.computeIfAbsent(edge + "/" + device + "/" + id,
                k -> new Stream("yggdrasil/stored/v1/" + edge + "/" + device));
        s.seenAt = Math.max(s.seenAt, now);
        return s;
    }

    /** One MQTT topic level that means itself. */
    private static boolean level(String s) {
        return s != null && !s.isEmpty() && s.chars().noneMatch(c -> c == '/' || c == '+' || c == '#' || c == 0);
    }

    private static boolean add(TreeMap<Long, Long> r, long n) {
        Map.Entry<Long, Long> before = r.floorEntry(n);
        if (before != null && before.getValue() >= n) {
            return false;
        }
        long from = before != null && before.getValue() == n - 1 ? before.getKey() : n;
        Long to = r.remove(n + 1);
        r.put(from, to == null ? n : to);
        return true;
    }

    /** Forgets streams without a record since {@code before}. */
    void expire(long before) {
        streams.values().removeIf(s -> s.seenAt < before);
    }

    /** One confirmation to publish. */
    record Confirmation(String key, String topic, byte[] payload) {
    }

    /** The confirmations of the streams that changed since they were last {@link #sent}, or of all. */
    List<Confirmation> pending(boolean all) {
        List<Confirmation> l = new ArrayList<>();
        streams.forEach((key, s) -> {
            if (!all && !s.changed) {
                return;
            }
            List<Map.Entry<Long, Long>> r = new ArrayList<>(s.ranges.entrySet());
            String id = key.substring(key.lastIndexOf('/') + 1);
            int to = r.size();
            do {
                int from = Math.max(0, to - MAX_RANGES);
                l.add(new Confirmation(key, s.topic, payload(id, r.subList(from, to), s.unborn)));
                to = from;
            } while (all && to > 0);
        });
        return l;
    }

    void sent(Confirmation c) {
        Stream s = streams.get(c.key());
        if (s != null) {
            s.changed = false;
        }
    }

    private static byte[] payload(String id, List<Map.Entry<Long, Long>> ranges, Long unborn) {
        ObjectNode n = MAPPER.createObjectNode().put("version", VERSION).put("sample_stream", id);
        ArrayNode stored = n.putArray("stored");
        ranges.forEach(r -> stored.addArray().add(r.getKey()).add(r.getValue()));
        if (unborn != null) {
            n.put("unborn_publish_ts", unborn);
        }
        return n.toString().getBytes(StandardCharsets.UTF_8);
    }
}
