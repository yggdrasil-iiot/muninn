package yggdrasil.muninn;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;

/**
 * One store confirmation ({@code docs/contracts/store-confirmation.md}): which numbers of a sample
 * stream were read back from Kafka, and, when the bridge refused messages of the stream because it
 * knew no birth for them, the payload timestamp of the newest one ({@code null} otherwise).
 */
record StoreConfirmation(String stream, List<long[]> stored, Long unbornPublishTs) {

    static final int VERSION = 1;

    static final int MAX_RANGES = 256;

    private static final Set<String> FIELDS = Set.of("version", "sample_stream", "stored", "unborn_publish_ts");
    private static final Pattern UUID =
            Pattern.compile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");
    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();

    /** The topic of one device; it lies outside {@code spBv1.0/}, so it is no command. */
    static String topic(String edge, String device) {
        return "yggdrasil/stored/v1/" + edge + "/" + device;
    }

    /** Refuses anything that is not exactly the contract: a bad confirmation is ignored whole. */
    static StoreConfirmation parse(byte[] payload) throws IOException {
        JsonNode n = MAPPER.readTree(payload);
        if (n == null || !n.isObject() || !n.path("version").isInt() || n.path("version").intValue() != VERSION) {
            throw new IOException("not a version " + VERSION + " confirmation");
        }
        for (Iterator<String> i = n.fieldNames(); i.hasNext();) {
            String f = i.next();
            if (!FIELDS.contains(f)) {
                throw new IOException("unknown field " + f);
            }
        }
        if (!n.path("sample_stream").isTextual() || !UUID.matcher(n.path("sample_stream").textValue()).matches()) {
            throw new IOException("no usable sample_stream");
        }
        if (!n.path("stored").isArray() || n.path("stored").size() > MAX_RANGES) {
            throw new IOException("stored is not an array of at most " + MAX_RANGES + " ranges");
        }
        List<long[]> stored = new ArrayList<>();
        long after = -2;
        for (JsonNode r : n.path("stored")) {
            if (!r.isArray() || r.size() != 2 || !number(r.get(0)) || !number(r.get(1))) {
                throw new IOException("a range is not two sample numbers");
            }
            long from = r.get(0).longValue();
            long to = r.get(1).longValue();
            if (from > to || from <= after + 1) {
                throw new IOException("ranges are not ascending and apart");
            }
            stored.add(new long[] {from, to});
            after = to;
        }
        JsonNode unborn = n.get("unborn_publish_ts");
        if (unborn != null && !number(unborn)) {
            throw new IOException("unborn_publish_ts is not a time");
        }
        return new StoreConfirmation(n.path("sample_stream").textValue(), stored,
                unborn == null ? null : unborn.longValue());
    }

    private static boolean number(JsonNode n) {
        return n.isIntegralNumber() && n.canConvertToLong() && n.longValue() >= 0
                && n.longValue() <= SampleRecord.MAX_SEQ;
    }
}
