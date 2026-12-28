package yggdrasil.muninn;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;

/**
 * The intake configuration of {@code --joining-results}: where each member of the governed definition comes from in a
 * joining result, and the subscription terms. Its SHA-256 goes out with every {@code opened} record. Unknown keys are
 * refused, so a misspelled one cannot be ignored silently.
 *
 * @param silentMs how long a subscription may bring neither a notification nor a keep-alive (E17)
 * @param idleMs   how long the session may write no record before it writes an {@code idle} (E14)
 * @param buffer   results held in memory while the store cannot keep up; further ones are dropped and reported (E15)
 */
record JoiningConfig(String sha256, boolean allowMissingClassification, long queueSize, long lifetimeMs, long silentMs,
        long idleMs, int buffer, Map<String, Source> members) {

    /** Where one member comes from. */
    sealed interface Source {
    }

    /** A field of the result metadata. */
    record Metadata(String field) implements Source {
    }

    /** {@code EntityId} of the one associated entity of this type, and of this name when one is given. */
    record Entity(long type, String name) implements Source {
    }

    /** One field of the one overall result value of this quantity and tag, in exactly this unit. */
    record Measured(long quantity, long tag, String field, String unitNamespace, long unitId) implements Source {
    }

    /** Datatypes a member may have. */
    static final Set<String> TYPES = Set.of("String", "Boolean", "Int32", "Int64", "Double", "DateTime");

    private static final Set<String> MEASURED_FIELDS = Set.of("MeasuredValue", "LowLimit", "HighLimit", "TargetValue");
    private static final ObjectMapper MAPPER = JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();

    static JoiningConfig parse(byte[] file) throws IOException {
        JsonNode n = MAPPER.readTree(file);
        keys(n, "the configuration", Set.of("version", "members"), Set.of("allowMissingClassification", "queueSize",
                "lifetimeMs", "silentMs", "idleMs", "buffer"));
        if (number(n, "version", 1, 1, 1) != 1) {
            throw new IOException("not a version 1 intake configuration");
        }
        JsonNode allow = n.path("allowMissingClassification");
        if (!allow.isMissingNode() && !allow.isBoolean()) {
            throw new IOException("allowMissingClassification is not a boolean");
        }
        if (!n.get("members").isObject()) {
            throw new IOException("members is not an object");
        }
        Map<String, Source> members = new LinkedHashMap<>();
        for (Iterator<Map.Entry<String, JsonNode>> i = n.get("members").fields(); i.hasNext();) {
            Map.Entry<String, JsonNode> e = i.next();
            members.put(e.getKey(), source(e.getKey(), e.getValue()));
        }
        JoiningConfig c = new JoiningConfig(Sha256.hex(file), allow.asBoolean(false),
                number(n, "queueSize", 5_000, JoiningIntake.MIN_QUEUE, 1_000_000), number(n, "lifetimeMs", 60_000, 5_000, 3_600_000),
                number(n, "silentMs", 10_000, 3 * JoiningIntake.KEEP_ALIVE_MS, 600_000),
                number(n, "idleMs", 30_000, 1_000, 3_600_000), (int) number(n, "buffer", 10_000, 1, 1_000_000),
                Map.copyOf(members));
        if (!new Metadata("ResultId").equals(members.get("ResultId"))
                || !new Metadata("IsPartial").equals(members.get("IsPartial"))) {
            throw new IOException("ResultId and IsPartial must come from the metadata fields of the same name");
        }
        return c;
    }

    private static Source source(String member, JsonNode n) throws IOException {
        String at = "member " + member;
        if (n.has("metadata")) {
            keys(n, at, Set.of("metadata"), Set.of());
            return new Metadata(text(n, "metadata", at));
        }
        if (n.has("entity")) {
            keys(n, at, Set.of("entity"), Set.of("name"));
            return new Entity(number(n, "entity", -1, 0, Short.MAX_VALUE), n.has("name") ? text(n, "name", at) : null);
        }
        keys(n, at, Set.of("quantity", "tag", "field", "unit"), Set.of());
        keys(n.get("unit"), at + " unit", Set.of("namespaceUri", "unitId"), Set.of());
        String field = text(n, "field", at);
        if (!MEASURED_FIELDS.contains(field)) {
            throw new IOException(at + ": field is not one of " + new java.util.TreeSet<>(MEASURED_FIELDS));
        }
        return new Measured(number(n, "quantity", -1, 0, 255), number(n, "tag", -1, 0, Short.MAX_VALUE), field,
                text(n.get("unit"), "namespaceUri", at), number(n.get("unit"), "unitId", -1, Integer.MIN_VALUE,
                        Integer.MAX_VALUE));
    }

    private static void keys(JsonNode n, String at, Set<String> required, Set<String> optional) throws IOException {
        if (n == null || !n.isObject()) {
            throw new IOException(at + " is not an object");
        }
        for (String r : required) {
            if (!n.has(r)) {
                throw new IOException(at + " needs " + r);
            }
        }
        for (Iterator<String> i = n.fieldNames(); i.hasNext();) {
            String k = i.next();
            if (!required.contains(k) && !optional.contains(k)) {
                throw new IOException(at + " has an unknown key " + k);
            }
        }
    }

    private static String text(JsonNode n, String key, String at) throws IOException {
        if (!n.get(key).isTextual() || n.get(key).textValue().isEmpty()) {
            throw new IOException(at + ": " + key + " is not a text");
        }
        return n.get(key).textValue();
    }

    private static long number(JsonNode n, String key, long none, long min, long max) throws IOException {
        JsonNode v = n.get(key);
        if (v == null) {
            return none;
        }
        if (!v.isIntegralNumber() || !v.canConvertToLong() || v.longValue() < min || v.longValue() > max) {
            throw new IOException(key + " is not a whole number from " + min + " to " + max);
        }
        return v.longValue();
    }

    /** Why this configuration cannot fill the definition, or null. */
    String mismatch(UdtDefinition d) {
        List<String> wrong = new ArrayList<>();
        Set<String> declared = new HashSet<>();
        for (Member m : d.members()) {
            if (!declared.add(m.name())) {
                wrong.add(m.name() + " is declared twice");
            }
            if (m.name().startsWith(JoiningRecords.INTAKE)) {
                wrong.add(m.name() + " uses a reserved name");
            }
            if (!TYPES.contains(m.type())) {
                wrong.add(m.name() + " has the datatype " + m.type());
            }
            Source s = members.get(m.name());
            if (s == null) {
                wrong.add(m.name() + " has no source");
            } else if (s instanceof Metadata x && x.field().equals("SequenceNumber") && !m.type().equals("String")) {
                wrong.add(m.name() + " must be a String: its source is UInt64");
            }
            String fixed = m.name().equals("ResultId") ? "String" : m.name().equals("IsPartial") ? "Boolean" : m.type();
            if (!fixed.equals(m.type())) {
                wrong.add(m.name() + " must be a " + fixed);
            }
        }
        for (String name : new java.util.TreeSet<>(members.keySet())) {
            if (!declared.contains(name)) {
                wrong.add(name + " is not in the definition");
            }
        }
        return wrong.isEmpty() ? null : String.join("; ", wrong);
    }
}
