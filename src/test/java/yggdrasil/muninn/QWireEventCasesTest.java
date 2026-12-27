package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.eclipse.tahu.message.SparkplugBPayloadDecoder;
import org.eclipse.tahu.message.SparkplugBPayloadEncoder;
import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.Metric.MetricBuilder;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.PropertyDataType;
import org.eclipse.tahu.message.model.PropertySet.PropertySetBuilder;
import org.eclipse.tahu.message.model.PropertyValue;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.eclipse.tahu.message.model.SparkplugBPayload.SparkplugBPayloadBuilder;
import org.eclipse.tahu.protobuf.SparkplugBProto;
import org.junit.jupiter.api.Test;

/**
 * Checks {@code docs/contracts/q-wire-event-v2-cases.json} against the rules of
 * {@code docs/contracts/q-wire-event-v2.md}. The outcomes in the file were written by hand; the rules are
 * written a second time here, and both must agree. Every message goes through a real Tahu encode and
 * decode first, so each case can be put on the wire. This tests the cases, not Muninn: nothing in
 * Muninn sends these records yet.
 */
class QWireEventCasesTest {

    private static final Path DIR = Path.of("docs", "contracts");
    private static final Pattern UUID = Pattern.compile("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}");
    private static final long MAX_SEQ = (1L << 53) - 1;

    /** What each intake entry carries (table "Intake metrics"); true: may be missing. */
    private static final Map<String, Map<String, Boolean>> ENTRIES = Map.of(
            "opened", Map.of("Intake/Entry", false, "Intake/ConfigSha256", false),
            "idle", Map.of("Intake/Entry", false),
            "lost", Map.of("Intake/Entry", false, "Intake/Reason", false),
            "rejected", Map.of("Intake/Entry", false, "Intake/Reason", false, "Intake/EventTime", true,
                    "Intake/ResultId", true, "Intake/SequenceNumber", true));
    private static final Map<String, String> INTAKE_TYPES = Map.of("Intake/Entry", "String",
            "Intake/ConfigSha256", "String", "Intake/Reason", "String", "Intake/EventTime", "Int64", "Intake/ResultId", "String",
            "Intake/SequenceNumber", "String");

    private static final Map<String, MetricDataType> TYPES = Map.of("String", MetricDataType.String,
            "Boolean", MetricDataType.Boolean, "Int32", MetricDataType.Int32, "Int64", MetricDataType.Int64,
            "UInt64", MetricDataType.UInt64, "Double", MetricDataType.Double);

    private final JsonNode cases = read();
    private final Map<String, String> members = new LinkedHashMap<>();

    QWireEventCasesTest() {
        DefinitionJson.fromBytes(cases.get("governed_definition").asText().getBytes(StandardCharsets.UTF_8))
                .members().forEach(m -> members.put(m.name(), m.type()));
    }

    // --- the file itself ---

    @Test
    void theFileBelongsToTheContractNextToIt() throws Exception {
        assertEquals(cases.get("contract_sha256").asText(), Sha256.hex(contract().getBytes(StandardCharsets.UTF_8)),
                "the contract changed; check every case against it, then update contract_sha256");
        assertEquals(cases.get("definition_sha256").asText(),
                Sha256.hex(cases.get("governed_definition").asText().getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    void everyReasonOfTheContractHasAnAcceptedMessage() throws Exception {
        Set<String> used = new HashSet<>();
        for (JsonNode m : cases.get("messages")) {
            if (m.get("expect").asText().equals("accepted")) {
                m.get("metrics").findValues("value").forEach(v -> used.add(v.asText()));
            }
        }
        cases.get("dbirth").findValues("value").forEach(v -> used.add(v.asText()));
        String text = contract();
        for (String table : List.of("New missing reasons:", "Loss reasons:", "Rejection reasons.")) {
            String t = text.substring(text.indexOf(table));
            t = t.substring(t.indexOf("| ---"));
            Matcher row = Pattern.compile("(?m)^\\| `([a-z-]+)` \\|").matcher(t.substring(0, t.indexOf("\n\n")));
            int rows = 0;
            for (; row.find(); rows++) {
                assertTrue(used.contains(row.group(1)), "no message with the reason " + row.group(1));
            }
            assertTrue(rows > 3, table);
        }
    }

    // --- one message ---

    @Test
    void everyMessageIsJudgedAsWritten() throws Exception {
        for (JsonNode m : cases.get("messages")) {
            List<M> decoded = wire(m.get("metrics"));
            assertEquals(m.get("expect").asText(), judge(decoded), m.get("id").asText());
            assertEquals(plain(m.get("metrics")), decoded, "the wire changes " + m.get("id").asText());
        }
    }

    @Test
    void theBirthDeclaresEveryMemberAndEveryIntakeMetric() throws Exception {
        Map<String, String> declared = new HashMap<>();
        for (M m : wire(cases.get("dbirth"))) {
            assertTrue(m.missing() && m.time() != null && !m.historical(), m.name());
            assertEquals(Map.of("record_kind", new P("String", "declaration"),
                    "missing_reason", new P("String", "no-record")), m.props(), m.name());
            assertEquals(null, declared.put(m.name(), m.type()), m.name());
        }
        Map<String, String> all = new HashMap<>(members);
        all.putAll(INTAKE_TYPES);
        assertEquals(all, declared);
    }

    @Test
    void twoMessagesWithOneNumber() throws Exception {
        Map<String, JsonNode> byId = StreamSupport.stream(cases.get("messages").spliterator(), false)
                .collect(Collectors.toMap(m -> m.get("id").asText(), Function.identity()));
        for (JsonNode p : cases.get("same_number")) {
            List<M> a = wire(byId.get(p.get("first").asText()).get("metrics"));
            List<M> b = wire(byId.get(p.get("second").asText()).get("metrics"));
            assertEquals(number(a), number(b), p.get("id").asText());
            assertEquals(p.get("expect").asText(), content(a).equals(content(b)) ? "same-record" : "conflict",
                    p.get("id").asText());
        }
    }

    // --- many records ---

    @Test
    void everySetShowsAsWrittenInEveryOrder() throws Exception {
        for (JsonNode s : cases.get("sets")) {
            String id = s.get("id").asText();
            List<List<M>> got = new ArrayList<>();
            for (JsonNode m : s.get("messages")) {
                got.add(wire(m.get("metrics")));
            }
            for (int i = 0; i < 24; i++) {
                Shown shown = show(got);
                assertEquals(numbers(s.get("missing")), shown.missing(), id + " missing");
                assertEquals(numbers(s.get("conflict")), shown.conflict(), id + " conflict");
                assertEquals(numbers(s.get("not_understood")), shown.notUnderstood(), id + " not understood");
                assertEquals(s.get("refused").asInt(), shown.refused(), id + " refused");
                Collections.shuffle(got, new Random(i));
            }
            for (JsonNode v : s.path("visits")) {
                assertEquals(v.get("contains_rejected").asBoolean(), got.stream().flatMap(List::stream)
                        .filter(m -> m.name().equals("Intake/EventTime") && !m.missing())
                        .anyMatch(m -> v.get("from").asLong() <= (Long) m.value() && (Long) m.value() <= v.get("to").asLong()),
                        id + " " + v);
            }
        }
    }

    @Test
    void resultsWithOneIdConcludeAsWrittenInEveryOrder() {
        for (JsonNode c : cases.get("results")) {
            Set<String> want = new HashSet<>();
            for (JsonNode e : c.get("expect")) {
                Set<Integer> used = new HashSet<>();
                e.get("used").forEach(u -> used.add(u.asInt()));
                want.add(e.get("device").asText() + "/" + e.get("ResultId").asText() + " " + e.get("conclusion").asText() + " " + used);
            }
            List<Integer> order = new ArrayList<>();
            for (int i = 0; i < c.get("records").size(); i++) {
                order.add(i);
            }
            for (int i = 0; i < 24; i++) {
                assertEquals(want, conclude(c.get("records"), order), c.get("id").asText());
                Collections.shuffle(order, new Random(i));
            }
        }
    }

    // --- the rules, written from the contract ---

    record P(String type, Object value) { }

    record M(String name, String type, Object value, boolean missing, Long time, boolean historical, Map<String, P> props) { }

    /** E30 to E32 and W22 for one DDATA. */
    String judge(List<M> ms) {
        P kind = common(ms, "record_kind", "String");
        P stream = common(ms, "sample_stream", "String");
        P seq = common(ms, "sample_seq", "Int64");
        if (kind == null || stream == null || seq == null || (Long) seq.value() < 0 || (Long) seq.value() > MAX_SEQ
                || !UUID.matcher((String) stream.value()).matches() || kind.value().equals("declaration")
                || ms.get(0).time() == null || ms.stream().map(M::time).distinct().count() != 1 || ms.stream().map(M::historical).distinct().count() != 1) {
            return "malformed";
        }
        if (ms.get(0).historical()) {
            P sha = common(ms, "definition_sha256", "String");
            if (sha == null || !sha.value().equals(cases.get("definition_sha256").asText())) {
                return "malformed";
            }
        }
        Map<String, M> by = new HashMap<>();
        for (M m : ms) {
            if (by.put(m.name(), m) != null) {
                return "malformed";
            }
        }
        if (kind.value().equals("joining-result")) {
            boolean ok = by.keySet().equals(members.keySet()) && ms.stream().allMatch(m -> m.type().equals(members.get(m.name())));
            return ok ? "accepted" : "malformed";
        }
        if (kind.value().equals("intake-coverage")) {
            M entry = by.get("Intake/Entry");
            if (entry == null || entry.missing() || !entry.type().equals("String")) {
                return "malformed";
            }
            Map<String, Boolean> table = ENTRIES.get(entry.value());
            if (table == null) {
                return "not-understood";
            }
            M config = by.get("Intake/ConfigSha256");
            boolean ok = by.keySet().equals(table.keySet()) && ms.stream().allMatch(m ->
                    m.type().equals(INTAKE_TYPES.get(m.name())) && (!m.missing() || table.get(m.name())))
                    && (config == null || ((String) config.value()).matches("[0-9a-f]{64}"));
            return ok ? "accepted" : "malformed";
        }
        return "not-understood";
    }

    /** The property when every metric carries it with this type and one value, else null. */
    private static P common(List<M> ms, String name, String type) {
        Set<P> all = ms.stream().map(m -> m.props().get(name)).collect(Collectors.toCollection(HashSet::new));
        P p = all.iterator().next();
        return all.size() == 1 && p != null && p.type().equals(type) ? p : null;
    }

    private static List<Object> number(List<M> ms) {
        return List.of(ms.get(0).props().get("sample_stream"), ms.get(0).props().get("sample_seq"));
    }

    /** W11 and E5: everything but is_historical and definition_sha256. */
    private static Set<M> content(List<M> ms) {
        return ms.stream().map(m -> {
            Map<String, P> p = new HashMap<>(m.props());
            p.remove("definition_sha256");
            return new M(m.name(), m.type(), m.value(), m.missing(), m.time(), false, p);
        }).collect(Collectors.toSet());
    }

    /** Numbers as "stream/number". */
    record Shown(Set<String> missing, Set<String> conflict, Set<String> notUnderstood, int refused) { }

    /** W23, E30, E31, E33: what the messages of one device show about their numbers. */
    private Shown show(List<List<M>> got) {
        Map<String, TreeMap<Long, Set<Set<M>>>> valid = new HashMap<>();
        Set<String> notUnderstood = new TreeSet<>();
        int refused = 0;
        for (List<M> ms : got) {
            String verdict = judge(ms);
            if (verdict.equals("malformed")) {
                refused++;
                continue;
            }
            String stream = (String) ms.get(0).props().get("sample_stream").value();
            long seq = (Long) ms.get(0).props().get("sample_seq").value();
            valid.computeIfAbsent(stream, s -> new TreeMap<>()).computeIfAbsent(seq, s -> new HashSet<>()).add(content(ms));
            if (verdict.equals("not-understood")) {
                notUnderstood.add(stream + "/" + seq);
            }
        }
        Set<String> missing = new TreeSet<>();
        Set<String> conflict = new TreeSet<>();
        valid.forEach((stream, bySeq) -> {
            for (long q = 0; q < bySeq.lastKey(); q++) {
                if (!bySeq.containsKey(q)) {
                    missing.add(stream + "/" + q);
                }
            }
            bySeq.forEach((q, contents) -> {
                if (contents.size() > 1) {
                    conflict.add(stream + "/" + q);
                }
            });
        });
        return new Shown(missing, conflict, notUnderstood, refused);
    }

    private static Set<String> numbers(JsonNode l) {
        Set<String> out = new TreeSet<>();
        l.forEach(n -> out.add(n.get("stream").asText() + "/" + n.get("seq").asLong()));
        return out;
    }

    /** E28: one line for each key. */
    private static Set<String> conclude(JsonNode records, List<Integer> order) {
        Map<String, Map<Map<String, String>, Set<Integer>>> keys = new HashMap<>();
        for (int i : order) {
            JsonNode r = records.get(i);
            Map<String, String> content = new TreeMap<>();
            r.get("metrics").fields().forEachRemaining(e -> content.put(e.getKey(),
                    !e.getValue().isObject() ? e.getValue().toString()
                            : e.getKey().equals("IsPartial") ? "false" : "missing"));
            keys.computeIfAbsent(r.get("device").asText() + "/" + r.get("metrics").get("ResultId").asText(), k -> new HashMap<>())
                    .computeIfAbsent(content, c -> new HashSet<>()).add(i);
        }
        Set<String> out = new HashSet<>();
        keys.forEach((key, contents) -> {
            List<Set<Integer>> finals = contents.entrySet().stream()
                    .filter(e -> !e.getKey().get("IsPartial").equals("true")).map(Map.Entry::getValue).toList();
            out.add(key + " " + (contents.size() == 1 ? "one-result " + contents.values().iterator().next()
                    : finals.isEmpty() ? "partials-kept []"
                    : finals.size() == 1 ? "final-used " + finals.get(0) : "result-conflict []"));
        });
        return out;
    }

    // --- reading the file, and the wire ---

    private static List<M> plain(JsonNode metrics) {
        List<M> out = new ArrayList<>();
        for (JsonNode m : metrics) {
            Map<String, P> p = new HashMap<>();
            m.path("properties").fields().forEachRemaining(e -> p.put(e.getKey(), new P(e.getValue().get("type").asText(),
                    value(e.getValue().get("type").asText(), e.getValue().get("value")))));
            String type = m.get("type").asText();
            boolean missing = m.path("is_null").asBoolean();
            assertEquals(missing, !m.has("value"), m.toString());
            out.add(new M(m.get("name").asText(), type, missing ? null : value(type, m.get("value")), missing,
                    m.has("timestamp") ? (Long) m.get("timestamp").asLong() : null, m.path("is_historical").asBoolean(), p));
        }
        return out;
    }

    private static Object value(String type, JsonNode v) {
        return switch (type) {
            case "String" -> v.textValue();
            case "Boolean" -> v.booleanValue();
            case "Int32" -> v.intValue();
            case "Int64" -> v.longValue();
            case "UInt64" -> v.bigIntegerValue();
            case "Double" -> v.doubleValue();
            default -> throw new IllegalArgumentException(type);
        };
    }

    private static List<M> wire(JsonNode metrics) throws Exception {
        return roundTrip(plain(metrics));
    }

    /** Through Tahu's encoder and decoder. Presence of the timestamp is read from the protobuf, not from Tahu's model. */
    private static List<M> roundTrip(List<M> in) throws Exception {
        SparkplugBPayloadBuilder b = new SparkplugBPayloadBuilder().setTimestamp(new Date()).setSeq(2L);
        for (M m : in) {
            PropertySetBuilder p = new PropertySetBuilder();
            for (var e : m.props().entrySet()) {
                p.addProperty(e.getKey(), new PropertyValue<>(PropertyDataType.valueOf(e.getValue().type()), e.getValue().value()));
            }
            Metric x = new MetricBuilder(m.name(), TYPES.get(m.type()), m.value())
                    .timestamp(m.time() == null ? null : new Date(m.time())).properties(p.createPropertySet()).createMetric();
            if (m.historical()) {
                x.setHistorical(true);
            }
            b.addMetric(x);
        }
        return decode(new SparkplugBPayloadEncoder().getBytes(b.createPayload(), false));
    }

    static List<M> decode(byte[] raw) throws Exception {
        SparkplugBProto.Payload proto = SparkplugBProto.Payload.parseFrom(raw);
        SparkplugBPayload payload = new SparkplugBPayloadDecoder().buildFromByteArray(raw, null);
        List<M> out = new ArrayList<>();
        for (int i = 0; i < payload.getMetrics().size(); i++) {
            Metric m = payload.getMetrics().get(i);
            var w = proto.getMetrics(i);
            Map<String, P> props = new HashMap<>();
            if (m.getProperties() != null) {
                for (String n : m.getProperties().getNames()) {
                    PropertyValue<?> v = m.getProperties().getPropertyValue(n);
                    props.put(n, new P(v.getType().toString(), v.getValue()));
                }
            }
            out.add(new M(m.getName(), m.getDataType().toString(), m.getValue(), w.getIsNull(),
                    w.hasTimestamp() ? (Long) w.getTimestamp() : null, w.getIsHistorical(), props));
        }
        return out;
    }

    private static String contract() throws Exception {
        return Files.readString(DIR.resolve("q-wire-event-v2.md")).replace("\r\n", "\n");
    }

    private static JsonNode read() {
        try {
            return new ObjectMapper().readTree(DIR.resolve("q-wire-event-v2-cases.json").toFile());
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
