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
 * Checks {@code docs/contracts/q-wire-event-v1-cases.json} against the rules of
 * {@code docs/contracts/q-wire-event.md}. The outcomes in the file were written by hand; the rules are
 * written a second time here, and both must agree. Every message goes through a real Tahu encode and
 * decode first, so each case can be put on the wire. This tests the cases, not Muninn: nothing in
 * Muninn sends these records yet.
 */
class QWireEventCasesTest {

    private static final Path DIR = Path.of("docs", "contracts");
    private static final long MAX_SEQ = (1L << 53) - 1;

    /** What each intake entry carries (table "Intake metrics"); true: may be missing. */
    private static final Map<String, Map<String, Boolean>> ENTRIES = Map.of(
            "opened", Map.of("Intake/Entry", false, "Intake/ConfigSha256", false),
            "through", Map.of("Intake/Entry", false, "Intake/ServerTime", false, "Intake/EventDelayMs", false),
            "idle", Map.of("Intake/Entry", false),
            "lost", Map.of("Intake/Entry", false, "Intake/Reason", false),
            "rejected", Map.of("Intake/Entry", false, "Intake/Reason", false, "Intake/EventTime", true,
                    "Intake/ResultId", true, "Intake/SequenceNumber", true));
    private static final Map<String, String> INTAKE_TYPES = Map.of("Intake/Entry", "String",
            "Intake/ConfigSha256", "String", "Intake/ServerTime", "Int64", "Intake/EventDelayMs", "Int64",
            "Intake/Reason", "String", "Intake/EventTime", "Int64", "Intake/ResultId", "String",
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
            assertTrue(m.missing() && m.time() == null && !m.historical(), m.name());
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
    void everySequenceConfirmsAsWrittenAfterEveryRecord() throws Exception {
        for (JsonNode s : cases.get("sequences")) {
            String id = s.get("id").asText();
            List<Rec> got = new ArrayList<>();
            List<Rec> never = new ArrayList<>();
            List<Stretch> confirmed = List.of();
            for (JsonNode step : s.get("steps")) {
                Rec r = record(step.get("record"));
                if (step.path("never_arrives").asBoolean()) {
                    never.add(r);
                    continue;
                }
                got.add(r);
                confirmed = confirmed(got);
                assertEquals(stretches(step.get("confirmed")), confirmed, id + ", after " + got.size() + " records");
                for (Rec n : never) {
                    assertTrue(confirmed.stream().noneMatch(c -> c.after() < n.time() && n.time() < c.before()),
                            id + ": a result that never arrived is confirmed");
                }
            }
            for (int i = 0; i < 50; i++) {
                List<Rec> other = new ArrayList<>(got);
                Collections.shuffle(other, new Random(i));
                assertEquals(confirmed, confirmed(other), id + ": the order of arrival matters");
            }
            for (JsonNode v : s.path("visits")) {
                JsonNode d = v.get("clock_difference_ms");
                long from = v.get("from").asLong();
                long to = v.get("to").asLong();
                assertEquals(v.get("covered").asBoolean(), !d.isNull() && confirmed.stream().anyMatch(
                        c -> c.after() < from - d.asLong() && to + d.asLong() < c.before()), id + " " + v);
                assertEquals(v.get("contains_rejected").asBoolean(), got.stream().anyMatch(r -> r.entry().equals("rejected")
                        && r.time() != null && from <= r.time() && r.time() <= to), id + " " + v);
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

    /** E30, E31 and W22 for one DDATA. */
    private String judge(List<M> ms) {
        P kind = common(ms, "record_kind", "String");
        P stream = common(ms, "sample_stream", "String");
        P seq = common(ms, "sample_seq", "Int64");
        if (kind == null || stream == null || seq == null || (Long) seq.value() < 0 || (Long) seq.value() > MAX_SEQ
                || kind.value().equals("declaration") || ms.stream().map(M::historical).distinct().count() != 1) {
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
            boolean ok = by.keySet().equals(members.keySet()) && ms.stream().allMatch(m -> m.type().equals(members.get(m.name())))
                    && ms.get(0).time() != null && ms.stream().map(M::time).distinct().count() == 1;
            return ok ? "accepted" : "malformed";
        }
        if (kind.value().equals("intake-coverage")) {
            M entry = by.get("Intake/Entry");
            Map<String, Boolean> table = entry == null || entry.missing() ? null : ENTRIES.get(entry.value());
            boolean ok = table != null && by.keySet().equals(table.keySet()) && ms.stream().allMatch(m ->
                    m.type().equals(INTAKE_TYPES.get(m.name())) && m.time() == null && (!m.missing() || table.get(m.name())));
            return ok ? "accepted" : "malformed";
        }
        return "unknown-kind";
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

    /** One held record. entry: the intake entry, "result", or "" when it ends a run. time: server or event time. */
    record Rec(String stream, long seq, String entry, Long time, long delay, Object content) { }

    record Stretch(String stream, long after, long before) { }

    /** E20 to E24, on the records held so far. */
    private static List<Stretch> confirmed(List<Rec> got) {
        TreeMap<String, TreeMap<Long, Set<Rec>>> streams = new TreeMap<>();
        for (Rec r : got) {
            streams.computeIfAbsent(r.stream(), s -> new TreeMap<>()).computeIfAbsent(r.seq(), s -> new HashSet<>()).add(r);
        }
        List<Stretch> out = new ArrayList<>();
        streams.forEach((stream, bySeq) -> {
            List<Long> times = new ArrayList<>();
            long delay = 0;
            long next = -1;
            for (var e : bySeq.entrySet()) {
                Rec r = e.getValue().iterator().next();
                boolean ends = e.getValue().size() > 1 || Set.of("", "opened", "lost").contains(r.entry())
                        || r.entry().equals("rejected") && r.time() == null;
                boolean value = !ends && r.entry().equals("through");
                if (ends || e.getKey() != next || value && !times.isEmpty() && r.time() < times.get(times.size() - 1)) {
                    close(stream, times, delay, out);
                }
                next = e.getKey() + 1;
                if (value) {
                    delay = r.delay();
                    if (times.isEmpty() || r.time() > times.get(times.size() - 1)) {
                        times.add(r.time());
                    }
                }
            }
            close(stream, times, delay, out);
        });
        return out;
    }

    private static void close(String stream, List<Long> times, long delay, List<Stretch> out) {
        int k = times.size();
        if (k > 3 && times.get(k - 2) - delay > times.get(1)) {
            out.add(new Stretch(stream, times.get(1), times.get(k - 2) - delay));
        }
        times.clear();
    }

    /** E28: one line for each key. */
    private static Set<String> conclude(JsonNode records, List<Integer> order) {
        Map<String, Map<Map<String, String>, Set<Integer>>> keys = new HashMap<>();
        for (int i : order) {
            JsonNode r = records.get(i);
            Map<String, String> content = new TreeMap<>();
            r.get("metrics").fields().forEachRemaining(e -> content.put(e.getKey(),
                    e.getValue().isObject() ? "missing" : e.getValue().toString()));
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

    private Rec record(JsonNode r) throws Exception {
        JsonNode v = r.get("metrics");
        String kind = r.get("record_kind").asText();
        String entry = v.path("Intake/Entry").asText();
        boolean known = kind.equals("joining-result") || ENTRIES.containsKey(entry);
        if (known) {   // a record of a sequence is a message too, and only the one that says so is malformed
            assertEquals(r.path("malformed").asBoolean() ? "malformed" : "accepted", judge(roundTrip(message(r))), r.toString());
        }
        Long time = r.has("time") ? (Long) r.get("time").asLong()
                : v.path("Intake/ServerTime").isNumber() ? (Long) v.get("Intake/ServerTime").asLong()
                : v.path("Intake/EventTime").isNumber() ? (Long) v.get("Intake/EventTime").asLong() : null;
        boolean usable = known && !r.path("malformed").asBoolean();
        return new Rec(r.get("stream").asText(), r.get("seq").asLong(), !usable ? "" : entry.isEmpty() ? "result" : entry,
                time, v.path("Intake/EventDelayMs").asLong(), r);
    }

    /** A record of a sequence as a live message: the shared properties and the declared types are filled in. */
    private List<M> message(JsonNode r) {
        List<M> out = new ArrayList<>();
        r.get("metrics").fields().forEachRemaining(e -> {
            Map<String, P> p = new HashMap<>();
            p.put("record_kind", new P("String", r.get("record_kind").asText()));
            p.put("sample_stream", new P("String", cases.get("streams").get(r.get("stream").asText()).asText()));
            p.put("sample_seq", new P("Int64", r.get("seq").asLong()));
            boolean missing = e.getValue().isObject();
            if (missing) {
                p.put("missing_reason", new P("String", e.getValue().get("missing_reason").asText()));
            }
            String type = members.getOrDefault(e.getKey(), INTAKE_TYPES.get(e.getKey()));
            out.add(new M(e.getKey(), type, missing ? null : value(type, e.getValue()), missing,
                    r.has("time") ? (Long) r.get("time").asLong() : null, false, p));
        });
        return out;
    }

    private static List<Stretch> stretches(JsonNode l) {
        List<Stretch> out = new ArrayList<>();
        l.forEach(c -> out.add(new Stretch(c.get("stream").asText(), c.get("after").asLong(), c.get("before").asLong())));
        return out;
    }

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
        byte[] raw = new SparkplugBPayloadEncoder().getBytes(b.createPayload(), false);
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
        return Files.readString(DIR.resolve("q-wire-event.md")).replace("\r\n", "\n");
    }

    private static JsonNode read() {
        try {
            return new ObjectMapper().readTree(DIR.resolve("q-wire-event-v1-cases.json").toFile());
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
