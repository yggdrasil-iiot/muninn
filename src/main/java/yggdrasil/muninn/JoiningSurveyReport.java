package yggdrasil.muninn;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * What a joining endpoint sent, counted and not judged: which fields its results carry, how they are identified and
 * classified, and which loss signals came. Works on plain maps (see {@link JoiningSurvey#plain}); a map's {@code @type}
 * is the name of its OPC UA type and a field the server left out is {@code null}.
 */
final class JoiningSurveyReport {

    static final String TYPE = "@type";
    private static final int EXAMPLES = 3;
    private static final int SAMPLES = 12;

    /** How often a field had a value, and a few of the values. */
    private static final class Field {
        int present;
        int absent;
        final Set<String> examples = new TreeSet<>();

        void add(Object v) {
            if (v == null || v instanceof List<?> l && l.isEmpty()) {
                absent++;
                return;
            }
            present++;
            if (!(v instanceof Map) && !(v instanceof List) && examples.size() < EXAMPLES) {
                examples.add(v.toString());
            }
        }

        Map<String, Object> json() {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("present", present);
            m.put("absent", absent);
            if (!examples.isEmpty()) {
                m.put("examples", List.copyOf(examples));
            }
            return m;
        }
    }

    /** One kind of entity or measured value: how many came, and the most of it in one result (above 1 it is ambiguous). */
    private static final class Kind {
        int count;
        int mostInOneResult;
        final Map<String, Field> fields = new TreeMap<>();
    }

    private final Map<String, Integer> eventTypes = new TreeMap<>();
    private final Map<String, Integer> signals = new TreeMap<>();
    private final Map<String, Integer> undecodable = new TreeMap<>();
    private final Map<String, Integer> structures = new TreeMap<>();
    private final Map<String, Integer> classifications = new TreeMap<>();
    private final Map<String, Field> metadata = new TreeMap<>();
    private final Map<String, Kind> entities = new TreeMap<>();
    private final Map<String, Kind> values = new TreeMap<>();
    private final Map<String, List<Object>> samples = new LinkedHashMap<>();
    private final Map<String, Integer> resultIds = new LinkedHashMap<>();
    private final Map<String, Integer> variableChanges = new TreeMap<>();
    private final Map<String, Set<String>> variableIds = new TreeMap<>();
    /** Results that came inside a grouped result, by id: true when at least one copy had content of its own. */
    private final Map<String, Boolean> embeddedSingles = new LinkedHashMap<>();
    private final Map<String, Integer> embedded = new TreeMap<>();
    private int results;
    private int noId;
    private int sampled;
    private BigInteger first;
    private BigInteger last;
    private int followed;
    private int repeated;
    private int jumped;
    private int wentBack;
    private Long leastDelay;
    private Long mostDelay;

    synchronized void event(String type) {
        eventTypes.merge(type, 1, Integer::sum);
    }

    synchronized void signal(String name) {
        signals.merge(name, 1, Integer::sum);
    }

    synchronized void undecodable(String why) {
        undecodable.merge(why, 1, Integer::sum);
    }

    /** A variable of the server's result folder had a new value; {@code result} is empty when it held none. */
    synchronized void variable(String name, Map<String, Object> result) {
        variableChanges.merge(name, 1, Integer::sum);
        Set<String> ids = variableIds.computeIfAbsent(name, k -> new HashSet<>());
        if (result.get("ResultMetaData") instanceof Map<?, ?> m && m.get("ResultId") != null) {
            ids.add(m.get("ResultId").toString());
        }
    }

    /** One result event. {@code delayMs}: local clock at receipt minus the event's {@code Time}, or null. */
    @SuppressWarnings("unchecked")
    synchronized void result(Map<String, Object> result, Long delayMs) {
        results++;
        if (delayMs != null) {
            leastDelay = leastDelay == null ? delayMs : Math.min(leastDelay, delayMs);
            mostDelay = mostDelay == null ? delayMs : Math.max(mostDelay, delayMs);
        }
        Map<String, Object> meta = result.get("ResultMetaData") instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
        structure("ResultMetaData", meta);
        String kind = String.valueOf(meta.get("Classification"));
        classifications.merge(kind, 1, Integer::sum);
        meta.forEach((k, v) -> {
            if (!k.equals(TYPE)) {
                metadata.computeIfAbsent(k, x -> new Field()).add(v);
            }
        });
        String id = meta.get("ResultId") == null ? "" : meta.get("ResultId").toString();
        if (id.isBlank() || id.equals("NA")) {
            noId++;
        } else {
            resultIds.merge(id, 1, Integer::sum);
        }
        if (kind.equals("1") && meta.get("SequenceNumber") != null) {
            sequence(new BigInteger(meta.get("SequenceNumber").toString()));
        }
        kinds(entities, maps(meta.get("AssociatedEntities")), "EntityType", null);
        List<Map<String, Object>> measured = new ArrayList<>();
        for (Object c : result.get("ResultContent") instanceof List<?> l ? l : List.of()) {
            if (c instanceof Map<?, ?> x) {
                Map<String, Object> item = (Map<String, Object>) x;
                structure("ResultContent", item);
                measured.addAll(maps(item.get("OverallResultValues")));
                embedded(item);
            }
        }
        kinds(values, measured, "PhysicalQuantity", "ValueTag");
        String group = "Classification " + kind + ", ResultEvaluation " + meta.get("ResultEvaluation");
        List<Object> kept = samples.computeIfAbsent(group, k -> new ArrayList<>());
        if (kept.size() < 2 && sampled < SAMPLES) {
            kept.add(result);
            sampled++;
        }
    }

    /** A grouped result holds its parts as results of their own, or only their ids. */
    private void embedded(Map<String, Object> item) {
        if (!item.containsKey("ResultMetaData")) {
            return;
        }
        Map<?, ?> meta = item.get("ResultMetaData") instanceof Map<?, ?> m ? m : Map.of();
        List<Map<String, Object>> content = maps(item.get("ResultContent"));
        embedded.merge("Classification " + meta.get("Classification") + (content.isEmpty() ? ", id only" : ", with content"),
                1, Integer::sum);
        if ("1".equals(String.valueOf(meta.get("Classification")))) {
            embeddedSingles.merge(String.valueOf(meta.get("ResultId")), !content.isEmpty(), Boolean::logicalOr);
        }
        content.forEach(this::embedded);
    }

    private void structure(String place, Map<String, Object> m) {
        structures.merge(place + ": " + m.get(TYPE), 1, Integer::sum);
    }

    private void sequence(BigInteger n) {
        if (last == null) {
            first = n;
        } else {
            BigInteger step = n.subtract(last);
            if (step.equals(BigInteger.ONE)) {
                followed++;
            } else if (step.signum() == 0) {
                repeated++;
            } else if (step.signum() > 0) {
                jumped++;
            } else {
                wentBack++;
            }
        }
        last = n;
    }

    private static void kinds(Map<String, Kind> into, List<Map<String, Object>> items, String key, String second) {
        Map<String, Integer> here = new TreeMap<>();
        for (Map<String, Object> x : items) {
            String k = key + " " + x.get(key) + (second == null ? "" : ", " + second + " " + x.get(second));
            here.merge(k, 1, Integer::sum);
            Kind kind = into.computeIfAbsent(k, y -> new Kind());
            kind.count++;
            x.forEach((name, v) -> {
                if (name.equals(TYPE) || name.equals(key) || name.equals(second)) {
                    return;
                }
                Object shown = v instanceof Map<?, ?> u && u.containsKey("UnitId")
                        ? u.get("NamespaceUri") + " " + u.get("UnitId") : v;
                kind.fields.computeIfAbsent(name, y -> new Field()).add(shown);
            });
        }
        here.forEach((k, n) -> into.get(k).mostInOneResult = Math.max(into.get(k).mostInOneResult, n));
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> maps(Object list) {
        List<Map<String, Object>> out = new ArrayList<>();
        for (Object x : list instanceof List<?> l ? l : List.of()) {
            if (x instanceof Map<?, ?> m) {
                out.add((Map<String, Object>) m);
            }
        }
        return out;
    }

    private static Map<String, Object> fields(Map<String, Field> in) {
        Map<String, Object> out = new LinkedHashMap<>();
        in.forEach((k, v) -> out.put(k, v.json()));
        return out;
    }

    private static Map<String, Object> kinds(Map<String, Kind> in) {
        Map<String, Object> out = new LinkedHashMap<>();
        in.forEach((k, v) -> {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("count", v.count);
            m.put("mostInOneResult", v.mostInOneResult);
            m.put("fields", fields(v.fields));
            out.put(k, m);
        });
        return out;
    }

    synchronized Map<String, Object> json() {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("eventTypes", eventTypes);
        r.put("lossSignals", signals);
        r.put("undecodableResults", undecodable);
        r.put("resultEvents", results);
        r.put("structures", structures);
        r.put("classifications", classifications);
        Map<String, Object> ids = new LinkedHashMap<>();
        ids.put("different", resultIds.size());
        ids.put("sentMoreThanOnce", resultIds.values().stream().filter(n -> n > 1).count());
        ids.put("missingOrNA", noId);
        r.put("resultIds", ids);
        Map<String, Object> seq = new LinkedHashMap<>();
        seq.put("first", Objects.toString(first, null));
        seq.put("last", Objects.toString(last, null));
        seq.put("plusOne", followed);
        seq.put("same", repeated);
        seq.put("jumped", jumped);
        seq.put("wentBack", wentBack);
        r.put("sequenceNumbersOfSingleResults", seq);
        Map<String, Object> delay = new LinkedHashMap<>();
        delay.put("least", leastDelay);
        delay.put("most", mostDelay);
        r.put("receiptMinusEventTimeMs", delay);
        r.put("metadataFields", fields(metadata));
        r.put("associatedEntities", kinds(entities));
        r.put("overallResultValues", kinds(values));
        Map<String, Object> inside = new LinkedHashMap<>();
        inside.put("parts", embedded);
        inside.put("singleResults", embeddedSingles.size());
        inside.put("singleResultsWithoutTheirOwnEvent",
                embeddedSingles.keySet().stream().filter(x -> !resultIds.containsKey(x)).count());
        inside.put("ofThoseIdOnly", embeddedSingles.entrySet().stream()
                .filter(x -> !resultIds.containsKey(x.getKey()) && !x.getValue()).count());
        r.put("insideGroupedResults", inside);
        Map<String, Object> variables = new LinkedHashMap<>();
        variableChanges.forEach((name, n) -> {
            Set<String> shown = variableIds.get(name);
            Map<String, Object> v = new LinkedHashMap<>();
            v.put("values", n);
            v.put("differentResultIds", shown.size());
            v.put("eventResultIdsNeverShown", resultIds.keySet().stream().filter(x -> !shown.contains(x)).count());
            variables.put(name, v);
        });
        r.put("resultVariables", variables);
        r.put("samples", samples);
        return r;
    }
}
