package yggdrasil.muninn;

import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;

import org.eclipse.tahu.message.model.MetricDataType;

/**
 * Turns one received result into the members of the governed definition, or says why it cannot be used (Q-wire event v2,
 * E6 to E10). It works on the plain form of the structures ({@link JoiningSurvey#plain}). Nothing is guessed: a member is
 * a received value or the reason why there is none.
 */
final class JoiningDecoder {

    /**
     * @param requested the event is a {@code RequestedResultEventType}
     * @param time      the event's {@code Time} in epoch ms, or null
     * @param result    the plain {@code ResultDataType}, or null when it could not be decoded
     */
    record Event(boolean requested, Long time, Map<String, Object> result) {
    }

    sealed interface Outcome {
    }

    /** @param unused how many measured values no member of the definition takes */
    record Result(long time, List<SampledMember> members, int unused) implements Outcome {
    }

    /** The texts are as received, null when the server sent none. */
    record Rejected(String reason, Long time, String resultId, String sequenceNumber) implements Outcome {
    }

    private static final BigInteger SINGLE_RESULT = BigInteger.ONE;

    private final JoiningConfig config;

    JoiningDecoder(JoiningConfig config) {
        this.config = config;
    }

    Outcome decode(Event e, UdtDefinition definition) {
        Map<?, ?> meta = e.result() != null && e.result().get("ResultMetaData") instanceof Map<?, ?> m ? m : null;
        Object id = meta == null ? null : meta.get("ResultId");
        Object sequence = meta == null ? null : meta.get("SequenceNumber");
        String reason = null;
        if (meta == null) {
            reason = "undecodable";
        } else if (e.requested()) {
            reason = "requested-result";
        } else if (e.time() == null) {
            reason = "time-missing";
        } else if (!(id instanceof String s) || s.isBlank() || s.equals("NA")) {
            reason = "result-id-missing";
        } else if (meta.get("Classification") == null) {
            reason = config.allowMissingClassification() ? null : "classification-missing";
        } else if (!SINGLE_RESULT.equals(meta.get("Classification"))) {
            reason = "unsupported-classification";
        }
        if (reason != null) {
            return new Rejected(reason, e.time(), id instanceof String s ? s : null,
                    sequence instanceof BigInteger n ? n.toString() : null);
        }
        List<Map<?, ?>> entities = maps(meta.get("AssociatedEntities"));
        List<Map<?, ?>> values = new ArrayList<>();
        maps(e.result().get("ResultContent")).forEach(c -> values.addAll(maps(c.get("OverallResultValues"))));
        return new Result(e.time(), definition.members().stream()
                .map(m -> member(m, config.members().get(m.name()), meta, entities, values, e.time())).toList(),
                (int) values.stream().filter(v -> config.members().values().stream()
                        .noneMatch(s -> s instanceof JoiningConfig.Measured x && isOf(v, x))).count());
    }

    private static boolean isOf(Map<?, ?> value, JoiningConfig.Measured x) {
        return is(value.get("PhysicalQuantity"), x.quantity()) && is(value.get("ValueTag"), x.tag());
    }

    private static SampledMember member(Member m, JoiningConfig.Source source, Map<?, ?> meta, List<Map<?, ?>> entities,
            List<Map<?, ?>> values, long time) {
        MetricDataType type = UaMetricTypes.named(m.type());
        Object v;
        if (source instanceof JoiningConfig.Metadata x) {
            v = meta.get(x.field());
        } else if (source instanceof JoiningConfig.Entity x) {
            List<Map<?, ?>> hits = entities.stream().filter(y -> is(y.get("EntityType"), x.type())
                    && (x.name() == null || x.name().equals(y.get("Name")))).toList();
            if (hits.size() > 1) {
                return missing(m, type, SampledMember.AMBIGUOUS, time);
            }
            v = hits.isEmpty() ? null : hits.get(0).get("EntityId");
        } else {
            JoiningConfig.Measured x = (JoiningConfig.Measured) source;
            List<Map<?, ?>> hits = values.stream().filter(y -> isOf(y, x)).toList();
            if (hits.size() > 1) {
                return missing(m, type, SampledMember.AMBIGUOUS, time);
            }
            v = hits.isEmpty() ? null : hits.get(0).get(x.field());
            if (v != null && !(hits.get(0).get("EngineeringUnits") instanceof Map<?, ?> u
                    && x.unitNamespace().equals(u.get("NamespaceUri")) && is(u.get("UnitId"), x.unitId()))) {
                return missing(m, type, SampledMember.UNIT_MISMATCH, time);
            }
        }
        if (v == null) {
            return missing(m, type, SampledMember.NOT_PROVIDED, time);
        }
        Object wire = wire(v, m.type());
        return wire == null ? missing(m, type, SampledMember.TYPE_MISMATCH, time)
                : new SampledMember(m.name(), type, wire, null, time, null);
    }

    private static SampledMember missing(Member m, MetricDataType type, String reason, long time) {
        return SampledMember.missing(m.name(), type, reason, null, time, null);
    }

    private static boolean is(Object number, long expected) {
        return BigInteger.valueOf(expected).equals(number);
    }

    /** The value in the declared datatype, or null when it is of another kind or does not fit. Nothing is rounded. */
    private static Object wire(Object v, String type) {
        switch (type) {
            case "String":
                return v instanceof String || v instanceof BigInteger ? v.toString() : null;
            case "Boolean":
                return v instanceof Boolean ? v : null;
            case "Int32":
                return v instanceof BigInteger n && n.bitLength() < 32 ? (Object) n.intValue() : null;
            case "Int64":
                return v instanceof BigInteger n && n.bitLength() < 64 ? (Object) n.longValue() : null;
            case "Double":
                return v instanceof Double || v instanceof Float ? (Object) ((Number) v).doubleValue() : null;
            default:
                try {
                    return v instanceof String s ? new Date(Instant.parse(s).toEpochMilli()) : null;
                } catch (java.time.DateTimeException | ArithmeticException notATime) {
                    return null;
                }
        }
    }

    private static List<Map<?, ?>> maps(Object list) {
        List<Map<?, ?>> out = new ArrayList<>();
        for (Object x : list instanceof List<?> l ? l : List.of()) {
            if (x instanceof Map<?, ?> m) {
                out.add(m);
            }
        }
        return out;
    }
}
