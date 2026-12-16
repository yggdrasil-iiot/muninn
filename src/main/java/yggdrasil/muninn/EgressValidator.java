package yggdrasil.muninn;

import org.eclipse.tahu.message.model.MetricDataType;

/**
 * Egress governance: a sample is conformant (birthable) iff the governed def
 * has a member matching by NAME and TYPE. Type match compares the def's String
 * literal (e.g. "Double") against the Tahu constant's {@code .toString()} —
 * case-sensitive string equality. Non-conformant samples are dropped.
 *
 * <p>Q-wire v1, W6: an explicit missing reading is judged by the same rule, so a missing metric
 * whose name and datatype match the definition is conformant and is never dropped.
 */
public final class EgressValidator {

    private EgressValidator() {
    }

    public static boolean conformant(SampledMember s, UdtDefinition def) {
        if (s.type() == null) {
            return false;
        }
        for (Member m : def.members()) {
            if (m.name().equals(s.name()) && m.type().equals(s.type().toString())) {
                return true;
            }
        }
        return false;
    }

    /**
     * A missing reading whose DataType attribute could not be read has no type; it takes the
     * declared datatype of the definition member with its name (W1), so it can be judged and
     * birthed. Every other sample, a name the definition does not declare, and a declared type
     * outside Muninn's vocabulary ({@link UaMetricTypes#named}) is returned unchanged (and then
     * fails {@link #conformant}).
     */
    public static SampledMember declared(SampledMember s, UdtDefinition def) {
        if (!s.isMissing() || s.type() != null) {
            return s;
        }
        for (Member m : def.members()) {
            if (m.name().equals(s.name())) {
                MetricDataType t = UaMetricTypes.named(m.type());
                return t != null ? s.withType(t) : s;
            }
        }
        return s;
    }
}
