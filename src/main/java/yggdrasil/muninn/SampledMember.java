package yggdrasil.muninn;

import java.util.Set;

import org.eclipse.tahu.message.model.MetricDataType;

/**
 * A live equipment sample already resolved to a Tahu {@link MetricDataType}
 * (via {@link UaMetricTypes}) at read time, with the OPC-UA metadata the read returned:
 * the raw 32-bit {@code statusCode} and the source and server timestamps in epoch
 * milliseconds. Each of the three is {@code null} when the server returned none; nothing is
 * filled in (Q-wire v1, W3). A later task's {@code --inject-bogus} may deliberately set a wrong
 * {@code type} to exercise the egress drop path; it keeps the metadata ({@link #withType}).
 *
 * <p>Q-wire v1 (W1, W2): a reading that is missing or unusable carries a {@code missingReason}
 * (one of {@link #REASONS}) and no value; a present reading carries a value and no reason. The
 * {@code type} of a missing reading is {@code null} only when the member's DataType attribute
 * could not be read; egress then declares it from the governed definition
 * ({@link EgressValidator#declared}).
 */
public record SampledMember(String name, MetricDataType type, Object value,
        Long statusCode, Long sourceTimestamp, Long serverTimestamp, String missingReason) {

    /** The read raised an error or returned no DataValue. */
    public static final String READ_FAILED = "read-failed";

    /** The read did not complete within the read time limit. */
    public static final String READ_TIMEOUT = "read-timeout";

    /** A DataValue arrived without a StatusCode object. */
    public static final String STATUS_ABSENT = "status-absent";

    /** A DataValue arrived with no value (for example, a Bad read). */
    public static final String VALUE_ABSENT = "value-absent";

    /** A value arrived whose type does not match the declared datatype. */
    public static final String TYPE_MISMATCH = "type-mismatch";

    /** Q-wire event v2: the server did not send the item. */
    static final String NOT_PROVIDED = "not-provided";

    /** Q-wire event v2: more than one item matches the configured selection. */
    static final String AMBIGUOUS = "ambiguous";

    /** Q-wire event v2: the unit is absent or is not the configured one. */
    static final String UNIT_MISMATCH = "unit-mismatch";

    /** Q-wire event v2: a DBIRTH declares the metric; there is no record behind it. */
    static final String NO_RECORD = "no-record";

    /** Every missing reason of the Q-wire v1 table, then those of Q-wire event v2. */
    public static final Set<String> REASONS = Set.of(READ_FAILED, READ_TIMEOUT, STATUS_ABSENT, VALUE_ABSENT,
            TYPE_MISMATCH, NOT_PROVIDED, AMBIGUOUS, UNIT_MISMATCH, NO_RECORD);

    public SampledMember {
        if (missingReason == null) {
            if (value == null) {
                throw new IllegalArgumentException(name + ": a present reading needs a value");
            }
            if (type == null) {
                throw new IllegalArgumentException(name + ": a present reading needs a type");
            }
        } else {
            if (!REASONS.contains(missingReason)) {
                throw new IllegalArgumentException(name + ": unknown missing reason " + missingReason);
            }
            if (value != null) {
                throw new IllegalArgumentException(name + ": a missing reading carries no value");
            }
        }
    }

    /** A present reading. */
    public SampledMember(String name, MetricDataType type, Object value,
            Long statusCode, Long sourceTimestamp, Long serverTimestamp) {
        this(name, type, value, statusCode, sourceTimestamp, serverTimestamp, null);
    }

    /** A missing reading: no value, the reason, and whatever status and timestamps were received (W4). */
    public static SampledMember missing(String name, MetricDataType type, String reason,
            Long statusCode, Long sourceTimestamp, Long serverTimestamp) {
        return new SampledMember(name, type, null, statusCode, sourceTimestamp, serverTimestamp, reason);
    }

    /** {@code true} when this is an explicit missing reading. */
    public boolean isMissing() {
        return missingReason != null;
    }

    /** The same sample with another type: the value and its metadata are never re-invented. */
    public SampledMember withType(MetricDataType other) {
        return new SampledMember(name, other, value, statusCode, sourceTimestamp, serverTimestamp, missingReason);
    }
}
