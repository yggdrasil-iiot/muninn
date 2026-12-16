package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigInteger;
import java.util.List;
import java.util.Set;

import org.eclipse.tahu.message.SparkplugBPayloadDecoder;
import org.eclipse.tahu.message.SparkplugBPayloadEncoder;
import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.PropertyDataType;
import org.eclipse.tahu.message.model.PropertySet;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.junit.jupiter.api.Test;

/**
 * Q-wire v1 contract tests ({@code docs/contracts/q-wire.md}, "Contract tests"): one payload per
 * row of the missing-reasons table, plus one normal metric and one Bad-with-value metric. Every
 * payload goes through a real Tahu protobuf encode and decode, and the decoded metric is checked
 * against W1-W4. The same cases in a DBIRTH check W7's shape.
 */
class QWireContractTest {

    static final long SOURCE = 1_762_000_000_123L;
    static final long SERVER = 1_762_000_000_456L;
    static final long BAD_SENSOR_FAILURE = 0x808B0000L;
    static final long BAD_NODE_ID_UNKNOWN = 0x80340000L;
    static final long GOOD = 0L;

    // --- one payload per row of the missing-reasons table ---

    @Test
    void readFailedIsANullMetricWithReasonAndNothingElse() throws Exception {
        Metric m = ddata(SampledMember.missing("Temp", MetricDataType.Double, SampledMember.READ_FAILED,
                null, null, null));
        assertMissing(m, "Temp", MetricDataType.Double, "read-failed");
        assertNoStatus(m);
        assertNull(m.getTimestamp(), "W3: no source timestamp received, no metric timestamp");
        assertFalse(m.getProperties().containsKey(SparkplugCodec.UA_SERVER_TIMESTAMP));
        assertEquals(Set.of(SparkplugCodec.MISSING_REASON), m.getProperties().getNames());
    }

    @Test
    void readTimeoutIsANullMetricWithReasonAndNothingElse() throws Exception {
        Metric m = ddata(SampledMember.missing("Rpm", MetricDataType.Double, SampledMember.READ_TIMEOUT,
                null, null, null));
        assertMissing(m, "Rpm", MetricDataType.Double, "read-timeout");
        assertNoStatus(m);
        assertNull(m.getTimestamp());
        assertEquals(Set.of(SparkplugCodec.MISSING_REASON), m.getProperties().getNames());
    }

    @Test
    void statusAbsentKeepsTheTimestampsButSendsNoStatusOrQuality() throws Exception {
        Metric m = ddata(SampledMember.missing("Running", MetricDataType.Boolean, SampledMember.STATUS_ABSENT,
                null, SOURCE, SERVER));
        assertMissing(m, "Running", MetricDataType.Boolean, "status-absent");
        assertNoStatus(m);
        assertEquals(SOURCE, m.getTimestamp().getTime());
        assertEquals(BigInteger.valueOf(SERVER), prop(m, SparkplugCodec.UA_SERVER_TIMESTAMP));
    }

    @Test
    void valueAbsentKeepsTheBadStatusAndItsTimestamps() throws Exception {
        // W4's example: a Bad read with no value.
        Metric m = ddata(SampledMember.missing("Temp", MetricDataType.Double, SampledMember.VALUE_ABSENT,
                BAD_NODE_ID_UNKNOWN, SOURCE, SERVER));
        assertMissing(m, "Temp", MetricDataType.Double, "value-absent");
        assertEquals(BAD_NODE_ID_UNKNOWN, ((Number) prop(m, SparkplugCodec.UA_STATUSCODE)).longValue());
        assertEquals(SparkplugCodec.QUALITY_BAD, prop(m, SparkplugCodec.QUALITY));
        assertEquals(SOURCE, m.getTimestamp().getTime());
        assertEquals(BigInteger.valueOf(SERVER), prop(m, SparkplugCodec.UA_SERVER_TIMESTAMP));
    }

    @Test
    void typeMismatchKeepsTheGoodStatusButNoValue() throws Exception {
        Metric m = ddata(SampledMember.missing("Temp", MetricDataType.Double, SampledMember.TYPE_MISMATCH,
                GOOD, SOURCE, null));
        assertMissing(m, "Temp", MetricDataType.Double, "type-mismatch");
        assertEquals(GOOD, ((Number) prop(m, SparkplugCodec.UA_STATUSCODE)).longValue());
        assertEquals(SparkplugCodec.QUALITY_GOOD, prop(m, SparkplugCodec.QUALITY));
        assertEquals(SOURCE, m.getTimestamp().getTime());
        assertFalse(m.getProperties().containsKey(SparkplugCodec.UA_SERVER_TIMESTAMP),
                "W3: no server timestamp received, none sent");
    }

    // --- the two present cases ---

    @Test
    void normalMetricCarriesValueStatusQualityTimestampsAndNoReason() throws Exception {
        Metric m = ddata(new SampledMember("Rpm", MetricDataType.Double, 1535.0, GOOD, SOURCE, SERVER));
        assertEquals("Rpm", m.getName());
        assertEquals(MetricDataType.Double, m.getDataType());
        assertNotNullFlag(m);
        assertEquals(1535.0, m.getValue());
        assertEquals(GOOD, ((Number) prop(m, SparkplugCodec.UA_STATUSCODE)).longValue());
        assertEquals(SparkplugCodec.QUALITY_GOOD, prop(m, SparkplugCodec.QUALITY));
        assertEquals(SOURCE, m.getTimestamp().getTime());
        assertEquals(BigInteger.valueOf(SERVER), prop(m, SparkplugCodec.UA_SERVER_TIMESTAMP));
        assertFalse(m.getProperties().containsKey(SparkplugCodec.MISSING_REASON),
                "W2: missing_reason only on is_null metrics");
    }

    @Test
    void badWithValueIsAPresentMetricWithBadQualityAndNoReason() throws Exception {
        Metric m = ddata(new SampledMember("Temp", MetricDataType.Double, 200.0, BAD_SENSOR_FAILURE, SOURCE, SERVER));
        assertNotNullFlag(m);
        assertEquals(200.0, m.getValue());
        assertEquals(BAD_SENSOR_FAILURE, ((Number) prop(m, SparkplugCodec.UA_STATUSCODE)).longValue());
        assertEquals(SparkplugCodec.QUALITY_BAD, prop(m, SparkplugCodec.QUALITY));
        assertFalse(m.getProperties().containsKey(SparkplugCodec.MISSING_REASON));
    }

    // --- W7: the same shape in a DBIRTH, next to a present member ---

    @Test
    void dbirthDeclaresEveryMissingReasonNextToAPresentMember() throws Exception {
        List<SampledMember> birth = List.of(
                new SampledMember("Rpm", MetricDataType.Double, 1535.0, GOOD, SOURCE, SERVER),
                SampledMember.missing("A", MetricDataType.Double, SampledMember.READ_FAILED, null, null, null),
                SampledMember.missing("B", MetricDataType.Int32, SampledMember.READ_TIMEOUT, null, null, null),
                SampledMember.missing("C", MetricDataType.Boolean, SampledMember.STATUS_ABSENT, null, SOURCE, SERVER),
                SampledMember.missing("D", MetricDataType.String, SampledMember.VALUE_ABSENT,
                        BAD_NODE_ID_UNKNOWN, SOURCE, SERVER),
                SampledMember.missing("E", MetricDataType.Int64, SampledMember.TYPE_MISMATCH, GOOD, SOURCE, SERVER));
        List<Metric> metrics = roundTrip(SparkplugCodec.buildDbirth(birth, 1L)).getMetrics();
        assertEquals(List.of("Rpm", "A", "B", "C", "D", "E"), metrics.stream().map(Metric::getName).toList());
        assertNotNullFlag(metrics.get(0));
        assertMissing(metrics.get(1), "A", MetricDataType.Double, "read-failed");
        assertMissing(metrics.get(2), "B", MetricDataType.Int32, "read-timeout");
        assertMissing(metrics.get(3), "C", MetricDataType.Boolean, "status-absent");
        assertMissing(metrics.get(4), "D", MetricDataType.String, "value-absent");
        assertMissing(metrics.get(5), "E", MetricDataType.Int64, "type-mismatch");
    }

    // --- the model refuses what the wire must never carry ---

    @Test
    void sampledMemberRefusesInconsistentReadings() {
        assertThrows(IllegalArgumentException.class,
                () -> new SampledMember("Temp", MetricDataType.Double, null, GOOD, null, null),
                "a present reading without a value would be an is_null metric without a reason");
        assertThrows(IllegalArgumentException.class,
                () -> new SampledMember("Temp", MetricDataType.Double, 1.0, GOOD, null, null, "value-absent"),
                "a missing reading carries no value");
        assertThrows(IllegalArgumentException.class,
                () -> SampledMember.missing("Temp", MetricDataType.Double, "gone", null, null, null),
                "only the reasons of the table");
    }

    @Test
    void aMissingMetricWithoutADeclaredDatatypeIsNotEncoded() {
        assertThrows(IllegalArgumentException.class, () -> SparkplugCodec.buildDdata(List.of(
                SampledMember.missing("Temp", null, SampledMember.READ_FAILED, null, null, null)), 1L));
    }

    @Test
    void withTypeKeepsTheMissingReason() {
        SampledMember s = SampledMember.missing("Temp", null, SampledMember.READ_FAILED, null, null, null);
        assertEquals(SampledMember.missing("Temp", MetricDataType.Double, SampledMember.READ_FAILED, null, null, null),
                s.withType(MetricDataType.Double));
    }

    // --- helpers ---

    private static void assertMissing(Metric m, String name, MetricDataType type, String reason) {
        assertEquals(name, m.getName(), "W1: declared name");
        assertEquals(type, m.getDataType(), "W1: declared datatype");
        assertTrue(m.getIsNull() != null && m.getIsNull(), "W1: is_null = true");
        assertNull(m.getValue(), "W1: no value");
        assertEquals(PropertyDataType.String,
                m.getProperties().getPropertyValue(SparkplugCodec.MISSING_REASON).getType(), "W2: String");
        assertEquals(reason, prop(m, SparkplugCodec.MISSING_REASON), "W2: missing_reason");
    }

    private static void assertNoStatus(Metric m) {
        PropertySet p = m.getProperties();
        assertFalse(p.containsKey(SparkplugCodec.UA_STATUSCODE), "W3: no StatusCode received, none sent");
        assertFalse(p.containsKey(SparkplugCodec.QUALITY), "W3: Quality only with ua_statuscode");
    }

    private static void assertNotNullFlag(Metric m) {
        assertNotEquals(Boolean.TRUE, m.getIsNull(), "a present reading is not is_null");
    }

    private static Object prop(Metric m, String name) {
        return m.getProperties().getPropertyValue(name).getValue();
    }

    private static Metric ddata(SampledMember s) throws Exception {
        SparkplugBPayload rt = roundTrip(SparkplugCodec.buildDdata(List.of(s), 2L));
        assertEquals(1, rt.getMetrics().size());
        return rt.getMetrics().get(0);
    }

    private static SparkplugBPayload roundTrip(SparkplugBPayload p) throws Exception {
        byte[] wire = new SparkplugBPayloadEncoder().getBytes(p, false);
        return new SparkplugBPayloadDecoder().buildFromByteArray(wire, null);
    }
}
