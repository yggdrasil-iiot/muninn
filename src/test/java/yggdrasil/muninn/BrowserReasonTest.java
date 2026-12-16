package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Date;
import java.util.concurrent.ExecutionException;

import org.eclipse.milo.opcua.stack.core.StatusCodes;
import org.eclipse.milo.opcua.stack.core.UaException;
import org.eclipse.milo.opcua.stack.core.types.builtin.DataValue;
import org.eclipse.milo.opcua.stack.core.types.builtin.DateTime;
import org.eclipse.milo.opcua.stack.core.types.builtin.NodeId;
import org.eclipse.milo.opcua.stack.core.types.builtin.StatusCode;
import org.eclipse.milo.opcua.stack.core.types.builtin.Variant;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.Unsigned;
import org.eclipse.tahu.message.model.MetricDataType;
import org.junit.jupiter.api.Test;

/**
 * Q-wire v1: how {@link OpcUaInstanceBrowser#readMember} maps what the two OPC-UA reads return
 * (the DataType attribute, then the Value) onto a present reading or a missing reason. The reads
 * are supplied as lambdas, so no server is needed; the DataValues are built the way Milo 1.1.8
 * hands them over.
 */
class BrowserReasonTest {

    static final long SOURCE = 1_762_000_000_123L;
    static final long SERVER = 1_762_000_000_456L;
    static final long BAD_SENSOR_FAILURE = 0x808B0000L;
    static final int DOUBLE = 11;
    static final int UINT32 = 7;

    private static OpcUaInstanceBrowser.Read dataType(int id) {
        return () -> new DataValue(new Variant(new NodeId(0, id)));
    }

    private static OpcUaInstanceBrowser.Read value(Object v, StatusCode status) {
        return () -> new DataValue(new Variant(v), status,
                new DateTime(new Date(SOURCE)), new DateTime(new Date(SERVER)));
    }

    private static SampledMember read(OpcUaInstanceBrowser.Read dt, OpcUaInstanceBrowser.Read v) {
        return OpcUaInstanceBrowser.readMember("Temp", dt, v);
    }

    @Test
    void goodReadIsAPresentReadingWithItsMetadata() {
        assertEquals(new SampledMember("Temp", MetricDataType.Double, 200.0, 0L, SOURCE, SERVER),
                read(dataType(DOUBLE), value(200.0, StatusCode.GOOD)));
    }

    @Test
    void badReadWithAValueStaysPresent() {
        assertEquals(new SampledMember("Temp", MetricDataType.Double, 200.0, BAD_SENSOR_FAILURE, SOURCE, SERVER),
                read(dataType(DOUBLE), value(200.0, new StatusCode(BAD_SENSOR_FAILURE))));
    }

    @Test
    void unsignedValueOfAnUnsignedDataTypeIsPresent() {
        SampledMember s = read(dataType(UINT32), value(Unsigned.uint(7), StatusCode.GOOD));
        assertEquals(null, s.missingReason());
        assertEquals(Unsigned.uint(7), s.value());
    }

    @Test
    void valueReadErrorIsReadFailed() {
        assertEquals(SampledMember.missing("Temp", MetricDataType.Double, SampledMember.READ_FAILED, null, null, null),
                read(dataType(DOUBLE), () -> {
                    throw new UaException(StatusCodes.Bad_ConnectionClosed, "closed");
                }));
        assertEquals(SampledMember.READ_FAILED, read(dataType(DOUBLE), () -> {
            throw new IllegalStateException("not connected");
        }).missingReason());
    }

    @Test
    void noDataValueIsReadFailed() {
        assertEquals(SampledMember.missing("Temp", MetricDataType.Double, SampledMember.READ_FAILED, null, null, null),
                read(dataType(DOUBLE), () -> null));
    }

    @Test
    void clientRequestTimeoutIsReadTimeout() {
        // What Milo 1.1.8's request timeout raises, directly and as readValues re-wraps it.
        UaException timeout = new UaException(StatusCodes.Bad_Timeout, "requestId=1 timed out after 60000ms");
        assertEquals(SampledMember.missing("Temp", MetricDataType.Double, SampledMember.READ_TIMEOUT, null, null, null),
                read(dataType(DOUBLE), () -> {
                    throw timeout;
                }));
        assertEquals(SampledMember.READ_TIMEOUT, read(dataType(DOUBLE), () -> {
            throw new UaException((Throwable) timeout);
        }).missingReason());
        assertEquals(SampledMember.READ_TIMEOUT,
                OpcUaInstanceBrowser.failureReason(new Exception(new ExecutionException(timeout))));
    }

    @Test
    void dataValueWithoutStatusCodeIsStatusAbsentAndKeepsTimestamps() {
        assertEquals(SampledMember.missing("Temp", MetricDataType.Double, SampledMember.STATUS_ABSENT,
                        null, SOURCE, SERVER),
                read(dataType(DOUBLE), value(200.0, null)));
    }

    @Test
    void badReadWithoutValueIsValueAbsentAndKeepsStatusAndTimestamps() {
        assertEquals(SampledMember.missing("Temp", MetricDataType.Double, SampledMember.VALUE_ABSENT,
                        BAD_SENSOR_FAILURE, SOURCE, SERVER),
                read(dataType(DOUBLE), () -> new DataValue(Variant.NULL_VALUE, new StatusCode(BAD_SENSOR_FAILURE),
                        new DateTime(new Date(SOURCE)), new DateTime(new Date(SERVER)))));
        assertEquals(SampledMember.VALUE_ABSENT,
                read(dataType(DOUBLE), () -> new DataValue((Variant) null, StatusCode.GOOD)).missingReason());
    }

    @Test
    void valueOfAnotherTypeIsTypeMismatchAndKeepsStatusAndTimestamps() {
        assertEquals(SampledMember.missing("Temp", MetricDataType.Double, SampledMember.TYPE_MISMATCH,
                        0L, SOURCE, SERVER),
                read(dataType(DOUBLE), value(200.0f, StatusCode.GOOD)));
        assertEquals(SampledMember.TYPE_MISMATCH,
                read(dataType(DOUBLE), value(new Double[] {1.0, 2.0}, StatusCode.GOOD)).missingReason(),
                "an array where the DataType declares a scalar");
    }

    @Test
    void dataTypeReadErrorIsAMissingReadingWithoutType() {
        SampledMember failed = read(() -> {
            throw new UaException(StatusCodes.Bad_ConnectionClosed, "closed");
        }, value(200.0, StatusCode.GOOD));
        assertEquals(SampledMember.missing("Temp", null, SampledMember.READ_FAILED, null, null, null), failed);

        assertEquals(SampledMember.READ_TIMEOUT, read(() -> {
            throw new UaException(StatusCodes.Bad_Timeout, "timed out");
        }, value(200.0, StatusCode.GOOD)).missingReason());

        assertEquals(SampledMember.missing("Temp", null, SampledMember.READ_FAILED, null, null, null),
                read(() -> null, value(200.0, StatusCode.GOOD)));
        assertEquals(SampledMember.missing("Temp", null, SampledMember.READ_FAILED, null, null, null),
                read(() -> new DataValue(Variant.NULL_VALUE, new StatusCode(StatusCodes.Bad_NodeIdUnknown)),
                        value(200.0, StatusCode.GOOD)),
                "no DataType value: no declared type was read");
    }

    @Test
    void unmappedDataTypeStillThrows() {
        // CF-V is unchanged: Muninn never guesses a type (Int16 is not in its map).
        assertThrows(IllegalArgumentException.class, () -> read(dataType(4), value((short) 1, StatusCode.GOOD)));
    }
}
