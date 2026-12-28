package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static yggdrasil.muninn.JoiningFixtures.UDT;
import static yggdrasil.muninn.JoiningFixtures.config;
import static yggdrasil.muninn.JoiningFixtures.entity;
import static yggdrasil.muninn.JoiningFixtures.event;
import static yggdrasil.muninn.JoiningFixtures.map;
import static yggdrasil.muninn.JoiningFixtures.meta;
import static yggdrasil.muninn.JoiningFixtures.n;
import static yggdrasil.muninn.JoiningFixtures.result;
import static yggdrasil.muninn.JoiningFixtures.value;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import org.eclipse.milo.opcua.sdk.core.typetree.DataType;
import org.eclipse.milo.opcua.sdk.core.types.DynamicEnumType;
import org.eclipse.milo.opcua.sdk.core.types.DynamicStructType;
import org.eclipse.milo.opcua.stack.core.encoding.DefaultEncodingContext;
import org.eclipse.milo.opcua.stack.core.types.builtin.LocalizedText;
import org.eclipse.milo.opcua.stack.core.types.builtin.NodeId;
import org.eclipse.milo.opcua.stack.core.types.builtin.QualifiedName;
import org.eclipse.milo.opcua.stack.core.types.enumerated.ApplicationType;
import org.eclipse.milo.opcua.stack.core.types.enumerated.StructureType;
import org.eclipse.milo.opcua.stack.core.types.structured.DataTypeDefinition;
import org.eclipse.milo.opcua.stack.core.types.structured.EnumDefinition;
import org.eclipse.milo.opcua.stack.core.types.structured.EnumField;
import org.eclipse.milo.opcua.stack.core.types.structured.StructureDefinition;
import org.eclipse.milo.opcua.stack.core.types.structured.StructureField;
import org.junit.jupiter.api.Test;

class JoiningDecoderTest {

    private static JoiningDecoder.Outcome decode(JoiningDecoder.Event e) throws Exception {
        return new JoiningDecoder(config("")).decode(e, UDT);
    }

    private static SampledMember member(Map<String, Object> r, String name) throws Exception {
        JoiningDecoder.Result x = assertInstanceOf(JoiningDecoder.Result.class, decode(event(r)));
        assertEquals(UDT.members().stream().map(Member::name).toList(),
                x.members().stream().map(SampledMember::name).toList());
        assertTrue(x.members().stream().allMatch(m -> m.sourceTimestamp() == 1_700_000_000_000L
                && m.statusCode() == null && m.serverTimestamp() == null));
        return x.members().stream().filter(m -> m.name().equals(name)).findFirst().orElseThrow();
    }

    @Test
    void aUsableResultFillsEveryMember() throws Exception {
        assertEquals("R1", member(result("R1"), "ResultId").value());
        assertEquals("18446744073709551615", member(result("R1"), "SequenceNumber").value());
        assertEquals(false, member(result("R1"), "IsPartial").value());
        assertEquals(1, member(result("R1"), "ResultEvaluation").value());
        assertEquals("VIN1", member(result("R1"), "VehicleId").value());
        assertEquals(12.5, member(result("R1"), "Torque").value());
    }

    /** The evaluation is an enumeration in the standard: from the client library's value to the member. */
    @Test
    void anEnumerationReachesItsMember() throws Exception {
        DataType evaluation = type("ResultEvaluationEnum", new EnumDefinition(new EnumField[] {
                new EnumField(1L, LocalizedText.english("OK"), LocalizedText.NULL_VALUE, "OK"),
                new EnumField(2L, LocalizedText.english("NotOK"), LocalizedText.NULL_VALUE, "NotOK")}));
        DataType metadata = type("ResultMetaDataType", new StructureDefinition(NodeId.NULL_VALUE, NodeId.NULL_VALUE,
                StructureType.Structure, new StructureField[] {new StructureField("ResultEvaluation",
                        LocalizedText.NULL_VALUE, evaluation.getNodeId(), -1, null, null, false)}));
        for (int sent : new int[] {1, 2}) {
            for (Object value : new Object[] {new DynamicEnumType(evaluation, sent), ApplicationType.from(sent)}) {
                Object plain = JoiningSurvey.plain(new DynamicStructType(metadata,
                        new LinkedHashMap<>(Map.of("ResultEvaluation", value))), DefaultEncodingContext.INSTANCE);
                Map<String, Object> r = result("R1");
                meta(r).put("ResultEvaluation", ((Map<?, ?>) plain).get("ResultEvaluation"));
                SampledMember m = member(r, "ResultEvaluation");
                assertNull(m.missingReason(), value.getClass().getSimpleName());
                assertEquals(sent, m.value());
            }
        }
    }

    /** A data type as the client library reads it from a server, with only what these values need. */
    private static DataType type(String name, DataTypeDefinition definition) {
        return (DataType) Proxy.newProxyInstance(DataType.class.getClassLoader(), new Class<?>[] {DataType.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getBrowseName" -> new QualifiedName(1, name);
                    case "getNodeId" -> new NodeId(1, name);
                    case "getDataTypeDefinition" -> definition;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
    }

    @Test
    void measuredValuesNoMemberTakesAreCounted() throws Exception {
        JoiningDecoder.Result x = assertInstanceOf(JoiningDecoder.Result.class, decode(event(result("R1"))));
        assertEquals(2, x.unused(), "the angle and the torque of another tag");
    }

    @Test
    void nothingIsGuessed() throws Exception {
        Map<String, Object> r = result("R1");
        r.put("ResultContent", null);
        assertEquals("not-provided", member(r, "Torque").missingReason());
        r = result("R1");
        r.put("ResultContent", List.of(map("OverallResultValues", List.of(value(2, 0, 9, 20053)))));
        assertEquals("not-provided", member(r, "Torque").missingReason(), "another tag is not the final value");
        r.put("ResultContent", List.of(map("OverallResultValues", List.of(value(2, 1, 9, 20053))),
                map("OverallResultValues", List.of(value(2, 1, 9, 20053)))));
        assertEquals("ambiguous", member(r, "Torque").missingReason(), "two equal values are still two");
        r.put("ResultContent", List.of(map("OverallResultValues", List.of(value(2, 1, 9, 20054)))));
        assertEquals("unit-mismatch", member(r, "Torque").missingReason());
        Map<String, Object> noUnit = value(2, 1, 9, 20053);
        noUnit.put("EngineeringUnits", null);
        r.put("ResultContent", List.of(map("OverallResultValues", List.of(noUnit))));
        assertEquals("unit-mismatch", member(r, "Torque").missingReason());

        r = result("R1");
        meta(r).put("AssociatedEntities", List.of(entity(20, "A"), entity(20, "B")));
        assertEquals("ambiguous", member(r, "VehicleId").missingReason());
        assertEquals("not-provided", member(r, "JointId").missingReason());
        meta(r).put("IsPartial", "no");
        assertEquals("type-mismatch", member(r, "IsPartial").missingReason());
        meta(r).put("ResultEvaluation", n(1L << 31));
        assertEquals("type-mismatch", member(r, "ResultEvaluation").missingReason());
    }

    private static void rejected(String reason, boolean requested, Long time, Consumer<Map<String, Object>> change)
            throws Exception {
        Map<String, Object> r = result("R1");
        change.accept(r);
        JoiningDecoder.Rejected x = assertInstanceOf(JoiningDecoder.Rejected.class,
                decode(new JoiningDecoder.Event(requested, time, r)));
        assertEquals(reason, x.reason());
        assertEquals(time, x.time());
    }

    @Test
    void theFirstReasonOfTheTableIsGiven() throws Exception {
        rejected("undecodable", true, null, r -> r.remove("ResultMetaData"));
        rejected("requested-result", true, null, r -> meta(r).put("ResultId", null));
        rejected("time-missing", false, null, r -> meta(r).put("ResultId", null));
        for (String id : new String[] {null, "", " ", "NA"}) {
            rejected("result-id-missing", false, 1L, r -> {
                meta(r).put("ResultId", id);
                meta(r).put("Classification", null);
            });
        }
        rejected("classification-missing", false, 1L, r -> meta(r).put("Classification", null));
        rejected("unsupported-classification", false, 1L, r -> meta(r).put("Classification", n(3)));

        JoiningDecoder.Rejected none = (JoiningDecoder.Rejected) decode(new JoiningDecoder.Event(false, 1L, null));
        assertEquals("undecodable", none.reason());
        assertNull(none.resultId());
        Map<String, Object> batch = result("B1");
        meta(batch).put("Classification", n(3));
        JoiningDecoder.Rejected b = (JoiningDecoder.Rejected) decode(event(batch));
        assertEquals("B1", b.resultId());
        assertEquals("18446744073709551615", b.sequenceNumber());
    }

    @Test
    void aMissingClassificationPassesOnlyWhenConfigured() throws Exception {
        Map<String, Object> r = result("R1");
        meta(r).put("Classification", null);
        assertInstanceOf(JoiningDecoder.Result.class,
                new JoiningDecoder(config("\"allowMissingClassification\": true, ")).decode(event(r), UDT));
    }

    // --- the configuration ---

    @Test
    void aConfigurationThatCannotBeMeantIsRefused() throws Exception {
        assertNull(config("").mismatch(UDT));
        assertEquals(64, config("").sha256().length());
        assertThrows(IOException.class, () -> config("\"idleMS\": 5000, "));
        assertThrows(IOException.class, () -> config("\"silentMs\": 10, "));
        assertThrows(IOException.class, () -> config("\"queueSize\": 1, "));
        assertThrows(IOException.class, () -> config("\"allowMissingClassification\": \"yes\", "));
        String good = new String(JoiningFixtures.file(""), StandardCharsets.UTF_8);
        for (String[] change : new String[][] {{"\"version\": 1", "\"version\": 2"}, {"\"version\": 1, ", ""},
                {"MeasuredValue", "Measured"}, {"{\"entity\": 20}", "{\"entity\": 20, \"tag\": 1}"},
                {"{\"metadata\": \"ResultId\"}", "{\"metadata\": \"JobId\"}"}}) {
            assertTrue(good.contains(change[0]));
            assertThrows(IOException.class, () -> JoiningConfig.parse(good.replace(change[0], change[1])
                    .getBytes(StandardCharsets.UTF_8)), change[1]);
        }
        JoiningConfig other = JoiningConfig.parse(good.replace("\"JointId\"", "\"Joint\"")
                .getBytes(StandardCharsets.UTF_8));
        assertEquals("JointId has no source; Joint is not in the definition", other.mismatch(UDT));
    }
}
