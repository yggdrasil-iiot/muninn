package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.eclipse.milo.opcua.stack.core.encoding.DefaultEncodingContext;
import org.eclipse.milo.opcua.stack.core.types.builtin.LocalizedText;
import org.eclipse.milo.opcua.stack.core.types.builtin.Variant;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.Unsigned;
import org.junit.jupiter.api.Test;

/** The report only counts what came; it must not hide a result that came in an unexpected shape. */
class JoiningSurveyReportTest {

    private final JoiningSurveyReport report = new JoiningSurveyReport();

    private static Map<String, Object> result(String id, Integer kind, Object sequence, Object... content) {
        Map<String, Object> meta = new HashMap<>();
        meta.put("@type", "JoiningResultMetaDataType");
        meta.put("ResultId", id);
        meta.put("Classification", kind);
        meta.put("SequenceNumber", sequence);
        return new HashMap<>(Map.of("@type", "ResultDataType", "ResultMetaData", meta, "ResultContent",
                Arrays.asList(content)));
    }

    private static Map<String, Object> torque(Double value) {
        Map<String, Object> v = new HashMap<>();
        v.put("PhysicalQuantity", 2);
        v.put("ValueTag", 1);
        v.put("MeasuredValue", value);
        v.put("EngineeringUnits", Map.of("NamespaceUri", "urn:units", "UnitId", 20053));
        return v;
    }

    private JsonNode json() {
        return new ObjectMapper().valueToTree(report.json());
    }

    @Test
    void singleResultsThatCameOnlyInsideAGroupAreCounted() {
        report.result(result("sent-alone", 1, 1, Map.of("@type", "JoiningResultDataType")), null);
        Map<String, Object> batch = result("batch", 3, 3,
                result("sent-alone", 1, 1),
                result("only-inside", 1, 2, Map.of("@type", "JoiningResultDataType")),
                result("only-an-id", 1, null));
        report.result(result("job", 4, 3, batch), null);
        JsonNode inside = json().get("insideGroupedResults");
        assertEquals(3, inside.get("singleResults").asInt());
        assertEquals(2, inside.get("singleResultsWithoutTheirOwnEvent").asInt());
        assertEquals(1, inside.get("ofThoseIdOnly").asInt());
        assertEquals(1, inside.get("parts").get("Classification 3, with content").asInt());
    }

    @Test
    void missingIdsRepeatedIdsAndSequenceStepsAreShown() {
        report.result(result("NA", 1, 5), null);
        report.result(result(null, 1, 6), null);
        report.result(result("a", 1, 6), null);
        report.result(result("a", 1, 9), null);
        report.result(result("b", 1, "18446744073709551615"), null);
        report.result(result("c", 1, 0), null);
        report.result(result("group", 3, 77), null);     // a group's number says nothing about the count of joints
        JsonNode r = json();
        assertEquals(2, r.get("resultIds").get("missingOrNA").asInt());
        assertEquals(1, r.get("resultIds").get("sentMoreThanOnce").asInt());
        JsonNode s = r.get("sequenceNumbersOfSingleResults");
        assertEquals(List.of(1, 1, 2, 1), List.of(s.get("plusOne").asInt(), s.get("same").asInt(),
                s.get("jumped").asInt(), s.get("wentBack").asInt()));
        assertEquals("0", s.get("last").asText());
    }

    @Test
    void fieldsAreCountedAsPresentOnlyWhenTheyHaveAValue() {
        Map<String, Object> content = new HashMap<>();
        content.put("OverallResultValues", List.of(torque(6.2), torque(null)));
        report.result(result("a", 1, null, content), 12L);
        report.result(result("b", null, null), -3L);
        JsonNode r = json();
        assertEquals(1, r.get("metadataFields").get("Classification").get("present").asInt());
        assertEquals(1, r.get("metadataFields").get("Classification").get("absent").asInt());
        assertEquals(2, r.get("metadataFields").get("SequenceNumber").get("absent").asInt());
        assertEquals(1, r.get("classifications").get("null").asInt());
        JsonNode t = r.get("overallResultValues").get("PhysicalQuantity 2, ValueTag 1");
        assertEquals(2, t.get("mostInOneResult").asInt());
        assertEquals(1, t.get("fields").get("MeasuredValue").get("absent").asInt());
        assertEquals("urn:units 20053", t.get("fields").get("EngineeringUnits").get("examples").get(0).asText());
        assertEquals(-3, r.get("receiptMinusEventTimeMs").get("least").asInt());
    }

    @Test
    void aVariableIsComparedWithTheEvents() {
        report.result(result("a", 1, 1), null);
        report.result(result("b", 1, 2), null);
        report.variable("Result", result("b", 1, 2));
        report.variable("Result", Map.of());
        JsonNode v = json().get("resultVariables").get("Result");
        assertEquals(List.of(2, 1, 1), List.of(v.get("values").asInt(), v.get("differentResultIds").asInt(),
                v.get("eventResultIdsNeverShown").asInt()));
    }

    @Test
    void valuesKeepTheirMeaningInThePlainForm() {
        var context = DefaultEncodingContext.INSTANCE;
        assertEquals("18446744073709551615", JoiningSurvey.plain(new Variant(Unsigned.ulong("18446744073709551615")),
                context).toString());
        assertEquals("3", JoiningSurvey.plain(Unsigned.ubyte(3), context).toString());
        assertEquals(6.25, JoiningSurvey.plain(6.25, context));
        assertEquals("text", JoiningSurvey.plain(LocalizedText.english("text"), context));
        assertNull(JoiningSurvey.plain(Variant.NULL_VALUE, context));
        List<?> cut = (List<?>) JoiningSurvey.plain(new Double[30], context);
        assertEquals(30, cut.size());
        Double[] trace = new Double[30];
        Arrays.fill(trace, 1.0);
        assertEquals("... 30 in all", ((List<?>) JoiningSurvey.plain(trace, context)).get(20));
    }
}
