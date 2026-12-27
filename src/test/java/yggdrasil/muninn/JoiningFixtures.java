package yggdrasil.muninn;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.databind.ObjectMapper;

/** The governed definition of the contract's cases, a configuration that fills it, and plain results. */
final class JoiningFixtures {

    static final String UNITS = "http://www.opcfoundation.org/UA/units/un/cefact";
    static final byte[] DEFINITION = definition();
    static final UdtDefinition UDT = DefinitionJson.fromBytes(DEFINITION);

    static final String MEMBERS = """
            "ResultId": {"metadata": "ResultId"}, "SequenceNumber": {"metadata": "SequenceNumber"},
            "IsPartial": {"metadata": "IsPartial"}, "IsSimulated": {"metadata": "IsSimulated"},
            "ResultEvaluation": {"metadata": "ResultEvaluation"}, "VehicleId": {"entity": 20},
            "JointId": {"entity": 23},
            "Torque": {"quantity": 2, "tag": 1, "field": "MeasuredValue",
                       "unit": {"namespaceUri": "%s", "unitId": 20053}}""".formatted(UNITS);

    private JoiningFixtures() {
    }

    private static byte[] definition() {
        try {
            return new ObjectMapper().readTree(Path.of("docs/contracts/q-wire-event-v2-cases.json").toFile())
                    .get("governed_definition").asText().getBytes(StandardCharsets.UTF_8);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    static byte[] file(String options) {
        return ("{\"version\": 1, " + options + "\"members\": {" + MEMBERS + "}}").getBytes(StandardCharsets.UTF_8);
    }

    static JoiningConfig config(String options) throws Exception {
        return JoiningConfig.parse(file(options));
    }

    static BigInteger n(long v) {
        return BigInteger.valueOf(v);
    }

    static Map<String, Object> entity(long type, String id) {
        return map("EntityType", n(type), "EntityId", id, "Name", "n" + type);
    }

    static Map<String, Object> value(long quantity, long tag, double measured, long unit) {
        return map("PhysicalQuantity", n(quantity), "ValueTag", n(tag), "MeasuredValue", measured, "LowLimit", null,
                "EngineeringUnits", map("NamespaceUri", UNITS, "UnitId", n(unit)));
    }

    /** A usable single result; changes go into its maps. */
    static Map<String, Object> result(String id) {
        return map("ResultMetaData", map("ResultId", id, "SequenceNumber", new BigInteger("18446744073709551615"),
                        "IsPartial", false, "IsSimulated", true, "ResultEvaluation", n(1), "Classification", n(1),
                        "AssociatedEntities", List.of(entity(20, "VIN1"), entity(23, "J1"))),
                "ResultContent", List.of(map("OverallResultValues",
                        List.of(value(2, 1, 12.5, 20053), value(3, 1, 40.0, 17476), value(2, 0, 9.0, 20053)))));
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> meta(Map<String, Object> result) {
        return (Map<String, Object>) result.get("ResultMetaData");
    }

    static JoiningDecoder.Event event(Map<String, Object> result) {
        return new JoiningDecoder.Event(false, 1_700_000_000_000L, result);
    }

    static Map<String, Object> map(Object... kv) {
        Map<String, Object> m = new HashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put((String) kv[i], kv[i + 1]);
        }
        return m;
    }
}
