package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;

import org.eclipse.tahu.message.model.MetricDataType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Muninn births UDT definitions only. A publication whose hash and signature verify but whose canonical
 * is another document (a setpoint spec, a mapping document) is refused with the reason, and nothing is
 * published or written for it.
 */
@Timeout(10)
class NonUdtDefinitionTest {

    private static final String REF = "Line1-Mixer";
    private static final String VERSION = "1.0.0";

    private static final String UDT = "{\"templateRef\":\"Line1-Mixer\",\"version\":\"1.0.0\",\"members\":["
            + "{\"name\":\"Rpm\",\"type\":\"Double\",\"semanticId\":\"s\",\"range\":{\"low\":0.0,\"high\":3000.0}}],"
            + "\"params\":[],\"conformsTo\":null}";

    /** Shaped as Bifrost's MasterSpec (specRef, version, site, equipment, setpoints). */
    private static final String SETPOINT_SPEC = "{\"specRef\":\"Line1-Mixer\",\"version\":\"1.0.0\",\"site\":\"Line1\","
            + "\"equipmentRef\":\"Line1-Mixer\",\"equipmentVersion\":\"1.0.0\","
            + "\"setpoints\":[{\"member\":\"Rpm\",\"type\":\"Double\",\"value\":1500.0}]}";

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static KeyPair keyPair() throws Exception {
        return KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
    }

    private static String refusal(Path registry, boolean require) {
        return assertThrows(ProvenanceException.class,
                () -> ProvenanceVerifier.verify(registry, REF, VERSION, require)).getMessage();
    }

    @Test
    void signedSetpointSpecIsRefusedAfterItsAttestationVerified(@TempDir Path registry) throws Exception {
        PublisherAttestationTest.signedPublication(registry, keyPair(), bytes(SETPOINT_SPEC));
        assertEquals("definition refused: Line1-Mixer@1.0.0 (attested by publisher) is not a UDT definition: "
                + "no templateRef; it names specRef 'Line1-Mixer', as a setpoint spec does", refusal(registry, true));
    }

    @Test
    void signedDocumentWithAKindIsRefused(@TempDir Path registry) throws Exception {
        String hierarchy = "{\"kind\":\"equipment-hierarchy\",\"templateRef\":\"Line1-Mixer\",\"version\":\"1.0.0\","
                + "\"members\":[]}";
        PublisherAttestationTest.signedPublication(registry, keyPair(), bytes(hierarchy));
        assertEquals("definition refused: Line1-Mixer@1.0.0 (attested by publisher) is not a UDT definition: "
                + "it carries kind 'equipment-hierarchy'", refusal(registry, true));
    }

    @Test
    void unsignedNonUdtIsRefusedToo(@TempDir Path registry) throws Exception {
        Path d = PublisherAttestationTest.signedPublication(registry, keyPair(), bytes(SETPOINT_SPEC));
        Files.delete(d.resolve(PublisherAttestation.FILE));
        assertTrue(refusal(registry, false).startsWith(
                "definition refused: Line1-Mixer@1.0.0 (unsigned) is not a UDT definition: no templateRef"));
    }

    @Test
    void aTamperedOrBadlySignedNonUdtIsRefusedForThatFirst(@TempDir Path registry) throws Exception {
        Path d = PublisherAttestationTest.signedPublication(registry, keyPair(), bytes(SETPOINT_SPEC));
        Files.write(d.resolve("recipe-setpoints.yaml"), new byte[] {' '}, StandardOpenOption.APPEND);
        assertTrue(refusal(registry, true).startsWith("provenance mismatch"));
    }

    @Test
    void theSignedUdtStillVerifies(@TempDir Path registry) throws Exception {
        PublisherAttestationTest.signedPublication(registry, keyPair(), bytes(UDT));
        assertEquals("publisher", ProvenanceVerifier.verify(registry, REF, VERSION, true).publisher());
    }

    @Test
    void theGateFixtureIsAUdt() throws Exception {
        assertNull(ProvenanceVerifier.notUdt(
                Files.readAllBytes(Path.of("scripts/fixtures/Line1-Mixer-1.0.0.json")), REF, VERSION));
    }

    @Test
    void eachMissingUdtPartHasItsReason() {
        String[][] cases = {
            {"[1]", "not a JSON object"},
            {"not json", "not JSON"},
            {"{\"version\":\"1.0.0\",\"members\":[]}", "no templateRef"},
            {"{\"templateRef\":\"Other\",\"version\":\"1.0.0\",\"members\":[]}", "templateRef 'Other', expected 'Line1-Mixer'"},
            {"{\"templateRef\":\"Line1-Mixer\",\"version\":\"2.0.0\",\"members\":[]}", "version '2.0.0', expected '1.0.0'"},
            {"{\"templateRef\":\"Line1-Mixer\",\"version\":\"1.0.0\"}", "no members array"},
            {"{\"templateRef\":\"Line1-Mixer\",\"version\":\"1.0.0\",\"members\":[{\"name\":\"Rpm\"}]}",
                "member 0 has no name or no type"},
            {"{\"templateRef\":\"Line1-Mixer\",\"version\":\"1.0.0\",\"members\":[],\"params\":{}}",
                "params is not an array"},
        };
        for (String[] c : cases) {
            assertEquals(c[1], ProvenanceVerifier.notUdt(bytes(c[0]), REF, VERSION), c[0]);
        }
        // Unknown fields stay allowed, as in DefinitionJson.
        assertNull(ProvenanceVerifier.notUdt(bytes("{\"templateRef\":\"Line1-Mixer\",\"version\":\"1.0.0\","
                + "\"members\":[],\"extra\":1}"), REF, VERSION));
    }

    @Test
    void aSessionPublishesNothingAndWritesNoFloorForANonUdt(@TempDir Path registry, @TempDir Path work)
            throws Exception {
        PublisherAttestationTest.signedPublication(registry, keyPair(), bytes(SETPOINT_SPEC));
        // The hierarchy does not exist: a check that read it first would fail with another reason.
        String[] hierarchy = {work.resolve("no-mappings").toString(), "hierarchy-line", "record-line-a"};
        Path floor = work.resolve("floor.json");
        EdgeSession.Verifier verifier = MuninnMain.birthVerifier(registry, REF, VERSION, hierarchy, floor, true, true);

        String why = assertThrows(ProvenanceException.class, verifier::verify).getMessage();
        assertTrue(why.startsWith("definition refused: "), why);

        EdgeSessionTest.Recording t = new EdgeSessionTest.Recording();
        List<SampledMember> sample = List.of(new SampledMember("Rpm", MetricDataType.Double, 1.0, 0L, null, null));
        assertEquals(1, new EdgeSession(t, verifier, () -> sample, "g", "e", null, SessionNumbers.inMemory(false))
                .run(new LinkedBlockingQueue<>(), 1, 3));
        for (String type : List.of("NBIRTH", "DBIRTH", "NDATA", "DDATA")) {
            assertTrue(t.published(type).isEmpty(), type + " published for a non-UDT");
        }
        assertEquals(1, t.published("NDEATH").size(), "the refused birth ends the session with NDEATH only");
        assertFalse(Files.exists(floor), "a floor file was written for a non-UDT");
    }

    @Test
    void controlTheSameSessionBirthsAUdt(@TempDir Path registry) throws Exception {
        PublisherAttestationTest.signedPublication(registry, keyPair(), bytes(UDT));
        EdgeSession.Verifier verifier = MuninnMain.birthVerifier(registry, REF, VERSION, null, null, true, true);
        EdgeSessionTest.Recording t = new EdgeSessionTest.Recording();
        List<SampledMember> sample = List.of(new SampledMember("Rpm", MetricDataType.Double, 1.0, 0L, null, null));
        assertEquals(0, new EdgeSession(t, verifier, () -> sample, "g", "e", null, SessionNumbers.inMemory(false))
                .run(new LinkedBlockingQueue<>(), 1, 2));
        assertEquals(1, t.published("NBIRTH").size());
        assertEquals(2, t.published("NDATA").size());
    }
}
