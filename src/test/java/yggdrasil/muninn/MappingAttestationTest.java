package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Muninn checks the approval and head attestations of the mapping release its hierarchy comes from.
 * The release is the Bifrost-published fixture under {@code bifrost-mappings/}; the envelopes are built
 * here from the format Bifrost documents (docs/MAPPING-PUBLICATION.md), with keys generated per test.
 */
class MappingAttestationTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String STREAM = "hierarchy-line";
    private static final String LINE = "record-line-a";
    private static final Instant NOW = Instant.parse("2026-12-01T00:00:00Z");

    @TempDir
    Path registry;
    /** What is kept outside the registry; its own for every test, so that two runs at once do not meet. */
    @TempDir
    Path beside;
    Path mappings;
    Path floor;
    KeyPair proposer;
    KeyPair approver;

    @BeforeEach
    void setUp() throws Exception {
        mappings = registry.resolve("mappings");
        floor = beside.resolve("floor").resolve("floor.json");
        Path src = Path.of(MappingAttestationTest.class.getResource("/bifrost-mappings").toURI());
        try (Stream<Path> files = Files.walk(src)) {
            for (Path f : (Iterable<Path>) files::iterator) {
                Path dest = mappings.resolve(src.relativize(f).toString());
                if (Files.isDirectory(f)) {
                    Files.createDirectories(dest);
                } else {
                    Files.copy(f, dest);
                }
            }
        }
        proposer = keyPair();
        approver = keyPair();
        register("proposer", proposer);
        register("approver", approver);
        policy("proposer", "approver");
    }

    private static KeyPair keyPair() throws Exception {
        return KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
    }

    private void register(String principal, KeyPair kp) throws Exception {
        Path id = registry.resolve("identity");
        Files.createDirectories(id);
        Files.writeString(id.resolve("authorized-keys.jsonl"), "{\"principal\":\"" + principal + "\",\"publicKey\":\""
                + Base64.getEncoder().encodeToString(kp.getPublic().getEncoded()) + "\"}\n",
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    private void policy(String publisher, String approverPrincipal) throws Exception {
        Files.createDirectories(registry.resolve("identity"));
        StringBuilder rules = new StringBuilder();
        if (publisher != null) {
            rules.append("{\"id\":\"pub\",\"principal\":\"").append(publisher)
                    .append("\",\"action\":\"publish\",\"target\":\"mapping-publication\",\"kind\":\"mapping-release\",\"ref\":\"")
                    .append(STREAM).append("\"}");
        }
        if (approverPrincipal != null) {
            rules.append(rules.length() > 0 ? "," : "").append("{\"id\":\"app\",\"principal\":\"")
                    .append(approverPrincipal)
                    .append("\",\"action\":\"approve\",\"target\":\"mapping-publication\",\"kind\":\"mapping-release\",\"ref\":\"")
                    .append(STREAM).append("\"}");
        }
        Files.writeString(registry.resolve("identity").resolve("activation-policy.json"),
                "{\"default\":\"deny\",\"rules\":[" + rules + "]}");
    }

    private Path releaseDir() {
        return mappings.resolve("releases").resolve("release").resolve("1.0.0");
    }

    private JsonNode release() throws Exception {
        return JSON.readTree(Files.readAllBytes(releaseDir().resolve("release.json")));
    }

    private byte[] headBytes() throws Exception {
        return Files.readAllBytes(mappings.resolve("heads").resolve(STREAM + ".json"));
    }

    private ObjectNode approvalStatement() throws Exception {
        JsonNode r = release();
        ObjectNode s = JSON.createObjectNode();
        s.put("_type", "https://in-toto.io/Statement/v1");
        var subject = s.putArray("subject");
        for (JsonNode f : r.path("files")) {
            subject.addObject().put("name", f.path("path").asText()).putObject("digest")
                    .put("sha256", f.path("sha256").asText());
        }
        s.put("predicateType", "https://github.com/yggdrasil-iiot/bifrost/attestation/mapping-approval/v1");
        s.set("predicate", r.path("approval").path("payload").deepCopy());
        return s;
    }

    private ObjectNode headStatement(long version, String signedAt, String expires) throws Exception {
        JsonNode head = JSON.readTree(headBytes());
        ObjectNode s = JSON.createObjectNode();
        s.put("_type", "https://in-toto.io/Statement/v1");
        var subject = s.putArray("subject");
        subject.addObject().put("name", "heads/" + STREAM + ".json").putObject("digest")
                .put("sha256", Sha256.hex(headBytes()));
        subject.addObject().put("name", "releases/release/1.0.0/release.json").putObject("digest")
                .put("sha256", head.path("sha256").asText());
        s.put("predicateType", "https://github.com/yggdrasil-iiot/bifrost/attestation/mapping-head/v1");
        ObjectNode p = s.putObject("predicate");
        p.put("streamId", STREAM).put("headVersion", version).put("expires", expires).put("signedAt", signedAt)
                .put("cause", version == 1 ? "publish" : "renew").put("approvalId", "approval-1")
                .put("publishedBy", "proposer").put("approvedBy", "approver");
        p.set("release", head.deepCopy());
        if (version == 1) {
            p.putNull("previous");
        } else {
            p.putObject("previous").put("headVersion", version - 1).set("release", head.deepCopy());
        }
        return s;
    }

    private ObjectNode headStatement(long version) throws Exception {
        return headStatement(version, "2026-11-30T00:00:00Z", "2027-02-28T00:00:00Z");
    }

    /** DSSE PAE written out independently of the production helper. */
    private static byte[] envelope(ObjectNode statement, KeyPair... signers) throws Exception {
        String type = "application/vnd.in-toto+json";
        byte[] body = JSON.writeValueAsBytes(statement);
        String head = "DSSEv1 " + type.length() + " " + type + " " + body.length + " ";
        byte[] pae = new byte[head.length() + body.length];
        System.arraycopy(head.getBytes(StandardCharsets.US_ASCII), 0, pae, 0, head.length());
        System.arraycopy(body, 0, pae, head.length(), body.length);
        ObjectNode env = JSON.createObjectNode();
        env.put("payloadType", type).put("payload", Base64.getEncoder().encodeToString(body));
        var sigs = env.putArray("signatures");
        for (KeyPair kp : signers) {
            Signature s = Signature.getInstance("Ed25519");
            s.initSign(kp.getPrivate());
            s.update(pae);
            sigs.addObject().put("keyid", "k").put("sig", Base64.getEncoder().encodeToString(s.sign()));
        }
        return JSON.writeValueAsBytes(env);
    }

    private void writeApproval(byte[] envelope) throws Exception {
        Files.createDirectories(mappings.resolve("attestations"));
        Files.write(mappings.resolve("attestations").resolve("approval-1.dsse.json"), envelope);
    }

    private void writeHead(byte[] envelope) throws Exception {
        Files.createDirectories(mappings.resolve("head-attestations"));
        Files.write(mappings.resolve("head-attestations").resolve(STREAM + ".dsse.json"), envelope);
    }

    private void signBoth() throws Exception {
        writeApproval(envelope(approvalStatement(), proposer, approver));
        writeHead(envelope(headStatement(1), proposer, approver));
    }

    private HierarchyLocator.Location locate(boolean require, Path floorFile) throws Exception {
        return HierarchyLocator.locate(mappings, STREAM, LINE, require, floorFile, NOW);
    }

    private String refuse(boolean require, Path floorFile) {
        return assertThrows(ProvenanceException.class, () -> locate(require, floorFile)).getMessage();
    }

    @Test
    void signedApprovalAndHeadVerify() throws Exception {
        signBoth();
        HierarchyLocator.Location loc = locate(true, null);
        assertEquals("synthetic-site:" + LINE, loc.device());
        assertEquals("approval-1", loc.approvalId());
        assertEquals(1, loc.head().version());
        assertEquals("proposer", loc.head().publishedBy());
        assertEquals("approver", loc.head().approvedBy());
        assertTrue(MuninnMain.describe(STREAM, loc).contains("head version 1 attested by proposer and approver"));
    }

    @Test
    void unsignedPassesOnlyWhenNotRequired() throws Exception {
        HierarchyLocator.Location loc = locate(false, null);
        assertNull(loc.approvalId());
        assertNull(loc.head());
        assertTrue(MuninnMain.describe(STREAM, loc).contains("head unsigned"));
        assertTrue(refuse(true, null).contains("no approval attestation"));
        writeApproval(envelope(approvalStatement(), proposer, approver));
        assertTrue(refuse(true, null).contains("unsigned (no head attestation)"));
    }

    @Test
    void presentAttestationIsCheckedEvenWhenNotRequired() throws Exception {
        writeApproval(envelope(approvalStatement(), proposer));
        assertTrue(refuse(false, null).contains("no signature verifies for 'approver'"));
    }

    @Test
    void oneKeyForBothPrincipalsRefuses() throws Exception {
        register("approver", proposer);
        writeApproval(envelope(approvalStatement(), proposer));
        assertTrue(refuse(false, null).contains("key already counted"));
    }

    @Test
    void approvalOfAnotherReceiptRefuses() throws Exception {
        ObjectNode s = approvalStatement();
        ((ObjectNode) s.path("predicate")).put("bundleSha256", "0".repeat(64));
        writeApproval(envelope(s, proposer, approver));
        assertTrue(refuse(false, null).contains("not the release's approval receipt"));
    }

    @Test
    void approvalSubjectMissingAFileRefuses() throws Exception {
        ObjectNode s = approvalStatement();
        ((com.fasterxml.jackson.databind.node.ArrayNode) s.path("subject")).remove(0);
        writeApproval(envelope(s, proposer, approver));
        assertTrue(refuse(false, null).contains("does not match files[]"));
    }

    @Test
    void wrongPayloadTypeRefuses() throws Exception {
        ObjectNode env = (ObjectNode) JSON.readTree(envelope(approvalStatement(), proposer, approver));
        env.put("payloadType", "application/json");
        writeApproval(JSON.writeValueAsBytes(env));
        assertTrue(refuse(false, null).contains("payloadType application/json"));
    }

    @Test
    void headSubjectOfAnotherReleaseRefuses() throws Exception {
        ObjectNode s = headStatement(1);
        ((ObjectNode) s.path("subject").get(1).path("digest")).put("sha256", "0".repeat(64));
        writeHead(envelope(s, proposer, approver));
        assertTrue(refuse(false, null).contains("signed subject does not match the head"));
    }

    @Test
    void headNamingAnotherReleaseRefuses() throws Exception {
        ObjectNode s = headStatement(1);
        ((ObjectNode) s.path("predicate").path("release")).put("version", "0.9.0");
        writeHead(envelope(s, proposer, approver));
        assertTrue(refuse(false, null).contains("signed subject does not match the head"));
    }

    @Test
    void headOfAnotherApprovalRefuses() throws Exception {
        ObjectNode s = headStatement(1);
        ((ObjectNode) s.path("predicate")).put("approvalId", "approval-2");
        writeHead(envelope(s, proposer, approver));
        assertTrue(refuse(false, null).contains("version chain do not hold"));
    }

    @Test
    void brokenVersionChainRefuses() throws Exception {
        ObjectNode s = headStatement(2);
        ((ObjectNode) s.path("predicate")).putNull("previous");
        writeHead(envelope(s, proposer, approver));
        assertTrue(refuse(false, null).contains("version chain do not hold"));
    }

    @Test
    void expiredHeadRefuses() throws Exception {
        writeHead(envelope(headStatement(1, "2026-09-01T00:00:00Z", "2026-12-01T00:00:00Z"), proposer, approver));
        assertTrue(refuse(false, null).contains("expired at 2026-12-01T00:00:00Z"));
    }

    @Test
    void headSignedFarAheadOfThisClockRefuses() throws Exception {
        writeHead(envelope(headStatement(1, "2026-12-02T00:00:01Z", "2027-03-01T00:00:00Z"), proposer, approver));
        assertTrue(refuse(false, null).contains("more than 24 h after this clock"));
    }

    @Test
    void headWithoutPolicyGrantRefuses() throws Exception {
        signBoth();
        policy("proposer", null);
        assertTrue(refuse(false, null).contains("does not grant 'approver' approve"));
        policy(null, "approver");
        assertTrue(refuse(false, null).contains("does not grant 'proposer' publish"));
        policy(null, null);
        assertTrue(refuse(false, null).contains("does not grant 'proposer' publish"));
        Files.delete(registry.resolve("identity").resolve("activation-policy.json"));
        assertThrows(RegistryUnreadableException.class, () -> locate(false, null));
    }

    @Test
    void releaseOfAnotherStreamRefuses() throws Exception {
        // Resealed: the head names the changed release.json by its new digest, so only the stream differs.
        Path rel = releaseDir().resolve("release.json");
        JsonNode r = JSON.readTree(Files.readAllBytes(rel));
        ((ObjectNode) r).put("streamId", "other-line");
        byte[] bytes = JSON.writeValueAsBytes(r);
        Files.write(rel, bytes);
        Path head = mappings.resolve("heads").resolve(STREAM + ".json");
        ObjectNode h = (ObjectNode) JSON.readTree(Files.readAllBytes(head));
        h.put("sha256", Sha256.hex(bytes));
        Files.write(head, JSON.writeValueAsBytes(h));
        assertTrue(refuse(false, null).contains("is not on stream " + STREAM));
    }

    @Test
    void floorRefusesRollbackAndRaisesOnNewerVersion() throws Exception {
        writeApproval(envelope(approvalStatement(), proposer, approver));
        writeHead(envelope(headStatement(2), proposer, approver));
        assertEquals(2, locate(false, floor).head().version());
        JsonNode recorded = JSON.readTree(Files.readAllBytes(floor)).path(STREAM);
        assertEquals(2, recorded.path("headVersion").asLong());
        assertEquals(Sha256.hex(headBytes()), recorded.path("headSha256").asText());

        writeHead(envelope(headStatement(1), proposer, approver));
        assertTrue(refuse(false, floor).contains("head version 1 is below version 2"));
        assertEquals(1, locate(false, null).head().version(), "without the floor a signed older head passes");

        writeHead(envelope(headStatement(3), proposer, approver));
        assertEquals(3, locate(false, floor).head().version());
        assertEquals(3, JSON.readTree(Files.readAllBytes(floor)).path(STREAM).path("headVersion").asLong());

        Files.delete(mappings.resolve("head-attestations").resolve(STREAM + ".dsse.json"));
        assertTrue(refuse(false, floor).contains("unsigned, but head version 3 was trusted before"));
    }

    @Test
    void floorRefusesSameVersionWithOtherHeadBytes() throws Exception {
        signBoth();
        Files.createDirectories(floor.getParent());
        Files.writeString(floor, "{\"" + STREAM + "\":{\"headVersion\":1,\"headSha256\":\"" + "0".repeat(64) + "\"}}");
        assertTrue(refuse(false, floor).contains("has other bytes than when it was trusted"));
    }

    @Test
    void floorLeavesAnUnsignedStreamUnrecorded() throws Exception {
        assertNull(locate(false, floor).head());
        assertTrue(Files.notExists(floor));
        Files.createDirectories(floor.getParent());
        Files.writeString(floor, "[]");
        assertTrue(refuse(false, floor).contains("is not a JSON object"));
    }

    // --- one process verifying again and again (SB8) ----------------------------------------------

    /** An unsigned recipe, allowed, beside the hierarchy; the floor as given. */
    private RegistryVerifier verifier(Path floorFile, boolean requireHierarchy) throws Exception {
        byte[] udt = ("{\"templateRef\":\"T\",\"version\":\"1\",\"members\":[{\"name\":\"Rpm\",\"type\":\"Double\"}],"
                + "\"params\":[],\"conformsTo\":null}").getBytes(StandardCharsets.UTF_8);
        Path d = Files.createDirectories(registry.resolve("recipe").resolve("T").resolve("1"));
        Files.write(d.resolve("recipe-setpoints.yaml"), udt);
        Files.writeString(d.resolve("manifest.json"), "{\"contentSha256\":\"" + Sha256.hex(udt) + "\"}");
        RegistryVerifier v = new RegistryVerifier(registry, "T", "1",
                new String[] {mappings.toString(), STREAM, LINE}, floorFile, false, requireHierarchy);
        v.now = () -> NOW;
        return v;
    }

    /** The questions that a session asks about what each verifier accepted last. */
    private final java.util.Map<RegistryVerifier, List<EdgeSession.Question>> inUse = new java.util.HashMap<>();

    private EdgeSession.Birth accept(RegistryVerifier v) throws ProvenanceException {
        EdgeSession.Birth b = v.verify();
        inUse.put(v, b.questions());
        return b;
    }

    private void unreadable(RegistryVerifier v, String why) {
        String m = assertThrows(RegistryUnreadableException.class, v::verify).getMessage();
        assertTrue(m.contains(why), m);
        assertEquals(java.util.Map.of(), refusing(v));
    }

    /** Refused by the verification or, when that has no answer about it, by a question about what is in use. */

    private void mismatch(RegistryVerifier v, String why) {
        ProvenanceException e = assertThrows(ProvenanceException.class, v::verify);
        if (e instanceof RegistryUnreadableException || e instanceof HeadProofExpiredException) {
            assertTrue(refusing(v).values().stream().anyMatch(m -> m.contains(why)), e + " " + refusing(v));
            return;
        }
        assertTrue(e.getMessage().contains(why), e.getMessage());
    }

    private Path headAttestation() {
        return mappings.resolve("head-attestations").resolve(STREAM + ".dsse.json");
    }

    /** Release 1.1.0 becomes the head, as a publication does it before it moves the head attestation. */
    private String moveHead() throws Exception {
        Path to = mappings.resolve("releases").resolve("release").resolve("1.1.0");
        try (Stream<Path> files = Files.walk(releaseDir())) {
            for (Path f : (Iterable<Path>) files::iterator) {
                Path dest = to.resolve(releaseDir().relativize(f).toString());
                if (Files.isDirectory(f)) {
                    Files.createDirectories(dest);
                } else {
                    Files.copy(f, dest);
                }
            }
        }
        byte[] r = JSON.writeValueAsBytes(((ObjectNode) release()).put("version", "1.1.0"));
        Files.write(to.resolve("release.json"), r);
        Files.write(mappings.resolve("heads").resolve(STREAM + ".json"), JSON.writeValueAsBytes(JSON.createObjectNode()
                .put("id", "release").put("sha256", Sha256.hex(r)).put("version", "1.1.0")));
        return Sha256.hex(r);
    }

    private void journal(String stream, String sha256) throws Exception {
        Files.createDirectories(mappings.resolve("transactions"));
        Files.write(mappings.resolve("transactions").resolve("00000000-0000-0000-0000-000000000000.json"),
                JSON.writeValueAsBytes(JSON.createObjectNode().put("kind", "mapping-publication-intent").put("version", 2)
                        .put("streamId", stream).put("id", "release").put("releaseVersion", "1.1.0")
                        .put("sha256", sha256)));
    }

    @Test
    void whatWasSignedOnceIsNotAcceptedUnsignedLater() throws Exception {
        signBoth();
        RegistryVerifier v = verifier(null, false);
        assertEquals(1, accept(v).head().version());
        byte[] head = Files.readAllBytes(headAttestation());
        Files.delete(headAttestation());
        unreadable(v, "has lost its attestation");
        assertNull(verifier(null, false).verify().head(), "a new process allows it, as its flag says");
        Files.write(headAttestation(), head);
        accept(v);
        Files.delete(mappings.resolve("attestations").resolve("approval-1.dsse.json"));
        unreadable(v, "has no approval attestation");
    }

    @Test
    void aMissingRequiredAttestationIsUnreadable() throws Exception {
        signBoth();
        RegistryVerifier v = verifier(null, true);
        accept(v);
        Files.delete(headAttestation());
        unreadable(v, "unsigned (no head attestation)");
    }

    @Test
    void aPublicationThatDidNotFinishIsUnreadableOnlyWhileItsJournalNamesTheHead() throws Exception {
        signBoth();
        RegistryVerifier v = verifier(null, true);
        accept(v);
        String sha256 = moveHead();
        mismatch(v, "signed subject does not match");
        journal("another-stream", sha256);
        mismatch(v, "signed subject does not match");
        journal(STREAM, "0".repeat(64));
        mismatch(v, "signed subject does not match");
        Files.createDirectory(mappings.resolve("transactions").resolve("no-journal.json"));
        mismatch(v, "signed subject does not match");
        journal(STREAM, sha256);
        Path journal = mappings.resolve("transactions").resolve("00000000-0000-0000-0000-000000000000.json");
        String whole = Files.readString(journal);
        for (String damaged : new String[] {whole + " {\"broken\":true}", whole + "{", whole.replaceFirst("\\{", "{\"id\":\"x\",")}) {
            Files.writeString(journal, damaged);
            mismatch(v, "signed subject does not match");
        }
        Files.writeString(journal, whole + " \n");
        unreadable(v, "mapping recover");
        mismatch(verifier(null, true), "signed subject does not match");

        // Another attestation than the one this process verified gets no such patience.
        byte[] verified = Files.readAllBytes(headAttestation());
        ObjectNode other = (ObjectNode) JSON.readTree(verified);
        Files.write(headAttestation(), JSON.writeValueAsBytes(other.put("extra", 1)));
        mismatch(v, "signed subject does not match");
        Files.write(headAttestation(), verified);
        unreadable(v, "mapping recover");
    }

    @Test
    void aHeadWithoutAProperHashIsNoUnfinishedPublication() throws Exception {
        signBoth();
        RegistryVerifier v = verifier(null, true);
        accept(v);
        journal(STREAM, moveHead());
        unreadable(v, "mapping recover");
        Path headFile = mappings.resolve("heads").resolve(STREAM + ".json");
        Path journal = mappings.resolve("transactions").resolve("00000000-0000-0000-0000-000000000000.json");
        ObjectNode head = (ObjectNode) JSON.readTree(Files.readAllBytes(headFile));
        ObjectNode intent = (ObjectNode) JSON.readTree(Files.readAllBytes(journal));
        for (String same : new String[] {null, "", "abc"}) {
            for (ObjectNode n : List.of(head, intent)) {
                n.remove("sha256");
                if (same != null) {
                    n.put("sha256", same);
                }
            }
            Files.write(headFile, JSON.writeValueAsBytes(head));
            Files.write(journal, JSON.writeValueAsBytes(intent));
            mismatch(v, "sha256");
        }
    }

    /** Whatever stands in the file beside the three fields, no attestation to come would cover it. */
    @Test
    void aDamagedHeadIsNoUnfinishedPublication() throws Exception {
        signBoth();
        RegistryVerifier v = verifier(null, true);
        accept(v);
        Path headFile = mappings.resolve("heads").resolve(STREAM + ".json");
        String verified = Files.readString(headFile);
        journal(STREAM, moveHead());
        String moved = Files.readString(headFile);
        for (String damaged : new String[] {moved + " {\"broken\":true}", moved + "\n",
                moved.replaceFirst("\\{", "{\"id\":\"x\","), moved.replaceFirst("\\{", "{\"extra\":1,")}) {
            Files.writeString(headFile, damaged);
            mismatch(v, "signed subject does not match");
        }
        Files.writeString(headFile, moved);
        unreadable(v, "mapping recover");

        // The journal of a publication that is done, except that Bifrost stopped before it removed the journal.
        JsonNode h = JSON.readTree(verified);
        Path journal = mappings.resolve("transactions").resolve("00000000-0000-0000-0000-000000000000.json");
        Files.write(journal, JSON.writeValueAsBytes(((ObjectNode) JSON.readTree(Files.readAllBytes(journal)))
                .put("releaseVersion", h.path("version").asText()).put("sha256", h.path("sha256").asText())));
        Files.writeString(headFile, verified);
        accept(v);
        Files.writeString(headFile, verified + " ");
        mismatch(v, "signed subject does not match");
    }

    @Test
    void anUnfinishedPublicationHidesNoRevocationAndNoExpiry() throws Exception {
        signBoth();
        RegistryVerifier v = verifier(null, true);
        accept(v);
        journal(STREAM, moveHead());
        policy("proposer", null);
        mismatch(v, "does not grant 'approver' approve");
        policy("proposer", "approver");
        unreadable(v, "mapping recover");
        v.now = () -> Instant.parse("2027-02-28T00:00:00Z");
        unreadable(v, "mapping recover");
        v.now = () -> NOW;
        // The approval of the new release is not there yet either; the old grant is asked all the same.
        Path approval = mappings.resolve("attestations").resolve("approval-1.dsse.json");
        byte[] approved = Files.readAllBytes(approval);
        Files.delete(approval);
        policy(null, "approver");
        mismatch(v, "does not grant 'proposer' publish");
        policy("proposer", "approver");
        Files.write(approval, approved);
        Files.write(registry.resolve("identity").resolve("authorized-keys.jsonl"), new byte[0]);
        mismatch(v, "no signature verifies");
    }

    /** The release under way does not know this equipment: that is judged once it is attested, not before. */
    @Test
    void anUnfinishedPublicationIsNotJudgedByItsContent() throws Exception {
        signBoth();
        RegistryVerifier v = verifier(null, true);
        accept(v);
        journal(STREAM, moveHead());
        Files.write(mappings.resolve("releases").resolve("release").resolve("1.1.0").resolve("release.json"),
                new byte[] {'x'});
        unreadable(v, "mapping recover");
    }

    /** Whatever cannot be read, a grant that is gone from a policy that can be read ends it. */
    @Test
    void aMissingFileHidesNoRevocation() throws Exception {
        signBoth();
        RegistryVerifier v = verifier(null, true);
        accept(v);
        Path manifest = registry.resolve("recipe").resolve("T").resolve("1").resolve("manifest.json");
        byte[] m = Files.readAllBytes(manifest);
        Files.delete(manifest);
        unreadable(v, "manifest.json");
        policy("proposer", null);
        mismatch(v, "does not grant 'approver' approve");
        Files.write(manifest, m);
        Files.delete(headAttestation());
        mismatch(v, "does not grant 'approver' approve");
    }

    /** The recipe in a registry of its own, whose key file is away, beside a hierarchy whose grant is gone. */
    @Test
    void anUnreadableRecipeRegistryHidesNoRevocationInTheOther() throws Exception {
        signBoth();
        Path other = beside.resolve("recipes");
        byte[] udt = ("{\"templateRef\":\"Line1-Mixer\",\"version\":\"1.0.0\",\"members\":[{\"name\":\"Rpm\",\"type\":\"Double\"}],"
                + "\"params\":[],\"conformsTo\":null}").getBytes(StandardCharsets.UTF_8);
        PublisherAttestationTest.signedPublication(other, keyPair(), udt);
        RegistryVerifier v = new RegistryVerifier(other, "Line1-Mixer", "1.0.0", new String[] {mappings.toString(), STREAM, LINE},
                null, true, true);
        v.now = () -> NOW;
        accept(v);
        Files.delete(other.resolve("identity").resolve("authorized-keys.jsonl"));
        unreadable(v, "authorized-keys.jsonl");
        policy(null, "approver");
        mismatch(v, "does not grant 'proposer' publish");
    }

    @Test
    void aDamagedFloorEntryIsUnreadable() throws Exception {
        signBoth();
        RegistryVerifier v = verifier(floor, true);
        accept(v);
        String good = Files.readString(floor);
        String sha = JSON.readTree(good).path(STREAM).path("headSha256").asText();
        for (String bad : new String[] {good.replace(sha, "x"), good.replace(sha, sha.substring(1)),
                good.replace("\"" + sha + "\"", "1".repeat(64)), good.replaceFirst("(\"headVersion\"\\s*:\\s*)1", "$199999999999999999999")}) {
            assertFalse(bad.equals(good));
            Files.writeString(floor, bad);
            unreadable(v, "malformed entry");
            unreadable(verifier(floor, true), "malformed entry");
        }
        Files.writeString(floor, good.replace(sha, "0".repeat(64)));
        unreadable(v, "names other bytes for version 1");
        mismatch(verifier(floor, true), "has other bytes than when it was trusted");
        for (String more : new String[] {" {}", "x"}) {
            Files.writeString(floor, good + more);
            unreadable(v, "does not parse");
        }
        Files.delete(floor);
        Files.createDirectory(floor);
        unreadable(v, "not a regular file");
        unreadable(verifier(floor, true), "not a regular file");
        Files.delete(floor);
        Files.writeString(floor, good);
        accept(v);
    }

    /** The clock went back: the proof in use is as good as before. A new proof from the future is wrong. */
    @Test
    void aProofFromTheFutureIsWrongUnlessItWasVerifiedBefore() throws Exception {
        signBoth();
        RegistryVerifier v = verifier(null, true);
        accept(v);
        v.now = () -> Instant.parse("2026-11-01T00:00:00Z");
        assertThrows(HeadProofExpiredException.class, v::verify);
        v.now = () -> NOW;
        writeHead(envelope(headStatement(2, NOW.plus(java.time.Duration.ofHours(48)).toString(), "2027-06-30T00:00:00Z"),
                proposer, approver));
        ProvenanceException e = assertThrows(ProvenanceException.class, v::verify);
        assertFalse(e instanceof HeadProofExpiredException || e instanceof RegistryUnreadableException, e.toString());
    }

    /** Verified once, renewed since: with the clock back, only the proof in use is taken for a clock at fault. */
    @Test
    void anOlderProofDoesNotComeBackWithAnOlderClock() throws Exception {
        signBoth();
        byte[] first = Files.readAllBytes(headAttestation());
        RegistryVerifier v = verifier(null, true);
        accept(v);
        writeHead(envelope(headStatement(2), proposer, approver));
        accept(v);
        v.now = () -> Instant.parse("2026-11-01T00:00:00Z");
        assertThrows(HeadProofExpiredException.class, v::verify);
        writeHead(first);
        ProvenanceException e = assertThrows(ProvenanceException.class, v::verify);
        assertFalse(e instanceof HeadProofExpiredException || e instanceof RegistryUnreadableException, e.toString());
    }

    /** "Expired" means that nothing else is wrong. */
    @Test
    void anExpiredProofHidesNothingElse() throws Exception {
        signBoth();
        writeHead(envelope(headStatement(3), proposer, approver));
        RegistryVerifier v = verifier(floor, true);
        accept(v);
        v.now = () -> Instant.parse("2027-02-28T00:00:00Z");
        assertThrows(HeadProofExpiredException.class, v::verify);

        byte[] record = Files.readAllBytes(floor);
        Files.delete(floor);
        unreadable(v, "is gone from");
        Files.write(floor, record);

        writeHead(envelope(headStatement(2), proposer, approver));
        mismatch(v, "head version 2 is below version 3");

        writeHead(envelope(headStatement(4), proposer, approver));
        assertThrows(HeadProofExpiredException.class, v::verify);
        assertEquals(new String(record, StandardCharsets.UTF_8), Files.readString(floor), "an expired head raises nothing");

        detachLine();
        writeHead(envelope(headStatement(4), proposer, approver));
        Files.delete(mappings.resolve("attestations").resolve("approval-1.dsse.json"));
        writeApproval(envelope(approvalStatement(), proposer, approver));
        mismatch(v, "moved this instance from device synthetic-site:" + LINE + " to " + LINE);
    }

    /** Only the approval is signed: its key counts all the same when something else cannot be read. */
    @Test
    void aMissingFileHidesNoRevocationOfAnApprovalAlone() throws Exception {
        writeApproval(envelope(approvalStatement(), proposer, approver));
        RegistryVerifier v = verifier(null, false);
        accept(v);
        Files.delete(registry.resolve("recipe").resolve("T").resolve("1").resolve("manifest.json"));
        unreadable(v, "manifest.json");
        Files.write(registry.resolve("identity").resolve("authorized-keys.jsonl"), new byte[0]);
        mismatch(v, "no signature verifies");
    }

    /** Each was verified while the other thing failed: from then on neither may be missing. */
    @Test
    void whatWasSeenSignedOnceStaysRequired() throws Exception {
        RegistryVerifier v = verifier(null, false);
        accept(v);
        writeApproval(envelope(approvalStatement(), proposer, approver));
        writeHead(envelope(headStatement(1), proposer));
        mismatch(v, "no signature verifies");
        Path approval = mappings.resolve("attestations").resolve("approval-1.dsse.json");
        Files.delete(approval);
        Files.delete(headAttestation());
        unreadable(v, "no approval attestation");

        RegistryVerifier w = verifier(null, false);
        accept(w);
        writeHead(envelope(headStatement(1), proposer, approver));
        w.now = () -> Instant.parse("2027-02-28T00:00:00Z");
        assertThrows(HeadProofExpiredException.class, w::verify);
        Files.delete(headAttestation());
        unreadable(w, "has lost its attestation");
    }

    @Test
    void anAttestationLostUnderTheAllowFlagIsUnreadableWithAFloorToo() throws Exception {
        signBoth();
        RegistryVerifier v = verifier(floor, false);
        accept(v);
        Files.delete(headAttestation());
        unreadable(v, "has lost its attestation");
    }

    /** The recipe was verified with its attestation, though the hierarchy was refused in the same check. */
    @Test
    void aSignedRecipeIsRememberedWhateverTheHierarchySays() throws Exception {
        signBoth();
        Path other = beside.resolve("recipes");
        byte[] udt = ("{\"templateRef\":\"Line1-Mixer\",\"version\":\"1.0.0\",\"members\":[{\"name\":\"Rpm\","
                + "\"type\":\"Double\"}],\"params\":[],\"conformsTo\":null}").getBytes(StandardCharsets.UTF_8);
        Path dir = PublisherAttestationTest.signedPublication(other, keyPair(), udt);
        Path attestation = dir.resolve("manifest.dsse.json");
        byte[] signed = Files.readAllBytes(attestation);
        Files.delete(attestation);
        RegistryVerifier v = new RegistryVerifier(other, "Line1-Mixer", "1.0.0",
                new String[] {mappings.toString(), STREAM, LINE}, null, false, false);
        v.now = () -> NOW;
        accept(v);
        Files.write(attestation, signed);
        policy(null, "approver");
        mismatch(v, "does not grant 'proposer' publish");
        policy("proposer", "approver");
        Files.delete(attestation);
        assertThrows(ProvenanceException.class, v::verify);
    }

    @Test
    void aFloorThatAnotherProcessKeepsLockedIsUnreadable() throws Exception {
        signBoth();
        Files.createDirectories(floor.toAbsolutePath().getParent());
        Path lock = floor.toAbsolutePath().resolveSibling(floor.getFileName() + ".lock");
        Path ready = floor.toAbsolutePath().resolveSibling("ready");
        Process p = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-cp",
                System.getProperty("java.class.path"), LockHolder.class.getName(), lock.toString(), ready.toString())
                .redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
        try {
            for (long end = System.nanoTime() + 20_000_000_000L; Files.notExists(ready); Thread.sleep(20)) {
                assertTrue(System.nanoTime() < end && p.isAlive(), "the other process has no lock");
            }
            unreadable(verifier(floor, true), "cannot lock");
        } finally {
            p.destroyForcibly().waitFor();
        }
        verifier(floor, true).verify();
    }

    /** Another process that never lets go. */
    static final class LockHolder {
        public static void main(String[] a) throws Exception {
            try (var c = java.nio.channels.FileChannel.open(Path.of(a[0]), StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE); var held = c.lock()) {
                Files.createFile(Path.of(a[1]));
                Thread.sleep(60_000);
            }
        }
    }

    private static byte[] mixer(String member) {
        return ("{\"templateRef\":\"Line1-Mixer\",\"version\":\"1.0.0\",\"members\":[{\"name\":\"" + member
                + "\",\"type\":\"Double\"}],\"params\":[],\"conformsTo\":null}").getBytes(StandardCharsets.UTF_8);
    }

    private RegistryVerifier withRecipesIn(Path other) {
        RegistryVerifier v = new RegistryVerifier(other, "Line1-Mixer", "1.0.0",
                new String[] {mappings.toString(), STREAM, LINE}, floor, true, true);
        v.now = () -> NOW;
        return v;
    }

    /** A newer recipe was signed but never came into use: the key of the one in use is what counts. */
    @Test
    void theRecipeInUseIsTheOneWhoseSignerIsAsked() throws Exception {
        signBoth();
        Path other = beside.resolve("recipes");
        KeyPair second = keyPair();
        PublisherAttestationTest.signedPublication(other, keyPair(), mixer("Rpm"));
        RegistryVerifier v = withRecipesIn(other);
        accept(v);
        PublisherAttestationTest.signedPublication(other, second, mixer("Torque"));
        Files.delete(mappings.resolve("heads").resolve(STREAM + ".json"));
        unreadable(v, STREAM + ".json");
        Path keys = other.resolve("identity").resolve("authorized-keys.jsonl");
        Files.writeString(keys, Files.readAllLines(keys).get(1) + "\n");
        mismatch(v, "no signature verifies for publisher");
    }

    /** Keys and policy are two files: one that is away hides nothing that the other one says. */
    @Test
    void aMissingKeyFileHidesNoPolicyAndTheOtherWayRound() throws Exception {
        signBoth();
        Path other = beside.resolve("recipes");
        PublisherAttestationTest.signedPublication(other, keyPair(), mixer("Rpm"));
        for (Path identity : List.of(other.resolve("identity"), registry.resolve("identity"))) {
            RegistryVerifier v = withRecipesIn(other);
            accept(v);
            Path keys = identity.resolve("authorized-keys.jsonl");
            Path policy = identity.resolve("activation-policy.json");
            byte[] k = Files.readAllBytes(keys);
            byte[] p = Files.readAllBytes(policy);
            Files.delete(keys);
            unreadable(v, "authorized-keys.jsonl");
            Files.writeString(policy, "{\"default\":\"deny\",\"rules\":[]}");
            mismatch(v, "does not grant");
            Files.delete(policy);
            unreadable(v, "authorized-keys.jsonl");
            Files.write(keys, new byte[0]);
            mismatch(v, identity.startsWith(other) ? "has no registered key" : "no signature verifies");
            Files.write(keys, k);
            Files.write(policy, p);
            accept(v);
        }
    }

    /** What is offered has expired, so the session stays with what it has, whose signers are asked again. */
    @Test
    void anExpiredNewProofHidesNoRevocationOfTheOneInUse() throws Exception {
        signBoth();
        RegistryVerifier v = verifier(null, true);
        accept(v);
        KeyPair p2 = keyPair();
        KeyPair a2 = keyPair();
        register("proposer", p2);
        register("approver", a2);
        writeApproval(envelope(approvalStatement(), p2, a2));
        writeHead(envelope(headStatement(2, "2026-11-01T00:00:00Z", "2026-11-30T00:00:00Z"), p2, a2));
        assertThrows(HeadProofExpiredException.class, v::verify);
        Path keys = registry.resolve("identity").resolve("authorized-keys.jsonl");
        List<String> all = Files.readAllLines(keys);
        Files.write(keys, all.subList(all.size() - 2, all.size()));
        mismatch(v, "no signature verifies");
    }

    /** It held when the check began and no longer when the check was done. */
    @Test
    void theTimeIsJudgedAfterTheReading() throws Exception {
        signBoth();
        RegistryVerifier v = verifier(floor, true);
        accept(v);
        byte[] record = Files.readAllBytes(floor);
        writeHead(envelope(headStatement(2), proposer, approver));
        Path head = mappings.resolve("heads").resolve(STREAM + ".json");
        byte[] h = Files.readAllBytes(head);
        v.now = () -> {   // whoever asks before the head is read finds it gone
            try {
                Files.deleteIfExists(head);
            } catch (java.io.IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
            return Instant.parse("2027-02-28T00:00:00Z");
        };
        assertThrows(HeadProofExpiredException.class, v::verify);
        Files.write(head, h);

        // The last look before the record is replaced: everything else is done by then.
        java.util.concurrent.atomic.AtomicInteger looks = new java.util.concurrent.atomic.AtomicInteger();
        v.now = () -> {
            if (looks.getAndIncrement() == 0) {
                return NOW;
            }
            assertEquals(1, besideFloor(), "written, not yet in place");
            return Instant.parse("2027-02-28T00:00:00Z");
        };
        assertThrows(HeadProofExpiredException.class, v::verify);
        assertEquals(2, looks.get());
        assertEquals(0, besideFloor());
        assertEquals(new String(record, StandardCharsets.UTF_8), Files.readString(floor));

        // The same while it waits for the lock of the floor.
        java.util.concurrent.atomic.AtomicInteger asked = new java.util.concurrent.atomic.AtomicInteger();
        v.now = () -> asked.getAndIncrement() == 0 ? NOW : Instant.parse("2027-02-28T00:00:00Z");
        assertThrows(HeadProofExpiredException.class, v::verify);
        assertEquals(new String(record, StandardCharsets.UTF_8), Files.readString(floor));
        v.now = () -> NOW;
        assertEquals(2, accept(v).head().version());

        // Over when the record is in place: not used either.
        writeHead(envelope(headStatement(3), proposer, approver));
        java.util.concurrent.atomic.AtomicInteger third = new java.util.concurrent.atomic.AtomicInteger();
        v.now = () -> third.getAndIncrement() < 2 ? NOW : Instant.parse("2027-02-28T00:00:00Z");
        assertThrows(HeadProofExpiredException.class, v::verify);
        assertEquals(2, v.location().head().version());
    }

    private long besideFloor() {
        try (java.util.stream.Stream<Path> s = Files.list(floor.toAbsolutePath().getParent())) {
            return s.filter(p -> p.getFileName().toString().endsWith(".tmp")).count();
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    /** What the watch asks while a verification hangs: every file of its own, about what is in use. */
    @Test
    void eachQuestionAboutTheInputsInUseStandsAlone() throws Exception {
        signBoth();
        Path other = beside.resolve("recipes");
        PublisherAttestationTest.signedPublication(other, keyPair(), mixer("Rpm"));
        RegistryVerifier v = withRecipesIn(other);
        accept(v);
        assertEquals(java.util.Set.of(), refusing(v).keySet());
        for (Path identity : List.of(other.resolve("identity"), registry.resolve("identity"))) {
            boolean recipe = identity.startsWith(other);
            Path keys = identity.resolve("authorized-keys.jsonl");
            Path policy = identity.resolve("activation-policy.json");
            byte[] k = Files.readAllBytes(keys);
            byte[] p = Files.readAllBytes(policy);
            Files.delete(keys);
            Files.writeString(policy, "{\"default\":\"deny\",\"rules\":[]}");
            assertEquals(java.util.Set.of(recipe ? "recipe grant" : "head grants"), refusing(v).keySet());
            Files.delete(policy);
            Files.write(keys, new byte[0]);
            assertEquals(recipe ? java.util.Set.of("recipe signature")
                    : java.util.Set.of("approval signatures", "head signatures"), refusing(v).keySet());
            Files.write(keys, k);
            Files.write(policy, p);
        }
    }

    private java.util.Map<String, String> refusing(RegistryVerifier v) {
        java.util.Map<String, String> refused = new java.util.TreeMap<>();
        for (EdgeSession.Question q : inUse.getOrDefault(v, List.of())) {
            try {
                q.ask().of(new RegistryReads());
            } catch (RegistryUnreadableException e) {
                // no answer
            } catch (ProvenanceException e) {
                refused.put(q.name(), e.getMessage());
            }
        }
        return refused;
    }

    /** Two processes share the file: between the check and the commit of one, the other goes further. */
    @Test
    void aCommitNeverLowersWhatAnotherProcessWrote() throws Exception {
        byte[] h1 = {1}, h2 = {2}, h3 = {3};
        HeadFloor a = new HeadFloor(floor, STREAM);
        HeadFloor b = new HeadFloor(floor, STREAM);
        a.check(headOf(1), h1);
        a.commit(() -> { });
        a.check(headOf(2), h2);
        b.check(headOf(3), h3);
        b.commit(() -> { });
        String third = Files.readString(floor);
        assertTrue(assertThrows(ProvenanceException.class, () -> a.commit(() -> { })).getMessage().contains("below version 3"));
        assertEquals(third, Files.readString(floor));

        b.check(headOf(4), h2);
        Files.delete(floor);
        assertThrows(RegistryUnreadableException.class, () -> b.commit(() -> { }));
        assertTrue(Files.notExists(floor));
    }

    private static MappingAttestation.Head headOf(long version) {
        return new MappingAttestation.Head(version, "p", "a", NOW, NOW);
    }

    @Test
    void theProcessRemembersTheFloorItsFileLost() throws Exception {
        signBoth();
        RegistryVerifier v = verifier(floor, true);
        accept(v);
        byte[] first = Files.readAllBytes(floor);
        writeHead(envelope(headStatement(3), proposer, approver));
        accept(v);
        byte[] third = Files.readAllBytes(floor);

        Files.delete(floor);
        unreadable(v, "is gone from");
        assertTrue(Files.notExists(floor), "it is not written again as if it were new");
        Files.writeString(floor, "[]");
        unreadable(v, "is not a JSON object");

        // An older copy of the floor file does not lower what this process trusts.
        Files.write(floor, first);
        writeHead(envelope(headStatement(2), proposer, approver));
        mismatch(v, "head version 2 is below version 3");
        writeHead(envelope(headStatement(3), proposer, approver));
        accept(v);
        assertEquals(new String(third, StandardCharsets.UTF_8), Files.readString(floor), "and is raised again");
    }

    /** This process read version 1 from the file and wrote nothing. */
    @Test
    void aFloorThatWasOnlyReadIsRememberedToo() throws Exception {
        signBoth();
        verifier(floor, true).verify();
        RegistryVerifier v = verifier(floor, true);
        accept(v);
        Files.delete(floor);
        unreadable(v, "is gone from");
    }

    @Test
    void aFloorThatCannotBeWrittenKeepsTheNewHeadOut() throws Exception {
        signBoth();
        Files.createDirectories(floor.getParent().getParent());
        Files.writeString(floor.getParent(), "a file where the directory should be");
        assertThrows(RegistryUnreadableException.class, verifier(floor, true)::verify);
        Files.delete(floor.getParent());
    }

    @Test
    void aHeadThatMovesTheInstanceDoesNotRaiseTheFloor() throws Exception {
        writeHead(envelope(headStatement(1), proposer, approver));
        RegistryVerifier v = verifier(floor, false);
        assertEquals("synthetic-site:" + LINE, accept(v).device());
        byte[] before = Files.readAllBytes(floor);
        detachLine();
        writeHead(envelope(headStatement(2), proposer, approver));

        mismatch(v, "moved this instance from device synthetic-site:" + LINE + " to " + LINE);
        assertEquals(new String(before, StandardCharsets.UTF_8), Files.readString(floor));
    }

    /** The hierarchy of the release no longer has the site above this line; the head names the changed release. */
    private void detachLine() throws Exception {
        ObjectNode r = (ObjectNode) release();
        for (JsonNode f : r.path("files")) {
            Path p = releaseDir().resolve(f.path("path").asText());
            JsonNode doc = Files.exists(p) && p.toString().endsWith(".json") ? JSON.readTree(Files.readAllBytes(p)) : null;
            if (doc != null && HierarchyLocator.KIND.equals(doc.path("kind").asText())) {
                for (JsonNode n : doc.path("nodes")) {
                    if (LINE.equals(n.path("equipmentInstanceId").asText())) {
                        ((ObjectNode) n).putNull("parentEquipmentInstanceId");
                    }
                }
                byte[] b = JSON.writeValueAsBytes(doc);
                Files.write(p, b);
                ((ObjectNode) f).put("sha256", Sha256.hex(b));
            }
        }
        byte[] b = JSON.writeValueAsBytes(r);
        Files.write(releaseDir().resolve("release.json"), b);
        Path head = mappings.resolve("heads").resolve(STREAM + ".json");
        Files.write(head, JSON.writeValueAsBytes(((ObjectNode) JSON.readTree(headBytes())).put("sha256", Sha256.hex(b))));
    }
}
