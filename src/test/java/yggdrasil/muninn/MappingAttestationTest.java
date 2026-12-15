package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
    Path mappings;
    Path floor;
    KeyPair proposer;
    KeyPair approver;

    @BeforeEach
    void setUp() throws Exception {
        mappings = registry.resolve("mappings");
        floor = registry.resolveSibling(registry.getFileName() + "-floor").resolve("floor.json");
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
        Files.delete(registry.resolve("identity").resolve("activation-policy.json"));
        assertTrue(refuse(false, null).contains("does not grant 'proposer' publish"));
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
}
