package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Base64;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

/**
 * Muninn checks Bifrost's publisher attestation (manifest.dsse.json) when it is present, and with
 * requireAttestation refuses a publication without one. The envelopes here are built by the test
 * from the format Bifrost documents (docs/RECIPE-PUBLICATION.md), with keys generated per test.
 */
class PublisherAttestationTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String REF = "Line1-Mixer";
    private static final String VERSION = "1.0.0";
    private static final String COMMIT = "0123456789abcdef0123456789abcdef01234567";
    private static final byte[] CANONICAL = ("{\"templateRef\":\"Line1-Mixer\",\"version\":\"1.0.0\",\"members\":[],"
            + "\"params\":[],\"conformsTo\":null}").getBytes(StandardCharsets.UTF_8);

    private static KeyPair keyPair() throws Exception {
        return KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
    }

    private static Path dir(Path registry) throws Exception {
        Path d = registry.resolve("recipe").resolve(REF).resolve(VERSION);
        Files.createDirectories(d);
        return d;
    }

    private static byte[] manifest(String sha) {
        return ("{\"kind\":\"recipe-setpoints\",\"ref\":\"" + REF + "\",\"version\":\"" + VERSION + "\",\"defRef\":\""
                + COMMIT + "\",\"contentSha256\":\"" + sha + "\",\"sourcePath\":\"s.json\",\"publishedAt\":123}")
                .getBytes(StandardCharsets.UTF_8);
    }

    private static void register(Path registry, String principal, KeyPair kp) throws Exception {
        Path id = registry.resolve("identity");
        Files.createDirectories(id);
        String line = "{\"principal\":\"" + principal + "\",\"publicKey\":\""
                + Base64.getEncoder().encodeToString(kp.getPublic().getEncoded()) + "\"}\n";
        Files.writeString(id.resolve("authorized-keys.jsonl"), line,
                java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
    }

    private static ObjectNode statement(byte[] canonical, byte[] manifest, String publisher, String ref, String commit) {
        ObjectNode s = JSON.createObjectNode();
        s.put("_type", "https://in-toto.io/Statement/v1");
        var subject = s.putArray("subject");
        subject.addObject().put("name", "recipe-setpoints.yaml").putObject("digest").put("sha256", Sha256.hex(canonical));
        subject.addObject().put("name", "manifest.json").putObject("digest").put("sha256", Sha256.hex(manifest));
        s.put("predicateType", "https://slsa.dev/provenance/v1");
        ObjectNode build = s.putObject("predicate").putObject("buildDefinition");
        build.putObject("externalParameters").put("kind", "recipe-setpoints").put("ref", ref).put("version", VERSION)
                .put("sourcePath", "s.json").put("publishedBy", publisher);
        build.putArray("resolvedDependencies").addObject().put("name", "s.json")
                .putObject("digest").put("gitCommit", commit);
        return s;
    }

    /** DSSE PAE written out independently of the production helper. */
    private static byte[] envelope(ObjectNode statement, String type, KeyPair signer, String keyid) throws Exception {
        byte[] body = JSON.writeValueAsBytes(statement);
        byte[] t = type.getBytes(StandardCharsets.UTF_8);
        String head = "DSSEv1 " + t.length + " " + type + " " + body.length + " ";
        byte[] pae = new byte[head.length() + body.length];
        System.arraycopy(head.getBytes(StandardCharsets.US_ASCII), 0, pae, 0, head.length());
        System.arraycopy(body, 0, pae, head.length(), body.length);
        Signature s = Signature.getInstance("Ed25519");
        s.initSign(signer.getPrivate());
        s.update(pae);
        ObjectNode e = JSON.createObjectNode();
        e.put("payload", Base64.getEncoder().encodeToString(body));
        e.put("payloadType", type);
        e.putArray("signatures").addObject().put("keyid", keyid).put("sig", Base64.getEncoder().encodeToString(s.sign()));
        return JSON.writeValueAsBytes(e);
    }

    /** A policy granting {@code principal} publish on this recipe (Bifrost's activation-policy.json shape). */
    private static void grantPublish(Path registry, String principal) throws Exception {
        Path id = registry.resolve("identity");
        Files.createDirectories(id);
        Files.writeString(id.resolve("activation-policy.json"), "{\"version\":\"1\",\"default\":\"deny\","
                + "\"rules\":[{\"id\":\"pub\",\"principal\":\"" + principal + "\",\"action\":\"publish\","
                + "\"target\":\"recipe-publication\",\"kind\":\"recipe-setpoints\",\"ref\":\"" + REF + "\"}]}");
    }

    /** A signed publication by "publisher", with its key registered and publish granted. Returns the version directory. */
    private static Path signedPublication(Path registry, KeyPair kp) throws Exception {
        return signedPublication(registry, kp, CANONICAL);
    }

    /** The same signed publication with {@code canonical} as its canonical bytes (ref Line1-Mixer, 1.0.0). */
    static Path signedPublication(Path registry, KeyPair kp, byte[] canonical) throws Exception {
        Path d = dir(registry);
        byte[] m = manifest(Sha256.hex(canonical));
        Files.write(d.resolve("recipe-setpoints.yaml"), canonical);
        Files.write(d.resolve("manifest.json"), m);
        Files.write(d.resolve("manifest.dsse.json"),
                envelope(statement(canonical, m, "publisher", REF, COMMIT), PublisherAttestation.IN_TOTO, kp, "publisher"));
        register(registry, "publisher", kp);
        grantPublish(registry, "publisher");
        return d;
    }

    @Test
    void paeMatchesTheDsseDefinition() {
        byte[] pae = PublisherAttestation.pae("t/x", "hello".getBytes(StandardCharsets.UTF_8));
        assertEquals("DSSEv1 3 t/x 5 hello", new String(pae, StandardCharsets.US_ASCII));
    }

    @Test
    void signedPublicationVerifiesAndNamesThePublisher(@TempDir Path registry) throws Exception {
        signedPublication(registry, keyPair());
        VerifiedDefinition v = ProvenanceVerifier.verify(registry, REF, VERSION, true);
        assertEquals("publisher", v.publisher());
    }

    @Test
    void unsignedPublicationPassesTheHashCheckOnlyWhenNotRequired(@TempDir Path registry) throws Exception {
        Path d = dir(registry);
        Files.write(d.resolve("recipe-setpoints.yaml"), CANONICAL);
        Files.write(d.resolve("manifest.json"), manifest(Sha256.hex(CANONICAL)));
        assertNull(ProvenanceVerifier.verify(registry, REF, VERSION, false).publisher());
        ProvenanceException e = assertThrows(ProvenanceException.class,
                () -> ProvenanceVerifier.verify(registry, REF, VERSION, true));
        assertTrue(e.getMessage().contains("unsigned publication"), e.getMessage());
    }

    @Test
    void anEnvelopeThatIsPresentIsCheckedEvenWhenNotRequired(@TempDir Path registry) throws Exception {
        Path d = signedPublication(registry, keyPair());
        // Replace the registered key: the envelope no longer verifies.
        Files.delete(registry.resolve("identity").resolve("authorized-keys.jsonl"));
        register(registry, "publisher", keyPair());
        ProvenanceException e = assertThrows(ProvenanceException.class,
                () -> ProvenanceVerifier.verify(registry, REF, VERSION, false));
        assertTrue(e.getMessage().contains("no signature verifies"), e.getMessage());
        assertTrue(Files.exists(d.resolve("manifest.dsse.json")));
    }

    @Test
    void unregisteredPublisherIsRefused(@TempDir Path registry) throws Exception {
        signedPublication(registry, keyPair());
        Path keys = registry.resolve("identity").resolve("authorized-keys.jsonl");
        Files.write(keys, new byte[0]);
        ProvenanceException e = assertThrows(ProvenanceException.class,
                () -> ProvenanceVerifier.verify(registry, REF, VERSION, true));
        assertTrue(e.getMessage().contains("no registered key"), e.getMessage());
        assertFalse(e instanceof RegistryUnreadableException, "an empty list is a revocation");
        Files.delete(keys);
        assertThrows(RegistryUnreadableException.class, () -> ProvenanceVerifier.verify(registry, REF, VERSION, true));
    }

    @Test
    void whatIsNoRegularFileIsRefusedNotUnreadable(@TempDir Path registry) throws Exception {
        Path d = signedPublication(registry, keyPair());
        Path identity = registry.resolve("identity");
        for (Path f : List.of(d.resolve("recipe-setpoints.yaml"), d.resolve("manifest.json"),
                d.resolve("manifest.dsse.json"), identity.resolve("authorized-keys.jsonl"),
                identity.resolve("activation-policy.json"))) {
            Path away = registry.resolve("away");
            Files.move(f, away);
            Files.createDirectory(f);
            ProvenanceException e = assertThrows(ProvenanceException.class,
                    () -> ProvenanceVerifier.verify(registry, REF, VERSION, false));
            assertTrue(e.getMessage().contains("not a regular file"), e.getMessage());
            assertFalse(e instanceof RegistryUnreadableException);
            Files.delete(f);
            Files.move(away, f);
        }
        ProvenanceVerifier.verify(registry, REF, VERSION, true);
    }

    /** Absent would mean unsigned, which a flag may allow. */
    @Test
    void whatIsGoneBetweenTheLookAndTheReadIsNotAbsent(@TempDir Path dir) throws Exception {
        Path f = Files.write(dir.resolve("manifest.dsse.json"), new byte[] {1});
        assertThrows(RegistryUnreadableException.class, () -> RegistryReads.optional(f, g -> {
            Files.delete(g);
            return Files.readAllBytes(g);
        }));
        assertNull(RegistryReads.optional(f));
    }

    /** Two directories on Linux, and on Windows where a directory tells case apart; the bytes tell on any other too. */
    @Test
    void pathsThatDifferInCaseShareNoBytes(@TempDir Path dir) throws Exception {
        RegistryReads reads = new RegistryReads();
        Path upper = dir.resolve("Registry");
        Path lower = dir.resolve("registry");
        Files.createDirectories(upper.resolve("identity"));
        Files.write(upper.resolve("identity").resolve("k"), new byte[] {1});
        assertEquals(1, reads.identity(upper, "k")[0]);
        Files.createDirectories(lower.resolve("identity"));
        Files.write(lower.resolve("identity").resolve("k"), new byte[] {2});
        assertEquals(2, reads.identity(lower, "k")[0]);
        assertEquals(1, reads.identity(upper, "k")[0], "read once for each path");
    }

    /** The bytes would be the right ones. */
    @Test
    @DisabledOnOs(OS.WINDOWS)
    void aPipeIsRefused(@TempDir Path registry) throws Exception {
        Path f = signedPublication(registry, keyPair()).resolve("recipe-setpoints.yaml");
        byte[] bytes = Files.readAllBytes(f);
        Files.delete(f);
        assertEquals(0, new ProcessBuilder("mkfifo", f.toString()).start().waitFor());
        Thread writer = new Thread(() -> {
            try {
                Files.write(f, bytes, java.nio.file.StandardOpenOption.WRITE);
            } catch (java.io.IOException e) {
                // nobody reads it
            }
        });
        writer.setDaemon(true);
        writer.start();
        ProvenanceException e = assertThrows(ProvenanceException.class,
                () -> ProvenanceVerifier.verify(registry, REF, VERSION, true));
        assertTrue(e.getMessage().contains("not a regular file"), e.getMessage());
    }

    /** {@code link/..} is the parent of what the link names, for the keys and the policy as for the recipe. */
    @Test
    @DisabledOnOs(OS.WINDOWS)
    void theKeysComeFromTheRegistryOfTheRecipe(@TempDir Path dir) throws Exception {
        Path data = dir.resolve("data").resolve("registry");
        Path work = dir.resolve("work");
        Files.createDirectories(data.resolve("sub"));
        Files.createDirectories(work);
        signedPublication(data, keyPair());
        Path link = Files.createSymbolicLink(work.resolve("link"), data.resolve("sub"));
        Path given = link.resolve("..");
        ProvenanceVerifier.verify(given, REF, VERSION, true);
        Files.move(data.resolve("identity"), work.resolve("identity"));
        assertThrows(RegistryUnreadableException.class, () -> ProvenanceVerifier.verify(given, REF, VERSION, true));
    }

    /** The key of the publisher is fine; the damage is in the name of somebody else. */
    @Test
    void aKeyFileThatIsNoUtf8IsRefused(@TempDir Path registry) throws Exception {
        signedPublication(registry, keyPair());
        Path keys = registry.resolve("identity").resolve("authorized-keys.jsonl");
        byte[] good = Files.readAllBytes(keys);
        register(registry, "some?body", keyPair());
        byte[] bad = Files.readAllBytes(keys);
        ProvenanceVerifier.verify(registry, REF, VERSION, true);
        bad[new String(bad, StandardCharsets.US_ASCII).indexOf('?', good.length)] = (byte) 0xFF;
        Files.write(keys, bad);
        ProvenanceException e = assertThrows(ProvenanceException.class,
                () -> ProvenanceVerifier.verify(registry, REF, VERSION, true));
        assertTrue(e.getMessage().contains("unreadable authorized-keys.jsonl"), e.getMessage());
        assertFalse(e instanceof RegistryUnreadableException, "it was read, and is wrong");
    }

    /** JSON allows U+2028 within a string; it ends no line. */
    @Test
    void onlyALineBreakEndsAKey(@TempDir Path registry) throws Exception {
        signedPublication(registry, keyPair());
        register(registry, "some\u2028body", keyPair());
        ProvenanceVerifier.verify(registry, REF, VERSION, true);
    }

    @Test
    void canonicalAndManifestReplacedTogetherAreRefused(@TempDir Path registry) throws Exception {
        Path d = signedPublication(registry, keyPair());
        // A consistent pair (the hash check alone passes) that is not the pair that was signed.
        byte[] other = "{\"templateRef\":\"Line1-Mixer\",\"version\":\"1.0.0\",\"members\":[{\"x\":1}]}"
                .getBytes(StandardCharsets.UTF_8);
        Files.write(d.resolve("recipe-setpoints.yaml"), other);
        Files.write(d.resolve("manifest.json"), manifest(Sha256.hex(other)));
        ProvenanceException e = assertThrows(ProvenanceException.class,
                () -> ProvenanceVerifier.verify(registry, REF, VERSION, true));
        assertTrue(e.getMessage().contains("signed subject"), e.getMessage());
    }

    @Test
    void anEnvelopeFromAnotherRefIsRefused(@TempDir Path registry) throws Exception {
        KeyPair kp = keyPair();
        Path d = signedPublication(registry, kp);
        byte[] m = Files.readAllBytes(d.resolve("manifest.json"));
        Files.write(d.resolve("manifest.dsse.json"), envelope(statement(CANONICAL, m, "publisher", "Other-Ref", COMMIT),
                PublisherAttestation.IN_TOTO, kp, "publisher"));
        ProvenanceException e = assertThrows(ProvenanceException.class,
                () -> ProvenanceVerifier.verify(registry, REF, VERSION, true));
        assertTrue(e.getMessage().contains("expected recipe-setpoints " + REF + "@" + VERSION), e.getMessage());
    }

    @Test
    void aCommitThatDiffersFromManifestDefRefIsRefused(@TempDir Path registry) throws Exception {
        KeyPair kp = keyPair();
        Path d = signedPublication(registry, kp);
        byte[] m = Files.readAllBytes(d.resolve("manifest.json"));
        Files.write(d.resolve("manifest.dsse.json"), envelope(statement(CANONICAL, m, "publisher", REF, "f".repeat(40)),
                PublisherAttestation.IN_TOTO, kp, "publisher"));
        ProvenanceException e = assertThrows(ProvenanceException.class,
                () -> ProvenanceVerifier.verify(registry, REF, VERSION, true));
        assertTrue(e.getMessage().contains("git commit"), e.getMessage());
    }

    @Test
    void aWrongPayloadTypeIsRefused(@TempDir Path registry) throws Exception {
        KeyPair kp = keyPair();
        Path d = signedPublication(registry, kp);
        byte[] m = Files.readAllBytes(d.resolve("manifest.json"));
        Files.write(d.resolve("manifest.dsse.json"), envelope(statement(CANONICAL, m, "publisher", REF, COMMIT),
                "application/json", kp, "publisher"));
        ProvenanceException e = assertThrows(ProvenanceException.class,
                () -> ProvenanceVerifier.verify(registry, REF, VERSION, true));
        assertTrue(e.getMessage().contains("payloadType"), e.getMessage());
    }

    @Test
    void aSignatureByAnotherRegisteredPrincipalDoesNotCount(@TempDir Path registry) throws Exception {
        Path d = signedPublication(registry, keyPair());
        KeyPair mallory = keyPair();
        register(registry, "mallory", mallory);
        byte[] m = Files.readAllBytes(d.resolve("manifest.json"));
        // Names "publisher" but is signed by mallory's registered key.
        Files.write(d.resolve("manifest.dsse.json"), envelope(statement(CANONICAL, m, "publisher", REF, COMMIT),
                PublisherAttestation.IN_TOTO, mallory, "publisher"));
        ProvenanceException e = assertThrows(ProvenanceException.class,
                () -> ProvenanceVerifier.verify(registry, REF, VERSION, true));
        assertTrue(e.getMessage().contains("no signature verifies"), e.getMessage());
    }

    @Test
    void aPublisherWhosePublishGrantWasRemovedIsRefused(@TempDir Path registry) throws Exception {
        signedPublication(registry, keyPair());
        grantPublish(registry, "someone-else");
        ProvenanceException e = assertThrows(ProvenanceException.class,
                () -> ProvenanceVerifier.verify(registry, REF, VERSION, false));
        assertTrue(e.getMessage().contains("does not grant 'publisher' publish"), e.getMessage());
    }

    @Test
    void aPolicyWithoutRulesGrantsNothingAndAMissingOneIsUnreadable(@TempDir Path registry) throws Exception {
        signedPublication(registry, keyPair());
        Path policy = registry.resolve("identity").resolve("activation-policy.json");
        Files.writeString(policy, "{\"default\":\"deny\",\"rules\":[]}");
        ProvenanceException e = assertThrows(ProvenanceException.class,
                () -> ProvenanceVerifier.verify(registry, REF, VERSION, false));
        assertTrue(e.getMessage().contains("does not grant"), e.getMessage());
        assertFalse(e instanceof RegistryUnreadableException, "an empty list is a revocation");
        Files.delete(policy);
        assertThrows(RegistryUnreadableException.class, () -> ProvenanceVerifier.verify(registry, REF, VERSION, false));
    }

    @Test
    void aPolicyWhoseDefaultIsNotDenyIsRefused(@TempDir Path registry) throws Exception {
        signedPublication(registry, keyPair());
        Files.writeString(registry.resolve("identity").resolve("activation-policy.json"),
                "{\"default\":\"allow\",\"rules\":[]}");
        ProvenanceException e = assertThrows(ProvenanceException.class,
                () -> ProvenanceVerifier.verify(registry, REF, VERSION, false));
        assertTrue(e.getMessage().contains("default must be"), e.getMessage());
    }

    /** One registry holds the grants of every role, so the rules of the others must not stop Muninn from reading its own. */
    @Test
    void grantsOfTheOtherRolesDoNotRefuseThePolicy(@TempDir Path registry) throws Exception {
        signedPublication(registry, keyPair());
        Path policy = registry.resolve("identity").resolve("activation-policy.json");
        String own = Files.readString(policy), others = "";
        for (String action : new String[] {"activate", "approve", "break_glass_approve", "propose_command", "approve_command", "attest_work_order"}) {
            others += "{\"id\":\"" + action + "\",\"principal\":\"holder-of-" + action + "\",\"action\":\"" + action + "\"},";
        }
        Files.writeString(policy, own.replace("\"rules\":[", "\"rules\":[" + others));
        ProvenanceVerifier.verify(registry, REF, VERSION, true);
        Files.writeString(policy, own.replace("\"rules\":[", "\"rules\":[" + others.replace("attest_work_order", "attest_anything")));
        ProvenanceException e = assertThrows(ProvenanceException.class,
                () -> ProvenanceVerifier.verify(registry, REF, VERSION, true));
        assertTrue(e.getMessage().contains("known action"), e.getMessage());
    }

    @Test
    void aStatementForAnotherKindIsRefused(@TempDir Path registry) throws Exception {
        KeyPair kp = keyPair();
        Path d = signedPublication(registry, kp);
        byte[] m = Files.readAllBytes(d.resolve("manifest.json"));
        ObjectNode st = statement(CANONICAL, m, "publisher", REF, COMMIT);
        ((ObjectNode) st.path("predicate").path("buildDefinition").path("externalParameters")).put("kind", "udt");
        Files.write(d.resolve("manifest.dsse.json"), envelope(st, PublisherAttestation.IN_TOTO, kp, "publisher"));
        ProvenanceException e = assertThrows(ProvenanceException.class,
                () -> ProvenanceVerifier.verify(registry, REF, VERSION, true));
        assertTrue(e.getMessage().contains("statement names udt"), e.getMessage());
    }
}
