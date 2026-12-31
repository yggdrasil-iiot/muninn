package yggdrasil.muninn;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.spec.X509EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Checks the publisher attestation Bifrost writes beside a signed publication:
 * {@code recipe/<ref>/<version>/manifest.dsse.json}, a DSSE v1.0.2 envelope holding an in-toto
 * Statement v1 with a SLSA Provenance v1 predicate (Bifrost docs/RECIPE-PUBLICATION.md,
 * "Publisher attestation"). Muninn implements the published format itself and imports no Bifrost code.
 *
 * <p>Checked, over bytes the caller read once:
 * <ul>
 *   <li>the envelope's payloadType is {@code application/vnd.in-toto+json};</li>
 *   <li>a signature over PAE(payloadType, payload) verifies with an Ed25519 key registered for the
 *       publisher named in {@code publishedBy}, in {@code <registry>/identity/authorized-keys.jsonl};</li>
 *   <li>{@code _type} and {@code predicateType} are the in-toto and SLSA ones;</li>
 *   <li>the subject is exactly the two files' SHA-256: the canonical and {@code manifest.json};</li>
 *   <li>the statement names the manifest's kind, the requested ref and version, and the git commit
 *       {@code manifest.json} names;</li>
 *   <li>{@code <registry>/identity/activation-policy.json} still grants the publisher {@code publish} on
 *       target {@code recipe-publication} for that kind and ref.</li>
 * </ul>
 *
 * <p>Not checked: key validity windows, which in Bifrost restrict signing, not verification. A valid
 * attestation says who published these bytes; it does not say the version is the one activated for
 * the line. Bifrost activates recipes (MasterSpec) only, so a UDT definition has no activation entry
 * to check.
 */
public final class PublisherAttestation {

    public static final String FILE = "manifest.dsse.json";
    static final String IN_TOTO = "application/vnd.in-toto+json";
    static final String STATEMENT = "https://in-toto.io/Statement/v1";
    static final String PREDICATE = "https://slsa.dev/provenance/v1";
    static final String CANONICAL = "recipe-setpoints.yaml";
    static final String MANIFEST = "manifest.json";
    /** The policy target Bifrost grants {@code publish} on for recipe publications. */
    static final String TARGET = "recipe-publication";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private PublisherAttestation() {
    }

    /** Verifies the envelope and the publisher's grant, and returns the publisher it was signed by. */
    static String verify(RegistryReads reads, Path registryDir, String ref, String version, byte[] canonicalBytes,
            byte[] manifestBytes, MuninnManifest manifest, byte[] envelopeBytes) throws ProvenanceException {
        String publisher = signed(reads, registryDir, ref, version, canonicalBytes, manifestBytes, manifest,
                envelopeBytes);
        granted(reads, registryDir, publisher, manifest, ref);
        return publisher;
    }

    /** Without the grant: reads the keys, not the policy. */
    static String signed(RegistryReads reads, Path registryDir, String ref, String version, byte[] canonicalBytes,
            byte[] manifestBytes, MuninnManifest manifest, byte[] envelopeBytes) throws ProvenanceException {
        JsonNode env;
        try {
            env = MAPPER.readTree(envelopeBytes);
        } catch (IOException e) {
            throw refuse("envelope is not JSON");
        }
        if (env == null || !env.path("payloadType").isTextual() || !env.path("payload").isTextual()
                || !env.path("signatures").isArray()) {
            throw refuse("not a DSSE envelope");
        }
        String type = env.path("payloadType").asText();
        if (!IN_TOTO.equals(type)) {
            throw refuse("payloadType " + type + ", expected " + IN_TOTO);
        }
        byte[] payload = base64(env.path("payload").asText());
        if (payload == null) {
            throw refuse("payload is not Base64");
        }
        JsonNode statement;
        try {
            statement = MAPPER.readTree(payload);
        } catch (IOException e) {
            throw refuse("payload is not JSON");
        }
        JsonNode build = statement.path("predicate").path("buildDefinition");
        JsonNode params = build.path("externalParameters");
        String publisher = params.path("publishedBy").asText("");
        if (publisher.isBlank()) {
            throw refuse("statement names no publisher");
        }

        // The publisher comes from the unverified payload only to pick the keys; it counts once a key verifies.
        List<PublicKey> keys = keysFor(reads, registryDir, publisher);
        if (keys.isEmpty()) {
            throw refuse("publisher '" + publisher + "' has no registered key");
        }
        byte[] pae = pae(type, payload);
        boolean signed = false;
        for (JsonNode s : env.path("signatures")) {
            byte[] sig = s.path("sig").isTextual() ? base64(s.path("sig").asText()) : null;
            if (Ed25519.verifying(keys, pae, sig) != null) {
                signed = true;
                break;
            }
        }
        if (!signed) {
            throw refuse("no signature verifies for publisher '" + publisher + "'");
        }

        if (!STATEMENT.equals(statement.path("_type").asText())
                || !PREDICATE.equals(statement.path("predicateType").asText())) {
            throw refuse("not an in-toto statement with a SLSA provenance predicate");
        }
        Set<String> subject = new HashSet<>();
        for (JsonNode e : statement.path("subject")) {
            subject.add(e.path("name").asText() + "\t" + e.path("digest").path("sha256").asText());
        }
        Set<String> onDisk = Set.of(CANONICAL + "\t" + Sha256.hex(canonicalBytes),
                MANIFEST + "\t" + Sha256.hex(manifestBytes));
        if (statement.path("subject").size() != 2 || !subject.equals(onDisk)) {
            throw refuse("signed subject does not match " + CANONICAL + " and " + MANIFEST + " on disk");
        }
        JsonNode deps = build.path("resolvedDependencies");
        if (!ref.equals(params.path("ref").asText()) || !version.equals(params.path("version").asText())
                || !manifest.kindOrDefault().equals(params.path("kind").asText())) {
            throw refuse("statement names " + params.path("kind").asText() + " " + params.path("ref").asText()
                    + "@" + params.path("version").asText() + ", expected " + manifest.kindOrDefault() + " " + ref
                    + "@" + version);
        }
        if (deps.size() != 1 || manifest.defRef() == null
                || !manifest.defRef().equals(deps.get(0).path("digest").path("gitCommit").asText())) {
            throw refuse("statement git commit does not match manifest defRef");
        }
        return publisher;
    }

    /** Bifrost policy, not part of the statement: whether {@code publisher} still may publish this. */
    static void granted(RegistryReads reads, Path registryDir, String publisher, MuninnManifest manifest, String ref)
            throws ProvenanceException {
        if (ActivationPolicy.load(reads, registryDir).grant(publisher, "publish", TARGET, manifest.kindOrDefault(), ref)
                == null) {
            throw refuse("policy does not grant '" + publisher + "' publish on " + manifest.kindOrDefault() + " "
                    + ref);
        }
    }

    /** PAE(type, body) = "DSSEv1" SP LEN(type) SP type SP LEN(body) SP body, LEN in ASCII decimal bytes. */
    static byte[] pae(String type, byte[] body) {
        byte[] t = type.getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(("DSSEv1 " + t.length + " ").getBytes(StandardCharsets.US_ASCII));
        out.writeBytes(t);
        out.writeBytes((" " + body.length + " ").getBytes(StandardCharsets.US_ASCII));
        out.writeBytes(body);
        return out.toByteArray();
    }

    /** Ed25519 public keys registered for {@code principal}; an empty file registers nobody. */
    static List<PublicKey> keysFor(RegistryReads reads, Path registryDir, String principal) throws ProvenanceException {
        byte[] file = reads.identity(registryDir, "authorized-keys.jsonl");
        List<PublicKey> out = new ArrayList<>();
        try {
            KeyFactory kf = KeyFactory.getInstance("Ed25519");
            // As Files.readAllLines reads: bytes that are not UTF-8 are an error, not a replacement character.
            BufferedReader lines = new BufferedReader(new InputStreamReader(new ByteArrayInputStream(file),
                    StandardCharsets.UTF_8.newDecoder()));
            for (String line = lines.readLine(); line != null; line = lines.readLine()) {
                if (line.isBlank()) {
                    continue;
                }
                JsonNode k = MAPPER.readTree(line);
                if (principal.equals(k.path("principal").asText())) {
                    out.add(kf.generatePublic(new X509EncodedKeySpec(Base64.getDecoder().decode(k.path("publicKey").asText()))));
                }
            }
        } catch (IOException | GeneralSecurityException | IllegalArgumentException e) {
            throw new ProvenanceException("attestation refused: unreadable authorized-keys.jsonl", e);
        }
        return out;
    }

    /** DSSE allows standard or URL-safe Base64. Null when neither decodes. */
    static byte[] base64(String s) {
        try {
            return Base64.getDecoder().decode(s);
        } catch (IllegalArgumentException e) {
            try {
                return Base64.getUrlDecoder().decode(s);
            } catch (IllegalArgumentException f) {
                return null;
            }
        }
    }

    private static ProvenanceException refuse(String why) {
        return new ProvenanceException("attestation refused: " + why);
    }
}
