package yggdrasil.muninn;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Verifies the PROVENANCE PAIR Bifrost publishes for a governed recipe:
 * {@code recipe/<ref>/<version>/recipe-setpoints.yaml} (canonical bytes —
 * the {@code .yaml} name is OPAQUE, the bytes are JSON) plus a sibling
 * {@code manifest.json}. Recomputes SHA-256 over the RAW canonical bytes and
 * refuses (throws {@link ProvenanceException}) on any mismatch, so a tampered
 * file cannot be birthed downstream.
 *
 * <p>The hash pair alone shows the two files agree, not who wrote them. When Bifrost's
 * publisher attestation ({@code manifest.dsse.json}) is present it is checked too, and a
 * failure refuses; with {@code requireAttestation} an unsigned publication is refused.
 * See {@link PublisherAttestation} for what that check covers.
 */
public final class ProvenanceVerifier {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private ProvenanceVerifier() {
    }

    public static VerifiedDefinition verify(Path registryDir, String ref, String version)
            throws ProvenanceException {
        return verify(registryDir, ref, version, false);
    }

    public static VerifiedDefinition verify(Path registryDir, String ref, String version,
            boolean requireAttestation) throws ProvenanceException {
        Path dir = registryDir.resolve("recipe").resolve(ref).resolve(version);
        Path canonical = dir.resolve("recipe-setpoints.yaml");
        Path manifestFile = dir.resolve("manifest.json");
        Path envelopeFile = dir.resolve(PublisherAttestation.FILE);

        if (!Files.isRegularFile(canonical) || !Files.isRegularFile(manifestFile)) {
            throw new ProvenanceException("no published recipe for " + ref + "@" + version);
        }

        final byte[] bytes;
        final byte[] manifestBytes;
        final byte[] envelopeBytes;
        final MuninnManifest m;
        try {
            // Read each file ONCE — these exact bytes are hashed, checked against the attestation AND returned.
            bytes = Files.readAllBytes(canonical);
            manifestBytes = Files.readAllBytes(manifestFile);
            envelopeBytes = Files.isRegularFile(envelopeFile) ? Files.readAllBytes(envelopeFile) : null;
            m = MAPPER.readValue(manifestBytes, MuninnManifest.class);
        } catch (IOException e) {
            throw new ProvenanceException("failed to read provenance pair for " + ref + "@" + version, e);
        }

        String computed = Sha256.hex(bytes);
        if (m.contentSha256() == null || m.contentSha256().isBlank()
                || !computed.equals(m.contentSha256())) {
            throw new ProvenanceException(
                    "provenance mismatch: computed " + computed + " != manifest " + m.contentSha256());
        }

        String publisher = null;
        if (envelopeBytes != null) {
            publisher = PublisherAttestation.verify(registryDir, ref, version, bytes, manifestBytes, m, envelopeBytes);
        } else if (requireAttestation) {
            throw new ProvenanceException("attestation refused: " + ref + "@" + version
                    + " is an unsigned publication (no " + PublisherAttestation.FILE + ")");
        }
        return new VerifiedDefinition(bytes, m, publisher);
    }
}
