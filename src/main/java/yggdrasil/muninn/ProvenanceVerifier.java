package yggdrasil.muninn;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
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
 *
 * <p>Muninn births UDT definitions only. A verified publication whose canonical is any other document
 * (a setpoint recipe, a mapping document) is refused, after the hash and attestation checks: see
 * {@link #notUdt}.
 */
public final class ProvenanceVerifier {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private ProvenanceVerifier() {
    }

    public static VerifiedDefinition verify(Path registryDir, String ref, String version,
            boolean requireAttestation) throws ProvenanceException {
        return verify(new RegistryReads(), registryDir, ref, version, requireAttestation);
    }

    static VerifiedDefinition verify(RegistryReads reads, Path registryDir, String ref, String version,
            boolean requireAttestation) throws ProvenanceException {
        Path dir = registryDir.resolve("recipe").resolve(ref).resolve(version);
        Path canonical = dir.resolve("recipe-setpoints.yaml");
        Path manifestFile = dir.resolve("manifest.json");
        Path envelopeFile = dir.resolve(PublisherAttestation.FILE);

        // Read each file ONCE — these exact bytes are hashed, checked against the attestation AND returned.
        final byte[] bytes = RegistryReads.required(canonical);
        final byte[] manifestBytes = RegistryReads.required(manifestFile);
        final byte[] envelopeBytes = RegistryReads.optional(envelopeFile);
        final MuninnManifest m;
        try {
            m = MAPPER.readValue(manifestBytes, MuninnManifest.class);
        } catch (IOException e) {
            throw new ProvenanceException("malformed manifest.json of " + ref + "@" + version, e);
        }
        if (m == null) {
            throw new ProvenanceException("malformed manifest.json of " + ref + "@" + version);
        }

        String computed = Sha256.hex(bytes);
        if (m.contentSha256() == null || m.contentSha256().isBlank()
                || !computed.equals(m.contentSha256())) {
            throw new ProvenanceException(
                    "provenance mismatch: computed " + computed + " != manifest " + m.contentSha256());
        }

        String publisher = null;
        if (envelopeBytes != null) {
            publisher = PublisherAttestation.verify(reads, registryDir, ref, version, bytes, manifestBytes, m, envelopeBytes);
        } else if (requireAttestation) {
            throw new RegistryUnreadableException("attestation refused: " + ref + "@" + version
                    + " is an unsigned publication (no " + PublisherAttestation.FILE + ")");
        }
        String notUdt = notUdt(bytes, ref, version);
        if (notUdt != null) {
            throw new ProvenanceException("definition refused: " + ref + "@" + version + " ("
                    + (publisher == null ? "unsigned" : "attested by " + publisher) + ") is not a UDT definition: "
                    + notUdt);
        }
        return new VerifiedDefinition(bytes, m, publisher, manifestBytes, envelopeBytes);
    }

    /**
     * Why {@code bytes} are not the UDT definition {@code ref@version}, or {@code null} when they are.
     *
     * <p>The manifest cannot tell: Bifrost publishes every canonical under the manifest kind its publisher
     * names, {@code recipe-setpoints} by default, and a UDT is published under that default too. So the
     * document says what it is. A UDT definition is Bifrost's {@code UdtDefinition} record: a JSON object
     * with {@code templateRef}, {@code version}, {@code members} (each with a {@code name} and a
     * {@code type}), {@code params} and {@code conformsTo}, and no {@code kind} field, which Bifrost's
     * mapping documents carry. Bifrost's own recipe check refuses a canonical that is not a MasterSpec naming
     * the requested ref and version; this is the same check for a UDT. Unknown fields are allowed, as in
     * {@link DefinitionJson}.
     */
    static String notUdt(byte[] bytes, String ref, String version) {
        JsonNode d;
        try {
            d = MAPPER.readTree(bytes);
        } catch (IOException e) {
            return "not JSON";
        }
        if (d == null || !d.isObject()) {
            return "not a JSON object";
        }
        if (d.has("kind")) {
            return "it carries kind '" + d.path("kind").asText() + "'";
        }
        JsonNode templateRef = d.path("templateRef");
        if (!templateRef.isTextual() || templateRef.asText().isBlank()) {
            return "no templateRef" + (d.path("specRef").isTextual()
                    ? "; it names specRef '" + d.path("specRef").asText() + "', as a setpoint spec does" : "");
        }
        if (!ref.equals(templateRef.asText())) {
            return "templateRef '" + templateRef.asText() + "', expected '" + ref + "'";
        }
        if (!d.path("version").isTextual() || !version.equals(d.path("version").asText())) {
            return "version '" + d.path("version").asText() + "', expected '" + version + "'";
        }
        JsonNode members = d.path("members");
        if (!members.isArray()) {
            return "no members array";
        }
        for (int i = 0; i < members.size(); i++) {
            JsonNode member = members.get(i);
            if (!member.path("name").isTextual() || member.path("name").asText().isBlank()
                    || !member.path("type").isTextual() || member.path("type").asText().isBlank()) {
                return "member " + i + " has no name or no type";
            }
        }
        JsonNode params = d.path("params");
        if (!params.isMissingNode() && !params.isNull() && !params.isArray()) {
            return "params is not an array";
        }
        return null;
    }
}
