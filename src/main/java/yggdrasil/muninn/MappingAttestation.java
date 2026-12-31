package yggdrasil.muninn;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.security.PublicKey;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.nio.file.Path;
import java.util.Set;

/**
 * Checks the two attestations Bifrost writes for a mapping release (Bifrost
 * docs/MAPPING-PUBLICATION.md, "Approval attestation" and "Head freshness"). Muninn implements the
 * published format itself and imports no Bifrost code.
 *
 * <p>Approval, {@code mappings/attestations/<approvalId>.dsse.json}: signatures by the
 * {@code proposedBy} and {@code approvedBy} of the release's receipt, with two different registered
 * keys; the predicate equals the receipt payload; the subject equals {@code files[]} of
 * {@code release.json}.
 *
 * <p>Head, {@code mappings/head-attestations/<stream>.dsse.json}: signatures by {@code publishedBy} and
 * {@code approvedBy}, with two different registered keys; the statement's shape, version chain and
 * approval id; the subject is the head file and the {@code release.json} it names, by raw-byte
 * SHA-256; the policy still grants the two principals {@code publish} and {@code approve} on target
 * {@code mapping-publication}, kind {@code mapping-release}, ref the stream; the verifier's clock is
 * before {@code expires} and not more than 24 hours behind {@code signedAt}.
 *
 * <p>Not checked here: key validity windows, which in Bifrost restrict signing, not verification. A
 * rolled-back head that is still signed and unexpired passes these checks; only a record of the
 * highest version this verifier has trusted catches it ({@link HeadFloor}).
 */
final class MappingAttestation {

    static final String IN_TOTO = "application/vnd.in-toto+json";
    static final String STATEMENT = "https://in-toto.io/Statement/v1";
    static final String APPROVAL = "https://github.com/yggdrasil-iiot/bifrost/attestation/mapping-approval/v1";
    static final String HEAD = "https://github.com/yggdrasil-iiot/bifrost/attestation/mapping-head/v1";
    static final String TARGET = "mapping-publication";
    static final String KIND = "mapping-release";
    static final Duration CLOCK_SKEW = Duration.ofHours(24);
    private static final Set<String> CAUSES = Set.of("publish", "renew", "migrate");
    private static final Set<String> FIELDS = Set.of("streamId", "headVersion", "expires", "signedAt", "cause",
            "release", "previous", "approvalId", "publishedBy", "approvedBy");
    private static final String SECOND = "[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** A verified head attestation. */
    record Head(long version, String publishedBy, String approvedBy, Instant signedAt, Instant expires) {
    }

    private MappingAttestation() {
    }

    /** Verifies the approval envelope of {@code release}; returns its approval id. */
    static String approval(RegistryReads reads, Path registryDir, JsonNode release, byte[] envelope) throws ProvenanceException {
        JsonNode receipt = release.path("approval").path("payload");
        String proposer = receipt.path("proposedBy").asText("");
        String approver = receipt.path("approvedBy").asText("");
        JsonNode statement = signedByBoth(reads, registryDir, envelope, proposer, approver, "approval");
        if (!STATEMENT.equals(statement.path("_type").asText())
                || !APPROVAL.equals(statement.path("predicateType").asText())
                || !statement.path("predicate").equals(receipt)) {
            throw refuse("approval", "statement is not the release's approval receipt");
        }
        Set<String> subject = new HashSet<>();
        for (JsonNode s : statement.path("subject")) {
            if (s.size() != 2 || s.path("digest").size() != 1 || !s.path("digest").path("sha256").isTextual()
                    || !subject.add(s.path("name").asText() + "\t" + s.path("digest").path("sha256").asText())) {
                throw refuse("approval", "malformed subject");
            }
        }
        Set<String> files = new HashSet<>();
        for (JsonNode f : release.path("files")) {
            files.add(f.path("path").asText() + "\t" + f.path("sha256").asText());
        }
        if (!subject.equals(files)) {
            throw refuse("approval", "signed subject does not match files[] of release.json");
        }
        return receipt.path("approvalId").asText();
    }

    /**
     * Verifies the head envelope of {@code stream} against the head bytes and the release they name. Whether it
     * holds now is {@link #holds}, asked last: the time must not hide anything else that is wrong.
     */
    static Head head(RegistryReads reads, Path registryDir, String stream, byte[] headBytes, JsonNode head, JsonNode release,
            byte[] envelope) throws ProvenanceException {
        Head h = headSigned(reads, registryDir, stream, headBytes, head, release, envelope);
        granted(reads, registryDir, stream, h.publishedBy(), h.approvedBy());
        return h;
    }

    /** Without the grants: reads the keys, not the policy. */
    static Head headSigned(RegistryReads reads, Path registryDir, String stream, byte[] headBytes, JsonNode head, JsonNode release,
            byte[] envelope) throws ProvenanceException {
        JsonNode claimed = payload(envelope, "head").path("predicate");
        String by = claimed.path("publishedBy").asText("");
        String approved = claimed.path("approvedBy").asText("");
        if (by.equals(approved)) {
            throw refuse("head", "publisher and approver must be two principals");
        }
        JsonNode s = signedByBoth(reads, registryDir, envelope, by, approved, "head");
        JsonNode p = s.path("predicate");
        Set<String> names = new HashSet<>();
        p.fieldNames().forEachRemaining(names::add);
        if (s.size() != 4 || !STATEMENT.equals(s.path("_type").asText())
                || !HEAD.equals(s.path("predicateType").asText()) || !names.equals(FIELDS)
                || !stream.equals(p.path("streamId").asText()) || !p.path("headVersion").isIntegralNumber()
                || !p.path("headVersion").canConvertToLong() || p.path("headVersion").asLong() < 1
                || !CAUSES.contains(p.path("cause").asText())) {
            throw refuse("head", "not a mapping-head statement for stream " + stream);
        }
        long version = p.path("headVersion").asLong();
        Instant signed = instant(p, "signedAt");
        Instant expires = instant(p, "expires");
        JsonNode previous = p.path("previous");
        boolean chained = version == 1 ? previous.isNull()
                : previous.isObject() && previous.size() == 2 && previous.path("headVersion").isIntegralNumber()
                        && previous.path("headVersion").asLong() == version - 1 && previous.path("release").isObject();
        if (!signed.isBefore(expires) || !chained
                || !p.path("approvalId").asText().equals(release.path("approval").path("payload").path("approvalId").asText(null))) {
            throw refuse("head", "statement fields or version chain do not hold");
        }
        JsonNode subject = s.path("subject");
        String[][] expected = {
            {"heads/" + stream + ".json", Sha256.hex(headBytes)},
            {"releases/" + head.path("id").asText() + "/" + head.path("version").asText() + "/release.json",
                head.path("sha256").asText()}};
        boolean match = p.path("release").equals(head) && subject.isArray() && subject.size() == 2;
        for (int i = 0; match && i < 2; i++) {
            JsonNode e = subject.get(i);
            match = e.size() == 2 && e.path("digest").size() == 1 && expected[i][0].equals(e.path("name").asText())
                    && expected[i][1].equals(e.path("digest").path("sha256").asText());
        }
        if (!match) {
            throw refuse("head", "signed subject does not match the head and its release.json");
        }
        return new Head(version, by, approved, signed, expires);
    }

    /** Bifrost policy, not part of the statement: whether both principals still may sign for the stream. */
    static void granted(RegistryReads reads, Path registryDir, String stream, String by, String approved)
            throws ProvenanceException {
        ActivationPolicy policy = ActivationPolicy.load(reads, registryDir);
        if (policy.grant(by, "publish", TARGET, KIND, stream) == null) {
            throw refuse("head", "policy does not grant '" + by + "' publish on " + KIND + " " + stream);
        }
        if (policy.grant(approved, "approve", TARGET, KIND, stream) == null) {
            throw refuse("head", "policy does not grant '" + approved + "' approve on " + KIND + " " + stream);
        }
    }

    static void holds(Head h, Instant now) throws HeadProofExpiredException {
        if (h.signedAt().isAfter(now.plus(CLOCK_SKEW))) {
            throw new HeadProofExpiredException("head attestation refused: signedAt " + h.signedAt()
                    + " is more than 24 h after this clock (" + now + ")", true);
        }
        if (!now.isBefore(h.expires())) {
            throw new HeadProofExpiredException("head attestation refused: expired at " + h.expires(), false);
        }
    }

    /**
     * The statement, once both principals verify with two different registered keys. The principals come
     * from the release or the unverified payload only to pick the keys.
     */
    private static JsonNode signedByBoth(RegistryReads reads, Path registryDir, byte[] envelope, String first, String second,
            String what) throws ProvenanceException {
        if (first.isBlank() || second.isBlank()) {
            throw refuse(what, "names no two principals");
        }
        JsonNode env = envelope(envelope, what);
        byte[] body = PublisherAttestation.base64(env.path("payload").asText());
        byte[] pae = PublisherAttestation.pae(IN_TOTO, body);
        List<PublicKey> used = new ArrayList<>();
        for (String principal : List.of(first, second)) {
            List<PublicKey> keys = PublisherAttestation.keysFor(reads, registryDir, principal);
            PublicKey key = null;
            for (JsonNode s : env.path("signatures")) {
                byte[] sig = s.path("sig").isTextual() ? PublisherAttestation.base64(s.path("sig").asText()) : null;
                key = Ed25519.verifying(keys, pae, sig);
                if (key != null) {
                    break;
                }
            }
            if (key == null) {
                throw refuse(what, "no signature verifies for '" + principal + "'");
            }
            for (PublicKey k : used) {
                if (Arrays.equals(k.getEncoded(), key.getEncoded())) {
                    throw refuse(what, "'" + principal + "' signs with a key already counted");
                }
            }
            used.add(key);
        }
        return json(body, what);
    }

    private static JsonNode payload(byte[] envelope, String what) throws ProvenanceException {
        return json(PublisherAttestation.base64(envelope(envelope, what).path("payload").asText()), what);
    }

    private static JsonNode envelope(byte[] bytes, String what) throws ProvenanceException {
        JsonNode env = json(bytes, what);
        if (!env.path("payloadType").isTextual() || !env.path("payload").isTextual()
                || !env.path("signatures").isArray()) {
            throw refuse(what, "not a DSSE envelope");
        }
        if (!IN_TOTO.equals(env.path("payloadType").asText())) {
            throw refuse(what, "payloadType " + env.path("payloadType").asText() + ", expected " + IN_TOTO);
        }
        if (PublisherAttestation.base64(env.path("payload").asText()) == null) {
            throw refuse(what, "payload is not Base64");
        }
        return env;
    }

    private static JsonNode json(byte[] bytes, String what) throws ProvenanceException {
        try {
            JsonNode n = bytes == null ? null : MAPPER.readTree(bytes);
            if (n == null || !n.isObject()) {
                throw refuse(what, "not a JSON object");
            }
            return n;
        } catch (IOException e) {
            throw refuse(what, "not JSON");
        }
    }

    private static Instant instant(JsonNode p, String field) throws ProvenanceException {
        String v = p.path(field).asText("");
        if (!v.matches(SECOND)) {
            throw refuse("head", field + " is not a UTC time to the second");
        }
        try {
            return Instant.parse(v);
        } catch (DateTimeParseException e) {
            throw refuse("head", field + " is not a UTC time to the second");
        }
    }

    private static ProvenanceException refuse(String what, String why) {
        return new ProvenanceException(what + " attestation refused: " + why);
    }
}
