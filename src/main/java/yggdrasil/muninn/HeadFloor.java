package yggdrasil.muninn;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/**
 * The highest head version this Muninn has trusted, per stream: the verifier's own record that
 * Bifrost's head-freshness rules ask an outside verifier to keep (docs/MAPPING-PUBLICATION.md, "Head
 * freshness", step 4). A JSON object {@code {"<stream>": {"headVersion": n, "headSha256": "..."}}} in a
 * file the operator names, kept outside the registry so that restoring the registry does not restore
 * it.
 *
 * <p>Refused: a lower version (rollback); the same version with other head bytes; an unsigned head on
 * a stream the record has seen signed. A higher version is recorded once every other check passed.
 */
final class HeadFloor {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private HeadFloor() {
    }

    /** Checks {@code head} (null when the head is unsigned) against the record, then raises the record. */
    static void check(Path file, String stream, MappingAttestation.Head head, byte[] headBytes)
            throws ProvenanceException {
        ObjectNode floor = load(file);
        JsonNode seen = floor.path(stream);
        if (seen.isMissingNode()) {
            if (head != null) {
                record(file, floor, stream, head.version(), headBytes);
            }
            return;
        }
        long version = seen.path("headVersion").asLong(0);
        if (!seen.path("headVersion").isIntegralNumber() || version < 1 || !seen.path("headSha256").isTextual()) {
            throw new ProvenanceException("head floor refused: malformed entry for " + stream + " in " + file);
        }
        if (head == null) {
            throw new ProvenanceException("head rollback: " + stream + " is unsigned, but head version " + version
                    + " was trusted before");
        }
        if (head.version() < version) {
            throw new ProvenanceException("head rollback: " + stream + " head version " + head.version()
                    + " is below version " + version + " trusted before");
        }
        if (head.version() == version) {
            if (!seen.path("headSha256").asText().equals(Sha256.hex(headBytes))) {
                throw new ProvenanceException("head floor refused: " + stream + " head version " + version
                        + " has other bytes than when it was trusted");
            }
            return;
        }
        record(file, floor, stream, head.version(), headBytes);
    }

    private static ObjectNode load(Path file) throws ProvenanceException {
        if (!Files.exists(file)) {
            return MAPPER.createObjectNode();
        }
        try {
            JsonNode n = MAPPER.readTree(Files.readAllBytes(file));
            if (n instanceof ObjectNode o) {
                return o;
            }
        } catch (IOException e) {
            throw new ProvenanceException("head floor refused: " + file + " does not parse", e);
        }
        throw new ProvenanceException("head floor refused: " + file + " is not a JSON object");
    }

    /** Written beside the file and moved into place, so a crash leaves the old record or the new one. */
    private static void record(Path file, ObjectNode floor, String stream, long version, byte[] headBytes)
            throws ProvenanceException {
        floor.putObject(stream).put("headVersion", version).put("headSha256", Sha256.hex(headBytes));
        Path abs = file.toAbsolutePath();
        try {
            Files.createDirectories(abs.getParent());
            Path tmp = Files.createTempFile(abs.getParent(), "." + abs.getFileName(), ".tmp");
            Files.write(tmp, MAPPER.writerWithDefaultPrettyPrinter().writeValueAsBytes(floor));
            try {
                Files.move(tmp, abs, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.deleteIfExists(tmp);
                throw new ProvenanceException("head floor refused: atomic replace not supported for " + file, e);
            }
        } catch (IOException e) {
            throw new ProvenanceException("head floor refused: cannot write " + file, e);
        }
    }
}
