package yggdrasil.muninn;

/**
 * The outcome of a successful provenance check: the EXACT canonical bytes that
 * were hashed (not a re-read — no TOCTOU) alongside the verified manifest, and
 * the publisher whose attestation verified ({@code null} for an unsigned publication). The other two files
 * are kept to ask again later whether that publisher still may.
 */
public record VerifiedDefinition(byte[] bytes, MuninnManifest manifest, String publisher, byte[] manifestBytes,
        byte[] envelope) {
}
