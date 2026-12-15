package yggdrasil.muninn;

/**
 * The outcome of a successful provenance check: the EXACT canonical bytes that
 * were hashed (not a re-read — no TOCTOU) alongside the verified manifest, and
 * the publisher whose attestation verified ({@code null} for an unsigned publication).
 */
public record VerifiedDefinition(byte[] bytes, MuninnManifest manifest, String publisher) {
}
