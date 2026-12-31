package yggdrasil.muninn;

/** The head attestation is genuine, but this clock is outside the time it holds for. */
public class HeadProofExpiredException extends ProvenanceException {

    /** Signed after this clock, so this clock may be the one that is wrong. */
    final boolean early;

    public HeadProofExpiredException(String message, boolean early) {
        super(message);
        this.early = early;
    }
}
