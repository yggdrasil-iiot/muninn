package yggdrasil.muninn;

import java.security.GeneralSecurityException;
import java.security.PublicKey;
import java.security.Signature;
import java.util.List;

/** Ed25519 signature checks against a principal's registered keys. */
final class Ed25519 {

    private Ed25519() {
    }

    /** The key in {@code keys} under which {@code sig} verifies {@code msg}, or {@code null}. */
    static PublicKey verifying(List<PublicKey> keys, byte[] msg, byte[] sig) {
        if (sig == null) {
            return null;
        }
        for (PublicKey k : keys) {
            try {
                Signature v = Signature.getInstance("Ed25519");
                v.initVerify(k);
                v.update(msg);
                if (v.verify(sig)) {
                    return k;
                }
            } catch (GeneralSecurityException e) {
                // a malformed signature verifies under no key
            }
        }
        return null;
    }
}
