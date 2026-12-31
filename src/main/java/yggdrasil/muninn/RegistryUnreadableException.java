package yggdrasil.muninn;

/**
 * The registry could not be read: a file is missing, or reading it failed. It says nothing about whether the
 * definition is still trusted, unlike every other {@link ProvenanceException} (SB8). At process start both refuse.
 */
public class RegistryUnreadableException extends ProvenanceException {

    public RegistryUnreadableException(String message) {
        super(message);
    }

    public RegistryUnreadableException(String message, Throwable cause) {
        super(message, cause);
    }
}
