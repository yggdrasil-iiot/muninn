package yggdrasil.muninn;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.HashMap;
import java.util.Map;

/**
 * The file reads of one verification. Keys and policy are read once, so every check of that verification sees the
 * same bytes. A read is tried instead of asking first whether the file exists: that question answers "no" for a
 * share that is away too.
 */
final class RegistryReads {

    /** One whole JSON document and nothing after it, no field twice: as Bifrost reads what it wrote. */
    static final ObjectReader STRICT = new ObjectMapper().reader()
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).with(StreamReadFeature.STRICT_DUPLICATE_DETECTION);

    /** By the text of the path: on Windows two paths are equal when only their case differs, also where they are two files. */
    private final Map<String, byte[]> identity = new HashMap<>();

    /** {@code <registryDir>/identity/<name>}. */
    byte[] identity(Path registryDir, String name) throws ProvenanceException {
        // Not normalized: with a symbolic link before "..", that is another directory than the one the recipe is read from.
        Path f = registryDir.resolve("identity").resolve(name).toAbsolutePath();
        byte[] b = identity.get(f.toString());
        if (b == null) {
            b = required(f);
            identity.put(f.toString(), b);
        }
        return b;
    }

    static byte[] required(Path f) throws ProvenanceException {
        byte[] b = optional(f);
        if (b == null) {
            throw new RegistryUnreadableException("missing " + f);
        }
        return b;
    }

    /** Reads the bytes of a file; a test may put something between the look and the read. */
    interface Reader {
        byte[] read(Path f) throws IOException;
    }

    /** Null when there is no such file. */
    static byte[] optional(Path f) throws ProvenanceException {
        return optional(f, Files::readAllBytes);
    }

    static byte[] optional(Path f, Reader reader) throws ProvenanceException {
        try {
            if (!Files.readAttributes(f, BasicFileAttributes.class).isRegularFile()) {
                throw new ProvenanceException("not a regular file: " + f);
            }
        } catch (NoSuchFileException e) {
            return null;
        } catch (IOException e) {
            throw new RegistryUnreadableException("failed to read " + f + ": " + e, e);
        }
        try {
            return reader.read(f);
        } catch (IOException e) {   // it was there a moment ago: gone now, it is unread and not absent
            throw new RegistryUnreadableException("failed to read " + f + ": " + e, e);
        }
    }
}
