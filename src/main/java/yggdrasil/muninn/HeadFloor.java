package yggdrasil.muninn;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;

/**
 * The highest head version this Muninn has trusted, per stream: the verifier's own record that
 * Bifrost's head-freshness rules ask an outside verifier to keep (docs/MAPPING-PUBLICATION.md, "Head
 * freshness", step 4). A JSON object {@code {"<stream>": {"headVersion": n, "headSha256": "..."}}} in a
 * file the operator names, kept outside the registry so that restoring the registry does not restore
 * it.
 *
 * <p>Refused: a lower version (rollback); the same version with other head bytes; an unsigned head on
 * a stream the record has seen signed. {@link #check} only compares; {@link #commit} raises the record, once
 * the caller has accepted everything else.
 *
 * <p>The process also remembers what it read or wrote. A record that is gone, damaged or not writable is
 * unreadable, not a refusal: ending the process would lose that memory, and the next start would take the
 * missing file for a new installation. Such a deletion before a start cannot be noticed.
 */
final class HeadFloor {
    private static final long LOCK_WAIT_NS = 2_000_000_000L;

    private static final ObjectMapper MAPPER = new ObjectMapper();

    interface Check {
        void run() throws ProvenanceException;
    }

    private record Entry(long version, String sha256) {
    }

    private final Path file;
    private final String stream;
    /** The highest entry this process has read or written. */
    private Entry known;
    /** Accepted by the last {@link #check}, not on disk yet. */
    private Entry pending;

    HeadFloor(Path file, String stream) {
        this.file = file;
        this.stream = stream;
    }

    /** Compares {@code head} (null when the head is unsigned) with the record. */
    void check(MappingAttestation.Head head, byte[] headBytes) throws ProvenanceException {
        pending = null;
        Entry disk = remember(entry(load()));
        if (known == null) {
            pending = head == null ? null : new Entry(head.version(), Sha256.hex(headBytes));
            return;
        }
        if (head == null) {
            throw new ProvenanceException("head rollback: " + stream + " is unsigned, but head version "
                    + known.version() + " was trusted before");
        }
        Entry e = new Entry(head.version(), Sha256.hex(headBytes));
        compare(e);
        if (disk.version() < e.version()) {
            pending = e;
        }
    }

    /** Takes in what the file says; a record that is gone is not a new installation while this process knows better. */
    private Entry remember(Entry disk) throws ProvenanceException {
        if (disk == null && known != null) {
            throw new RegistryUnreadableException("head floor: the record of " + stream + " is gone from " + file
                    + "; version " + known.version() + " was trusted");
        }
        if (disk != null && known != null && disk.version() == known.version() && !disk.sha256().equals(known.sha256())) {
            throw new RegistryUnreadableException("head floor: the record of " + stream + " in " + file
                    + " names other bytes for version " + known.version() + " than this process trusted");
        }
        if (disk != null && (known == null || disk.version() > known.version())) {
            known = disk;
        }
        return disk;
    }

    private void compare(Entry head) throws ProvenanceException {
        if (head.version() < known.version()) {
            throw new ProvenanceException("head rollback: " + stream + " head version " + head.version()
                    + " is below version " + known.version() + " trusted before");
        }
        if (head.version() == known.version() && !known.sha256().equals(head.sha256())) {
            throw new ProvenanceException("head floor refused: " + stream + " head version " + head.version()
                    + " has other bytes than when it was trusted");
        }
    }

    /**
     * Raises the record to what the last {@link #check} accepted; until this returns, that head is not to be used.
     * The file is compared again under a lock, since another Muninn may have raised it in between.
     *
     * @param last what has to hold still when everything is read and written but the record not yet replaced
     */
    void commit(Check last) throws ProvenanceException {
        if (pending == null) {
            return;
        }
        Path lock = file.toAbsolutePath().resolveSibling(file.getFileName() + ".lock");
        synchronized (HeadFloor.class) {   // a file lock does not hold between threads
            try {
                Files.createDirectories(lock.getParent());
                try (FileChannel c = FileChannel.open(lock, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                        FileLock held = lock(c)) {
                    raise(last);
                }
            } catch (IOException e) {
                throw new RegistryUnreadableException("head floor refused: cannot lock " + lock, e);
            }
        }
    }

    /** Others hold it for one small write; one that hangs must not stop this process without a word. */
    private static FileLock lock(FileChannel c) throws IOException {
        for (long end = System.nanoTime() + LOCK_WAIT_NS;;) {
            FileLock l = c.tryLock();
            if (l != null) {
                return l;
            }
            if (System.nanoTime() >= end) {
                throw new IOException("another process holds it");
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted");
            }
        }
    }

    private void raise(Check last) throws ProvenanceException {
        ObjectNode floor = load();
        Entry disk = remember(entry(floor));
        if (known != null) {
            compare(pending);
        }
        if (disk == null || disk.version() < pending.version()) {
            floor.putObject(stream).put("headVersion", pending.version()).put("headSha256", pending.sha256());
            write(floor, last);
        } else {
            last.run();
        }
        known = pending;
        pending = null;
    }

    private Entry entry(ObjectNode floor) throws ProvenanceException {
        JsonNode seen = floor.path(stream);
        if (seen.isMissingNode()) {
            return null;
        }
        JsonNode v = seen.path("headVersion");
        long version = v.asLong(0);
        if (!v.isIntegralNumber() || !v.canConvertToLong() || version < 1
                || !seen.path("headSha256").isTextual()
                || !seen.path("headSha256").textValue().matches("[0-9a-f]{64}")) {
            throw new RegistryUnreadableException("head floor refused: malformed entry for " + stream + " in " + file);
        }
        return new Entry(version, seen.path("headSha256").asText());
    }

    private ObjectNode load() throws ProvenanceException {
        byte[] b;
        try {
            b = RegistryReads.optional(file);
        } catch (RegistryUnreadableException e) {
            throw e;
        } catch (ProvenanceException e) {   // no regular file: a damaged record, not a registry that does not match
            throw new RegistryUnreadableException("head floor refused: " + e.getMessage(), e);
        }
        if (b == null) {
            return MAPPER.createObjectNode();
        }
        try {
            if (RegistryReads.STRICT.readTree(b) instanceof ObjectNode o) {
                return o;
            }
        } catch (IOException e) {
            throw new RegistryUnreadableException("head floor refused: " + file + " does not parse", e);
        }
        throw new RegistryUnreadableException("head floor refused: " + file + " is not a JSON object");
    }

    /** Written beside the file and moved into place, so a crash leaves the old record or the new one. */
    private void write(ObjectNode floor, Check last) throws ProvenanceException {
        Path abs = file.toAbsolutePath();
        Path tmp = null;
        try {
            Files.createDirectories(abs.getParent());
            tmp = Files.createTempFile(abs.getParent(), "." + abs.getFileName(), ".tmp");
            Files.write(tmp, MAPPER.writerWithDefaultPrettyPrinter().writeValueAsBytes(floor));
            last.run();
            Files.move(tmp, abs, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException | ProvenanceException e) {
            try {
                if (tmp != null) {
                    Files.deleteIfExists(tmp);
                }
            } catch (IOException x) {
                e.addSuppressed(x);
            }
            if (e instanceof ProvenanceException p) {
                throw p;
            }
            throw new RegistryUnreadableException("head floor refused: "
                    + (e instanceof AtomicMoveNotSupportedException ? "atomic replace not supported for "
                            : "cannot write ") + file, e);
        }
    }
}
