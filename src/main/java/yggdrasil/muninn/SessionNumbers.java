package yggdrasil.muninn;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.UUID;
import java.util.concurrent.locks.LockSupport;
import java.util.zip.CRC32;

/**
 * The numbers an edge node must not repeat after a restart: the {@code bdSeq} of the last CONNECT and the birth
 * number of the last NBIRTH ({@code docs/contracts/q-wire-session.md}, SB1 to SB3 and SB9).
 *
 * <p>They are in one file with two places, written in turn and synced before the number is used. A write that is
 * cut short damages only its own place, and the other one still holds the numbers before it. That is at most one
 * number back, which is why a process that finds a file skips one birth number, and one {@code bdSeq} when a place is
 * damaged. A disk that does not take the numbers never stops the session: the births go on in a new stream held in
 * memory, until the disk takes that stream. A write that fails may still have reached the disk, so a stream it
 * carried is not used again either.
 *
 * <p>One process owns the directory. Not thread-safe: the session thread is the only caller.
 */
final class SessionNumbers implements AutoCloseable {

    /** Which NBIRTH a message belongs to. */
    record BirthNumber(String stream, long seq) {
    }

    /** Where the disk is used; tests make it fail there. */
    interface Disk {
        default void reading(int place) throws IOException {
        }

        default void writing() throws IOException {
        }

        /** The bytes are in the file and not confirmed. */
        default void written() throws IOException {
        }
    }

    /** The largest number a consumer that reads JSON numbers as doubles still tells apart. */
    static final long MAX_BIRTH_SEQ = (1L << 53) - 1;

    private static final String MAGIC = "MNSESSION1";
    private static final int PLACE = 4096;
    private static final int LENGTH = 512;
    /** The first write replaces what cannot be read, so a passing error gets another chance. */
    private static final int READS = 5;
    private static final long READ_PAUSE_NS = 100_000_000;

    /** Null: in memory only. */
    private final Path dir;
    private final String owner;
    private final boolean births;

    private FileChannel lockFile;
    private FileLock lock;
    private FileChannel file;
    /** Of the last write that reached the disk; its parity is its place. */
    private long generation;
    /** What the file held before counts no more, so the first write fills both places. */
    private boolean fresh = true;
    /** Whether this process has confirmed the directory entries; the one that made them may have ended before it could. */
    private boolean entriesOnDisk;

    private int bdSeq = -1;
    private String stream = UUID.randomUUID().toString();
    private long birthSeq;
    /** Whether the disk may hold {@link #stream}; the next process would then go on from there. */
    private boolean streamOnDisk;
    private String lastError;
    private Disk disk = new Disk() {
    };

    private SessionNumbers(Path dir, String owner, boolean births) {
        this.dir = dir;
        this.owner = owner;
        this.births = births;
    }

    /** Numbers that end with the process. */
    static SessionNumbers inMemory(boolean births) {
        return new SessionNumbers(null, "-", births);
    }

    /**
     * @param births  whether {@link #nextBirth} gives numbers at all
     * @param lastBdSeq the {@code bdSeq} to go on from when the directory has none, or -1
     * @throws SampleStore.Refused when another process uses the directory; nothing else on disk is a reason to stop
     */
    static SessionNumbers open(Path dir, String group, String edge, boolean births, int lastBdSeq)
            throws SampleStore.Refused {
        return open(dir, group, edge, births, lastBdSeq, new Disk() {
        });
    }

    static SessionNumbers open(Path dir, String group, String edge, boolean births, int lastBdSeq, Disk disk)
            throws SampleStore.Refused {
        String owner = Sha256.hex((group + "\0" + edge).getBytes(StandardCharsets.UTF_8));
        SessionNumbers n = new SessionNumbers(dir, owner, births);
        n.bdSeq = lastBdSeq;
        n.disk = disk;
        try {
            n.load();
        } catch (SampleStore.Refused e) {
            n.close();
            throw e;
        } catch (IOException e) {
            n.closeFile();
            alarm("the session numbers in " + dir + " cannot be read" + n.starting() + ": " + e);
        }
        n.save();
        return n;
    }

    /** The directory of an edge node that names none. */
    static Path defaultDirectory(String group, String edge) {
        return Path.of(System.getProperty("user.home"), ".muninn", "sessions", fileName(group), fileName(edge));
    }

    /** Distinct for distinct names, also where the file system ignores case. */
    private static String fileName(String s) {
        return s.replaceAll("[^A-Za-z0-9_-]", "_") + "-"
                + Sha256.hex(s.getBytes(StandardCharsets.UTF_8)).substring(0, 8);
    }

    private void load() throws IOException {
        lock();   // first: another process may be about to write the file
        boolean there = !Files.notExists(dir.resolve("numbers"));
        openFile();
        if (!there) {
            alarm("no session numbers in " + dir + starting());
            return;
        }
        String[] newest = null;
        boolean damaged = false;
        for (int i = 0; i < 2; i++) {
            String[] p = null;
            for (int left = READS; left > 0; left--) {
                try {
                    p = fields(read(i));
                    break;
                } catch (IOException e) {
                    log("place " + i + " of the session numbers in " + dir + " cannot be read: " + e);
                    LockSupport.parkNanos(READ_PAUSE_NS);
                }
            }
            damaged |= p == null;   // also an empty one: the first write filled both
            if (p != null && (newest == null || Long.parseLong(p[1]) > Long.parseLong(newest[1]))) {
                newest = p;
            }
        }
        if (newest == null) {
            alarm("the session numbers in " + dir + " cannot be read, are damaged or of another edge node" + starting());
            return;
        }
        generation = Long.parseLong(newest[1]);
        bdSeq = Integer.parseInt(newest[3]);
        stream = newest[4];
        birthSeq = Long.parseLong(newest[5]) + 1;   // the last number may have been used without staying on disk
        streamOnDisk = true;
        fresh = false;
        if (damaged) {
            bdSeq = (bdSeq + 1) % 256;   // the damaged place may have held the one of the last CONNECT
            alarm("one of the two places in " + dir + " is damaged, empty or cannot be read, skipping one bdSeq");
        }
    }

    /** What one place holds. */
    private String read(int place) throws IOException {
        disk.reading(place);
        ByteBuffer b = ByteBuffer.allocate(LENGTH);
        while (b.hasRemaining() && file.read(b, (long) place * PLACE + b.position()) >= 0) {
            // until the place is read or the file ends
        }
        return new String(b.array(), 0, b.position(), StandardCharsets.US_ASCII).trim();
    }

    /** Magic, generation, owner, bdSeq, stream, birth number, CRC-32; or null. */
    private String[] fields(String text) {
        int end = text.lastIndexOf(' ');
        String[] p = text.split(" ");
        return p.length == 7 && p[0].equals(MAGIC) && p[6].equals(crc(text.substring(0, end))) && p[2].equals(owner)
                ? p : null;
    }

    /** The {@code bdSeq} of the next CONNECT. */
    int nextBdSeq() {
        bdSeq = (bdSeq + 1) % 256;
        save();
        return bdSeq;
    }

    /** The CONNECT with the last {@link #nextBdSeq} never left, so the next one takes the same number (SB9). */
    void bdSeqNotSent() {
        bdSeq = (bdSeq + 255) % 256;
        save();
    }

    /** The number of the next NBIRTH, on disk when this returns unless the disk fails; null when births carry none. */
    BirthNumber nextBirth() {
        if (!births) {
            return null;
        }
        if (birthSeq >= MAX_BIRTH_SEQ) {
            newStream();
        }
        birthSeq++;
        save();
        if (birthSeq == 0) {
            birthSeq = 1;   // the first of the stream that replaced one the disk may hold
        }
        return new BirthNumber(stream, birthSeq);
    }

    /** Tests only. */
    void birthSeq(long last) {
        birthSeq = last;
    }

    private void newStream() {
        stream = UUID.randomUUID().toString();
        birthSeq = 0;
        streamOnDisk = false;
    }

    /**
     * After a failure the next process goes on from what the disk may hold, so this one leaves that stream. The new one stays in memory
     * until a write succeeds (SB3): a stream that nobody uses goes first, or each failure could cost one more stream.
     */
    private void save() {
        try {
            if (lastError != null && !streamOnDisk) {
                write(UUID.randomUUID().toString(), 0);
            }
            write(stream, birthSeq);
            if (lastError != null) {
                log("session numbers saved again");
                lastError = null;
            }
        } catch (IOException e) {
            failed(e);
            if (streamOnDisk) {
                newStream();
                if (births) {
                    alarm("births go on in stream " + stream + ", held in memory");
                }
            }
        }
    }

    private void failed(IOException e) {
        String why = e.toString();
        if (dir != null && !why.equals(lastError)) {
            alarm("session numbers not saved in " + dir + ", a restart may repeat bdSeq: " + why);
            lastError = why;
        }
    }

    private String starting() {
        return ", starting at bdSeq " + (bdSeq + 1) % 256 + (births ? " and in birth stream " + stream : "");
    }

    private void lock() throws IOException {
        if (lock != null) {
            return;
        }
        Files.createDirectories(dir);
        FileChannel c = FileChannel.open(dir.resolve("lock"), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        try {
            lock = c.tryLock();
        } catch (OverlappingFileLockException e) {
            // held by this process
        } catch (IOException e) {
            c.close();
            throw e;
        }
        if (lock == null) {
            c.close();
            throw new SampleStore.Refused("the session numbers in " + dir + " are in use by another process");
        }
        lockFile = c;
    }

    private void openFile() throws IOException {
        lock();
        file = FileChannel.open(dir.resolve("numbers"), StandardOpenOption.CREATE, StandardOpenOption.READ,
                StandardOpenOption.WRITE);
    }

    private void write(String stream, long birthSeq) throws IOException {
        if (dir == null) {
            return;
        }
        try {
            disk.writing();
            if (file == null) {
                openFile();
            }
            long next = generation + 1;
            streamOnDisk |= stream.equals(this.stream);   // from here on, also when the write fails
            put(next, stream, birthSeq);
            if (fresh) {
                put(++next, stream, birthSeq);
            }
            disk.written();
            file.force(true);
            if (!entriesOnDisk) {
                // Up to the mount point: this process or one before it may have made any of these directories.
                Object device = device(dir.toAbsolutePath());
                for (Path d = dir.toAbsolutePath(); device != null && d != null && device.equals(device(d)); d = d.getParent()) {
                    SampleStore.forceDirectory(d);
                }
                entriesOnDisk = true;
            }
            generation = next;   // only now: a failed write is repeated at its own place, never over the good one
            fresh = false;
        } catch (IOException e) {
            closeFile();
            throw e;
        }
    }

    /** Of the file system that holds a directory; null on Windows, which syncs no directory. */
    private static Object device(Path d) throws IOException {
        try {
            return Files.getAttribute(d, "unix:dev");
        } catch (UnsupportedOperationException | IllegalArgumentException e) {
            return null;
        }
    }

    private void put(long generation, String stream, long birthSeq) throws IOException {
        String text = MAGIC + " " + generation + " " + owner + " " + bdSeq + " " + stream + " " + birthSeq;
        byte[] place = new byte[LENGTH];
        Arrays.fill(place, (byte) ' ');
        byte[] bytes = (text + " " + crc(text)).getBytes(StandardCharsets.US_ASCII);
        System.arraycopy(bytes, 0, place, 0, bytes.length);
        place[LENGTH - 1] = '\n';
        ByteBuffer b = ByteBuffer.wrap(place);
        while (b.hasRemaining()) {
            file.write(b, generation % 2 * PLACE + b.position());
        }
    }

    private void closeFile() {
        FileChannel c = file;
        file = null;
        close(c);
    }

    private static void close(AutoCloseable c) {
        try {
            if (c != null) {
                c.close();
            }
        } catch (Exception e) {
            log("session numbers not closed: " + e.getMessage());
        }
    }

    private static String crc(String s) {
        CRC32 c = new CRC32();
        c.update(s.getBytes(StandardCharsets.US_ASCII));
        return Long.toHexString(c.getValue());
    }

    private static void alarm(String m) {
        System.err.println("[MUNINN] ALARM: " + m);
    }

    private static void log(String m) {
        System.out.println("[MUNINN] " + m);
    }

    @Override
    public void close() {
        closeFile();
        close(lock);
        close(lockFile);
        lock = null;
        lockFile = null;
    }
}
