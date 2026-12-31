package yggdrasil.muninn;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.CRC32;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * The samples Muninn keeps on disk so that it can send them again. One process owns the directory:
 * <pre>
 *   lock           held while open
 *   meta.json      owner, where the next replay starts, confirmed numbers; replaced atomically
 *   segments/      append-only files: a magic line, then per record a length, a CRC-32 and the bytes
 * </pre>
 * A record is on disk ({@code fsync}) when {@link #append} returns. Nothing received from outside
 * deletes one: only {@link #enforce} does, by size and age, oldest segment first. A damaged record is
 * skipped and reported; its number is never used again because every process starts a new stream.
 * Not thread-safe: the session thread is the only caller.
 */
final class SampleStore implements AutoCloseable {

    /** Below this a segment could not hold a few records. */
    static final long MIN_BYTES = 65_536;

    private static final byte[] MAGIC = "MNSEG1\n".getBytes(StandardCharsets.US_ASCII);
    private static final int FRAME = 8;
    private static final int MAX_RECORD = 16 * 1024 * 1024;
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** The directory cannot be used by this process: another owner, another process, or unreadable. */
    static final class Refused extends IOException {
        Refused(String m) {
            super(m);
        }
    }

    private static final class Segment {
        final Path file;
        long bytes;
        long newestReadAt = Long.MIN_VALUE;
        int entries;

        Segment(Path file) {
            this.file = file;
        }
    }

    /** One stored record, held in memory for as long as it is on disk. */
    static final class Entry {
        final long ordinal;
        final String stream;
        final long seq;
        final long readAt;
        final String definitionSha256;
        final String device;
        /** Monotonic ms of the append; {@link Long#MIN_VALUE} for a record of an earlier process. */
        final long appendedAt;
        private final Segment segment;
        private final int offset;
        private final int length;
        boolean confirmed;
        /** Monotonic ms of the last send; {@link Long#MIN_VALUE} when this process has not sent it. */
        long sentAt = Long.MIN_VALUE;
        int sends;

        private Entry(long ordinal, SampleRecord r, long appendedAt, Segment segment, int offset, int length) {
            this.ordinal = ordinal;
            this.stream = r.stream();
            this.seq = r.seq();
            this.readAt = r.readAt();
            this.definitionSha256 = r.definitionSha256();
            this.device = r.device();
            this.appendedAt = appendedAt;
            this.segment = segment;
            this.offset = offset;
            this.length = length;
        }
    }

    private final Path dir;
    private final long maxBytes;
    private final long maxAgeMs;
    private final long segmentBytes;
    private final FileChannel lockFile;
    private final FileLock lock;
    private final ObjectNode owner;

    private final ArrayDeque<Segment> segments = new ArrayDeque<>();
    /** Entries in append order; the ordinal of element i is {@code entries.get(0).ordinal + i}. */
    private final List<Entry> entries = new ArrayList<>();
    private final Map<String, String> interned = new HashMap<>();
    /** Records held per stream. */
    private final Map<String, Integer> streams = new HashMap<>();
    private final Map<String, NumberRanges> confirmed = new LinkedHashMap<>();
    private long nextOrdinal;
    private long nextFile;
    private long totalBytes;
    private FileChannel out;

    private int bdSeq = -1;
    private String fromStream;
    private long fromSeq;
    private long fromOrdinal = -1;
    private boolean fromSaved = true;
    private boolean confirmedChanged;
    /** Places in the segments that could not be read back. */
    private int unreadable;

    /** @param owner null to look at the store of any owner without writing to it */
    private SampleStore(Path dir, long maxBytes, long maxAgeMs, FileChannel lockFile, FileLock lock,
            ObjectNode owner) {
        this.dir = dir;
        this.maxBytes = maxBytes;
        this.maxAgeMs = maxAgeMs;
        this.segmentBytes = Math.min(MAX_RECORD, maxBytes / 8);
        this.lockFile = lockFile;
        this.lock = lock;
        this.owner = owner;
    }

    static SampleStore open(Path dir, String group, String edge, String device, long maxBytes, long maxAgeMs)
            throws IOException {
        if (maxBytes < MIN_BYTES || maxAgeMs <= 0) {
            throw new Refused("the store needs at least " + MIN_BYTES + " bytes and an age above 0");
        }
        Files.createDirectories(dir.resolve("segments"));
        ObjectNode owner = MAPPER.createObjectNode().put("group", group).put("edge", edge).put("device", device);
        return open(dir, maxBytes, maxAgeMs, owner);
    }

    /**
     * What a stopped process left behind.
     *
     * @param unconfirmed numbers per stream that no confirmation covers
     * @param unreadable  damaged or incomplete places, which may have held records
     */
    record Check(int records, Map<String, NumberRanges> unconfirmed, int unreadable) {
        boolean clean() {
            return unconfirmed.isEmpty() && unreadable == 0;
        }
    }

    /** Reads the store of a stopped process and changes nothing in it. */
    static Check check(Path dir) throws IOException {
        if (!Files.isDirectory(dir.resolve("segments")) || !Files.exists(dir.resolve("lock"))) {
            throw new Refused("no store in " + dir);
        }
        try (SampleStore s = open(dir, Long.MAX_VALUE, Long.MAX_VALUE, null)) {
            Map<String, NumberRanges> open = new LinkedHashMap<>();
            for (Entry e : s.entries) {
                if (!e.confirmed) {
                    open.computeIfAbsent(e.stream, x -> new NumberRanges()).add(e.seq, e.seq);
                }
            }
            return new Check(s.entries.size(), open, s.unreadable);
        }
    }

    private static SampleStore open(Path dir, long maxBytes, long maxAgeMs, ObjectNode owner) throws IOException {
        FileChannel lockFile = FileChannel.open(dir.resolve("lock"), StandardOpenOption.CREATE,
                StandardOpenOption.WRITE);
        FileLock lock;
        try {
            lock = lockFile.tryLock();
        } catch (OverlappingFileLockException e) {
            lock = null;
        }
        if (lock == null) {
            lockFile.close();
            throw new Refused("the store " + dir + " is in use by another process");
        }
        SampleStore s = new SampleStore(dir, maxBytes, maxAgeMs, lockFile, lock, owner);
        try {
            s.load();
        } catch (IOException | RuntimeException e) {
            s.close();
            throw e;
        }
        return s;
    }

    private void load() throws IOException {
        Path meta = dir.resolve("meta.json");
        List<Path> files = new ArrayList<>();
        try (DirectoryStream<Path> d = Files.newDirectoryStream(dir.resolve("segments"), "*.seg")) {
            d.forEach(files::add);
        }
        files.sort(null);
        JsonNode m = null;
        boolean intact = true;
        if (Files.exists(meta)) {
            try {
                m = MAPPER.readTree(Files.readAllBytes(meta));
            } catch (IOException e) {
                throw new Refused("unreadable " + meta + ": " + e.getMessage());
            }
            if (m == null || m.path("version").asInt() != 1) {
                throw new Refused(meta + " is not a version 1 store");
            }
            if (owner != null && !owner.equals(m.get("owner"))) {
                throw new Refused("the store " + dir + " belongs to " + m.get("owner") + ", not " + owner);
            }
            JsonNode sum = ((ObjectNode) m).remove("crc32");
            intact = sum != null && sum.isInt() && sum.intValue() == crc(MAPPER.writeValueAsBytes(m));
        } else if (!files.isEmpty()) {
            throw new Refused("the store " + dir + " has samples but no meta.json, so its owner is unknown");
        }
        for (Path f : files) {
            read(f);
        }
        if (!intact) {
            // A wrong confirmed range would hide a sample that never arrived, so nothing in it is believed.
            log(meta + " is damaged: every stored sample is owed again");
            if (!entries.isEmpty()) {
                fromOrdinal = 0;
                fromStream = entries.get(0).stream;
                fromSeq = entries.get(0).seq;
            }
        } else if (m != null) {
            bdSeq = m.path("bdSeq").asInt(-1);
            JsonNode from = m.path("replayFrom");
            if (from.isObject()) {
                fromStream = from.path("stream").asText();
                fromSeq = from.path("seq").asLong();
                fromOrdinal = ordinalOf(fromStream, fromSeq);
            }
            m.path("confirmed").fields().forEachRemaining(x -> {
                NumberRanges r = new NumberRanges();
                x.getValue().forEach(p -> r.add(p.get(0).asLong(), p.get(1).asLong()));
                confirmed.put(x.getKey(), r);
            });
            for (Entry e : entries) {
                NumberRanges r = confirmed.get(e.stream);
                e.confirmed = r != null && r.contains(e.seq);
            }
        }
        if (owner == null) {
            return;
        }
        try {
            writeMeta();
        } catch (IOException e) {
            if (m == null) {
                throw e;   // samples without a named owner could never be opened again
            }
            log("state not saved, going on with what was read: " + e.getMessage());   // a full disk must not stop live data
        }
    }

    private void read(Path file) throws IOException {
        Segment s = new Segment(file);
        readRecords(file, s);
        if (s.entries == 0) {
            // Nothing readable: it still ages out like the others instead of vanishing at once.
            s.newestReadAt = Files.getLastModifiedTime(file).toMillis();
        }
    }

    private void readRecords(Path file, Segment s) throws IOException {
        String name = file.getFileName().toString();
        try {
            nextFile = Math.max(nextFile, Long.parseLong(name.substring(0, name.length() - 4)) + 1);
        } catch (NumberFormatException e) {
            throw new Refused("unexpected file " + file);
        }
        ByteBuffer b = ByteBuffer.wrap(Files.readAllBytes(file));
        s.bytes = b.limit();
        segments.add(s);
        totalBytes += s.bytes;
        if (b.limit() < MAGIC.length || !java.util.Arrays.equals(MAGIC, 0, MAGIC.length, b.array(), 0, MAGIC.length)) {
            log("segment " + name + " has no header; none of it is readable");
            unreadable++;
            return;
        }
        b.position(MAGIC.length);
        while (b.remaining() > 0) {
            int at = b.position();
            int length = b.remaining() >= FRAME ? b.getInt() : -1;
            if (length <= 0 || length > MAX_RECORD || length > b.remaining() - 4) {
                log("segment " + name + ": dropped an incomplete record at byte " + at + " and the "
                        + (b.limit() - at) + " bytes from there");
                unreadable++;
                return;
            }
            int crc = b.getInt();
            byte[] record = new byte[length];
            b.get(record);
            if (crc(record) != crc) {
                log("segment " + name + ": skipped a damaged record at byte " + at);
                unreadable++;
                continue;
            }
            index(SampleRecord.fromBytes(record), Long.MIN_VALUE, s, at + FRAME, length);
        }
    }

    private Entry index(SampleRecord r, long appendedAt, Segment s, int offset, int length) {
        SampleRecord small = new SampleRecord(intern(r.stream()), r.seq(), r.readAt(), intern(r.definitionSha256()),
                intern(r.device()), List.of(), r.kind());
        Entry e = new Entry(nextOrdinal++, small, appendedAt, s, offset, length);
        entries.add(e);
        streams.merge(e.stream, 1, Integer::sum);
        s.entries++;
        s.newestReadAt = Math.max(s.newestReadAt, r.readAt());
        return e;
    }

    private String intern(String s) {
        return interned.computeIfAbsent(s, x -> x);
    }

    /** Appends and syncs one record. After a failure the segment holds no part of it. */
    Entry append(SampleRecord r, long nowMono) throws IOException {
        byte[] record = r.toBytes();
        if (record.length > MAX_RECORD) {
            throw new IOException("a record of " + record.length + " bytes");
        }
        Segment s = segments.peekLast();
        if (out == null || s.bytes >= segmentBytes) {
            roll();
            s = segments.peekLast();
        }
        ByteBuffer b = ByteBuffer.allocate(FRAME + record.length).putInt(record.length).putInt(crc(record))
                .put(record).flip();
        long at = s.bytes;
        try {
            long pos = at;
            while (b.hasRemaining()) {
                pos += out.write(b, pos);
            }
            out.force(false);
        } catch (IOException e) {
            try {
                out.truncate(at);
            } catch (IOException stuck) {
                closeSegment();   // the next append starts a new file; loading drops the torn end of this one
            }
            throw e;
        }
        s.bytes += FRAME + record.length;
        totalBytes += FRAME + record.length;
        return index(r, nowMono, s, (int) at + FRAME, record.length);
    }

    private void roll() throws IOException {
        closeSegment();
        Path f = dir.resolve("segments").resolve(String.format("%016d.seg", nextFile));
        FileChannel c = FileChannel.open(f, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        try {
            c.write(ByteBuffer.wrap(MAGIC));
            c.force(true);
        } catch (IOException e) {
            c.close();
            Files.deleteIfExists(f);
            throw e;
        }
        syncDirectory(dir.resolve("segments"));
        nextFile++;
        out = c;
        Segment s = new Segment(f);
        s.bytes = MAGIC.length;
        totalBytes += s.bytes;
        segments.add(s);
    }

    private void closeSegment() throws IOException {
        if (out != null) {
            FileChannel c = out;
            out = null;
            c.close();
        }
    }

    /** The bytes on disk are not the record any more; reading again cannot help. */
    static final class Damaged extends IOException {
        Damaged(String m) {
            super(m);
        }
    }

    /** @throws Damaged when the record is lost; any other IOException may pass */
    SampleRecord read(Entry e) throws IOException {
        ByteBuffer b = ByteBuffer.allocate(e.length);
        ByteBuffer head = ByteBuffer.allocate(FRAME);
        try (FileChannel c = FileChannel.open(e.segment.file, StandardOpenOption.READ)) {
            fill(c, head, e.offset - FRAME);
            fill(c, b, e.offset);
        }
        if (head.getInt(0) != e.length || head.getInt(4) != crc(b.array())) {
            throw new Damaged("record " + e.stream + "/" + e.seq + " is damaged");
        }
        return SampleRecord.fromBytes(b.array());
    }

    private static void fill(FileChannel c, ByteBuffer b, long at) throws IOException {
        while (b.hasRemaining()) {
            if (c.read(b, at + b.position()) < 0) {
                throw new IOException("the segment is shorter than its index");
            }
        }
    }

    /** Drops the oldest segments while the store is over its size or age; the open one stays. */
    void enforce(long now) {
        Map<String, NumberRanges> dropped = new LinkedHashMap<>();
        int before = segments.size();
        while (segments.size() > (out == null ? 0 : 1)) {
            Segment s = segments.peekFirst();
            boolean old = s.newestReadAt < now - maxAgeMs;
            if (!old && totalBytes <= maxBytes) {
                break;
            }
            try {
                Files.deleteIfExists(s.file);
            } catch (IOException e) {
                log("cannot delete " + s.file + ": " + e.getMessage());
                break;
            }
            segments.removeFirst();
            totalBytes -= s.bytes;
            List<Entry> gone = entries.subList(0, s.entries);
            for (Entry e : gone) {
                streams.computeIfPresent(e.stream, (k, n) -> n == 1 ? null : n - 1);
                if (!e.confirmed) {
                    dropped.computeIfAbsent(e.stream, x -> new NumberRanges()).add(e.seq, e.seq);
                }
            }
            gone.clear();
        }
        dropped.forEach((stream, r) -> log("retention dropped unconfirmed samples of " + stream + ": " + r));
        if (segments.size() < before) {
            confirmed.keySet().retainAll(streams.keySet());
        }
    }

    boolean holds(Entry e) {
        return !entries.isEmpty() && e.ordinal >= entries.get(0).ordinal;
    }

    List<Entry> entries() {
        return entries;
    }

    long nextOrdinal() {
        return nextOrdinal;
    }

    long bytes() {
        return totalBytes;
    }

    /** The entries from {@code ordinal} on. */
    List<Entry> from(long ordinal) {
        if (entries.isEmpty()) {
            return List.of();
        }
        long i = Math.max(0, ordinal - entries.get(0).ordinal);
        return i >= entries.size() ? List.of() : entries.subList((int) i, entries.size());
    }

    /** Marks numbers as stored; {@code true} when at least one was new. */
    boolean confirm(String stream, List<long[]> ranges) {
        NumberRanges all = confirmed.computeIfAbsent(stream, x -> new NumberRanges());
        boolean news = false;
        for (long[] r : ranges) {
            news |= all.add(r[0], r[1]);
        }
        if (news) {
            confirmedChanged = true;
            for (Entry e : entries) {
                if (!e.confirmed && e.stream.equals(stream) && all.contains(e.seq)) {
                    e.confirmed = true;
                }
            }
        }
        return news;
    }

    boolean knows(String stream) {
        return streams.containsKey(stream);
    }

    /** Writes newly confirmed numbers; losing them only costs a repeated send after a restart. */
    void saveConfirmed() throws IOException {
        if (confirmedChanged) {
            writeMeta();
            confirmedChanged = false;
        }
    }

    /** The last {@code bdSeq} an earlier version kept here, or -1; {@link SessionNumbers} goes on from it. */
    int lastBdSeq() {
        return bdSeq;
    }

    /** Where the next replay starts, or -1 when nothing is owed. */
    long replayFrom() {
        return fromOrdinal;
    }

    /** False while the last start that was set is not on the disk. */
    boolean replayFromSaved() {
        return fromSaved;
    }

    /** Sets the start of the next replay; the names are used when no record is there yet. */
    void replayFrom(long ordinal, String nextStream, long nextSeq) throws IOException {
        if (fromOrdinal == ordinal && fromSaved) {
            return;
        }
        fromSaved = false;
        List<Entry> l = from(ordinal);
        fromOrdinal = ordinal;
        fromStream = l.isEmpty() ? nextStream : l.get(0).stream;
        fromSeq = l.isEmpty() ? nextSeq : l.get(0).seq;
        writeMeta();
    }

    /** Nothing is owed any more. After a failure the start stays where it was. */
    void clearReplayFrom() throws IOException {
        long ordinal = fromOrdinal;
        String stream = fromStream;
        fromOrdinal = -1;
        fromStream = null;
        try {
            writeMeta();
        } catch (IOException e) {
            fromOrdinal = ordinal;
            fromStream = stream;
            throw e;
        }
    }

    /** The first record of the stream from {@code seq} on; when the stream left nothing, the oldest record. */
    private long ordinalOf(String stream, long seq) {
        long afterStream = -1;
        for (Entry e : entries) {
            if (e.stream.equals(stream)) {
                if (e.seq >= seq) {
                    return e.ordinal;
                }
                afterStream = e.ordinal + 1;
            }
        }
        return afterStream >= 0 ? afterStream : 0;
    }

    private void writeMeta() throws IOException {
        ObjectNode m = MAPPER.createObjectNode().put("version", 1);
        m.set("owner", owner);
        m.put("bdSeq", bdSeq);
        if (fromStream != null) {
            m.putObject("replayFrom").put("stream", fromStream).put("seq", fromSeq);
        }
        ObjectNode c = m.putObject("confirmed");
        confirmed.forEach((stream, r) -> {
            ArrayNode a = c.putArray(stream);
            r.toList().forEach(x -> a.addArray().add(x[0]).add(x[1]));
        });
        m.put("crc32", crc(MAPPER.writeValueAsBytes(m)));
        Path tmp = dir.resolve("meta.json.tmp");
        try (FileChannel f = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer b = ByteBuffer.wrap(MAPPER.writeValueAsBytes(m));
            while (b.hasRemaining()) {
                f.write(b);
            }
            f.force(true);
        }
        Files.move(tmp, dir.resolve("meta.json"), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        syncDirectory(dir);
        fromSaved = true;
    }

    /** Makes a new or renamed file survive a power cut where the platform allows it; Windows does not. */
    static void syncDirectory(Path d) {
        try {
            forceDirectory(d);
        } catch (IOException ignored) {
            // the file itself is on disk
        }
    }

    /** As {@link #syncDirectory}, but only a directory that may not be opened is no error: Windows refuses all of them. */
    static void forceDirectory(Path d) throws IOException {
        FileChannel c;
        try {
            c = FileChannel.open(d, StandardOpenOption.READ);
        } catch (AccessDeniedException e) {
            return;
        }
        try (c) {
            c.force(true);
        }
    }

    private static int crc(byte[] b) {
        CRC32 c = new CRC32();
        c.update(b);
        return (int) c.getValue();
    }

    private static void log(String m) {
        System.out.println("[MUNINN] store: " + m);
    }

    @Override
    public void close() throws IOException {
        try {
            closeSegment();
        } finally {
            lock.release();
            lockFile.close();
        }
    }
}
