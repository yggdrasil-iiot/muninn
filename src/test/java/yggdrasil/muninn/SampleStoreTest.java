package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Date;
import java.util.List;

import org.eclipse.milo.opcua.stack.core.types.builtin.DateTime;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.Unsigned;
import org.eclipse.tahu.message.SparkplugBPayloadDecoder;
import org.eclipse.tahu.message.SparkplugBPayloadEncoder;
import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The record encoding, the store's files, and what survives damage, restarts and retention. */
class SampleStoreTest {

    static final String S = "0f8fad5b-d9cb-469f-a165-70867728950e";
    static final String SHA = "ab".repeat(32);

    @TempDir
    Path dir;

    static SampleRecord record(String stream, long seq, long readAt) {
        return new SampleRecord(stream, seq, readAt, SHA, "d", List.of(
                new SampledMember("Rpm", MetricDataType.Double, 1.5 * seq, 0L, readAt, readAt)));
    }

    private SampleStore open(long maxBytes, long maxAgeMs) throws IOException {
        return SampleStore.open(dir, "g", "e", "d", maxBytes, maxAgeMs);
    }

    private SampleStore open() throws IOException {
        return open(1_000_000, 1_000_000_000L);
    }

    private List<Path> segments() throws IOException {
        try (var l = Files.list(dir.resolve("segments"))) {
            return l.sorted().toList();
        }
    }

    private static List<Long> numbers(SampleStore s) {
        return s.entries().stream().map(e -> e.seq).toList();
    }

    @Test
    void everyValueTypeAndMissingReadingSurvivesTheRecord() throws Exception {
        Date date = new Date(1_700_000_000_123L);
        List<SampledMember> all = List.of(
                new SampledMember("b", MetricDataType.Boolean, true, 0L, 1L, 2L),
                new SampledMember("i", MetricDataType.Int32, -7, 0L, 1L, null),
                SampleRecord.wire(new SampledMember("u", MetricDataType.UInt32, Unsigned.uint(4_000_000_000L), 0L, null, 2L)),
                new SampledMember("l", MetricDataType.Int64, Long.MIN_VALUE, 0L, 1L, 2L),
                new SampledMember("f", MetricDataType.Float, Float.NaN, 0L, 1L, 2L),
                new SampledMember("d", MetricDataType.Double, -0.0, 0x80000000L, 1L, 2L),
                new SampledMember("s", MetricDataType.String, "\uAC12 \u0000", 0L, 1L, 2L),
                SampleRecord.wire(new SampledMember("t", MetricDataType.DateTime, new DateTime(date), 0L, 1L, 2L)),
                SampledMember.missing("m", MetricDataType.Double, SampledMember.READ_TIMEOUT, null, null, null));
        SampleRecord r = new SampleRecord(S, SampleRecord.MAX_SEQ, 5, SHA, "site:d", all);
        SampleRecord back = SampleRecord.fromBytes(r.toBytes());
        assertEquals(r, back);

        // W11: the stored copy encodes to the same metrics; a replay adds only the flag and the hash.
        SparkplugBPayload live = wire(r, false);
        SparkplugBPayload replay = wire(back, true);
        for (int k = 0; k < all.size(); k++) {
            Metric a = live.getMetrics().get(k);
            Metric b = replay.getMetrics().get(k);
            assertEquals(a.getValue(), b.getValue(), a.getName());
            assertEquals(a.getTimestamp(), b.getTimestamp());
            assertEquals(a.getDataType(), b.getDataType());
            assertFalse(Boolean.TRUE.equals(a.isHistorical()));
            assertTrue(b.isHistorical());
            assertEquals(S, a.getProperties().getPropertyValue("sample_stream").getValue());
            assertEquals(SampleRecord.MAX_SEQ, a.getProperties().getPropertyValue("sample_seq").getValue());
            assertEquals(SHA, b.getProperties().getPropertyValue("definition_sha256").getValue());
            for (String p : a.getProperties().getNames()) {
                assertEquals(a.getProperties().getPropertyValue(p).getValue(),
                        b.getProperties().getPropertyValue(p).getValue(), p);
            }
            assertEquals(a.getProperties().getNames().size() + 1, b.getProperties().getNames().size());
        }
        assertEquals(date, live.getMetrics().get(7).getValue());
        assertEquals(4_000_000_000L, live.getMetrics().get(2).getValue());
    }

    private static SparkplugBPayload wire(SampleRecord r, boolean replay) throws Exception {
        return new SparkplugBPayloadDecoder().buildFromByteArray(
                new SparkplugBPayloadEncoder().getBytes(SparkplugCodec.buildNumberedDdata(r, 3, replay), false), null);
    }

    @Test
    void aDamagedMetaFileIsNotBelieved() throws Exception {
        try (SampleStore s = open()) {
            for (int i = 0; i < 5; i++) {
                s.append(record(S, i, 100 + i), i);
            }
            s.confirm(S, List.of(new long[] {0, 1}));
            s.saveConfirmed();
        }
        Path meta = dir.resolve("meta.json");
        String text = Files.readString(meta);
        assertTrue(text.contains("[0,1]"), text);
        Files.writeString(meta, text.replace("[0,1]", "[0,4]"));
        try (SampleStore s = open()) {
            assertTrue(s.entries().stream().noneMatch(e -> e.confirmed));
            assertEquals(0, s.replayFrom());
        }
        try (SampleStore s = open()) {
            assertEquals(0, s.replayFrom(), "written whole again");
        }
    }

    @Test
    void aStateThatCannotBeSavedAtTheStartDoesNotStopTheStore() throws Exception {
        try (SampleStore s = open()) {
            s.append(record(S, 0, 100), 0);
        }
        Files.createDirectory(dir.resolve("meta.json.tmp"));   // stands in for a full disk
        try (SampleStore s = open()) {
            assertEquals(List.of(0L), numbers(s));
        }
    }

    @Test
    void recordsMetaAndConfirmationsSurviveARestart() throws Exception {
        try (SampleStore s = open()) {
            for (int i = 0; i < 5; i++) {
                s.append(record(S, i, 100 + i), i);
            }
            assertEquals(0, s.nextBdSeq());
            assertEquals(1, s.nextBdSeq());
            s.replayFrom(3, S, 5);
            assertEquals(3, s.replayFrom());
            assertTrue(s.confirm(S, List.of(new long[] {0, 1})));
            assertFalse(s.confirm(S, List.of(new long[] {1, 1})), "nothing new");
            s.saveConfirmed();
        }
        try (SampleStore s = open()) {
            assertEquals(List.of(0L, 1L, 2L, 3L, 4L), numbers(s));
            assertEquals(record(S, 4, 104), s.read(s.entries().get(4)));
            assertEquals(3, s.replayFrom());
            assertEquals(List.of(true, true, false, false, false), s.entries().stream().map(e -> e.confirmed).toList());
            assertEquals(2, s.nextBdSeq());
            s.clearReplayFrom();
        }
        try (SampleStore s = open()) {
            assertEquals(-1, s.replayFrom());
        }
    }

    @Test
    void theCheckNamesWhatIsNotConfirmedAndChangesNothing() throws Exception {
        assertThrows(SampleStore.Refused.class, () -> SampleStore.check(dir));
        try (SampleStore s = open()) {
            for (int i = 0; i < 4; i++) {
                s.append(record(S, i, i), i);
            }
            s.confirm(S, List.of(new long[] {0, 1}));
            s.saveConfirmed();
            assertThrows(SampleStore.Refused.class, () -> SampleStore.check(dir));
        }
        byte[] meta = Files.readAllBytes(dir.resolve("meta.json"));
        SampleStore.Check c = SampleStore.check(dir);
        assertFalse(c.clean());
        assertEquals("{" + S + "=2-3}", c.unconfirmed().toString());
        assertArrayEquals(meta, Files.readAllBytes(dir.resolve("meta.json")));
        try (SampleStore s = open()) {
            s.confirm(S, List.of(new long[] {2, 3}));
            s.saveConfirmed();
        }
        assertTrue(SampleStore.check(dir).clean());
        Files.write(segments().get(0), new byte[] {1, 2, 3}, StandardOpenOption.APPEND);
        assertFalse(SampleStore.check(dir).clean(), "an incomplete place may have held a record");
    }

    @Test
    void bdSeqWrapsAfter255() throws Exception {
        try (SampleStore s = open()) {
            for (int i = 0; i < 256; i++) {
                assertEquals(i, s.nextBdSeq());
            }
            assertEquals(0, s.nextBdSeq());
        }
    }

    @Test
    void aTornEndAndADamagedMiddleCostOnlyThemselves() throws Exception {
        try (SampleStore s = open()) {
            for (int i = 0; i < 4; i++) {
                s.append(record(S, i, i), i);
            }
        }
        Path seg = segments().get(0);
        byte[] b = Files.readAllBytes(seg);
        int one = (b.length - 7) / 4;
        b[7 + one + 8 + one / 2] ^= 1;                              // inside record 1
        Files.write(seg, java.util.Arrays.copyOf(b, b.length - 3)); // record 3 loses its end
        try (SampleStore s = open()) {
            assertEquals(List.of(0L, 2L), numbers(s));
            s.append(record("5f8fad5b-d9cb-469f-a165-70867728950e", 0, 9), 0);
        }
        assertEquals(2, segments().size(), "a damaged file is never appended to");
        try (SampleStore s = open()) {
            assertEquals(List.of(0L, 2L, 0L), numbers(s));
            assertEquals(record(S, 2, 2), s.read(s.entries().get(1)));
        }
    }

    @Test
    void aRecordDamagedWhileOpenIsNotSent() throws Exception {
        try (SampleStore s = open()) {
            SampleStore.Entry e = s.append(record(S, 0, 0), 0);
            byte[] b = Files.readAllBytes(segments().get(0));
            b[b.length - 1] ^= 1;
            Files.write(segments().get(0), b, StandardOpenOption.WRITE);
            assertThrows(IOException.class, () -> s.read(e));
        }
    }

    @Test
    void sizeAndAgeDropTheOldestSegmentsOnly() throws Exception {
        long last = 0;
        try (SampleStore s = open(SampleStore.MIN_BYTES, 1_000_000_000L)) {
            for (int i = 0; i < 2_000; i++) {
                s.append(record(S, i, i), i);
                s.enforce(i);
                last = i;
            }
            assertTrue(s.bytes() <= SampleStore.MIN_BYTES + SampleStore.MIN_BYTES / 8 + 1_000, "bytes " + s.bytes());
            List<Long> n = numbers(s);
            assertTrue(n.get(0) > 0 && n.get(n.size() - 1) == last);
            assertEquals(last - n.get(0) + 1, n.size(), "no hole in what is left");
            assertEquals(record(S, n.get(0), n.get(0)), s.read(s.entries().get(0)));
            long onDisk = 0;
            for (Path p : segments()) {
                onDisk += Files.size(p);
            }
            assertEquals(onDisk, s.bytes());
        }
        try (SampleStore s = open(SampleStore.MIN_BYTES, 10)) {
            s.enforce(1_000_000);
            assertEquals(List.of(), numbers(s));
            assertEquals(List.of(), segments());
            s.append(record(S, 7, 1_000_000), 0);
            assertEquals(List.of(7L), numbers(s));
        }
    }

    @Test
    void aStoreHasOneOwnerAndOneProcess() throws Exception {
        try (SampleStore s = open()) {
            assertThrows(SampleStore.Refused.class, this::open, "in use");
        }
        assertThrows(SampleStore.Refused.class, () -> SampleStore.open(dir, "g", "other", "d", 1_000_000, 1_000));
        assertThrows(SampleStore.Refused.class, () -> SampleStore.open(dir, "g", "e", "d", 10, 1_000));
        Files.writeString(dir.resolve("meta.json"), "{");
        assertThrows(IOException.class, this::open);
        try (SampleStore ok = SampleStore.open(dir.resolve("new"), "g", "e", "d", 1_000_000, 1_000)) {
            assertEquals(0, ok.bytes());
        }
    }

    @Test
    void rangesMergeAndKnowWhatIsNew() {
        NumberRanges r = new NumberRanges();
        assertTrue(r.add(5, 7));
        assertTrue(r.add(1, 2));
        assertTrue(r.add(9, 9));
        assertEquals("1-2,5-7,9", r.toString());
        assertTrue(r.add(8, 8));
        assertFalse(r.add(6, 9));
        assertEquals("1-2,5-9", r.toString());
        assertTrue(r.add(0, 20));
        assertArrayEquals(new long[] {0, 20}, r.toList().get(0));
        assertFalse(r.contains(21));
        assertTrue(r.contains(20));
    }

    @Test
    void onlyAnExactConfirmationIsRead() throws Exception {
        String ok = "{\"version\":1,\"sample_stream\":\"" + S + "\",\"stored\":[[0,4],[6,6]],\"unborn_publish_ts\":9}";
        StoreConfirmation c = StoreConfirmation.parse(ok.getBytes());
        assertEquals(6, c.stored().get(1)[1]);
        assertEquals(9L, c.unbornPublishTs());
        for (String bad : List.of("", "[]", "x", ok.replace("\"version\":1", "\"version\":2"), ok.replace("[0,4]", "[4,0]"),
                ok.replace("[6,6]", "[5,6]"), ok.replace("[6,6]", "[2,3]"), ok.replace("[0,4]", "[-1,4]"),
                ok.replace("[0,4]", "[0,4.5]"), ok.replace("6,6", "6,9007199254740992"), ok.replace("[0,4]", "[0]"),
                ok.replace("sample_stream", "stream"), ok.replace(":9}", ":\"9\"}"))) {
            assertThrows(IOException.class, () -> StoreConfirmation.parse(bad.getBytes()), bad);
        }
    }
}
