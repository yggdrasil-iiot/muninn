package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.zip.CRC32;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** What the numbers of a session look like after restarts, damage and a disk that fails (q-wire-session, SB1 to SB3, SB9). */
class SessionNumbersTest {

    @TempDir
    Path tmp;

    private Path dir() {
        return tmp.resolve("session");
    }

    private Path file() {
        return dir().resolve("numbers");
    }

    private SessionNumbers open() throws Exception {
        return SessionNumbers.open(dir(), "g", "e", true, -1, disk);
    }

    private final FailingDisk disk = new FailingDisk();

    private static final class FailingDisk implements SessionNumbers.Disk {
        int writes;
        boolean late;
        int unreadable = -1;
        /** This many reads fail, at either place. */
        int reads;

        /** The next {@code n} writes fail, {@code late} ones after their bytes reached the file. */
        void fail(int n, boolean late) {
            writes = n;
            this.late = late;
        }

        @Override
        public void reading(int place) throws IOException {
            if (place == unreadable || reads-- > 0) {
                throw new IOException("made to fail");
            }
        }

        @Override
        public void writing() throws IOException {
            if (!late && writes > 0) {
                writes--;
                throw new IOException("made to fail");
            }
        }

        @Override
        public void written() throws IOException {
            if (late && writes > 0) {
                writes--;
                throw new IOException("made to fail late");
            }
        }
    }

    @Test
    void aNewStoreStartsAtOneAndARestartSkipsOne() throws Exception {
        String stream;
        try (SessionNumbers n = open()) {
            assertEquals(0, n.nextBdSeq());
            SessionNumbers.BirthNumber b = n.nextBirth();
            stream = b.stream();
            assertEquals(1, b.seq());
            assertEquals(java.util.UUID.fromString(stream).toString(), stream, "lowercase with hyphens");
            assertEquals(2, n.nextBirth().seq());
        }
        try (SessionNumbers n = open()) {
            assertEquals(1, n.nextBdSeq());
            assertEquals(new SessionNumbers.BirthNumber(stream, 4), n.nextBirth());
        }
    }

    @Test
    void bdSeqWrapsAfter255AndGoesOnFromAnOlderSampleStore() throws Exception {
        try (SessionNumbers n = SessionNumbers.open(dir(), "g", "e", true, 254)) {
            assertEquals(255, n.nextBdSeq());
            assertEquals(0, n.nextBdSeq());
        }
        try (SessionNumbers n = SessionNumbers.open(dir(), "g", "e", true, 254)) {
            assertEquals(1, n.nextBdSeq(), "what the directory holds comes first");
        }
    }

    /** The first start after an update: the sample store of the older version holds the last bdSeq. */
    @Test
    void anOlderSampleStoreHandsItsBdSeqOver() throws Exception {
        Path samples = tmp.resolve("samples");
        SampleStore.open(samples, "g", "e", "d", 1_000_000, 1_000_000_000L).close();
        Path meta = samples.resolve("meta.json");
        ObjectMapper json = new ObjectMapper();
        ObjectNode m = (ObjectNode) json.readTree(Files.readAllBytes(meta));
        m.remove("crc32");
        CRC32 crc = new CRC32();
        crc.update(json.writeValueAsBytes(m.put("bdSeq", 41)));
        Files.write(meta, json.writeValueAsBytes(m.put("crc32", (int) crc.getValue())));
        for (int expected : new int[] {42, 43}) {
            try (SampleStore s = SampleStore.open(samples, "g", "e", "d", 1_000_000, 1_000_000_000L);
                    SessionNumbers n = new MuninnMain.Numbers(null, true).open("g", "e", samples, s)) {
                assertEquals(expected, n.nextBdSeq());
            }
        }
    }

    @Test
    void withoutBirthNumbersOnlyBdSeqIsKept() throws Exception {
        try (SessionNumbers n = SessionNumbers.open(dir(), "g", "e", false, -1)) {
            assertEquals(0, n.nextBdSeq());
            assertNull(n.nextBirth());
        }
        try (SessionNumbers n = open()) {
            assertEquals(1, n.nextBdSeq());
        }
    }

    @Test
    void aDeletedStoreOrAnotherEdgeNodeStartsANewStream() throws Exception {
        String first;
        try (SessionNumbers n = open()) {
            first = n.nextBirth().stream();
        }
        String other;
        try (SessionNumbers n = SessionNumbers.open(dir(), "g", "e2", true, -1)) {
            SessionNumbers.BirthNumber b = n.nextBirth();
            other = b.stream();
            assertNotEquals(first, other);
            assertEquals(1, b.seq());
        }
        Files.delete(file());
        try (SessionNumbers n = SessionNumbers.open(dir(), "g", "e2", true, -1)) {
            assertNotEquals(other, n.nextBirth().stream());
        }
    }

    @Test
    void oneProcessOwnsTheDirectory() throws Exception {
        try (SessionNumbers n = open()) {
            assertThrows(SampleStore.Refused.class, this::open);
            assertEquals(1, n.nextBirth().seq(), "the owner is not disturbed");
        }
        open().close();
    }

    /** Whatever a cut leaves of the last write, no number that was given out comes back. */
    @Test
    void aTornLastWriteNeverRepeatsANumber() throws Exception {
        Random r = new Random(1);
        Set<SessionNumbers.BirthNumber> used = new HashSet<>();
        for (int round = 0; round < 300; round++) {
            byte[] before;
            byte[] after;
            try (SessionNumbers n = open()) {
                for (int i = r.nextInt(4); i > 0; i--) {
                    n.nextBdSeq();
                }
                if (r.nextBoolean()) {
                    assertEquals(true, used.add(n.nextBirth()));
                }
                before = Files.readAllBytes(file());
                SessionNumbers.BirthNumber last = n.nextBirth();
                after = Files.readAllBytes(file());
                assertEquals(true, used.add(last), "repeated " + last + " in round " + round);
            }
            // A mix of old and new bytes, as when the disk had written only some of them.
            byte[] torn = after.clone();
            for (int i = 0; i < Math.min(before.length, torn.length); i++) {
                if (before[i] != after[i] && r.nextInt(3) == 0) {
                    torn[i] = before[i];
                }
            }
            Files.write(file(), torn);
        }
    }

    @Test
    void damageInBothPlacesStartsANewStream() throws Exception {
        String first;
        try (SessionNumbers n = open()) {
            first = n.nextBirth().stream();
        }
        byte[] b = Files.readAllBytes(file());
        b[20] ^= 1;
        b[4096 + 20] ^= 1;
        Files.write(file(), b);
        try (SessionNumbers n = open()) {
            assertNotEquals(first, n.nextBirth().stream());
        }
    }

    /** The disk fails, comes back, and the process restarts: no number twice, and never back to the old stream meanwhile. */
    @Test
    void aFailingDiskMovesTheBirthsToANewStreamThatIsSavedLater() throws Exception {
        String first;
        try (SessionNumbers n = open()) {
            first = n.nextBirth().stream();
        }
        // A directory in place of the file: the numbers can be neither read nor written.
        Path aside = tmp.resolve("aside");
        Files.move(file(), aside);
        Files.createDirectory(file());
        SessionNumbers.BirthNumber last;
        try (SessionNumbers n = open()) {
            assertEquals(0, n.nextBdSeq());
            SessionNumbers.BirthNumber b = n.nextBirth();
            assertNotEquals(first, b.stream());
            assertEquals(1, b.seq());
            assertEquals(new SessionNumbers.BirthNumber(b.stream(), 2), n.nextBirth());
            Files.delete(file());
            Files.move(aside, file());
            last = n.nextBirth();
            assertEquals(new SessionNumbers.BirthNumber(b.stream(), 3), last);
        }
        try (SessionNumbers n = open()) {
            assertEquals(new SessionNumbers.BirthNumber(last.stream(), 5), n.nextBirth());
        }
    }

    @Test
    void aWriteThatFailsWhileRunningLeavesTheOldStreamAtOnce() throws Exception {
        try (SessionNumbers n = open()) {
            SessionNumbers.BirthNumber a = n.nextBirth();
            disk.fail(2, false);
            SessionNumbers.BirthNumber b = n.nextBirth();
            assertNotEquals(a.stream(), b.stream());
            assertEquals(1, b.seq());
            assertEquals(new SessionNumbers.BirthNumber(b.stream(), 2), n.nextBirth());
            assertEquals(new SessionNumbers.BirthNumber(b.stream(), 3), n.nextBirth(), "saved again, same stream");
            assertEquals(new SessionNumbers.BirthNumber(b.stream(), 4), n.nextBirth());
        }
    }

    /** Whatever mix of failures and restarts: before the bytes reach the file, after them, at any of the writes. */
    @Test
    void noNumberComesBackWhateverWritesFail() throws Exception {
        Random r = new Random(2);
        for (int history = 0; history < 100; history++) {
            Set<SessionNumbers.BirthNumber> used = new HashSet<>();
            for (int process = 0; process < 6; process++) {
                disk.fail(Math.max(0, r.nextInt(6) - 3), false);
                try (SessionNumbers n = SessionNumbers.open(dir(), "g", "e", true, -1, disk)) {
                    for (int i = r.nextInt(8); i > 0; i--) {
                        if (r.nextInt(2) == 0) {
                            disk.fail(r.nextInt(3), r.nextBoolean());
                        }
                        if (r.nextInt(3) == 0) {
                            n.nextBdSeq();
                        } else {
                            SessionNumbers.BirthNumber b = n.nextBirth();
                            assertEquals(true, used.add(b), "repeated " + b + " in history " + history);
                        }
                    }
                }
            }
            Files.deleteIfExists(file());
        }
    }

    /** The first write of a process already fails: the stream it found is on disk and belongs to the next process. */
    @Test
    void aStoreThatCanBeReadButNotWrittenIsLeftAtOnce() throws Exception {
        SessionNumbers.BirthNumber first;
        try (SessionNumbers n = open()) {
            first = n.nextBirth();
        }
        disk.fail(5, false);
        try (SessionNumbers n = open()) {
            SessionNumbers.BirthNumber b = n.nextBirth();
            assertNotEquals(first.stream(), b.stream());
            assertEquals(new SessionNumbers.BirthNumber(b.stream(), 2), n.nextBirth());
        }
        disk.fail(0, false);
        try (SessionNumbers n = open()) {
            assertEquals(new SessionNumbers.BirthNumber(first.stream(), 3), n.nextBirth());
        }
    }

    /** A write that may have reached the disk is repeated at its own place: the good one is the only one to rely on. */
    @Test
    void aFailedWriteNeverMovesOnToTheGoodPlace() throws Exception {
        try (SessionNumbers n = open()) {
            n.nextBdSeq();
            n.nextBirth();   // the first write has generations 1 and 2, so this is 4, at place 0
            byte[] good = java.util.Arrays.copyOf(Files.readAllBytes(file()), 512);
            disk.fail(2, true);
            n.nextBirth();
            n.nextBirth();
            assertArrayEquals(good, java.util.Arrays.copyOf(Files.readAllBytes(file()), 512));
        }
    }

    /** Rollout step 1: a session sends the number without being told to; a single run never does. */
    @Test
    void aSessionSendsTheNumberUnlessItIsTakenBack() {
        assertEquals(true, MuninnMain.sendsBirthNumber(1000, false));
        assertEquals(false, MuninnMain.sendsBirthNumber(1000, true));
        assertEquals(false, MuninnMain.sendsBirthNumber(0, false));
    }

    /** Taking the number back and sending it again uses no number twice, and stays in the stream. */
    @Test
    void anOffSessionKeepsTheNumbersForTheNext() throws Exception {
        SessionNumbers.BirthNumber before;
        try (SessionNumbers n = SessionNumbers.open(tmp, "g", "e", true, -1)) {
            before = n.nextBirth();
        }
        try (SessionNumbers n = SessionNumbers.open(tmp, "g", "e", false, -1)) {
            assertNull(n.nextBirth());
        }
        try (SessionNumbers n = SessionNumbers.open(tmp, "g", "e", true, -1)) {
            SessionNumbers.BirthNumber after = n.nextBirth();
            assertEquals(before.stream(), after.stream());
            assertEquals(true, after.seq() > before.seq(), before + " then " + after);
        }
    }

    /** Named directory, below the sample store, or below the home directory; and the flag reaches the numbers. */
    @Test
    void whereTheNumbersAreKept() throws Exception {
        String home = System.setProperty("user.home", tmp.resolve("home").toString());
        try {
            Path named = tmp.resolve("named");
            Path samples = tmp.resolve("samples");
            try (SessionNumbers n = new MuninnMain.Numbers(named, true).open("g", "e", samples, null)) {
                assertEquals(1, n.nextBirth().seq());
            }
            try (SessionNumbers n = new MuninnMain.Numbers(null, false).open("g", "e", samples, null)) {
                assertNull(n.nextBirth());
            }
            new MuninnMain.Numbers(null, false).open("g", "e", null, null).close();
            for (Path d : List.of(named, samples.resolve("session"), SessionNumbers.defaultDirectory("g", "e"))) {
                assertEquals(true, d.startsWith(tmp) && Files.exists(d.resolve("numbers")), d.toString());
            }
        } finally {
            System.setProperty("user.home", home);
        }
    }

    /** One place is lost: a changed byte, only zeros, only blanks, or the file cut to nothing or to its first half. */
    @Test
    void aLostPlaceDoesNotRepeatBdSeq() throws Exception {
        for (int connects = 1; connects <= 4; connects++) {
            for (int loss = 0; loss < 8; loss++) {
                Files.deleteIfExists(file());
                try (SessionNumbers n = open()) {
                    for (int i = 0; i < connects; i++) {
                        assertEquals(i, n.nextBdSeq());
                    }
                }
                byte[] b = Files.readAllBytes(file());
                int at = loss % 2 * 4096;
                switch (loss / 2) {
                    case 0 -> b[at + 20] ^= 1;
                    case 1 -> java.util.Arrays.fill(b, at, at + 512, (byte) 0);
                    case 2 -> java.util.Arrays.fill(b, at, at + 512, (byte) ' ');
                    default -> b = java.util.Arrays.copyOf(b, loss == 6 ? 4096 : 4097);
                }
                Files.write(file(), b);
                try (SessionNumbers n = open()) {
                    int next = n.nextBdSeq();
                    assertTrue(next == connects || next == connects + 1, connects + " used, loss " + loss + ", next " + next);
                }
                try (SessionNumbers n = open()) {
                    assertTrue(n.nextBdSeq() <= connects + 2, "one skip for one loss");
                }
            }
        }
    }

    /** One place cannot be read this once, and every write works. */
    @Test
    void aPlaceThatCannotBeReadDoesNotRepeatBdSeq() throws Exception {
        for (int connects = 1; connects <= 2; connects++) {
            for (int place = 0; place < 2; place++) {
                Files.deleteIfExists(file());
                String stream;
                try (SessionNumbers n = open()) {
                    for (int i = 0; i < connects; i++) {
                        assertEquals(i, n.nextBdSeq());
                    }
                    stream = n.nextBirth().stream();
                }
                disk.unreadable = place;
                try (SessionNumbers n = open()) {
                    assertEquals(connects + 1, n.nextBdSeq(), "one is skipped");
                    assertEquals(stream, n.nextBirth().stream());
                } finally {
                    disk.unreadable = -1;
                }
            }
        }
    }

    /** A passing error at both places: what they hold is not replaced before it was read. */
    @Test
    void aReadErrorThatPassesLosesNothing() throws Exception {
        String stream;
        try (SessionNumbers n = open()) {
            assertEquals(0, n.nextBdSeq());
            stream = n.nextBirth().stream();
        }
        disk.reads = 3;
        try (SessionNumbers n = open()) {
            assertEquals(1, n.nextBdSeq());
            assertEquals(new SessionNumbers.BirthNumber(stream, 3), n.nextBirth());
        }
    }

    /** SB3: the disk takes the bytes and never confirms them. The births stay in one stream, which is saved when it does. */
    @Test
    void aDiskThatKeepsFailingCostsOneStreamOnly() throws Exception {
        for (boolean late : new boolean[] {true, false}) {
            SessionNumbers.BirthNumber last;
            try (SessionNumbers n = open()) {
                String first = n.nextBirth().stream();
                disk.fail(100, late);
                String second = n.nextBirth().stream();
                assertNotEquals(first, second);
                for (int i = 2; i < 6; i++) {
                    n.nextBdSeq();
                    assertEquals(new SessionNumbers.BirthNumber(second, i), n.nextBirth());
                }
                disk.fail(0, false);
                last = n.nextBirth();
                assertEquals(new SessionNumbers.BirthNumber(second, 6), last);
            }
            try (SessionNumbers n = open()) {
                assertEquals(new SessionNumbers.BirthNumber(last.stream(), 8), n.nextBirth());
            }
        }
    }

    @Test
    void aConnectThatNeverLeftTakesNoBdSeq() throws Exception {
        try (SessionNumbers n = open()) {
            assertEquals(0, n.nextBdSeq());
            n.bdSeqNotSent();
            assertEquals(0, n.nextBdSeq());
            assertEquals(1, n.nextBdSeq());
            n.bdSeqNotSent();
        }
        try (SessionNumbers n = open()) {
            assertEquals(1, n.nextBdSeq());
        }
    }

    @Test
    void theLargestNumberIsFollowedByANewStream() throws Exception {
        SessionNumbers n = SessionNumbers.inMemory(true);
        String first = n.nextBirth().stream();
        n.birthSeq(SessionNumbers.MAX_BIRTH_SEQ - 1);
        assertEquals(new SessionNumbers.BirthNumber(first, SessionNumbers.MAX_BIRTH_SEQ), n.nextBirth());
        SessionNumbers.BirthNumber next = n.nextBirth();
        assertNotEquals(first, next.stream());
        assertEquals(1, next.seq());
    }

    @Test
    void defaultDirectoriesOfDifferentNamesDiffer() {
        assertEquals(4, new HashSet<>(List.of(SessionNumbers.defaultDirectory("g", "a/b"),
                SessionNumbers.defaultDirectory("g", "a_b"), SessionNumbers.defaultDirectory("g", "A_b"),
                SessionNumbers.defaultDirectory("G", "a_b"))).size());
    }

    /** F4: a clock that stands still or steps back never gives two NBIRTHs of one connection the same time. */
    @Test
    void noTwoBirthsOfAConnectionShareATime() throws Exception {
        Iterator<Long> ticks = List.of(100L, 100L, 100L, 101L, 100L, 101L, 99L, 100L).iterator();
        BirthClock c = new BirthClock(ticks::next);
        assertEquals(100, c.next());
        assertEquals(101, c.next());
        assertEquals(99, c.next());
        c.connected();
        assertEquals(100, c.next(), "another connection has another bdSeq");
    }
}
