package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** SB8: what the results of the running verification do, with short times. */
@Timeout(20)
class RegistryWatchTest {

    private static final Instant EXPIRES = Instant.parse("2027-02-28T00:00:00Z");

    private volatile EdgeSession.Verifier now = () -> birth(1, "d");
    private final AtomicInteger verifications = new AtomicInteger();
    private RegistryWatch watch;

    static EdgeSession.Birth birth(int content, String device) {
        return new EdgeSession.Birth(new byte[] {(byte) content}, new UdtDefinition("T", "1", List.of(), List.of(), null),
                device, new MappingAttestation.Head(1, "p", "a", Instant.EPOCH, EXPIRES), List.of());
    }

    /** For the session tests: verified once, then with the regular times. */
    static RegistryWatch watch(EdgeSession.Verifier v) throws ProvenanceException {
        return new RegistryWatch(v, v.verify(), RegistryWatch.Options.of(0));
    }

    static void await(String what, BooleanSupplier c) throws InterruptedException {
        long end = System.nanoTime() + 10_000_000_000L;
        while (!c.getAsBoolean()) {
            assertTrue(System.nanoTime() < end, "never: " + what);
            Thread.sleep(2);
        }
    }

    private RegistryWatch start(long every, long answer, long recheck, long unreadable) {
        watch = new RegistryWatch(() -> {
            verifications.incrementAndGet();
            return now.verify();
        }, birth(1, "d"), new RegistryWatch.Options(every, answer, recheck, 3, unreadable));
        watch.now = () -> Instant.parse("2026-12-01T00:00:00Z");
        watch.start(() -> { });
        return watch;
    }

    private void awaitMore(int n) throws InterruptedException {
        int from = verifications.get();
        await(n + " more verifications", () -> verifications.get() >= from + n);
    }

    private static EdgeSession.Verifier fails(ProvenanceException e) {
        return () -> {
            throw e;
        };
    }

    private static EdgeSession.Verifier mismatch() {
        return fails(new ProvenanceException("provenance mismatch"));
    }

    private static EdgeSession.Verifier unreadable() {
        return fails(new RegistryUnreadableException("missing file"));
    }

    @AfterEach
    void close() {
        if (watch != null) {
            watch.close();
        }
    }

    @Test
    void aChangedDefinitionIsTheLatestAfterTheNextRegularCheck() throws Exception {
        start(20, 5_000, 20, 0);
        now = () -> birth(2, "d");
        await("the change", () -> watch.latest().definitionBytes()[0] == 2);
        assertNull(watch.ended());
    }

    @Test
    void threeMismatchesInARowEndIt() throws Exception {
        start(20, 5_000, 30, 0);
        EdgeSession.Birth before = watch.latest();
        long from = System.nanoTime();
        now = mismatch();
        await("the end", () -> watch.ended() != null);
        assertTrue(System.nanoTime() - from >= 60_000_000L, "two waits of 30 ms lie between three checks");
        assertEquals("provenance mismatch", watch.ended());
        assertSame(before, watch.latest());
    }

    @Test
    void twoMismatchesDoNot() throws Exception {
        start(60_000, 5_000, 50, 0);
        AtomicInteger n = new AtomicInteger();
        now = () -> {
            if (n.incrementAndGet() % 3 != 0) {
                throw new ProvenanceException("being written");
            }
            return birth(2, "d");
        };
        watch.connected();
        await("the third check", () -> watch.latest().definitionBytes()[0] == 2);
        assertNull(watch.ended());
    }

    @Test
    void anUnreadableResultBreaksTheRow() throws Exception {
        start(15, 5_000, 5, 0);
        AtomicInteger n = new AtomicInteger();
        now = () -> {
            if (n.incrementAndGet() % 3 == 0) {
                throw new RegistryUnreadableException("away");
            }
            throw new ProvenanceException("being written");
        };
        awaitMore(12);
        assertNull(watch.ended());
    }

    @Test
    void anotherDeviceIsAMismatch() throws Exception {
        start(20, 5_000, 5, 0);
        now = () -> birth(1, "other");
        await("the end", () -> watch.ended() != null);
        assertTrue(watch.ended().contains("from device d to other"), watch.ended());
    }

    @Test
    void anUnreadableRegistryGoesOnWithoutALimit() throws Exception {
        start(5, 5_000, 5, 0);
        EdgeSession.Birth before = watch.latest();
        now = unreadable();
        awaitMore(10);
        assertNull(watch.ended());
        assertSame(before, watch.latest());
    }

    @Test
    void theLimitCountsFromTheFirstFailureAndOnlyASuccessStopsIt() throws Exception {
        start(10, 5_000, 5, 2_000);
        now = unreadable();
        awaitMore(3);
        now = () -> birth(1, "d");
        awaitMore(3);
        Thread.sleep(2_300);
        assertNull(watch.ended(), "readable again before the limit");

        AtomicInteger n = new AtomicInteger();
        now = () -> {
            // A mismatch in between is no success.
            throw n.incrementAndGet() % 2 == 0 ? new ProvenanceException("x") : new RegistryUnreadableException("away");
        };
        await("the end", () -> watch.ended() != null);
        assertTrue(watch.ended().contains("could not be read for 2000 ms"), watch.ended());
    }

    @Test
    void aVerificationThatHangsReleasesTheBirthAndIsNotJoinedByOthers() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        start(60_000, 100, 5, 0);
        now = () -> {
            try {
                release.await();
            } catch (InterruptedException e) {
                throw new RegistryUnreadableException("closed");
            }
            return birth(2, "d");
        };
        watch.connected();
        assertNull(watch.ready());
        await("the time to be over", () -> watch.ready() != null);
        assertEquals(1, watch.latest().definitionBytes()[0]);
        watch.connected();
        assertNotNull(watch.ready(), "the next connection does not wait for it again");
        assertEquals(1, verifications.get());
        release.countDown();
        await("the late result", () -> watch.latest().definitionBytes()[0] == 2);
    }

    // --- what the session has (GrantChecks) ------------------------------------------------------------

    private static EdgeSession.Birth birth(int content, EdgeSession.Question... q) {
        EdgeSession.Birth b = birth(content, "d");
        return new EdgeSession.Birth(b.definitionBytes(), b.definition(), "d", b.head(), List.of(q));
    }

    /** One question whose answer the test changes; every read is counted. */
    private static final class Asked {
        final String name;
        final AtomicInteger reads = new AtomicInteger();
        volatile EdgeSession.Ask answer = r -> { };

        Asked(String name) {
            this.name = name;
        }

        EdgeSession.Question about(String id) {
            return new EdgeSession.Question(name, id, r -> {
                EdgeSession.Ask a = answer;
                reads.incrementAndGet();
                a.of(r);
            });
        }
    }

    private static EdgeSession.Ask refuses(String why) {
        return r -> {
            throw new ProvenanceException(why);
        };
    }

    private static final EdgeSession.Ask AWAY = r -> {
        throw new RegistryUnreadableException("away");
    };

    private static EdgeSession.Ask hangs(CountDownLatch release, EdgeSession.Ask then) {
        return r -> {
            try {
                release.await();
            } catch (InterruptedException e) {
                throw new RegistryUnreadableException("closed");
            }
            then.of(r);
        };
    }

    private RegistryWatch start(EdgeSession.Birth first, long every, long answer, long recheck, long unreadable) {
        now = () -> first;
        watch = new RegistryWatch(() -> {
            verifications.incrementAndGet();
            return now.verify();
        }, first, new RegistryWatch.Options(every, answer, recheck, 3, unreadable));
        watch.now = () -> Instant.parse("2026-12-01T00:00:00Z");
        watch.start(() -> { });
        return watch;
    }

    /** The verification hangs, so does one question, and a third file is away; the grant is gone all the same. */
    @Test
    void nothingHidesARevocationThatCanBeRead() throws Exception {
        CountDownLatch never = new CountDownLatch(1);
        Asked a = new Asked("a");
        Asked b = new Asked("b");
        Asked c = new Asked("c");
        a.answer = hangs(never, r -> { });
        c.answer = AWAY;
        start(birth(1, a.about("1"), b.about("1"), c.about("1")), 100, 60, 20, 0);
        now = () -> {
            hangs(never, r -> { }).of(null);
            return null;
        };
        watch.connected();
        assertNull(watch.ready());
        await("the time to be over", () -> watch.ready() != null);
        Thread.sleep(250);
        assertNull(watch.ended(), "nobody refused");
        assertNotNull(watch.ready());
        b.reads.set(0);
        b.answer = refuses("grant is gone");
        await("the end", () -> watch.ended() != null);
        assertEquals("grant is gone", watch.ended());
        assertNull(watch.ready());
        assertEquals(1, verifications.get());
    }

    /** Verified from a policy that was read before the grant went: that says nothing about the refusal. */
    @Test
    void noVerificationClearsARefusal() throws Exception {
        Asked a = new Asked("a");
        start(birth(1, a.about("1")), 60_000, 5_000, 100, 0);
        a.answer = refuses("grant is gone");
        for (ProvenanceException failure : new ProvenanceException[] {null, new RegistryUnreadableException("away"),
            new HeadProofExpiredException("expired", false)}) {
            now = failure == null ? () -> birth(1, a.about("1")) : fails(failure);
            int n = verifications.get();
            watch.connected();
            await("the verification", () -> verifications.get() > n);
            await("the refusal", () -> a.reads.get() > 0);
            Thread.sleep(20);
            assertNull(watch.ready());
        }
        await("the end", () -> watch.ended() != null);
        assertEquals(3, a.reads.get(), "neither a connection nor a verification adds a look");
    }

    @Test
    void aRefusalHoldsTheBirthUntilTheQuestionPasses() throws Exception {
        CountDownLatch second = new CountDownLatch(1);
        Asked a = new Asked("a");
        start(birth(1, a.about("1")), 60_000, 40, 20, 0);
        a.answer = refuses("half written");
        watch.connected();
        await("the first look", () -> a.reads.get() == 1);
        a.answer = hangs(second, r -> { });
        await("the second look", () -> a.reads.get() >= 2);
        Thread.sleep(100);
        assertNull(watch.ready(), "its time is over, but the grant is in doubt");
        watch.connected();
        Thread.sleep(100);
        assertNull(watch.ready(), "nor for the next connection");
        second.countDown();
        await("the birth", () -> watch.ready() != null);
        assertNull(watch.ended());
    }

    /** Refused twice, away, refused twice: never three in a row, and never cleared. */
    @Test
    void aFileThatIsAwayStartsTheCountAnewButClearsNoDoubt() throws Exception {
        Asked a = new Asked("a");
        CountDownLatch go = new CountDownLatch(1);
        start(birth(1, a.about("1")), 50, 40, 5, 0);
        a.answer = r -> {
            int n = a.reads.get();
            if (n == 3) {
                throw new RegistryUnreadableException("away");
            }
            if (n > 5) {
                hangs(go, x -> { }).of(r);
            } else {
                throw new ProvenanceException("grant is gone");
            }
        };
        watch.connected();
        await("the sixth look", () -> a.reads.get() >= 6);
        assertNull(watch.ended());
        assertNull(watch.ready());
        go.countDown();
        await("the birth", () -> watch.ready() != null);
    }

    /** The same for the verification of what the registry offers. */
    @Test
    void anUnreadableRegistryClearsNoMismatch() throws Exception {
        start(60_000, 40, 5, 0);
        now = () -> {
            throw verifications.get() == 1 ? new ProvenanceException("x") : new RegistryUnreadableException("away");
        };
        watch.connected();
        await("the second look", () -> verifications.get() == 2);
        Thread.sleep(100);
        assertNull(watch.ready());
        now = () -> birth(1, "d");
        watch.connected();
        await("the birth", () -> watch.ready() != null);
    }

    /** New signatures: the refusals of the old ones do not count, their late answer neither, but the doubt stays. */
    @Test
    void aReplacedAttestationIsAskedAnew() throws Exception {
        CountDownLatch old = new CountDownLatch(1);
        CountDownLatch fresh = new CountDownLatch(1);
        Asked a = new Asked("a");
        Asked other = new Asked("other");
        start(birth(1, a.about("1"), other.about("1")), 60_000, 60, 30, 0);
        a.answer = r -> {
            if (a.reads.get() == 2) {
                hangs(old, refuses("the old key is gone")).of(r);
            }
            throw new ProvenanceException("the old key is gone");
        };
        watch.connected();
        await("the second look", () -> a.reads.get() == 2);
        int others = other.reads.get();
        a.answer = hangs(fresh, r -> { });
        now = () -> birth(2, a.about("2"), other.about("1"));
        watch.connected();
        await("the new inputs", () -> watch.latest().definitionBytes()[0] == 2);
        await("the new question", () -> a.reads.get() == 3);
        watch.useLatest();
        assertEquals(others + 1, other.reads.get(), "asked for the connection only");
        old.countDown();
        Thread.sleep(150);
        assertNull(watch.ready(), "the new signatures have not passed yet");
        assertEquals(3, a.reads.get(), "no look is due about the old ones");
        fresh.countDown();
        await("the birth", () -> watch.ready() != null);
        assertEquals(2, watch.ready().definitionBytes()[0]);
        assertNull(watch.ended());
    }

    /** The same signatures again, and others for another question, leave the count alone. */
    @Test
    void theCountGoesOnWhenSomethingElseIsReplaced() throws Exception {
        Asked a = new Asked("a");
        Asked other = new Asked("other");
        a.answer = refuses("grant is gone");
        start(birth(1, a.about("1"), other.about("0")), 10, 5_000, 40, 0);
        AtomicInteger n = new AtomicInteger();
        now = () -> birth(1, a.about("1"), other.about("" + n.incrementAndGet()));
        await("the end", () -> watch.ended() != null);
        assertTrue(n.get() > 3, "replaced in between");
    }

    /** Verified for the next birth, but the session still publishes under the first one. */
    @Test
    void aRevocationOfWhatIsInUseEndsItAfterOthersWereVerified() throws Exception {
        Asked a = new Asked("a");
        Asked b = new Asked("a");
        start(birth(1, a.about("1")), 20, 5_000, 20, 0);
        now = () -> birth(2, b.about("2"));
        await("the new inputs", () -> watch.latest().definitionBytes()[0] == 2);
        awaitMore(2);
        a.answer = refuses("the key of the first is gone");
        await("the end", () -> watch.ended() != null);
        assertEquals("the key of the first is gone", watch.ended());
    }

    /** The other way round: once a birth took the second, only its approval counts. */
    @Test
    void afterTheBirthOnlyTheNewApprovalCounts() throws Exception {
        Asked a = new Asked("a");
        Asked b = new Asked("a");
        start(birth(1, a.about("1")), 20, 5_000, 20, 0);
        now = () -> birth(2, b.about("2"));
        await("the new inputs", () -> watch.latest().definitionBytes()[0] == 2);
        watch.useLatest();
        a.answer = refuses("the key of the first is gone");
        int from = b.reads.get();
        await("more looks", () -> b.reads.get() > from + 8);
        assertNull(watch.ended());
        b.answer = refuses("the key of the second is gone");
        await("the end", () -> watch.ended() != null);
        assertEquals("the key of the second is gone", watch.ended());
    }

    /** The second was never used and is not offered any more; the first still is in use. */
    @Test
    void whatWasOnlyVerifiedInBetweenDoesNotCount() throws Exception {
        Asked a = new Asked("a");
        Asked b = new Asked("a");
        Asked c = new Asked("a");
        start(birth(1, a.about("1")), 20, 5_000, 20, 0);
        now = () -> birth(2, b.about("2"));
        await("the second", () -> watch.latest().definitionBytes()[0] == 2);
        now = () -> birth(3, c.about("3"));
        await("the third", () -> watch.latest().definitionBytes()[0] == 3);
        b.answer = refuses("the key of the second is gone");
        int from = c.reads.get();
        await("more looks", () -> c.reads.get() > from + 8);
        assertNull(watch.ended());
        a.answer = refuses("the key of the first is gone");
        await("the end", () -> watch.ended() != null);
        assertEquals("the key of the first is gone", watch.ended());
    }

    /** Another definition under the same approval: asked about once, and its refusals go on over the birth. */
    @Test
    void theSameApprovalIsAskedAboutOnceAndKeepsItsCount() throws Exception {
        Asked a = new Asked("a");
        start(birth(1, a.about("1")), 60_000, 5_000, 150, 0);
        a.answer = refuses("grant is gone");
        now = () -> birth(2, a.about("1"));
        watch.connected();
        await("the new inputs", () -> watch.latest().definitionBytes()[0] == 2);
        await("the first look", () -> a.reads.get() == 1);
        watch.useLatest();
        await("the end", () -> watch.ended() != null);
        assertEquals(3, a.reads.get());
    }

    /** What the registry offers now passes, which says nothing about what is in use. */
    @Test
    void theNewApprovalClearsNoRefusalOfTheOldOne() throws Exception {
        Asked a = new Asked("a");
        Asked b = new Asked("a");
        start(birth(1, a.about("1")), 60_000, 40, 100, 0);
        a.answer = refuses("the key of the first is gone");
        now = () -> birth(2, b.about("2"));
        watch.connected();
        await("the new inputs", () -> watch.latest().definitionBytes()[0] == 2);
        await("the look at the new ones", () -> b.reads.get() == 1);
        Thread.sleep(60);
        assertNull(watch.useReady(), "the birth waits for the first as well, which stays in use");
        await("the end", () -> watch.ended() != null);
        assertEquals(3, a.reads.get());
    }

    @Test
    void theNewApprovalIsCheckedBeforeItsBirth() throws Exception {
        Asked a = new Asked("a");
        Asked b = new Asked("a");
        b.answer = refuses("the key of the second is gone");
        start(birth(1, a.about("1")), 60_000, 5_000, 20, 0);
        now = () -> birth(2, b.about("2"));
        watch.connected();
        await("the end", () -> watch.ended() != null);
        assertEquals("the key of the second is gone", watch.ended());
    }

    /** Reads about approvals that came and went hang; what is in use is still looked at. */
    @Test
    void readsThatHangForOthersDoNotKeepFromReadingWhatIsInUse() throws Exception {
        CountDownLatch never = new CountDownLatch(1);
        Asked a = new Asked("a");
        Asked others = new Asked("a");
        others.answer = hangs(never, r -> { });
        start(birth(1, a.about("1")), 30, 10, 10, 0);
        AtomicInteger n = new AtomicInteger(1);
        now = () -> birth(1, others.about("" + n.incrementAndGet()));
        await("other approvals", () -> n.get() > 12);
        assertEquals(2 * GrantChecks.MAX_READS, others.reads.get(), 1, "not ever more reads");
        a.answer = refuses("grant is gone");
        await("the end", () -> watch.ended() != null);
        assertEquals("grant is gone", watch.ended());
    }

    /** The registry has a new proof, the session still has the old one. */
    @Test
    void theProofInUseThatIsOverIsTold() throws Exception {
        java.io.ByteArrayOutputStream log = new java.io.ByteArrayOutputStream();
        java.io.PrintStream out = System.out;
        System.setOut(new java.io.PrintStream(log, true));
        try {
            start(birth(1, "d"), 20, 5_000, 20, 0);
            MappingAttestation.Head head = new MappingAttestation.Head(2, "p", "a", Instant.EPOCH, EXPIRES.plusSeconds(90 * 86_400));
            EdgeSession.Birth first = birth(1, "d");
            now = () -> new EdgeSession.Birth(first.definitionBytes(), first.definition(), "d", head, List.of());
            await("the new proof", () -> watch.latest().head().version() == 2);
            watch.now = () -> EXPIRES;
            await("the alarm", () -> log.toString().contains("the head attestation in use expired at " + EXPIRES));
            assertFalse(log.toString().contains("a restart would be refused"), log.toString());
            assertNull(watch.ended());
            watch.useLatest();
            log.reset();
            awaitMore(3);
            assertFalse(log.toString().contains("ALARM"), log.toString());
        } finally {
            System.setOut(out);
        }
    }

    /** Refused twice before its birth: that count goes on. */
    @Test
    void theBirthKeepsTheCountOfWhatItTakes() throws Exception {
        Asked a = new Asked("a");
        Asked b = new Asked("a");
        b.answer = refuses("the key of the second is gone");
        start(birth(1, a.about("1")), 60_000, 5_000, 150, 0);
        now = () -> birth(2, b.about("2"));
        watch.connected();
        await("two refusals", () -> b.reads.get() == 2);
        assertEquals(2, watch.useLatest().definitionBytes()[0]);
        await("the end", () -> watch.ended() != null);
        assertEquals(3, b.reads.get());
    }

    /** Births take one approval after the other, and no read about any of them returns. */
    @Test
    void readsThatHangStayLimitedOverManyBirths() throws Exception {
        CountDownLatch never = new CountDownLatch(1);
        Asked a = new Asked("a");
        a.answer = hangs(never, r -> { });
        start(birth(1, a.about("1")), 20, 10, 10, 0);
        AtomicInteger n = new AtomicInteger(1);
        now = () -> birth(1, a.about("" + n.incrementAndGet()));
        for (int i = 0; i < 20; i++) {
            awaitMore(1);
            watch.useLatest();
        }
        assertEquals(3 * GrantChecks.MAX_READS, a.reads.get());
        a.answer = refuses("grant is gone");
        EdgeSession.Birth last = watch.latest();
        now = () -> last;
        never.countDown();
        await("the end", () -> watch.ended() != null);
    }

    /** What is in use can be read, none of the ones after it can: the time counts from the first of them. */
    @Test
    void theLimitGoesOnOverNewApprovals() throws Exception {
        Asked a = new Asked("a");
        Asked others = new Asked("a");
        others.answer = AWAY;
        start(birth(1, a.about("1")), 20, 5_000, 5, 500);
        AtomicInteger n = new AtomicInteger(1);
        now = () -> birth(1, others.about("" + n.incrementAndGet()));
        await("the end", () -> watch.ended() != null);
        assertTrue(watch.ended().contains("could not be read for 500 ms"), watch.ended());
        assertTrue(n.get() > 5, "replaced in between");
    }

    @Test
    void aNewApprovalThatCanBeReadEndsTheOutage() throws Exception {
        Asked a = new Asked("a");
        Asked b = new Asked("a");
        a.answer = AWAY;
        start(birth(1, a.about("1")), 20, 5_000, 5, 1_000);
        await("the first look", () -> a.reads.get() > 0);
        now = () -> birth(1, b.about("2"));
        await("the new one", () -> b.reads.get() > 0);
        watch.useLatest();
        Thread.sleep(1_200);
        assertNull(watch.ended());
    }

    /** It passed once, but at the last look it could not be read: the doubt about the one before stays. */
    @Test
    void theDoubtPassesOnToWhatCannotBeReadNow() throws Exception {
        Asked a = new Asked("a");
        Asked b = new Asked("a");
        start(birth(1, a.about("1")), 30, 5_000, 60_000, 0);
        now = () -> birth(2, b.about("2"));
        await("a pass", () -> b.reads.get() > 1);
        b.answer = AWAY;
        int from = b.reads.get();
        await("not readable", () -> b.reads.get() > from + 1);
        a.answer = refuses("the key of the first is gone");
        int looks = a.reads.get();
        await("the refusal", () -> a.reads.get() > looks && !watch.trusted());
        watch.useLatest();
        assertFalse(watch.trusted());
        b.answer = r -> { };
        await("the pass", () -> watch.trusted());
    }

    /** The first read comes back long after the second one had no answer: that is not how it is now. */
    @Test
    void aPassThatComesTooLateKeepsNoDoubtAway() throws Exception {
        for (int birth = 1; birth <= 4; birth++) {
            // The birth comes: after the late answer; before it; before the second look is late; the same, with the
            // refusal before that look.
            CountDownLatch first = new CountDownLatch(1);
            CountDownLatch never = new CountDownLatch(1);
            Asked a = new Asked("a");
            Asked b = new Asked("a");
            b.answer = r -> hangs(b.reads.get() == 1 ? first : never, x -> { }).of(r);
            start(birth(1, a.about("1")), 300, 150, 60_000, 0);
            now = () -> birth(2, b.about("2"));
            await("the first look", () -> b.reads.get() == 1);
            if (birth >= 3) {
                a.answer = refuses("the key of the first is gone");
            }
            if (birth == 4) {
                watch.connected();
                await("the refusal", () -> !watch.trusted());
                assertEquals(1, b.reads.get());
            }
            await("the second look", () -> b.reads.get() == 2);
            if (birth < 3) {
                Thread.sleep(200);
                if (birth == 1) {
                    first.countDown();
                    Thread.sleep(20);
                }
                a.answer = refuses("the key of the first is gone");
            }
            await("the refusal", () -> !watch.trusted());
            watch.useLatest();
            if (birth >= 3) {
                Thread.sleep(200);
            }
            first.countDown();
            Thread.sleep(50);
            assertFalse(watch.trusted(), "case " + birth);
            watch.close();
        }
    }

    /** Every read takes longer than the time to the next one, so the last one never has an answer. */
    @Test
    void aDoubtEndsAlsoWhenEveryReadIsSlow() throws Exception {
        for (boolean inherited : new boolean[] {false, true}) {
            EdgeSession.Ask slow = r -> {
                try {
                    Thread.sleep(150);
                } catch (InterruptedException e) {
                    throw new RegistryUnreadableException("closed");
                }
            };
            Asked a = new Asked("a");
            Asked b = new Asked("a");
            b.answer = slow;
            start(birth(1, a.about("1")), 100, 20, 30, 0);
            if (inherited) {
                now = () -> birth(2, b.about("2"));
                await("slow looks", () -> b.reads.get() > 2);
            }
            a.answer = r -> {
                a.answer = slow;
                throw new ProvenanceException("the key is gone for a moment");
            };
            await("the refusal", () -> !watch.trusted());
            if (inherited) {
                watch.useLatest();
                assertFalse(watch.trusted());
            }
            await("a pass", () -> watch.trusted());
            watch.close();
        }
    }

    /** One that passed already has nothing to do with the doubt about the one before it. */
    @Test
    void theDoubtDoesNotPassOnToWhatPassed() throws Exception {
        Asked a = new Asked("a");
        Asked b = new Asked("a");
        start(birth(1, a.about("1")), 30, 5_000, 60_000, 0);
        now = () -> birth(2, b.about("2"));
        await("a pass", () -> b.reads.get() > 2);
        a.answer = refuses("the key of the first is gone");
        await("the refusal", () -> !watch.trusted());
        watch.useLatest();
        assertTrue(watch.trusted());
    }

    /** One read never returns, others would: the grant is looked at again, but not by ever more reads. */
    @Test
    void aReadThatHangsIsReplacedUpToALimit() throws Exception {
        CountDownLatch never = new CountDownLatch(1);
        Asked a = new Asked("a");
        a.answer = hangs(never, r -> { });
        start(birth(1, a.about("1")), 40, 10, 10, 0);
        await("all reads", () -> a.reads.get() == GrantChecks.MAX_READS);
        Thread.sleep(400);
        assertEquals(GrantChecks.MAX_READS, a.reads.get());
        a.answer = refuses("grant is gone");
        never.countDown();
        await("the end", () -> watch.ended() != null);
    }

    /** The next regular look would come later; the alarm and the look after a read returned do not wait for it. */
    @Test
    void theLimitOfReadsIsToldAtOnceAndLeftAtOnce() throws Exception {
        CountDownLatch first = new CountDownLatch(1);
        CountDownLatch never = new CountDownLatch(1);
        Asked a = new Asked("a");
        a.answer = r -> hangs(a.reads.get() == 1 ? first : never, x -> { }).of(r);
        java.io.ByteArrayOutputStream log = new java.io.ByteArrayOutputStream();
        java.io.PrintStream out = System.out;
        System.setOut(new java.io.PrintStream(log, true));
        try {
            start(birth(1, a.about("1")), 800, 10, 10, 0);
            await("all reads", () -> a.reads.get() == GrantChecks.MAX_READS);
            long from = System.nanoTime();
            await("the alarm", () -> log.toString().contains("3 reads have not returned"));
            first.countDown();
            await("one more read", () -> a.reads.get() == GrantChecks.MAX_READS + 1);
            assertTrue(System.nanoTime() - from < 600_000_000L, "the next regular look comes 800 ms after the third read");
        } finally {
            System.setOut(out);
        }
    }

    /** The first read passes after the second one has had no answer: what it read is older than the outage. */
    @Test
    void anOlderReadThatPassesDoesNotEndTheOutage() throws Exception {
        CountDownLatch first = new CountDownLatch(1);
        CountDownLatch never = new CountDownLatch(1);
        Asked a = new Asked("a");
        a.answer = r -> hangs(a.reads.get() == 1 ? first : never, x -> { }).of(r);
        start(birth(1, a.about("1")), 400, 20, 10, 1_500);
        await("the first read", () -> a.reads.get() == 1);
        long from = System.nanoTime();
        await("the second read", () -> a.reads.get() == 2);
        Thread.sleep(100);
        first.countDown();
        await("the end", () -> watch.ended() != null);
        assertTrue(System.nanoTime() - from < 2_100_000_000L, "counted from the first read");
    }

    @Test
    void aRevocationBehindAReadThatHangsIsFound() throws Exception {
        CountDownLatch never = new CountDownLatch(1);
        Asked a = new Asked("a");
        a.answer = hangs(never, r -> { });
        start(birth(1, a.about("1")), 60, 10, 10, 0);
        await("the first read", () -> a.reads.get() == 1);
        a.answer = refuses("grant is gone");
        await("the end", () -> watch.ended() != null);
    }

    /** It began before the refusal, so it neither clears nor confirms it. */
    @Test
    void anOlderReadDoesNotClearANewerRefusal() throws Exception {
        CountDownLatch old = new CountDownLatch(1);
        CountDownLatch third = new CountDownLatch(1);
        Asked a = new Asked("a");
        a.answer = hangs(old, r -> { });
        start(birth(1, a.about("1")), 60, 10, 20, 0);
        await("the first read", () -> a.reads.get() == 1);
        a.answer = r -> {
            if (a.reads.get() == 2) {
                throw new ProvenanceException("grant is gone");
            }
            hangs(third, x -> { }).of(r);
        };
        await("the look after the refusal", () -> a.reads.get() == 3);
        old.countDown();
        Thread.sleep(50);
        assertNull(watch.ready());
        third.countDown();
        await("the birth", () -> watch.ready() != null);
    }

    /** Both were under way when the first one refused; the other one may have read before the grant went. */
    @Test
    void aReadUnderWayDoesNotClearARefusal() throws Exception {
        CountDownLatch first = new CountDownLatch(1);
        CountDownLatch second = new CountDownLatch(1);
        CountDownLatch third = new CountDownLatch(1);
        Asked a = new Asked("a");
        a.answer = r -> {
            switch (a.reads.get()) {
                case 1 -> hangs(first, refuses("grant is gone")).of(r);
                case 2 -> hangs(second, x -> { }).of(r);
                default -> hangs(third, x -> { }).of(r);
            }
        };
        start(birth(1, a.about("1")), 100, 10, 20, 0);
        await("the second read", () -> a.reads.get() == 2);
        first.countDown();
        await("the look after the refusal", () -> a.reads.get() == 3);
        second.countDown();
        Thread.sleep(50);
        assertNull(watch.ready());
        third.countDown();
        await("the birth", () -> watch.ready() != null);
    }

    @Test
    void aFileThatStaysAwayAfterARefusalHoldsTheBirth() throws Exception {
        Asked a = new Asked("a");
        a.answer = refuses("grant is gone");
        start(birth(1, a.about("1")), 60_000, 40, 10, 0);
        watch.connected();
        await("the first look", () -> a.reads.get() == 1);
        a.answer = AWAY;
        await("the next look", () -> a.reads.get() >= 2);
        Thread.sleep(100);
        assertNull(watch.ready());
        a.answer = r -> { };
        watch.connected();
        await("the birth", () -> watch.ready() != null);
        assertNull(watch.ended());
    }

    /** The registry comes back again and again, the keys of what is in use never do. */
    @Test
    void theLimitGoesOnWhileOneOfThemIsAway() throws Exception {
        Asked a = new Asked("a");
        a.answer = AWAY;
        EdgeSession.Birth b = birth(1, a.about("1"));
        start(b, 20, 5_000, 5, 500);
        now = () -> {
            if (verifications.get() % 2 == 1) {
                throw new RegistryUnreadableException("away");
            }
            return b;
        };
        await("the end", () -> watch.ended() != null);
        assertTrue(watch.ended().contains("could not be read for 500 ms"), watch.ended());
    }

    /** A refusal is read from the file: what it was away for before does not end the session later. */
    @Test
    void aLateRefusalEndsTheOutage() throws Exception {
        CountDownLatch slow = new CountDownLatch(1);
        Asked a = new Asked("a");
        a.answer = r -> (a.reads.get() == 1 ? hangs(slow, refuses("being written")) : (EdgeSession.Ask) x -> { }).of(r);
        start(birth(1, a.about("1")), 60_000, 100, 1_000, 700);
        watch.connected();
        Thread.sleep(200);
        slow.countDown();
        Thread.sleep(100);
        assertNull(watch.ready(), "refused once");
        await("the birth", () -> watch.ready() != null);
        assertNull(watch.ended());
        assertEquals(2, a.reads.get());
    }

    @Test
    void anOlderReadThatRefusesDoesNotEndTheOutage() throws Exception {
        CountDownLatch first = new CountDownLatch(1);
        CountDownLatch never = new CountDownLatch(1);
        Asked a = new Asked("a");
        a.answer = r -> hangs(a.reads.get() == 1 ? first : never, refuses("being written")).of(r);
        start(birth(1, a.about("1")), 400, 20, 10, 1_500);
        await("the first read", () -> a.reads.get() == 1);
        long from = System.nanoTime();
        await("the second read", () -> a.reads.get() == 2);
        Thread.sleep(400);
        first.countDown();
        await("the end", () -> watch.ended() != null);
        assertTrue(System.nanoTime() - from < 2_100_000_000L, "counted from the first read");
    }

    /** A slow share: every answer comes after its time. */
    @Test
    void lateRefusalsCountToo() throws Exception {
        Asked a = new Asked("a");
        a.answer = r -> {
            try {
                Thread.sleep(40);
            } catch (InterruptedException e) {
                throw new RegistryUnreadableException("closed");
            }
            throw new ProvenanceException("grant is gone");
        };
        start(birth(1, a.about("1")), 200, 10, 5, 0);
        await("the end", () -> watch.ended() != null);
        assertEquals("grant is gone", watch.ended());
    }

    /** The registry verifies each time, but the keys of what is in use cannot be read. */
    @Test
    void theLimitCountsAQuestionThatCannotBeAsked() throws Exception {
        Asked a = new Asked("a");
        a.answer = AWAY;
        start(birth(1, a.about("1")), 20, 5_000, 5, 300);
        await("the end", () -> watch.ended() != null);
        assertTrue(watch.ended().contains("could not be read for 300 ms"), watch.ended());
        assertTrue(verifications.get() > 1);
    }

    /** The verification has passed; the birth waits for the grant, but not for ever. */
    @Test
    void theBirthWaitsForTheQuestionsForALimitedTime() throws Exception {
        CountDownLatch never = new CountDownLatch(1);
        Asked a = new Asked("a");
        a.answer = hangs(never, r -> { });
        start(birth(1, a.about("1")), 60_000, 300, 5, 0);
        watch.connected();
        await("the verification", () -> verifications.get() == 1);
        Thread.sleep(50);
        assertNull(watch.ready());
        await("the birth", () -> watch.ready() != null);
    }

    @Test
    void aConnectionDuringTheRechecksWaitsForThemAndDoesNotCountAsOneMore() throws Exception {
        start(60_000, 5_000, 60_000, 0);
        now = mismatch();
        for (int i = 0; i < 5; i++) {
            watch.connected();
            assertNull(watch.ready(), "no birth from inputs in doubt");
            await("the first mismatch", () -> verifications.get() == 1);
            Thread.sleep(20);
        }
        assertEquals(1, verifications.get());
        assertNull(watch.ended());
    }

    /** The birth was free to go but waited for its host; meanwhile the registry stopped matching. */
    @Test
    void aMismatchAfterTheAnswerHoldsTheBirthAgain() throws Exception {
        start(10, 5_000, 60_000, 0);
        watch.connected();
        await("the answer", () -> watch.ready() != null);
        now = mismatch();
        await("no birth any more", () -> watch.ready() == null);
        assertNull(watch.ended());
    }

    @Test
    void theBirthGoesOnOnceTheMismatchIsOver() throws Exception {
        start(60_000, 5_000, 30, 0);
        now = mismatch();
        watch.connected();
        await("the first mismatch", () -> verifications.get() == 1);
        assertNull(watch.ready());
        now = () -> birth(2, "d");
        await("the birth", () -> watch.ready() != null);
        assertEquals(2, watch.latest().definitionBytes()[0]);
    }

    /** The second look takes too long: that is no reason to forget what the first one saw. */
    @Test
    void aLateAnswerDoesNotReleaseABirthInDoubt() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        start(60_000, 40, 5, 0);
        now = () -> {
            if (verifications.get() > 1) {
                try {
                    release.await();
                } catch (InterruptedException e) {
                    throw new RegistryUnreadableException("closed");
                }
                return birth(2, "d");
            }
            throw new ProvenanceException("grant is gone");
        };
        watch.connected();
        await("the second look", () -> verifications.get() == 2);
        Thread.sleep(200);
        assertNull(watch.ready());
        watch.connected();
        assertNull(watch.ready(), "nor for the next connection");
        release.countDown();
        await("the birth", () -> watch.ready() != null);
        assertEquals(2, watch.latest().definitionBytes()[0]);
    }

    /** A slow share: every answer comes after its time, and still says that the grant is gone. */
    @Test
    void lateMismatchesCountToo() throws Exception {
        start(10, 15, 5, 0);
        now = () -> {
            try {
                Thread.sleep(60);
            } catch (InterruptedException e) {
                throw new RegistryUnreadableException("closed");
            }
            throw new ProvenanceException("grant is gone");
        };
        await("the end", () -> watch.ended() != null);
        assertEquals("grant is gone", watch.ended());
    }

    @Test
    void anExpiredAttestationOnlyAlarmsButHidesNoRevocation() throws Exception {
        start(10, 5_000, 5, 0);
        now = unreadable();   // the time of the attestation in use is known without the registry
        awaitMore(2);
        watch.now = () -> EXPIRES;
        awaitMore(5);
        now = fails(new HeadProofExpiredException("expired", false));
        awaitMore(5);
        assertNull(watch.ended());
        now = mismatch();
        await("a revocation still ends it", () -> watch.ended() != null);
    }

    /** The registry was away for a moment while the proof was over: it is back, and the limit does not go on. */
    @Test
    void anExpiredProofEndsTheTimeThatTheRegistryWasAway() throws Exception {
        start(10, 5_000, 5, 1_000);
        now = unreadable();
        awaitMore(2);
        now = fails(new HeadProofExpiredException("expired", false));
        awaitMore(2);
        Thread.sleep(1_300);
        assertNull(watch.ended());
        now = unreadable();
        await("the limit counts again", () -> watch.ended() != null);
    }

    @Test
    void aResultAfterTheEndChangesNothing() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        AtomicInteger told = new AtomicInteger();
        start(60_000, 5_000, 5, 0);
        watch.start(told::incrementAndGet);
        now = () -> {
            while (release.getCount() > 0) {   // a read that no interrupt ends
                Thread.onSpinWait();
            }
            done.countDown();
            return birth(2, "d");
        };
        watch.connected();
        await("the read", () -> verifications.get() == 1);
        watch.close();
        release.countDown();
        done.await();
        Thread.sleep(50);
        assertEquals(1, watch.latest().definitionBytes()[0]);
        assertEquals(0, told.get());
    }

    @Test
    void theTimesOfTheHost() {
        HostTimes t = new HostTimes();
        assertTrue(t.accept(new EdgeSession.HostState(true, 100)));
        assertFalse(t.accept(new EdgeSession.HostState(false, 99)));
        assertTrue(t.accept(new EdgeSession.HostState(false, 200)));
        assertTrue(t.accept(new EdgeSession.HostState(false, 120)), "not older than the online");
        assertFalse(t.accept(new EdgeSession.HostState(true, 150)), "the late offline does not lower the bar");
        assertTrue(t.accept(new EdgeSession.HostState(true, 200)), "the same time counts");
    }
}
