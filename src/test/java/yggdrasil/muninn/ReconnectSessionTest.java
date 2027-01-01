package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import org.eclipse.tahu.message.SparkplugBPayloadDecoder;
import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** The reconnecting session against an in-memory broker that can vanish, swallow data, or be down from the start. */
@Timeout(30)
class ReconnectSessionTest {

    private static final byte[] DEF = def("1.0.0");

    private static byte[] def(String version) {
        return ("{\"templateRef\":\"T\",\"version\":\"" + version + "\",\"members\":["
                + "{\"name\":\"Rpm\",\"type\":\"Double\",\"semanticId\":\"s\",\"range\":null}],"
                + "\"params\":[],\"conformsTo\":null}").getBytes(StandardCharsets.UTF_8);
    }

    /** One message the broker took: type, bdSeq (births and deaths), seq, and for DDATA the sample number. */
    record Got(String type, Object bdSeq, Long seq, String stream, Long number, boolean replay, Object value,
            boolean missing, long publishTs) {
    }

    static final class Broker implements ReconnectSession.LinkFactory {
        final List<Got> got = new ArrayList<>();
        /** The bytes of each message in {@link #got}. */
        final List<byte[]> raw = new ArrayList<>();
        final List<Long> wills = new ArrayList<>();
        final List<String> subscriptions = new ArrayList<>();
        boolean up = true;
        /** While not up, no socket opens either, so no CONNECT leaves. */
        boolean unreachable;
        /** Takes DDATA without an error and delivers none: a link that is dead but not yet noticed. */
        boolean swallow;
        /** How many DDATA {@link #swallow} took. */
        int swallowed;
        /** The highest number among them; the last one may be an older sample, sent again. */
        long highestSwallowed = -1;
        /** The next publish of a DDATA fails. */
        boolean failPublish;
        /** The connection breaks on an NDEATH. */
        boolean failDeath;
        /** Runs once, after a DBIRTH was published. */
        Runnable dbirth = () -> { };
        /** STATE retained on the broker, or null. */
        Boolean host = true;
        LinkImpl current;
        int connects;
        long lastConnectAt;

        final class LinkImpl implements ReconnectSession.Link {
            final Consumer<EdgeSession.Event> events;
            final Consumer<byte[]> confirmations;
            boolean open;

            LinkImpl(Consumer<EdgeSession.Event> events, Consumer<byte[]> confirmations) {
                this.events = events;
                this.confirmations = confirmations;
            }

            @Override
            public void connect(String willTopic, byte[] will) throws Exception {
                synchronized (Broker.this) {
                    connects++;
                    lastConnectAt = System.nanoTime();
                    if (!up && unreachable) {
                        throw new EdgeSession.NotSent(new IOException("no route"));
                    }
                    if (!up) {
                        throw new IOException("refused");
                    }
                    wills.add((Long) metric(decode(will), "bdSeq"));
                    open = true;
                    current = this;
                }
            }

            @Override
            public void subscribe(String filter) {
                synchronized (Broker.this) {
                    subscriptions.add(filter);
                    if (filter.contains("/STATE/") && host != null) {
                        events.accept(new EdgeSession.HostState(host, 1));
                    }
                }
            }

            @Override
            public void publish(String topic, byte[] payload, int qos) throws Exception {
                synchronized (Broker.this) {
                    String type = topic.split("/")[2];
                    if (!open) {
                        throw new IOException("not connected");
                    }
                    if (failDeath && type.equals("NDEATH")) {
                        throw new IOException("connection reset");
                    }
                    if (failPublish && type.equals("DDATA")) {
                        failPublish = false;
                        throw new IOException("timed out");
                    }
                    if (swallow) {
                        if (type.equals("DDATA")) {
                            swallowed++;
                            highestSwallowed = Math.max(highestSwallowed, (Long) decode(payload).getMetrics().get(0)
                                    .getProperties().getPropertyValue("sample_seq").getValue());
                        }
                        return;
                    }
                    SparkplugBPayload p = decode(payload);
                    Metric m = p.getMetrics().get(0);
                    boolean data = type.equals("DDATA");
                    got.add(new Got(type, metric(p, "bdSeq"), p.getSeq() == null || p.getSeq() < 0 ? null : p.getSeq(),
                            data ? (String) m.getProperties().getPropertyValue("sample_stream").getValue() : null,
                            data ? (Long) m.getProperties().getPropertyValue("sample_seq").getValue() : null,
                            Boolean.TRUE.equals(m.isHistorical()), m.getValue(), Boolean.TRUE.equals(m.isNull()),
                            p.getTimestamp().getTime()));
                    raw.add(payload);
                    if (type.equals("DBIRTH")) {
                        Runnable r = dbirth;
                        dbirth = () -> { };
                        r.run();
                    }
                }
            }

            @Override
            public void disconnect() {
                synchronized (Broker.this) {
                    open = false;
                }
            }

            @Override
            public void abandon() {
                disconnect();
            }
        }

        @Override
        public LinkImpl open(Consumer<EdgeSession.Event> events, Consumer<byte[]> confirmations) {
            return new LinkImpl(events, confirmations);
        }

        /** The broker goes away and the client notices at once. */
        synchronized void drop() {
            up = false;
            LinkImpl l = current;
            l.open = false;
            l.events.accept(new EdgeSession.ConnectionLost("gone"));
        }

        synchronized List<Got> of(String type) {
            return got.stream().filter(g -> g.type().equals(type)).toList();
        }

        synchronized TreeSet<Long> numbers(String stream) {
            TreeSet<Long> n = new TreeSet<>();
            got.stream().filter(g -> stream.equals(g.stream())).forEach(g -> n.add(g.number()));
            return n;
        }

        synchronized long max(String stream) {
            TreeSet<Long> n = numbers(stream);
            return n.isEmpty() ? -1 : n.last();
        }

        /** How far the swallowed samples are ahead of what arrived. */
        synchronized long lost(String stream) {
            return highestSwallowed - max(stream);
        }

        synchronized void set(Runnable r) {
            r.run();
        }

        synchronized void confirm(String json) {
            current.confirmations.accept(json.getBytes(StandardCharsets.UTF_8));
        }
    }

    private static SparkplugBPayload decode(byte[] b) throws Exception {
        return new SparkplugBPayloadDecoder().buildFromByteArray(b, null);
    }

    private static Object metric(SparkplugBPayload p, String name) {
        return p.getMetrics().stream().filter(m -> name.equals(m.getName())).map(Metric::getValue).findFirst()
                .orElse(null);
    }

    @TempDir
    Path dir;

    private final Broker broker = new Broker();
    private volatile byte[] definition = DEF;
    private volatile boolean valid = true;
    private volatile boolean plantDown;
    private volatile long readDelayMs;
    private volatile String verifiedDevice = "d";
    private volatile int reads;
    private volatile int readsBegun;
    /** While set, a read waits for it; {@link #readHeld} says that one does. */
    private volatile java.util.concurrent.CountDownLatch readGate;
    private volatile boolean readHeld;
    private volatile int verified;
    private volatile String approval = "1";
    /** The approval that is gone. */
    private volatile String revoked;
    private volatile boolean emptyRead;
    /** Whether the sessions number their births. */
    private boolean births = true;
    private BirthClock clock;
    private long firstWaitMs = 20;
    private long verifyEveryMs = 60_000;
    private long recheckMs = 20;
    private final List<Running> started = new ArrayList<>();

    private final EdgeSession.Verifier verifier = () -> {
        if (!valid) {
            throw new ProvenanceException("tampered");
        }
        try {
            byte[] d = definition;
            String by = approval;
            verified++;
            return new EdgeSession.Birth(d, DefinitionJson.fromBytes(d), verifiedDevice, null,
                    List.of(new EdgeSession.Question("approval", by, reads -> {
                        if (by.equals(revoked)) {
                            throw new ProvenanceException("approval revoked");
                        }
                    })));
        } catch (Exception e) {
            throw new ProvenanceException("parse", e);
        }
    };

    private List<SampledMember> read() throws Exception {
        if (plantDown) {
            throw new IOException("opc ua server away");
        }
        readsBegun++;
        java.util.concurrent.CountDownLatch gate = readGate;
        if (gate != null) {
            readHeld = true;
            gate.await();
        }
        Thread.sleep(readDelayMs);
        if (emptyRead) {
            return List.of();
        }
        long n = reads++;
        return List.of(new SampledMember("Rpm", MetricDataType.Double, (double) n, 0L, n, n));
    }

    private final class Running {
        final ReconnectSession session;
        final SampleStore store;
        final SessionNumbers numbers;
        final Thread thread;
        final AtomicReference<Object> end = new AtomicReference<>();

        Running(boolean stored, long marginMs, long retryMs, int batch) throws Exception {
            store = stored ? SampleStore.open(dir, "g", "e", "d", 10_000_000, 1_000_000_000L) : null;
            numbers = stored ? SessionNumbers.open(dir.resolve("session"), "g", "e", births, -1)
                    : SessionNumbers.inMemory(births);
            session = new ReconnectSession(broker, new RegistryWatch(verifier, verifier.verify(),
                    new RegistryWatch.Options(verifyEveryMs, 5_000, recheckMs, 3, 0)), ReconnectSessionTest.this::read,
                    "g", "e", store, numbers,
                    new ReconnectSession.Options(10, 0, "host", marginMs, batch, retryMs, firstWaitMs, 4 * firstWaitMs, 60_000,
                            200));
            if (clock != null) {
                session.clock = clock;
            }
            thread = new Thread(() -> {
                try {
                    end.set(session.run());
                } catch (Throwable t) {
                    end.set(t);
                } finally {
                    numbers.close();
                    try {
                        if (store != null) {
                            store.close();
                        }
                    } catch (IOException e) {
                        end.set(e);
                    }
                }
            });
            thread.start();
            started.add(this);
        }

        String stream() {
            return session.stream();
        }

        Object stop() throws Exception {
            session.requestStop();
            thread.join(10_000);
            return end.get();
        }
    }

    /** SB1, SB4 and SB5, for whatever a test here made the session send. */
    @AfterEach
    void everyMessageCarriesTheNumberOfItsBirth() throws Exception {
        stopAll();
        java.util.Set<String> used = new java.util.HashSet<>();
        String current = null;
        for (int i = 0; i < broker.raw.size(); i++) {
            SparkplugBPayload p = decode(broker.raw.get(i));
            String type = broker.got.get(i).type();
            List<String> numbers = new ArrayList<>();
            for (Metric m : p.getMetrics()) {
                String n = BirthNumbers.of(m);
                numbers.add(n == null ? "none" : n);
            }
            if (type.equals("NBIRTH")) {
                current = numbers.get(0);
                assertEquals(births, !current.equals("none"));
                assertTrue(!births || used.add(current), "used twice: " + current);
            }
            assertEquals(type.equals("NDEATH") ? "none" : current, numbers.remove(0), type);
            assertTrue(numbers.stream().allMatch("none"::equals), "on metric 0 only: " + type);
        }
    }

    void stopAll() throws Exception {
        for (Running r : started) {
            r.stop();
        }
    }

    private static void await(String what, BooleanSupplier c) throws InterruptedException {
        long end = System.nanoTime() + 10_000_000_000L;
        while (!c.getAsBoolean()) {
            assertTrue(System.nanoTime() < end, "never: " + what);
            Thread.sleep(5);
        }
    }

    private void awaitNoHole(Running r) throws InterruptedException {
        await("all numbers of " + r.stream() + ", got " + broker.numbers(r.stream()), () -> {
            TreeSet<Long> n = broker.numbers(r.stream());
            return !n.isEmpty() && n.first() == 0 && n.size() == n.last() + 1;
        });
    }

    /** The same number always carries the same value (W11, W23). */
    private void noConflict() {
        TreeMap<String, Object> seen = new TreeMap<>();
        synchronized (broker) {
            for (Got g : broker.of("DDATA")) {
                Object before = seen.putIfAbsent(g.stream() + "/" + g.number(), String.valueOf(g.value()));
                assertTrue(before == null || before.equals(String.valueOf(g.value())), "conflict at " + g);
            }
        }
    }

    @Test
    void aLostBrokerIsANewSessionWithTheNextBdSeqAndEverySampleArrives() throws Exception {
        Running r = new Running(true, 200, 0, 5);
        await("live data", () -> broker.max(r.stream()) >= 5);
        broker.drop();
        long atDrop = broker.max(r.stream());
        await("retries", () -> broker.connects >= 3);
        Thread.sleep(100);
        assertEquals(atDrop, broker.max(r.stream()));
        broker.set(() -> broker.up = true);
        await("second birth", () -> broker.of("NBIRTH").size() == 2);
        await("live again", () -> broker.max(r.stream()) > atDrop + 10);
        awaitNoHole(r);
        noConflict();
        assertEquals(0L, broker.of("NBIRTH").get(0).bdSeq());
        long second = (Long) broker.of("NBIRTH").get(1).bdSeq();
        assertEquals(broker.wills.get(1), second, "the birth names its own Will");
        assertEquals(broker.connects - 1, second, "one bdSeq per attempt");
        synchronized (broker) {
            int birth = broker.got.lastIndexOf(broker.of("NBIRTH").get(1));
            List<Got> session = broker.got.subList(birth, broker.got.size());
            for (int i = 0; i < session.size(); i++) {
                assertEquals(i % 256, session.get(i).seq(), "seq restarts and has no gap, replays included");
            }
            assertTrue(session.stream().filter(Got::replay).count() > 0);
            List<Long> replayed = session.stream().filter(Got::replay).map(Got::number).toList();
            assertEquals(replayed.stream().sorted().toList(), replayed, "replayed in ascending order");
        }
        assertEquals(0, r.stop());
        assertEquals("NDEATH", broker.got.get(broker.got.size() - 1).type());
    }

    @Test
    void withoutAStoreTheHoleShows() throws Exception {
        Running r = new Running(false, 200, 0, 5);
        await("live data", () -> broker.max(r.stream()) >= 5);
        broker.drop();
        long atDrop = broker.max(r.stream());
        Thread.sleep(150);
        broker.set(() -> broker.up = true);
        await("live again", () -> broker.max(r.stream()) > atDrop + 5);
        TreeSet<Long> n = broker.numbers(r.stream());
        assertTrue(n.size() < n.last() + 1, "the control: a loss is really a loss here");
        assertTrue(broker.of("DDATA").stream().noneMatch(Got::replay));
    }

    @Test
    void whatADeadLinkSwallowedBeforeItWasNoticedIsSentAgain() throws Exception {
        Running r = new Running(true, 400, 0, 50);
        await("live data", () -> broker.max(r.stream()) >= 5);
        broker.set(() -> broker.swallow = true);
        Thread.sleep(150);
        broker.set(() -> broker.swallow = false);
        broker.set(() -> broker.failPublish = true);
        await("second birth", () -> broker.of("NBIRTH").size() == 2);
        awaitNoHole(r);
        noConflict();
    }

    @Test
    void aBreakDuringTheReplayAndOneRightAfterItLoseNothing() throws Exception {
        Running r = new Running(true, 300, 0, 2);
        await("live data", () -> broker.max(r.stream()) >= 3);
        broker.drop();
        Thread.sleep(400);
        broker.set(() -> broker.up = true);
        await("replay begins", () -> broker.of("DDATA").stream().anyMatch(Got::replay));
        broker.drop();
        Thread.sleep(50);
        broker.set(() -> broker.up = true);
        awaitNoHole(r);
        // the end of the replay disappears in a link that dies unnoticed
        int births = broker.of("NBIRTH").size();
        broker.set(() -> broker.swallow = true);
        Thread.sleep(80);
        broker.set(() -> broker.swallow = false);
        broker.drop();
        broker.set(() -> broker.up = true);
        await("another birth", () -> broker.of("NBIRTH").size() > births);
        awaitNoHole(r);
        noConflict();
    }

    @Test
    void whatTheDiskDoesNotGiveBackAtFirstIsSentLater() throws Exception {
        Running r = new Running(true, 100, 0, 5);
        await("live data", () -> broker.max(r.stream()) >= 3);
        broker.drop();
        Thread.sleep(200);
        Path segments = dir.resolve("segments");
        Path file;
        try (var l = Files.list(segments)) {
            file = l.toList().get(0);
        }
        Path away = dir.resolve("away");
        try {
            Files.move(file, away);
        } catch (IOException e) {
            Assumptions.abort("this platform does not move an open file");
        }
        int births = broker.of("NBIRTH").size();
        broker.set(() -> broker.up = true);
        await("a session", () -> broker.of("NBIRTH").size() > births);
        Thread.sleep(300);
        assertTrue(broker.of("DDATA").stream().noneMatch(g -> g.replay() && g.number() > 3), "it could not be read");
        Files.move(away, file);
        awaitNoHole(r);
        noConflict();
    }

    /** The link has been dead for longer than the margin when the loop, held in a read, gets to publish again. */
    private void breaksBehind(Running r) throws Exception {
        Thread.sleep(700);
        broker.drop();
        long lost;
        synchronized (broker) {
            lost = broker.highestSwallowed;
            broker.swallow = false;
            broker.up = true;
        }
        assertTrue(lost > broker.max(r.stream()));
        releaseRead();
        await("a number after " + lost, () -> broker.max(r.stream()) > lost);
        awaitNoHole(r);
        noConflict();
    }

    @Test
    void aBreakFoundOutLateStillCountsFromWhenItHappened() throws Exception {
        Running r = new Running(true, 300, 0, 5);
        await("live data", () -> broker.max(r.stream()) >= 5);
        broker.set(() -> broker.swallow = true);
        await("lost data", () -> broker.lost(r.stream()) >= 3);
        holdRead();
        breaksBehind(r);
    }

    @Test
    void aBreakFoundOutByARebirthCountsFromWhenItHappened() throws Exception {
        Running r = new Running(true, 300, 0, 5);
        await("live data", () -> broker.max(r.stream()) >= 5);
        broker.set(() -> broker.swallow = true);
        await("lost data", () -> broker.lost(r.stream()) >= 3);
        holdRead();
        broker.set(() -> broker.current.events.accept(new EdgeSession.Rebirth()));
        java.util.concurrent.CountDownLatch regular = readGate;
        readHeld = false;
        readGate = new java.util.concurrent.CountDownLatch(1);
        regular.countDown();
        await("the read of the birth", () -> readHeld);
        breaksBehind(r);
    }

    @Test
    void anInstanceThatMovedToAnotherDeviceEndsTheSession() throws Exception {
        verifyEveryMs = 50;
        Running r = new Running(true, 100, 0, 5);
        await("live data", () -> broker.max(r.stream()) >= 3);
        verifiedDevice = "other";
        r.thread.join(5_000);
        assertEquals(1, r.end.get());
        assertEquals("NDEATH", broker.got.get(broker.got.size() - 1).type());
    }

    @Test
    void aLinkThatKeepsBreakingStillGetsAhead() throws Exception {
        Running r = new Running(true, 60, 0, 2);
        await("live data", () -> broker.max(r.stream()) >= 3);
        broker.drop();
        Thread.sleep(600);
        for (int i = 0; i < 6; i++) {
            int births = broker.of("NBIRTH").size();
            broker.set(() -> broker.up = true);
            await("a session", () -> broker.of("NBIRTH").size() > births);
            Thread.sleep(150);
            broker.drop();
        }
        broker.set(() -> broker.up = true);
        awaitNoHole(r);
        noConflict();
        long early = broker.of("DDATA").stream().filter(g -> g.replay() && g.number() == 5).count();
        assertTrue(early <= 2, "a sample delivered long ago is not sent in every session, but was " + early + " times");
    }

    /** With --no-birth-number: a session, a new connection and a Rebirth without any birth number (checked after the test). */
    @Test
    void withoutNumbersTheSessionRunsAsBefore() throws Exception {
        births = false;
        Running r = new Running(true, 5_000, 0, 50);
        await("live data", () -> broker.max(r.stream()) >= 3);
        broker.set(() -> broker.current.events.accept(new EdgeSession.Rebirth()));
        await("rebirth", () -> broker.of("NBIRTH").size() >= 2);
        broker.set(() -> broker.current.events.accept(new EdgeSession.ConnectionLost("test")));
        await("new session", () -> broker.of("NBIRTH").size() >= 3);
        assertEquals(List.of(0L, 1L), broker.wills);
    }

    @Test
    void aRebirthWaitsForATimeOfItsOwn() throws Exception {
        java.util.concurrent.atomic.AtomicLong calls = new java.util.concurrent.atomic.AtomicLong();
        clock = new BirthClock(() -> 1000 + calls.getAndIncrement() / 4);
        new Running(false, 5_000, 0, 50);
        await("birth", () -> !broker.of("DBIRTH").isEmpty());
        broker.set(() -> broker.current.events.accept(new EdgeSession.Rebirth()));
        await("rebirth", () -> broker.of("NBIRTH").size() >= 2);
        assertEquals(List.of(1000L, 1001L), broker.of("NBIRTH").stream().map(Got::publishTs).toList());
    }

    @Test
    void aNumberedBirthNeedsAMemberToCarryTheNumber() throws Exception {
        emptyRead = true;
        new Running(false, 5_000, 0, 50);
        await("attempts", () -> broker.connects >= 3);
        assertEquals(0, broker.of("NBIRTH").size());
        emptyRead = false;
        await("birth", () -> !broker.of("DBIRTH").isEmpty());
    }

    /** SB9 counts CONNECT packets: a refused one takes a bdSeq, an attempt that reached no broker does not. */
    @Test
    void onlyAConnectThatLeftTakesABdSeq() throws Exception {
        broker.up = false;
        broker.unreachable = true;
        new Running(true, 5_000, 0, 50);
        await("attempts", () -> broker.connects >= 3);
        broker.set(() -> broker.up = true);
        await("birth", () -> !broker.of("NBIRTH").isEmpty());
        assertEquals(List.of(0L), broker.wills);
    }

    /** The session ends before it has looked at the failure. */
    @Test
    void anAttemptThatNeverLeftTakesNoBdSeqAtTheEndEither() throws Exception {
        broker.up = false;
        broker.unreachable = true;
        SessionNumbers numbers = SessionNumbers.inMemory(true);
        new ReconnectSession(broker, RegistryWatchTest.watch(verifier), this::read, "g", "e", null, numbers,
                new ReconnectSession.Options(10, 1, "host", 0, 50, 0, 20, 80, 60_000, 200)).run();
        assertEquals(1, broker.connects);
        assertEquals(0, numbers.nextBdSeq());
    }

    /** SB9: the host goes offline, and the connection is lost before the NDEATH; the next CONNECT still waits. */
    @Test
    void aConnectionThatFailsAtItsOrderlyEndIsWaitedFor() throws Exception {
        firstWaitMs = 400;
        new Running(true, 200, 0, 50);
        await("live data", () -> !broker.of("DDATA").isEmpty());
        long lost = System.nanoTime();
        broker.set(() -> {
            broker.failDeath = true;
            broker.current.events.accept(new EdgeSession.HostState(false, 2));
        });
        await("the next CONNECT", () -> broker.connects == 2);
        assertTrue(broker.lastConnectAt - lost >= 400_000_000L, (broker.lastConnectAt - lost) + " ns");
    }

    @Test
    void samplesTakenBeforeTheFirstConnectionArrive() throws Exception {
        broker.up = false;
        Running r = new Running(true, 200, 0, 50);
        await("attempts", () -> broker.connects >= 3);
        broker.set(() -> broker.up = true);
        await("data", () -> broker.max(r.stream()) > 10);
        awaitNoHole(r);
        assertTrue(broker.of("DDATA").stream().anyMatch(g -> g.replay() && g.number() == 0));
    }

    @Test
    void aNewProcessSendsTheOldStreamUnderItsOwnNumbers() throws Exception {
        Running a = new Running(true, 5_000, 0, 50);
        await("live data", () -> broker.max(a.stream()) >= 3);
        broker.set(() -> broker.swallow = true);
        await("a lost end", () -> {
            synchronized (broker) {
                return broker.swallowed >= 10;
            }
        });
        a.session.requestStop();
        a.thread.join(10_000);
        long last = a.session.cycles() - 1;
        broker.set(() -> broker.swallow = false);
        long wills = broker.wills.get(broker.wills.size() - 1);
        Running b = new Running(true, 5_000, 0, 50);
        await("new live data", () -> broker.max(b.stream()) >= 3);
        await("the old end", () -> broker.max(a.stream()) == last);
        awaitNoHole(a);
        awaitNoHole(b);
        assertNotEquals(a.stream(), b.stream());
        assertEquals(wills + 1, broker.of("NBIRTH").get(1).bdSeq(), "bdSeq goes on across processes");
        noConflict();
    }

    @Test
    void theHostGoingAwayStopsPublishingNotSampling() throws Exception {
        Running r = new Running(true, 200, 0, 50);
        await("live data", () -> broker.max(r.stream()) >= 3);
        broker.set(() -> {
            broker.host = false;
            broker.current.events.accept(new EdgeSession.HostState(false, 2));
        });
        await("death", () -> broker.of("NDEATH").size() == 1);
        await("waiting", () -> r.session.state() == ReconnectSession.State.WAITING_HOST);
        long before = broker.max(r.stream());
        Thread.sleep(150);
        assertEquals(before, broker.max(r.stream()));
        assertEquals(1, broker.of("NBIRTH").size());
        broker.set(() -> {
            broker.host = true;
            broker.current.events.accept(new EdgeSession.HostState(true, 3));
        });
        await("live again", () -> broker.max(r.stream()) > before + 10);
        awaitNoHole(r);
        assertEquals(1L, broker.of("NBIRTH").get(1).bdSeq());
    }

    @Test
    void samplesOfAnotherDefinitionAreNeverSent() throws Exception {
        Running r = new Running(true, 200, 0, 50);
        await("live data", () -> broker.max(r.stream()) >= 3);
        broker.drop();
        Thread.sleep(150);
        long old = r.session.cycles();
        definition = def("2.0.0");
        broker.set(() -> broker.up = true);
        await("live again", () -> broker.max(r.stream()) > old + 10);
        Thread.sleep(100);
        synchronized (broker) {
            int birth = broker.got.lastIndexOf(broker.of("NBIRTH").get(1));
            assertTrue(broker.got.subList(birth, broker.got.size()).stream().noneMatch(Got::replay),
                    "every sample owed was read under 1.0.0");
        }
        assertEquals(2, broker.of("NBIRTH").size());
    }

    @Test
    void aDefinitionThatNoLongerVerifiesEndsTheSession() throws Exception {
        verifyEveryMs = 50;
        Running r = new Running(true, 200, 0, 50);
        await("live data", () -> broker.max(r.stream()) >= 3);
        valid = false;
        r.thread.join(5_000);
        assertEquals(1, r.end.get());
        assertEquals("NDEATH", broker.got.get(broker.got.size() - 1).type());
    }

    /** SB8: the registry offers another definition by then, which passes. */
    @Test
    void aRevokedApprovalOfTheCurrentBirthEndsTheSession() throws Exception {
        verifyEveryMs = 50;
        Running r = new Running(true, 200, 0, 50);
        await("live data", () -> broker.max(r.stream()) >= 3);
        approval = "2";
        useFromNow(def("2.0.0"));
        revoked = "1";
        r.thread.join(5_000);
        assertEquals(1, r.end.get());
        assertEquals("NDEATH", broker.got.get(broker.got.size() - 1).type());
    }

    /** The samples read without a connection are still of the first definition. */
    @Test
    void soItDoesWithoutAConnection() throws Exception {
        verifyEveryMs = 50;
        Running r = new Running(true, 200, 0, 50);
        await("live data", () -> broker.max(r.stream()) >= 3);
        broker.drop();
        approval = "2";
        useFromNow(def("2.0.0"));
        revoked = "1";
        r.thread.join(5_000);
        assertEquals(1, r.end.get());
    }

    @Test
    void afterARebirthTheApprovalBeforeItDoesNotMatter() throws Exception {
        verifyEveryMs = 50;
        Running r = new Running(true, 200, 0, 50);
        await("live data", () -> broker.max(r.stream()) >= 3);
        approval = "2";
        useFromNow(definition);   // the same one, signed anew
        broker.current.events.accept(new EdgeSession.Rebirth());
        await("rebirth", () -> broker.of("NBIRTH").size() == 2);
        revoked = "1";
        int from = verified;
        await("more checks", () -> verified > from + 10);
        assertEquals(null, r.end.get());
    }

    @Test
    void itEndsWithoutAConnectionToo() throws Exception {
        verifyEveryMs = 50;
        Running r = new Running(true, 200, 0, 50);
        await("live data", () -> broker.max(r.stream()) >= 3);
        broker.drop();
        valid = false;
        r.thread.join(5_000);
        assertEquals(1, r.end.get());
        assertEquals(0, broker.of("NDEATH").size(), "the broker has the Will");
    }

    /** SB7, with and without a store: asked for during a read, that sample goes out after the birth, as an old one. */
    @Test
    void nothingIsSentBetweenARebirthRequestAndItsBirth() throws Exception {
        for (boolean stored : new boolean[] {true, false}) {
            Running r = new Running(stored, 5_000, 0, 50);
            await("live data", () -> broker.max(r.stream()) >= 3);
            int births = broker.of("NBIRTH").size();
            holdRead();
            long held;
            int from;
            synchronized (broker) {
                held = broker.max(r.stream()) + 1;
                from = broker.got.size();
                broker.current.events.accept(new EdgeSession.Rebirth());
                broker.current.events.accept(new EdgeSession.Rebirth());
            }
            releaseRead();
            await("the held sample", () -> broker.of("DDATA").stream().anyMatch(g -> g.number() == held
                    && g.stream().equals(r.stream()) && g.replay()));
            synchronized (broker) {
                assertEquals(List.of("NBIRTH", "DBIRTH"),
                        broker.got.subList(from, broker.got.size()).stream().limit(2).map(Got::type).toList());
            }
            await("no number left out", () -> {
                TreeSet<Long> sent = broker.numbers(r.stream());   // without a store the first one may be after 0
                return sent.size() == sent.last() - sent.first() + 1;
            });
            assertEquals(births + 1, broker.of("NBIRTH").size(), "two waiting requests, one birth");
            r.stop();
        }
    }

    /** SB7: the second request arrives during the first birth, so what the first one held back waits for both. */
    @Test
    void aHeldSampleWaitsForTheLastBirthThatWasAskedFor() throws Exception {
        Running r = new Running(false, 5_000, 0, 50);
        await("live data", () -> broker.max(r.stream()) >= 0);
        holdRead();
        int from;
        synchronized (broker) {
            from = broker.got.size();
            broker.dbirth = () -> broker.current.events.accept(new EdgeSession.Rebirth());
            broker.current.events.accept(new EdgeSession.Rebirth());
        }
        releaseRead();
        await("the held sample", () -> broker.of("DDATA").stream().anyMatch(Got::replay));
        synchronized (broker) {
            assertEquals(List.of("NBIRTH", "DBIRTH", "NBIRTH", "DBIRTH", "DDATA"),
                    broker.got.subList(from, broker.got.size()).stream().limit(5).map(Got::type).toList());
        }
    }

    /** SB7: asked for while a stored sample is read from the disk. */
    @Test
    void noReplayLeavesAfterARequestDuringTheDiskRead() throws Exception {
        Running r = new Running(true, 200, 0, 50);
        await("live data", () -> broker.max(r.stream()) >= 3);
        java.util.concurrent.atomic.AtomicInteger at = new java.util.concurrent.atomic.AtomicInteger(-1);
        broker.drop();
        Thread.sleep(100);
        r.session.storeRead = () -> {   // set while no replay runs, the one of the start included
            synchronized (broker) {
                if (at.get() < 0) {
                    at.set(broker.got.size());
                    broker.current.events.accept(new EdgeSession.Rebirth());
                }
            }
        };
        broker.set(() -> broker.up = true);
        await("the replay", () -> at.get() >= 0 && broker.of("NBIRTH").size() == 3);
        awaitNoHole(r);
        synchronized (broker) {
            assertEquals("NBIRTH", broker.got.get(at.get()).type());
        }
    }

    /** The definition comes back only on a later connection, long after the replay of everything else ended. */
    @Test
    void parkedSamplesOutliveAConnectionToo() throws Exception {
        verifyEveryMs = 10;
        Running r = new Running(true, 100, 0, 1);
        await("live data", () -> broker.max(r.stream()) >= 3);
        broker.drop();
        Thread.sleep(500);
        broker.set(() -> broker.up = true);
        await("live again", () -> broker.max(r.stream()) > 10);
        long owed = broker.max(r.stream());
        useFromNow(def("2.0.0"));
        int births = broker.of("NBIRTH").size();
        broker.current.events.accept(new EdgeSession.Rebirth());
        await("rebirth", () -> broker.of("NBIRTH").size() == births + 1);
        assertTrue(broker.numbers(r.stream()).headSet(owed, true).size() <= owed, "the replay was still under way");
        long at = broker.max(r.stream());
        await("the margin to pass", () -> broker.max(r.stream()) > at + 30);
        useFromNow(def("1.0.0"));
        broker.drop();
        Thread.sleep(50);
        broker.set(() -> broker.up = true);
        await("everything owed", () -> broker.numbers(r.stream()).headSet(owed, true).size() == owed + 1);
        noConflict();
    }

    /** SB8: confirmed while a sample is read; it is stored, and neither it nor a replay leaves any more. */
    @Test
    void noDataLeavesOnceTheInputsAreRefusedWithinACycle() throws Exception {
        refusedWithinACycle(false);
    }

    /** The same with a birth asked for, which would otherwise come next. */
    @Test
    void noBirthLeavesOnceTheInputsAreRefusedWithinACycle() throws Exception {
        refusedWithinACycle(true);
    }

    private void refusedWithinACycle(boolean rebirth) throws Exception {
        verifyEveryMs = 10;
        Running r = new Running(true, 60_000, 0, 1);
        await("live data", () -> broker.max(r.stream()) >= 10);
        broker.drop();
        Thread.sleep(300);
        broker.set(() -> broker.up = true);
        await("a second session, with its replay to do", () -> broker.of("DBIRTH").size() == 2);
        holdRead();
        long stored = r.store.nextOrdinal();
        int sent = broker.of("DDATA").size();
        int births = broker.of("NBIRTH").size();
        valid = false;
        Thread.sleep(500);   // three mismatches, 20 ms apart
        if (rebirth) {
            broker.current.events.accept(new EdgeSession.Rebirth());
        }
        releaseRead();
        r.thread.join(10_000);
        assertEquals(1, r.end.get());
        assertEquals(sent, broker.of("DDATA").size());
        assertEquals(births, broker.of("NBIRTH").size());
        assertEquals(stored + 1, r.store.nextOrdinal());
        assertEquals("NDEATH", broker.got.get(broker.got.size() - 1).type());
    }

    /** SB8: confirmed while the birth itself reads its samples. */
    @Test
    void noBirthLeavesOnceTheInputsAreRefusedDuringItsRead() throws Exception {
        verifyEveryMs = 10;
        Running r = new Running(false, 5_000, 0, 50);
        await("live data", () -> broker.max(r.stream()) >= 0);
        holdRead();
        broker.current.events.accept(new EdgeSession.Rebirth());
        java.util.concurrent.CountDownLatch cycle = readGate;
        readHeld = false;
        readGate = new java.util.concurrent.CountDownLatch(1);
        cycle.countDown();
        await("the read of the birth", () -> readHeld);   // the request is handled before the next cycle
        valid = false;
        Thread.sleep(500);   // three mismatches, 20 ms apart
        releaseRead();
        r.thread.join(10_000);
        assertEquals(1, r.end.get());
        assertEquals(1, broker.of("NBIRTH").size());
        assertEquals("NDEATH", broker.got.get(broker.got.size() - 1).type());
    }

    /** SB8: the host comes while the registry is in doubt; the birth waits until that is over. */
    @Test
    void aHostThatComesDuringAMismatchGetsNoBirthYet() throws Exception {
        verifyEveryMs = 10;
        recheckMs = 60_000;
        broker.host = null;
        Running r = new Running(false, 5_000, 0, 50);
        await("a connection", () -> broker.current != null && broker.current.open);
        useFromNow(DEF);   // verified for this connection
        valid = false;
        Thread.sleep(200);
        broker.current.events.accept(new EdgeSession.HostState(true, 1));
        Thread.sleep(200);
        assertTrue(broker.of("NBIRTH").isEmpty());
        assertTrue(r.thread.isAlive());
    }

    private void holdRead() throws InterruptedException {
        readHeld = false;
        readGate = new java.util.concurrent.CountDownLatch(1);
        await("a read under way", () -> readHeld);
    }

    private void releaseRead() {
        java.util.concurrent.CountDownLatch g = readGate;
        readGate = null;
        g.countDown();
    }

    /** Nothing can be owed without a store, whatever definition the next birth has. */
    @Test
    void aRebirthWithAnotherDefinitionNeedsNoStore() throws Exception {
        verifyEveryMs = 10;
        Running r = new Running(false, 5_000, 0, 50);
        await("live data", () -> broker.max(r.stream()) >= 0);
        useFromNow(def("2.0.0"));
        broker.current.events.accept(new EdgeSession.Rebirth());
        await("the second birth", () -> broker.of("DBIRTH").size() == 2);
        long at = broker.max(r.stream());
        await("data after it", () -> broker.max(r.stream()) > at + 3);
        assertEquals(0, r.stop());
    }

    /** Parked while nothing else is owed, then the process ends: the next one starts under the old definition. */
    @Test
    void aSampleParkedAfterTheReplayIsSentByTheNextProcess() throws Exception {
        verifyEveryMs = 10;
        Running r = new Running(true, 50, 0, 50);
        await("the first replay to be over", () -> broker.max(r.stream()) >= 0 && r.store.replayFrom() < 0);
        useFromNow(def("2.0.0"));
        holdRead();
        long number = broker.max(r.stream()) + 1;
        broker.current.events.accept(new EdgeSession.Rebirth());
        releaseRead();
        await("much later", () -> broker.max(r.stream()) > number + 30);
        assertFalse(broker.numbers(r.stream()).contains(number));
        assertEquals(0, r.stop());

        definition = def("1.0.0");
        Running next = new Running(true, 50, 0, 50);
        await("the parked sample", () -> broker.numbers(r.stream()).contains(number));
        noConflict();
        next.stop();
    }

    /** Returns once the session has it as the latest. */
    private void useFromNow(byte[] d) throws InterruptedException {
        definition = d;
        int n = verified;
        await("two more verifications", () -> verified > n + 1);
    }

    /** What is owed under a definition that is gone for a while is sent once that definition is back. */
    @Test
    void theOwedSamplesOutliveAnotherDefinition() throws Exception {
        verifyEveryMs = 10;
        Running r = new Running(true, 200, 0, 1);
        await("live data", () -> broker.max(r.stream()) >= 3);
        broker.drop();
        Thread.sleep(800);
        broker.set(() -> broker.up = true);
        await("second birth", () -> broker.of("NBIRTH").size() == 2);
        await("live again", () -> broker.max(r.stream()) > 20);
        long owed = broker.max(r.stream());
        for (String version : List.of("2.0.0", "1.0.0")) {
            int births = broker.of("NBIRTH").size();
            useFromNow(def(version));
            broker.current.events.accept(new EdgeSession.Rebirth());
            await("rebirth", () -> broker.of("NBIRTH").size() == births + 1);
        }
        assertTrue(broker.numbers(r.stream()).headSet(owed, true).size() <= owed, "the replay was still under way");
        // A sample read under 2.0.0 while its last birth was being replaced stays unsent; its number is in the alarm.
        await("everything owed", () -> broker.numbers(r.stream()).headSet(owed, true).size() == owed + 1);
        noConflict();
    }

    /** SB8: used from the next birth. */
    @Test
    void aChangedDefinitionWaitsForTheNextBirth() throws Exception {
        verifyEveryMs = 30;
        Running r = new Running(true, 200, 0, 50);
        await("live data", () -> broker.max(r.stream()) >= 3);
        useFromNow(def("2.0.0"));
        long at = broker.max(r.stream());
        await("more data", () -> broker.max(r.stream()) > at + 20);
        assertEquals(1, broker.of("NBIRTH").size(), "Muninn sends no birth on its own yet");
        broker.current.events.accept(new EdgeSession.Rebirth());
        await("rebirth", () -> broker.of("NBIRTH").size() == 2);
        SparkplugBPayload p;
        synchronized (broker) {
            p = decode(broker.raw.get(broker.got.lastIndexOf(broker.of("NBIRTH").get(1))));
        }
        org.junit.jupiter.api.Assertions.assertArrayEquals(def("2.0.0"),
                (byte[]) metric(p, SparkplugCodec.GOVERNED_DEFINITION));
    }

    @Test
    void aRebirthCommandKeepsTheConnectionAndTheNumbers() throws Exception {
        Running r = new Running(true, 200, 0, 50);
        await("live data", () -> broker.max(r.stream()) >= 3);
        broker.current.events.accept(new EdgeSession.Rebirth());
        await("rebirth", () -> broker.of("NBIRTH").size() == 2);
        await("data", () -> broker.max(r.stream()) >= 10);
        assertEquals(1, broker.connects);
        assertEquals(broker.of("NBIRTH").get(0).bdSeq(), broker.of("NBIRTH").get(1).bdSeq());
        awaitNoHole(r);
    }

    @Test
    void aSignalOfAnEarlierConnectionChangesNothing() throws Exception {
        Running r = new Running(true, 200, 0, 50);
        await("live data", () -> broker.max(r.stream()) >= 3);
        Broker.LinkImpl first = broker.current;
        broker.drop();
        broker.set(() -> broker.up = true);
        await("second birth", () -> broker.of("NBIRTH").size() == 2);
        first.events.accept(new EdgeSession.ConnectionLost("late"));
        Thread.sleep(150);
        assertEquals(2, broker.of("NBIRTH").size());
        assertEquals(ReconnectSession.State.LIVE, r.session.state());
    }

    @Test
    void aPlantThatIsAwayGivesNumberedMissingReadings() throws Exception {
        Running r = new Running(true, 200, 0, 50);
        await("live data", () -> broker.max(r.stream()) >= 3);
        plantDown = true;
        await("missing", () -> broker.of("DDATA").stream().filter(Got::missing).count() >= 3);
        plantDown = false;
        long n = broker.max(r.stream());
        await("values again", () -> broker.of("DDATA").stream().anyMatch(g -> g.number() > n && !g.missing()));
        awaitNoHole(r);
    }

    // --- store confirmations -------------------------------------------------------------------------

    private static String confirmation(String stream, String ranges, Long unborn) {
        return "{\"version\":1,\"sample_stream\":\"" + stream + "\",\"stored\":" + ranges
                + (unborn == null ? "" : ",\"unborn_publish_ts\":" + unborn) + "}";
    }

    private long sends(long number) {
        synchronized (broker) {
            return broker.of("DDATA").stream().filter(g -> g.number() == number).count();
        }
    }

    @Test
    void anUnconfirmedSampleIsSentAgainOnlyWhileOthersAreConfirmed() throws Exception {
        Running r = new Running(true, 200, 100, 50);
        await("live data", () -> broker.max(r.stream()) >= 10);
        assertTrue(broker.subscriptions.contains("yggdrasil/stored/v1/e/d"));
        Thread.sleep(300);
        assertTrue(broker.of("DDATA").stream().noneMatch(g -> g.number() >= 3 && g.replay()),
                "no confirmations at all: nothing is repeated but what was read before the first birth");
        // a hole at 4, on a link that never broke
        long until = broker.max(r.stream());
        broker.confirm(confirmation(r.stream(), "[[0,3],[5," + until + "]]", null));
        await("4 again", () -> sends(4) == 2);
        broker.confirm(confirmation(r.stream(), "[[0," + broker.max(r.stream()) + "]]", null));
        long sent = sends(4);
        Thread.sleep(300);
        assertEquals(sent, sends(4), "confirmed: not again");
        assertEquals(1, sends(3));
        assertEquals(1, broker.connects);
    }

    @Test
    void aConfirmationThatCannotBeRightIsIgnored() throws Exception {
        Running r = new Running(true, 200, 100, 50);
        await("live data", () -> broker.max(r.stream()) >= 5);
        broker.confirm(confirmation(r.stream(), "[[0,1000000]]", null));
        broker.confirm(confirmation("11111111-1111-1111-1111-111111111111", "[[0,3]]", null));
        broker.confirm("{}");
        String good = confirmation(r.stream(), "[[0,1]]", null);
        broker.confirm(good + " {}");
        broker.confirm(good.replace("\"stored\"", "\"stored\":[],\"stored\""));
        broker.confirm(good.replace("\"version\"", "\"extra\":1,\"version\""));
        Thread.sleep(200);
        assertEquals(0, r.stop());
        try (SampleStore s = SampleStore.open(dir, "g", "e", "d", 10_000_000, 1_000_000_000L)) {
            assertFalse(s.entries().stream().anyMatch(e -> e.confirmed));
            assertEquals(r.session.cycles(), s.entries().size(), "and nothing outside deletes a sample");
        }
    }

    @Test
    void aBridgeWithoutTheBirthGetsANewSessionOnce() throws Exception {
        Running r = new Running(true, 200, 100, 50);
        await("live data", () -> broker.max(r.stream()) >= 5);
        long stale = broker.of("NBIRTH").get(0).publishTs() - 1;
        broker.confirm(confirmation(r.stream(), "[]", stale));
        Thread.sleep(100);
        assertEquals(1, broker.of("NBIRTH").size(), "refused before this birth: already answered");
        long now = System.currentTimeMillis();
        broker.confirm(confirmation(r.stream(), "[]", now));
        await("new session", () -> broker.of("NBIRTH").size() == 2);
        broker.confirm(confirmation(r.stream(), "[]", now));
        Thread.sleep(100);
        assertEquals(2, broker.of("NBIRTH").size());
        assertEquals(1, broker.of("NDEATH").size());
        assertEquals(1L, broker.of("NBIRTH").get(1).bdSeq());
        awaitNoHole(r);
    }
}
