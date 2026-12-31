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
        /** The next publish of a DDATA fails. */
        boolean failPublish;
        /** The connection breaks on an NDEATH. */
        boolean failDeath;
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
                        swallowed += type.equals("DDATA") ? 1 : 0;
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
    private int reads;
    private volatile boolean emptyRead;
    /** Whether the sessions number their births. */
    private boolean births = true;
    private BirthClock clock;
    private long firstWaitMs = 20;
    private final List<Running> started = new ArrayList<>();

    private final EdgeSession.Verifier verifier = () -> {
        if (!valid) {
            throw new ProvenanceException("tampered");
        }
        try {
            byte[] d = definition;
            return new EdgeSession.Birth(d, DefinitionJson.fromBytes(d), verifiedDevice);
        } catch (Exception e) {
            throw new ProvenanceException("parse", e);
        }
    };

    private List<SampledMember> read() throws Exception {
        if (plantDown) {
            throw new IOException("opc ua server away");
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
            session = new ReconnectSession(broker, verifier, ReconnectSessionTest.this::read, "g", "e",
                    verifier.verify(), store, numbers,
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

    @Test
    void aBreakFoundOutLateStillCountsFromWhenItHappened() throws Exception {
        Running r = new Running(true, 100, 0, 5);
        await("live data", () -> broker.max(r.stream()) >= 5);
        broker.set(() -> broker.swallow = true);
        Thread.sleep(60);
        readDelayMs = 500;          // the loop sits in a read, several margins long, when the break comes in
        Thread.sleep(30);
        broker.drop();
        readDelayMs = 0;
        broker.set(() -> {
            broker.swallow = false;
            broker.up = true;
        });
        awaitNoHole(r);
        noConflict();
    }

    @Test
    void anInstanceThatMovedToAnotherDeviceEndsTheSession() throws Exception {
        Running r = new Running(true, 100, 0, 5);
        await("live data", () -> broker.max(r.stream()) >= 3);
        verifiedDevice = "other";
        broker.current.events.accept(new EdgeSession.Rebirth());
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

    /** The default: a session, a new connection and a Rebirth without any birth number (checked after the test). */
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

        definition = new String(def("1.0.0"), StandardCharsets.UTF_8).replaceFirst("\\[\\{.*?\\}\\]", "[]")
                .getBytes(StandardCharsets.UTF_8);
        int before = broker.of("NBIRTH").size();
        broker.set(() -> broker.current.events.accept(new EdgeSession.Rebirth()));
        started.get(0).thread.join(10_000);
        assertEquals(1, started.get(0).end.get());
        assertEquals(before, broker.of("NBIRTH").size());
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
        new ReconnectSession(broker, verifier, this::read, "g", "e", verifier.verify(), null, numbers,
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
        Running r = new Running(true, 200, 0, 50);
        await("live data", () -> broker.max(r.stream()) >= 3);
        valid = false;
        broker.current.events.accept(new EdgeSession.Rebirth());
        r.thread.join(5_000);
        assertEquals(1, r.end.get());
        assertEquals("NDEATH", broker.got.get(broker.got.size() - 1).type());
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
