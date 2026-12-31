package yggdrasil.muninn;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static yggdrasil.muninn.JoiningFixtures.DEFINITION;
import static yggdrasil.muninn.JoiningFixtures.UDT;
import static yggdrasil.muninn.JoiningFixtures.config;
import static yggdrasil.muninn.JoiningFixtures.event;
import static yggdrasil.muninn.JoiningFixtures.meta;
import static yggdrasil.muninn.JoiningFixtures.n;
import static yggdrasil.muninn.JoiningFixtures.result;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The session with event records: numbering, order, disk before wire, and the bytes against the contract. */
class JoiningSessionTest {

    @TempDir
    Path dir;

    private final ReconnectSessionTest.Broker broker = new ReconnectSessionTest.Broker();
    private final QWireEventCasesTest contract = new QWireEventCasesTest();
    private final AtomicInteger openedStored = new AtomicInteger();
    private Running running;
    private volatile boolean refuse;

    private final class Running {
        final JoiningQueue queue;
        final ReconnectSession session;
        final Thread thread;
        final AtomicReference<Object> end = new AtomicReference<>();

        Running(String options, int capacity, long storeLimit) throws Exception {
            this(options, capacity, storeLimit, DEFINITION);
        }

        Running(String options, int capacity, long storeLimit, byte[] definition) throws Exception {
            queue = new JoiningQueue(capacity);
            EdgeSession.Birth birth = new EdgeSession.Birth(definition, DefinitionJson.fromBytes(definition), "d");
            SampleStore store = SampleStore.open(dir, "g", "e", "d", storeLimit, 1_000_000_000L);
            session = new ReconnectSession(broker, new RegistryWatch(() -> {
                if (refuse) {
                    throw new ProvenanceException("grant is gone");
                }
                return birth;
            }, birth, new RegistryWatch.Options(20, 5_000, 20, 3, 0)), new JoiningRecords(config(options), queue), "g", "e",
                    store, SessionNumbers.inMemory(true),
                    new ReconnectSession.Options(10, 0, "host", 60_000, 100, 300, 20, 80, 60_000, 200));
            thread = new Thread(() -> {
                try (store) {
                    end.set(session.run());
                } catch (Throwable t) {
                    end.set(t);
                }
            });
        }

        Running start() {
            thread.start();
            return this;
        }

        void opened() {
            queue.add(new JoiningQueue.Opened(openedStored::incrementAndGet));
        }

        void arrives(Map<String, Object> r) {
            queue.add(new JoiningQueue.Arrival(() -> event(r)));
        }

        Object stop() throws Exception {
            session.requestStop();
            thread.join(10_000);
            return end.get();
        }
    }

    @AfterEach
    void stop() throws Exception {
        if (running != null && running.thread.isAlive()) {
            running.stop();
        }
    }

    private static void await(String what, BooleanSupplier c) throws InterruptedException {
        long end = System.nanoTime() + 10_000_000_000L;
        while (!c.getAsBoolean()) {
            assertTrue(System.nanoTime() < end, "never: " + what);
            Thread.sleep(5);
        }
    }

    /** What each number of the stream carries, as "kind entry-or-id reason"; every message must satisfy the contract. */
    private Map<Long, String> records(String stream) throws Exception {
        Map<Long, String> out = new TreeMap<>();
        synchronized (broker) {
            for (int i = 0; i < broker.got.size(); i++) {
                if (!broker.got.get(i).type().equals("DDATA") || !stream.equals(broker.got.get(i).stream())) {
                    continue;
                }
                List<QWireEventCasesTest.M> ms = QWireEventCasesTest.decode(broker.raw.get(i));
                assertEquals("accepted", contract.judge(ms));
                Map<String, Object> by = new TreeMap<>();
                ms.forEach(m -> by.put(m.name(), m.value()));
                String what = by.containsKey("Intake/Entry")
                        ? by.get("Intake/Entry") + (by.get("Intake/Reason") == null ? "" : " " + by.get("Intake/Reason"))
                        : "result " + by.get("ResultId");
                String before = out.put(broker.got.get(i).number(), what);
                assertTrue(before == null || before.equals(what), "conflict");
            }
        }
        return out;
    }

    private void awaitRecords(int count) throws Exception {
        await(count + " records", () -> {
            try {
                return records(running.session.stream()).size() >= count;
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
    }

    private List<String> sent() throws Exception {
        Map<Long, String> r = records(running.session.stream());
        List<Long> numbers = new ArrayList<>();
        for (long i = 0; i < r.size(); i++) {
            numbers.add(i);
        }
        assertEquals(numbers, new ArrayList<>(r.keySet()), "no hole");
        return new ArrayList<>(r.values());
    }

    @Test
    void resultsAndIntakeEntriesShareOneNumberedStream() throws Exception {
        running = new Running("", 100, 10_000_000).start();
        running.opened();
        running.arrives(result("R1"));
        running.arrives(result("R1"));
        Map<String, Object> batch = result("B1");
        meta(batch).put("Classification", n(3));
        running.arrives(batch);
        running.queue.add(new JoiningQueue.Lost("queue-overflow"));
        running.arrives(result("R2"));
        awaitRecords(6);
        assertEquals(List.of("opened", "result R1", "result R1", "rejected unsupported-classification",
                "lost queue-overflow", "result R2"), sent());
        assertEquals(1, openedStored.get());
    }

    /** SB8: a refusal ends the sending first; what has arrived is stored for the next start. */
    @Test
    void aRefusalStoresWhatArrivedAndSendsNothingMore() throws Exception {
        running = new Running("", 100, 10_000_000).start();
        running.opened();
        awaitRecords(1);
        int sent;
        synchronized (broker) {   // the session cannot publish while this is held
            running.arrives(result("R1"));
            running.arrives(result("R2"));
            refuse = true;
            Thread.sleep(300);
            sent = broker.of("DDATA").size();
        }
        running.thread.join(10_000);
        assertEquals(1, running.end.get());
        // One publish may have been waiting for the broker when the refusal came.
        assertTrue(broker.of("DDATA").size() <= sent + 1, "sent after the refusal: " + broker.of("DDATA").size());
        assertEquals("NDEATH", broker.got.get(broker.got.size() - 1).type());
        try (SampleStore s = SampleStore.open(dir, "g", "e", "d", 10_000_000, 1_000_000_000L)) {
            assertEquals(3, s.entries().size());
        }
    }

    @Test
    void theBirthOnlyDeclares() throws Exception {
        running = new Running("", 100, 10_000_000).start();
        await("birth", () -> !broker.of("DBIRTH").isEmpty());
        byte[] raw;
        synchronized (broker) {
            raw = broker.raw.get(broker.got.indexOf(broker.of("DBIRTH").get(0)));
        }
        List<QWireEventCasesTest.M> ms = QWireEventCasesTest.decode(raw);
        assertEquals(UDT.members().size() + 6, ms.size());
        for (QWireEventCasesTest.M m : ms) {
            assertTrue(m.missing() && m.time() != null, m.name());
            for (String key : List.of("birth_stream", "birth_seq")) {
                assertEquals(m == ms.get(0), m.props().containsKey(key), m.name());
            }
            Map<String, QWireEventCasesTest.P> props = new java.util.HashMap<>(m.props());
            props.keySet().removeAll(List.of("birth_stream", "birth_seq"));   // on metric 0
            assertEquals(Map.of("record_kind", new QWireEventCasesTest.P("String", "declaration"),
                    "missing_reason", new QWireEventCasesTest.P("String", "no-record")), props, m.name());
        }
    }

    @Test
    void idleComesOnlyAfterOpened() throws Exception {
        running = new Running("\"idleMs\": 1000, ", 100, 10_000_000).start();
        Thread.sleep(1_300);
        assertEquals(List.of(), broker.of("DDATA"));
        running.opened();
        awaitRecords(2);
        assertEquals(List.of("opened", "idle"), sent().subList(0, 2));
    }

    @Test
    void whatArrivesWithoutABrokerIsSentLaterAsHistorical() throws Exception {
        broker.up = false;
        running = new Running("", 100, 10_000_000).start();
        running.opened();
        running.arrives(result("R1"));
        await("stored", () -> running.queue.size() == 0);
        assertEquals(1, openedStored.get());
        broker.set(() -> broker.up = true);
        awaitRecords(2);
        assertEquals(List.of("opened", "result R1"), sent());
        assertTrue(broker.of("DDATA").stream().allMatch(ReconnectSessionTest.Got::replay));
    }

    @Test
    void whatWaitedAtAStopIsSentAfterTheNextStart() throws Exception {
        broker.up = false;
        running = new Running("", 100, 10_000_000).start();
        running.opened();
        running.arrives(result("R1"));
        String stream = running.session.stream();
        assertEquals(0, running.stop());
        broker.up = true;
        running = new Running("", 100, 10_000_000).start();
        running.opened();
        awaitRecords(1);
        await("the old stream", () -> broker.numbers(stream).size() == 2);
        assertEquals(List.of("opened", "result R1"), new ArrayList<>(records(stream).values()));
    }

    @Test
    void nothingIsSentThatIsNotOnDisk() throws Exception {
        running = new Running("", 3, 10_000_000);
        running.opened();
        running.arrives(result("R1"));
        // The store cannot start a file while something else has its name.
        List<Path> blocked = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            blocked.add(Files.createDirectory(dir.resolve("segments").resolve(String.format("%016d.seg", i))));
        }
        running.start();
        await("birth", () -> !broker.of("DBIRTH").isEmpty());
        for (int i = 2; i < 6; i++) {
            running.arrives(result("R" + i));
        }
        Thread.sleep(200);
        assertEquals(List.of(), broker.of("DDATA"));
        assertEquals(0, openedStored.get());
        for (Path b : blocked) {
            Files.delete(b);
        }
        await("stored", () -> running.queue.size() == 0);
        running.arrives(result("R9"));
        awaitRecords(5);
        assertEquals(List.of("opened", "result R1", "result R2", "lost store-failed", "result R9"), sent());
    }

    @Test
    void whatRetentionDroppedIsAHoleInTheNumbers() throws Exception {
        running = new Running("", 1_000, SampleStore.MIN_BYTES).start();
        running.opened();
        running.arrives(result("R1"));
        awaitRecords(2);
        broker.drop();
        for (int i = 2; i < 300; i++) {
            running.arrives(result("R" + i));
        }
        await("stored", () -> running.queue.size() == 0);
        broker.set(() -> broker.up = true);
        await("the last one", () -> broker.numbers(running.session.stream()).contains(299L));
        List<Long> got = new ArrayList<>(records(running.session.stream()).keySet());
        long first = got.get(2);
        assertEquals(List.of(0L, 1L), got.subList(0, 2));
        assertTrue(first > 2, "nothing was dropped");
        assertEquals(java.util.stream.LongStream.range(first, 300).boxed().toList(), got.subList(2, got.size()));
    }

    @Test
    void recordsOfAnOldDefinitionStayUnconfirmedAndUnsent() throws Exception {
        broker.up = false;
        running = new Running("", 100, 10_000_000).start();
        running.opened();
        running.arrives(result("R1"));
        await("stored", () -> running.queue.size() == 0);
        String old = running.session.stream();
        assertThrows(SampleStore.Refused.class, () -> SampleStore.check(dir));   // still in use
        running.stop();
        SampleStore.Check left = SampleStore.check(dir);
        assertEquals(List.of(old), List.copyOf(left.unconfirmed().keySet()));
        assertEquals(2, left.records());

        broker.up = true;
        byte[] next = new String(DEFINITION, UTF_8).replace("\"version\":\"1.0.0\"", "\"version\":\"1.0.1\"").getBytes(UTF_8);
        running = new Running("", 100, 10_000_000, next).start();
        running.opened();
        await("the new stream", () -> !broker.numbers(running.session.stream()).isEmpty());
        Thread.sleep(300);
        assertTrue(broker.numbers(old).isEmpty(), "sent under another definition");
        running.stop();

        running = new Running("", 100, 10_000_000).start();   // back to the old definition: now they go out
        await("the old stream", () -> broker.numbers(old).size() == 2);
    }

    // --- the queue and the stored form ---

    @Test
    void aFullQueueMarksEachPlaceWhereItDropped() {
        JoiningQueue q = new JoiningQueue(2);
        JoiningQueue.Item a = new JoiningQueue.Arrival(() -> null);
        q.add(a);
        q.add(a);
        q.add(a);
        q.add(a);
        JoiningQueue.Item overflow = new JoiningQueue.Lost("queue-overflow");
        q.add(overflow);
        q.add(a);
        List<JoiningQueue.Item> all = new ArrayList<>();
        for (; q.peek() != null; q.remove()) {
            all.add(q.peek());
        }
        JoiningQueue.Item mark = new JoiningQueue.Lost("store-failed");
        assertEquals(List.of(a, a, mark, overflow, mark), all);
    }

    @Test
    void theKindSurvivesTheDiskAndSamplesKeepTheirFormat() throws Exception {
        SampledMember m = SampledMember.missing("X", UaMetricTypes.named("String"), "not-provided", null, 5L, null);
        String stream = "11111111-1111-4111-8111-111111111111";
        String sha = "0".repeat(64);
        SampleRecord r = new SampleRecord(stream, 1, 2, sha, "d", List.of(m), "joining-result");
        assertEquals(r, SampleRecord.fromBytes(r.toBytes()));
        SampleRecord sample = new SampleRecord(stream, 1, 2, sha, "d", List.of(m));
        assertEquals(1, sample.toBytes()[0]);
        assertEquals(2, r.toBytes()[0]);
        assertInstanceOf(SampleRecord.class, SampleRecord.fromBytes(sample.toBytes()));
    }
}
