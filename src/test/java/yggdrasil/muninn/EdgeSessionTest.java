package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static yggdrasil.muninn.RegistryWatchTest.watch;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;

import org.eclipse.tahu.message.SparkplugBPayloadDecoder;
import org.eclipse.tahu.message.SparkplugBPayloadEncoder;
import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.Metric.MetricBuilder;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.eclipse.tahu.message.model.SparkplugBPayload.SparkplugBPayloadBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The session's Sparkplug 3.0 behaviour against a recording transport: bdSeq in Will and NBIRTH,
 * seq order and wrap, rebirth with re-verification, Primary Host STATE, and NDEATH on every stop.
 */
// A session that never ends is a failure here, not a hung build.
@Timeout(10)
class EdgeSessionTest {

    private static final byte[] DEF = ("{\"templateRef\":\"Line1-Mixer\",\"version\":\"1.0.0\",\"members\":["
            + "{\"name\":\"Rpm\",\"type\":\"Double\",\"semanticId\":\"s\",\"range\":null},"
            + "{\"name\":\"Running\",\"type\":\"Boolean\",\"semanticId\":\"s\",\"range\":null}],"
            + "\"params\":[],\"conformsTo\":null}").getBytes(StandardCharsets.UTF_8);

    private static byte[] def() {
        return DEF;
    }

    private static UdtDefinition parsed() throws ProvenanceException {
        try {
            return DefinitionJson.fromBytes(DEF);
        } catch (Exception e) {
            throw new ProvenanceException("parse", e);
        }
    }

    /** One transport call: connect / subscribe / publish / disconnect, with a decoded payload if any. */
    record Call(String op, String topic, SparkplugBPayload payload, int qos) {
        Long seq() {
            return payload.getSeq();
        }

        Object metric(String name) {
            for (Metric m : payload.getMetrics()) {
                if (name.equals(m.getName())) {
                    return m.getValue();
                }
            }
            return null;
        }

        List<String> names() {
            return payload.getMetrics().stream().map(Metric::getName).toList();
        }
    }

    static class Recording implements EdgeSession.Transport {
        final List<Call> calls = new ArrayList<>();
        /** Runs once the first connection stands. */
        Runnable connected = () -> { };
        /** Runs at the first NDEATH. */
        Runnable died = () -> { };
        boolean failDeath;
        /** Guarded by calls. */
        int births;

        private static SparkplugBPayload decode(byte[] b) throws Exception {
            return new SparkplugBPayloadDecoder().buildFromByteArray(b, null);
        }

        @Override
        public void connect(String willTopic, byte[] willPayload) throws Exception {
            calls.add(new Call("connect", willTopic, decode(willPayload), 1));
        }

        @Override
        public void subscribe(String topicFilter) {
            calls.add(new Call("subscribe", topicFilter, null, 1));
            Runnable r = connected;
            connected = () -> { };
            r.run();
        }

        @Override
        public void publish(String topic, byte[] payload, int qos) throws Exception {
            calls.add(new Call("publish", topic, decode(payload), qos));
            synchronized (calls) {
                births += topic.contains("/NBIRTH/") ? 1 : 0;
            }
            if (topic.contains("/NDEATH/")) {
                Runnable r = died;
                died = () -> { };
                r.run();
                if (failDeath) {
                    throw new java.io.IOException("connection reset");
                }
            }
        }

        @Override
        public void disconnect() {
            calls.add(new Call("disconnect", null, null, 0));
        }

        List<Call> published(String type) {
            return calls.stream().filter(c -> c.op().equals("publish") && c.topic().contains("/" + type + "/"))
                    .toList();
        }

        /** Every seq the node sent, in order, from NBIRTH on. */
        List<Long> seqs() {
            return calls.stream().filter(c -> c.op().equals("publish") && !c.topic().contains("/NDEATH/"))
                    .map(Call::seq).toList();
        }
    }

    private static final List<SampledMember> SAMPLE = List.of(
            new SampledMember("Rpm", MetricDataType.Double, 1535.0, 0L, null, null),
            new SampledMember("Running", MetricDataType.Boolean, true, 0L, null, null));

    private volatile int verifications;

    private EdgeSession.Verifier verifier(String device) {
        return () -> {
            verifications++;
            return new EdgeSession.Birth(def(), parsed(), device);
        };
    }

    /** What the loop does when the registry answers. */
    private static void awaitBirth(EdgeSession s) throws Exception {
        for (long end = System.nanoTime() + 5_000_000_000L; !s.born(); Thread.sleep(1)) {
            assertTrue(System.nanoTime() < end, "no birth");
            assertTrue(s.handle(new EdgeSession.RegistryNews()));
        }
    }

    private EdgeSession session(Recording t, String device, String host) throws Exception {
        return new EdgeSession(t, watch(verifier(device)), () -> SAMPLE, "g", "e", host, SessionNumbers.inMemory(false));
    }

    @Test
    void willNbirthDataThenNdeathOnStop() throws Exception {
        Recording t = new Recording();
        assertEquals(0, session(t, null, null).run(new LinkedBlockingQueue<>(), 1, 3));

        Call connect = t.calls.get(0);
        assertEquals("connect", connect.op());
        assertEquals("spBv1.0/g/NDEATH/e", connect.topic());
        assertEquals(List.of(SparkplugCodec.BD_SEQ), connect.names());
        assertEquals(0L, connect.metric(SparkplugCodec.BD_SEQ));
        assertNull(connect.seq(), "NDEATH carries no seq");
        assertEquals("spBv1.0/g/NCMD/e", t.calls.get(1).topic());

        Call nbirth = t.published("NBIRTH").get(0);
        assertEquals(0L, nbirth.seq());
        assertArrayEquals(def(), (byte[]) nbirth.metric(SparkplugCodec.GOVERNED_DEFINITION));
        assertEquals(0L, nbirth.metric(SparkplugCodec.BD_SEQ));
        assertEquals(Boolean.FALSE, nbirth.metric(SparkplugCodec.REBIRTH));

        assertEquals(List.of(0L, 1L, 2L, 3L), t.seqs());
        Call death = t.published("NDEATH").get(0);
        assertEquals(1, death.qos());
        assertEquals(0L, death.metric(SparkplugCodec.BD_SEQ));
        assertNull(death.seq());
        assertEquals("disconnect", t.calls.get(t.calls.size() - 1).op());
    }

    @Test
    void deviceBirthFollowsNbirthAndCarriesTheData() throws Exception {
        Recording t = new Recording();
        session(t, "site:line", null).run(new LinkedBlockingQueue<>(), 1, 2);

        assertEquals("spBv1.0/g/DBIRTH/e/site:line", t.published("DBIRTH").get(0).topic());
        assertEquals(2, t.published("DDATA").size());
        assertTrue(t.published("NDATA").isEmpty());
        assertEquals(List.of(0L, 1L, 2L, 3L), t.seqs());
    }

    @Test
    void seqWrapsAfter255() throws Exception {
        Recording t = new Recording();
        session(t, null, null).run(new LinkedBlockingQueue<>(), 0, 257);
        List<Long> seqs = t.seqs();
        assertEquals(255L, seqs.get(255));
        assertEquals(0L, seqs.get(256));
        assertEquals(1L, seqs.get(257));
    }

    @Test
    void rebirthUsesTheLastVerifiedInputsAndRestartsSeqWithSameBdSeq() throws Exception {
        Recording t = new Recording();
        EdgeSession s = session(t, "site:line", null);
        s.connect();
        awaitBirth(s);
        s.data();
        assertEquals(2, verifications, "at the start and on the new connection");
        assertTrue(s.handle(new EdgeSession.Rebirth()));

        assertEquals(2, verifications, "a Rebirth does not wait for one more");
        assertEquals(2, t.published("NBIRTH").size());
        Call again = t.published("NBIRTH").get(1);
        assertEquals(0L, again.seq());
        assertEquals(0L, again.metric(SparkplugCodec.BD_SEQ));
        assertEquals(2, t.published("DBIRTH").size());
        assertEquals(List.of(0L, 1L, 2L, 0L, 1L), t.seqs());
    }

    @Test
    void inputsThatNoLongerVerifyEndTheSessionWithNdeath() throws Exception {
        Recording t = new Recording();
        EdgeSession s = new EdgeSession(t, failingAfterTheFirstBirth(t), () -> SAMPLE, "g", "e", null,
                SessionNumbers.inMemory(false));

        assertEquals(1, s.run(new LinkedBlockingQueue<>(), 60_000, 0));
        assertEquals(1, t.published("NBIRTH").size(), "one mismatch is not the end yet");
        assertEquals(1, t.published("NDEATH").size());
        assertEquals("disconnect", t.calls.get(t.calls.size() - 1).op());
    }

    private RegistryWatch failingAfterTheFirstBirth(Recording t) throws Exception {
        return new RegistryWatch(() -> {
            synchronized (t.calls) {
                if (t.births > 0) {
                    throw new ProvenanceException("provenance mismatch");
                }
            }
            return verifier(null).verify();
        }, verifier(null).verify(), new RegistryWatch.Options(50, 5_000, 20, 3, 0));
    }

    /** Confirmed while the sample was read: its DATA stays here, and only the NDEATH follows. */
    @Test
    void noDataLeavesOnceTheInputsAreRefused() throws Exception {
        Recording t = new Recording();
        RegistryWatch w = failingAfterTheFirstBirth(t);
        EdgeSession s = new EdgeSession(t, w, () -> {
            for (long end = System.nanoTime() + 5_000_000_000L; t.births > 0 && w.ended() == null
                    && System.nanoTime() < end;) {
                Thread.onSpinWait();
            }
            return SAMPLE;
        }, "g", "e", null, SessionNumbers.inMemory(false));
        assertEquals(1, s.run(new LinkedBlockingQueue<>(), 1, 0));
        assertTrue(t.published("NDATA").isEmpty());
        assertEquals(1, t.published("NDEATH").size());
    }

    /** Confirmed while the birth reads its samples. */
    @Test
    void noBirthLeavesOnceTheInputsAreRefusedDuringItsRead() throws Exception {
        Recording t = new Recording();
        java.util.concurrent.atomic.AtomicBoolean gone = new java.util.concurrent.atomic.AtomicBoolean();
        RegistryWatch w = new RegistryWatch(() -> {
            if (gone.get()) {
                throw new ProvenanceException("provenance mismatch");
            }
            return verifier("d").verify();
        }, verifier("d").verify(), new RegistryWatch.Options(20, 5_000, 20, 3, 0));
        EdgeSession s = new EdgeSession(t, w, () -> {
            gone.set(true);
            for (long end = System.nanoTime() + 5_000_000_000L; w.ended() == null && System.nanoTime() < end;) {
                Thread.onSpinWait();
            }
            return SAMPLE;
        }, "g", "e", null, SessionNumbers.inMemory(true));
        assertEquals(1, s.run(new LinkedBlockingQueue<>(), 60_000, 0));
        assertTrue(t.published("NBIRTH").isEmpty());
        assertEquals(1, t.published("NDEATH").size());
    }

    /** The broker refuses the last message: the Will speaks for the node, and the exit code stays 1. */
    @Test
    void aRefusalStaysTheReasonWhenTheDisconnectFails() throws Exception {
        Recording t = new Recording();
        t.failDeath = true;
        assertEquals(1, new EdgeSession(t, failingAfterTheFirstBirth(t), () -> SAMPLE, "g", "e", null,
                SessionNumbers.inMemory(false)).run(new LinkedBlockingQueue<>(), 60_000, 0));
    }

    /** The end was decided while the node changed its connection for a host that went away. */
    @Test
    void theEndIsNotForgottenWithTheOldConnection() throws Exception {
        Recording t = new Recording();
        BlockingQueue<EdgeSession.Event> events = new LinkedBlockingQueue<>();
        RegistryWatch w = failingAfterTheFirstBirth(t);
        t.connected = () -> events.add(new EdgeSession.HostState(true, 100));
        t.died = () -> {   // runs inside the change of the connection
            for (long end = System.nanoTime() + 5_000_000_000L; w.ended() == null && System.nanoTime() < end;) {
                Thread.onSpinWait();
            }
            t.connected = () -> events.add(new EdgeSession.HostState(true, 300));
        };
        EdgeSession s = new EdgeSession(t, w, () -> {
            events.add(new EdgeSession.HostState(false, 200));
            return SAMPLE;
        }, "g", "e", "host", SessionNumbers.inMemory(false));
        assertEquals(1, s.run(events, 1, 0));
        assertEquals(1, t.published("NBIRTH").size(), "no birth from refused inputs");
    }

    @Test
    void aRegistryThatCannotBeReadDoesNotStopARebirth() throws Exception {
        Recording t = new Recording();
        EdgeSession s = new EdgeSession(t, new RegistryWatch(() -> {
            throw new RegistryUnreadableException("missing");
        }, verifier(null).verify(), RegistryWatch.Options.of(0)), () -> SAMPLE, "g", "e", null,
                SessionNumbers.inMemory(false));
        s.connect();
        awaitBirth(s);
        assertTrue(s.handle(new EdgeSession.Rebirth()));
        assertEquals(2, t.published("NBIRTH").size());
        assertTrue(t.published("NDEATH").isEmpty());
    }

    /** SB8: the approval that counts is that of the last birth, also while another one is verified already. */
    @Test
    void theApprovalOfTheLastBirthCounts() throws Exception {
        for (boolean reborn : new boolean[] {false, true}) {
            java.util.concurrent.atomic.AtomicBoolean gone = new java.util.concurrent.atomic.AtomicBoolean();
            EdgeSession.Birth b = verifier(null).verify();
            EdgeSession.Birth first = new EdgeSession.Birth(b.definitionBytes(), b.definition(), null, null,
                    List.of(new EdgeSession.Question("approval", "1", reads -> {
                        if (gone.get()) {
                            throw new ProvenanceException("approval revoked");
                        }
                    })));
            java.util.concurrent.atomic.AtomicInteger looks = new java.util.concurrent.atomic.AtomicInteger();
            EdgeSession.Birth second = new EdgeSession.Birth(b.definitionBytes(), b.definition(), null, null,
                    List.of(new EdgeSession.Question("approval", "2", reads -> looks.incrementAndGet())));
            java.util.concurrent.atomic.AtomicReference<EdgeSession.Birth> offered =
                    new java.util.concurrent.atomic.AtomicReference<>(first);
            try (RegistryWatch w = new RegistryWatch(offered::get, first, new RegistryWatch.Options(20, 5_000, 20, 3, 0))) {
                Recording t = new Recording();
                EdgeSession s = new EdgeSession(t, w, () -> SAMPLE, "g", "e", null, SessionNumbers.inMemory(false));
                w.start(() -> { });
                s.connect();
                awaitBirth(s);
                offered.set(second);
                RegistryWatchTest.await("the second", () -> w.latest() == second);
                if (reborn) {
                    assertTrue(s.handle(new EdgeSession.Rebirth()));
                }
                gone.set(true);
                int from = looks.get();
                RegistryWatchTest.await("more looks", () -> looks.get() > from + 10 || w.ended() != null);
                assertEquals(reborn ? null : "approval revoked", w.ended());
            }
        }
    }

    /** Nothing was born yet: what the process started with counts as in use. */
    @Test
    void aRevocationWhileItWaitsForTheHostEndsIt() throws Exception {
        EdgeSession.Birth b = verifier(null).verify();
        EdgeSession.Birth first = new EdgeSession.Birth(b.definitionBytes(), b.definition(), null, null,
                List.of(new EdgeSession.Question("approval", "1", reads -> {
                    throw new ProvenanceException("approval revoked");
                })));
        Recording t = new Recording();
        EdgeSession s = new EdgeSession(t, new RegistryWatch(() -> b, first, new RegistryWatch.Options(20, 5_000, 20, 3, 0)),
                () -> SAMPLE, "g", "e", "host", SessionNumbers.inMemory(false));
        assertEquals(1, s.run(new LinkedBlockingQueue<>(), 60_000, 0));
        assertTrue(t.published("NBIRTH").isEmpty());
        assertEquals(1, t.published("NDEATH").size());
    }

    /** SB7: requested during a read, that read is not sent; two requests get one birth. */
    @Test
    void noDataLeavesBetweenARebirthRequestAndItsBirth() throws Exception {
        Recording t = new Recording();
        BlockingQueue<EdgeSession.Event> events = new LinkedBlockingQueue<>();
        AtomicInteger reads = new AtomicInteger();
        EdgeSession s = new EdgeSession(t, watch(verifier(null)), () -> {
            if (reads.incrementAndGet() == 3) {
                events.add(new EdgeSession.Rebirth());
                events.add(new EdgeSession.Rebirth());
            }
            return SAMPLE;
        }, "g", "e", null, SessionNumbers.inMemory(true));
        assertEquals(0, s.run(events, 1, 4));
        assertEquals(List.of("NBIRTH", "NDATA", "NDATA", "NBIRTH", "NDATA", "NDATA", "NDEATH"),
                t.calls.stream().filter(c -> c.op().equals("publish")).map(c -> c.topic().split("/")[2]).toList());
    }

    @Test
    void rebirthBeforeBirthIsIgnored() throws Exception {
        Recording t = new Recording();
        EdgeSession s = session(t, null, "host");
        s.connect();
        assertTrue(s.handle(new EdgeSession.Rebirth()));
        assertTrue(s.handle(new EdgeSession.RegistryNews()));
        assertTrue(t.published("NBIRTH").isEmpty());
    }

    @Test
    void stopPublishesNdeathAndEnds() throws Exception {
        Recording t = new Recording();
        BlockingQueue<EdgeSession.Event> events = new LinkedBlockingQueue<>();
        events.add(new EdgeSession.Stop());
        assertEquals(0, session(t, null, null).run(events, 60_000, 0));
        assertEquals(1, t.published("NDEATH").size());
        assertTrue(t.published("NDATA").isEmpty());
    }

    @Test
    void sessionStillDropsNonConformantMembers() throws Exception {
        Recording t = new Recording();
        new EdgeSession(t, watch(verifier(null)), () -> List.of(
                new SampledMember("Rpm", MetricDataType.String, "1535", 0L, null, null),
                new SampledMember("Running", MetricDataType.Boolean, true, 0L, null, null)), "g", "e", null, SessionNumbers.inMemory(false))
                .run(new LinkedBlockingQueue<>(), 1, 1);
        assertEquals(List.of("Running"), t.published("NDATA").get(0).names());
    }

    @Test
    void primaryHostGatesBirthAndOfflineStartsANewSession() throws Exception {
        Recording t = new Recording();
        EdgeSession s = session(t, null, "host");
        s.connect();
        assertEquals("spBv1.0/STATE/host", t.calls.get(2).topic());
        assertFalse(s.born());

        assertTrue(s.handle(new EdgeSession.HostState(true, 100)));
        awaitBirth(s);
        assertEquals(1, t.published("NBIRTH").size());

        // An offline older than the online it follows is stale: ignored.
        assertTrue(s.handle(new EdgeSession.HostState(false, 99)));
        assertTrue(s.born());
        assertTrue(t.published("NDEATH").isEmpty());

        assertTrue(s.handle(new EdgeSession.HostState(false, 100)));
        assertFalse(s.born());
        assertEquals(1, t.published("NDEATH").size());
        Call reconnect = t.calls.stream().filter(c -> c.op().equals("connect")).toList().get(1);
        assertEquals(1L, reconnect.metric(SparkplugCodec.BD_SEQ));

        // A stale online (older than the last one seen) does not birth.
        assertTrue(s.handle(new EdgeSession.HostState(true, 50)));
        assertFalse(s.born());

        // SB22: a late offline does not lower the bar for an old online, and one before the birth counts too.
        assertTrue(s.handle(new EdgeSession.HostState(false, 180)));
        assertTrue(s.handle(new EdgeSession.HostState(false, 110)));
        assertTrue(s.handle(new EdgeSession.HostState(true, 150)));
        assertTrue(s.handle(new EdgeSession.RegistryNews()));
        assertFalse(s.born());

        assertTrue(s.handle(new EdgeSession.HostState(true, 200)));
        awaitBirth(s);
        assertEquals(1L, t.published("NBIRTH").get(1).metric(SparkplugCodec.BD_SEQ));
    }

    @Test
    void noDataWhileWaitingForTheHost() throws Exception {
        Recording t = new Recording();
        BlockingQueue<EdgeSession.Event> events = new LinkedBlockingQueue<>();
        EdgeSession s = session(t, null, "host");
        Thread stopper = new Thread(() -> {
            try {
                Thread.sleep(50);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            events.add(new EdgeSession.Stop());
        });
        stopper.start();
        assertEquals(0, s.run(events, 1, 0));
        assertTrue(t.published("NBIRTH").isEmpty());
        assertTrue(t.published("NDATA").isEmpty());
    }

    @Test
    void shutdownHookStopsTheSessionWithNdeathAndWaitsForIt() throws Exception {
        Recording t = new Recording();
        BlockingQueue<EdgeSession.Event> events = new LinkedBlockingQueue<>();
        EdgeSession s = session(t, null, null);
        CountDownLatch done = new CountDownLatch(1);
        AtomicInteger code = new AtomicInteger(-1);
        Thread runner = new Thread(() -> {
            try {
                code.set(s.run(events, 60_000, 0));
            } catch (Exception e) {
                code.set(-2);
            } finally {
                done.countDown();
            }
        });
        runner.start();
        Thread hook = MuninnMain.shutdownStop(events, done);
        hook.start();
        hook.join(5_000);
        assertFalse(hook.isAlive(), "the hook returns once the session has finished");
        assertEquals(0, code.get());
        assertEquals("NDEATH", t.calls.get(t.calls.size() - 2).topic().split("/")[2]);
        assertEquals("disconnect", t.calls.get(t.calls.size() - 1).op());
    }

    @Test
    void lostConnectionWhileWaitingForTheHostEndsTheSession() throws Exception {
        Recording t = new Recording();
        BlockingQueue<EdgeSession.Event> events = new LinkedBlockingQueue<>();
        t.connected = () -> events.add(new EdgeSession.ConnectionLost("reset"));
        EdgeSession s = session(t, null, "host");
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> s.run(events, 60_000, 0));
        assertTrue(e.getMessage().contains("reset"));
        assertTrue(t.published("NBIRTH").isEmpty());
        assertFalse(s.born());
    }

    @Test
    void lostConnectionWhileBornEndsTheSessionWithoutNdeath() throws Exception {
        Recording t = new Recording();
        BlockingQueue<EdgeSession.Event> events = new LinkedBlockingQueue<>();
        events.add(new EdgeSession.ConnectionLost("of an earlier connection"));
        EdgeSession s = new EdgeSession(t, watch(verifier(null)), () -> {
            events.add(new EdgeSession.ConnectionLost("reset"));
            return SAMPLE;
        }, "g", "e", null, SessionNumbers.inMemory(false));
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> s.run(events, 1, 0));
        assertTrue(e.getMessage().contains("reset"));
        assertEquals(1, t.published("NBIRTH").size());
        assertTrue(t.published("NDEATH").isEmpty(), "the broker publishes the Will; the session sends none");
        assertFalse(s.born());
    }

    @Test
    void bdSeqWrapsAfter255() throws Exception {
        Recording t = new Recording();
        EdgeSession s = session(t, null, "host");
        s.connect();
        for (int i = 0; i < 256; i++) {
            s.handle(new EdgeSession.HostState(true, 2L * i));
            awaitBirth(s);
            s.handle(new EdgeSession.HostState(false, 2L * i));
        }
        List<Call> connects = t.calls.stream().filter(c -> c.op().equals("connect")).toList();
        assertEquals(255L, connects.get(255).metric(SparkplugCodec.BD_SEQ));
        assertEquals(0L, connects.get(256).metric(SparkplugCodec.BD_SEQ));
    }

    private static byte[] ncmd(String metric, Object value, MetricDataType type) throws Exception {
        return new SparkplugBPayloadEncoder().getBytes(new SparkplugBPayloadBuilder().setTimestamp(new java.util.Date())
                .addMetric(new MetricBuilder(metric, type, value).createMetric()).createPayload(), false);
    }

    @Test
    void transportTranslatesRebirthAndStateOnly() throws Exception {
        assertInstanceOf(EdgeSession.Rebirth.class,
                PahoTransport.translate("spBv1.0/g/NCMD/e", ncmd(SparkplugCodec.REBIRTH, true, MetricDataType.Boolean)));
        assertInstanceOf(EdgeSession.Rebirth.class, PahoTransport.translate("spBv1.0/g/NCMD/e",
                new SparkplugBPayloadEncoder().getBytes(SparkplugCodec.buildRebirthCommand(), false)));
        assertNull(PahoTransport.translate("spBv1.0/g/NCMD/e", ncmd(SparkplugCodec.REBIRTH, false, MetricDataType.Boolean)));
        assertNull(PahoTransport.translate("spBv1.0/g/NCMD/e", ncmd("Rpm", 9999.0, MetricDataType.Double)));
        assertNull(PahoTransport.translate("spBv1.0/g/DCMD/e/d", ncmd(SparkplugCodec.REBIRTH, true, MetricDataType.Boolean)));

        EdgeSession.Event s = PahoTransport.translate("spBv1.0/STATE/host",
                "{\"online\":true,\"timestamp\":1700000000000}".getBytes(StandardCharsets.UTF_8));
        assertEquals(new EdgeSession.HostState(true, 1700000000000L), s);
        assertNull(PahoTransport.translate("spBv1.0/STATE/host", "{\"online\":\"yes\"}".getBytes(StandardCharsets.UTF_8)));
        // A non-boolean online must not read as offline and tear the session down.
        assertNull(PahoTransport.translate("spBv1.0/STATE/host",
                "{\"online\":\"yes\",\"timestamp\":1700000000000}".getBytes(StandardCharsets.UTF_8)));
        assertNull(PahoTransport.translate("spBv1.0/STATE/host", "not json".getBytes(StandardCharsets.UTF_8)));
    }

    // --- Q-wire v1, W6 and W7 ---

    private static Metric named(Call c, String name) {
        return c.payload().getMetrics().stream().filter(m -> name.equals(m.getName())).findFirst().orElseThrow();
    }

    @Test
    void memberThatCannotBeReadAtBirthIsDeclaredInDbirthAsMissing() throws Exception {
        Recording t = new Recording();
        new EdgeSession(t, watch(verifier("site:line")), () -> List.of(
                new SampledMember("Rpm", MetricDataType.Double, 1535.0, 0L, null, null),
                // The DataType attribute could not be read: the DBIRTH declares the definition's type.
                SampledMember.missing("Running", null, SampledMember.READ_FAILED, null, null, null)),
                "g", "e", null, SessionNumbers.inMemory(false)).run(new LinkedBlockingQueue<>(), 1, 1);

        Call dbirth = t.published("DBIRTH").get(0);
        assertEquals(List.of("Rpm", "Running"), dbirth.names());
        Metric running = named(dbirth, "Running");
        assertEquals(MetricDataType.Boolean, running.getDataType());
        assertTrue(running.getIsNull());
        assertNull(running.getValue());
        assertEquals(SampledMember.READ_FAILED,
                running.getProperties().getPropertyValue(SparkplugCodec.MISSING_REASON).getValue());
        assertFalse(running.getProperties().containsKey(SparkplugCodec.UA_STATUSCODE));
        assertFalse(running.getProperties().containsKey(SparkplugCodec.QUALITY));

        // The NBIRTH declares no members: it carries the governed definition, bdSeq and Rebirth only.
        assertEquals(List.of(SparkplugCodec.GOVERNED_DEFINITION, SparkplugCodec.BD_SEQ, SparkplugCodec.REBIRTH),
                t.published("NBIRTH").get(0).names());
        // The data that follows keeps reporting it as missing (W6: never dropped).
        assertTrue(named(t.published("DDATA").get(0), "Running").getIsNull());
    }

    @Test
    void missingMemberIsKeptInNdataWithoutADevice() throws Exception {
        Recording t = new Recording();
        new EdgeSession(t, watch(verifier(null)), () -> List.of(
                new SampledMember("Rpm", MetricDataType.Double, 1535.0, 0L, null, null),
                SampledMember.missing("Running", MetricDataType.Boolean, SampledMember.VALUE_ABSENT,
                        0x80340000L, 1L, 2L)),
                "g", "e", null, SessionNumbers.inMemory(false)).run(new LinkedBlockingQueue<>(), 1, 1);
        Metric running = named(t.published("NDATA").get(0), "Running");
        assertTrue(running.getIsNull());
        assertEquals(SampledMember.VALUE_ABSENT,
                running.getProperties().getPropertyValue(SparkplugCodec.MISSING_REASON).getValue());
        assertEquals(0x80340000L,
                ((Number) running.getProperties().getPropertyValue(SparkplugCodec.UA_STATUSCODE).getValue()).longValue());
    }

    @Test
    void missingMemberTheDefinitionDoesNotDeclareIsStillDropped() throws Exception {
        Recording t = new Recording();
        new EdgeSession(t, watch(verifier("site:line")), () -> List.of(
                new SampledMember("Rpm", MetricDataType.Double, 1535.0, 0L, null, null),
                SampledMember.missing("Ghost", null, SampledMember.READ_FAILED, null, null, null),
                SampledMember.missing("Running", MetricDataType.String, SampledMember.TYPE_MISMATCH, 0L, null, null)),
                "g", "e", null, SessionNumbers.inMemory(false)).run(new LinkedBlockingQueue<>(), 1, 1);
        assertEquals(List.of("Rpm"), t.published("DBIRTH").get(0).names());
    }

    private static String number(Call c, int metric) {
        return BirthNumbers.of(c.payload().getMetrics().get(metric));
    }

    /** Without numbers the NBIRTH still goes out before the first read; with them a failed read leaves no NBIRTH. */
    @Test
    void onlyABirthWithANumberWaitsForTheFirstRead() throws Exception {
        for (boolean births : new boolean[] {false, true}) {
            Recording t = new Recording();
            EdgeSession s = new EdgeSession(t, watch(verifier("site:line")), () -> {
                throw new java.io.IOException("no read");
            }, "g", "e", null, SessionNumbers.inMemory(births));
            s.connect();
            assertThrows(java.io.IOException.class, s::birth);
            assertEquals(births ? 0 : 1, t.published("NBIRTH").size());
        }
    }

    @Test
    void aBirthWaitsForATimeOfItsOwn() throws Exception {
        Recording t = new Recording();
        EdgeSession s = new EdgeSession(t, watch(verifier(null)), () -> SAMPLE, "g", "e", null, SessionNumbers.inMemory(true));
        java.util.Iterator<Long> ticks = List.of(1000L, 1000L, 1000L, 1007L).iterator();
        s.clock = new BirthClock(ticks::next);
        s.connect();
        s.birth();
        s.birth();
        assertEquals(List.of(1000L, 1007L),
                t.published("NBIRTH").stream().map(c -> c.payload().getTimestamp().getTime()).toList());
    }

    /** The rule against messages without a metric comes with the numbers; without them nothing changes. */
    @Test
    void anEmptyReadStillGivesAnNdataWithoutNumbers() throws Exception {
        Recording t = new Recording();
        new EdgeSession(t, watch(verifier(null)), List::of, "g", "e", null, SessionNumbers.inMemory(false))
                .run(new LinkedBlockingQueue<>(), 1, 2);
        assertEquals(2, t.published("NDATA").size());
    }

    @Test
    void aConnectThatNeverLeftTakesNoBdSeq() throws Exception {
        SessionNumbers numbers = SessionNumbers.inMemory(false);
        Recording t = new Recording() {
            private int attempts;

            @Override
            public void connect(String willTopic, byte[] will) throws Exception {
                if (attempts++ == 0) {
                    throw new EdgeSession.NotSent(new java.io.IOException("refused"));
                }
                super.connect(willTopic, will);
            }
        };
        EdgeSession s = new EdgeSession(t, watch(verifier(null)), () -> SAMPLE, "g", "e", null, numbers);
        assertThrows(EdgeSession.NotSent.class, s::connect);
        s.connect();
        assertEquals(0, s.bdSeq());
    }

    @Test
    void everyMessageOfABirthCarriesItsNumberOnTheFirstMetricOnly() throws Exception {
        for (String device : new String[] {null, "site:line"}) {
            Recording t = new Recording();
            SessionNumbers numbers = SessionNumbers.inMemory(true);
            EdgeSession s = new EdgeSession(t, watch(verifier(device)), () -> SAMPLE, "g", "e", null, numbers);
            s.connect();
            awaitBirth(s);
            s.data();
            assertTrue(s.handle(new EdgeSession.Rebirth()));
            s.data();
            s.stop();
            List<String> births = t.published("NBIRTH").stream().map(c -> number(c, 0)).toList();
            assertEquals(2, new java.util.HashSet<>(births).size());
            assertEquals(2, t.published("NBIRTH").stream().map(c -> c.payload().getTimestamp()).distinct().count(),
                    "two births of one connection never share a time");
            int birth = -1;
            for (Call c : t.calls.stream().filter(c -> c.op().equals("publish")).toList()) {
                birth += c.topic().contains("/NBIRTH/") ? 1 : 0;
                assertTrue(births.get(birth) != null);
                assertEquals(c.topic().contains("/NDEATH/") ? null : births.get(birth), number(c, 0), c.topic());
                for (int i = 1; i < c.payload().getMetrics().size(); i++) {
                    assertNull(number(c, i), c.topic());
                }
            }
        }
    }

    @Test
    void withBirthNumbersNoMessageGoesOutWithoutAMetric() throws Exception {
        Recording node = new Recording();
        assertEquals(0, new EdgeSession(node, watch(verifier(null)), List::of, "g", "e", null, SessionNumbers.inMemory(true))
                .run(new LinkedBlockingQueue<>(), 1, 2));
        assertEquals(List.of(), node.published("NDATA"));

        Recording device = new Recording();
        assertThrows(IllegalStateException.class, () -> new EdgeSession(device, watch(verifier("site:line")), List::of, "g", "e",
                null, SessionNumbers.inMemory(true)).run(new LinkedBlockingQueue<>(), 1, 2));
        assertEquals(List.of(), device.published("NBIRTH"), "an NBIRTH whose DBIRTH cannot follow is not sent");
    }
}
