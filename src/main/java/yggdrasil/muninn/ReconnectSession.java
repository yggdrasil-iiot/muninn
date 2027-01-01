package yggdrasil.muninn;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import org.eclipse.tahu.message.SparkplugBPayloadEncoder;
import org.eclipse.tahu.message.model.SparkplugBPayload;

/**
 * {@code feed --session --reconnect}: {@link EdgeSession} for a device that keeps sampling while the
 * broker or the Primary Host is away, numbers every sample (Q-wire v2) and, with a {@link SampleStore},
 * sends the ones that may not have arrived again. Design:
 * {@code docs/design/2026-12-24-reconnect-store-forward.md}.
 *
 * <p>One thread decides everything, as in {@link EdgeSession}. Only connecting (which blocks) runs on a
 * second thread, and it reports back through the queue. Every connection attempt has a generation; a
 * signal of an earlier one is dropped. Each CONNECT is a new clean session with the next {@code bdSeq}
 * of {@link SessionNumbers}, a new Will and a new birth.
 *
 * <p>A live sample goes to disk, then to the broker. Which samples are sent again:
 * <ul>
 *   <li>after a detected break, everything read since the detection margin before it, because QoS 0
 *       data sent just before a break is noticed is lost silently;</li>
 *   <li>with store confirmations, also every stored sample that stays unconfirmed for the retry time
 *       while others are being confirmed. No confirmations at all means that the consumers are down,
 *       and nothing is repeated into the void.</li>
 * </ul>
 *
 * <p>With an {@link EventSource} the same session carries records of events (Q-wire event v2) instead of samples.
 */
final class ReconnectSession {

    /** One MQTT connection attempt. {@link PahoTransport} is the real one. */
    interface Link extends EdgeSession.Transport {
        /** Drops the connection without waiting for the broker; the broker then publishes the Will. */
        void abandon();
    }

    @FunctionalInterface
    interface LinkFactory {
        Link open(Consumer<EdgeSession.Event> events, Consumer<byte[]> confirmations) throws Exception;
    }

    /**
     * Records that exist because something happened, instead of one per read cycle (Q-wire event v2). The session numbers
     * and stores them; while one cannot be stored, nothing after it is stored or sent (E4). Session thread only.
     */
    interface EventSource {
        /** The definition of the coming records; refused when they cannot fill it. */
        void use(UdtDefinition d) throws ProvenanceException;

        /** The next record, or null when there is none. */
        Content next(long mono);

        /** The record of the last {@link #next} is on disk. */
        void stored(long mono);

        /** The declarations of the DBIRTH. */
        List<SampledMember> birth(long at);
    }

    record Content(String kind, List<SampledMember> members) {
    }

    /**
     * @param marginMs how long a dead link may go unnoticed; samples this much older than a detected
     *                 break are sent again
     * @param retryMs  how long a sent sample may stay unconfirmed; 0 without store confirmations
     */
    record Options(long periodMs, int maxCycles, String primaryHost, long marginMs, int replayBatch, long retryMs,
            long firstWaitMs, long maxWaitMs, long stableMs, long rebirthWaitMs) {

        static Options of(long periodMs, int maxCycles, String primaryHost, long marginMs, int replayBatch,
                long retryMs) {
            return new Options(periodMs, maxCycles, primaryHost, marginMs, replayBatch, retryMs, 1_000, 30_000,
                    60_000, 10_000);
        }

        boolean confirm() {
            return retryMs > 0;
        }
    }

    enum State { CONNECTING, WAITING_HOST, LIVE, BACKOFF }

    /** @param at monotonic ms when it happened; the loop may get to it only after a slow read */
    private record Signal(int generation, Object what, long at) {
        Signal(int generation, Object what) {
            this(generation, what, mono());
        }
    }

    private record Connected() {
    }

    private record ConnectFailed(String cause, boolean sent) {
    }

    private static final long START = System.nanoTime();
    private static final int ANY = -1;
    private static final long MAX_REBIRTH_WAIT_MS = 300_000;
    private static final long SAVE_CONFIRMED_MS = 5_000;
    /** Between attempts to read stored samples, or to save the store's state, after a disk error. */
    private static final long DISK_RETRY_MS = 5_000;
    /** How long a stop may still store records that wait. */
    private static final long LAST_TAKE_OVER_MS = 2_000;

    private final LinkFactory links;
    private final RegistryWatch registry;
    private final String device;
    private final EdgeSession.Sampler sampler;
    private final String group;
    private final String edge;
    private final Options o;
    private final SampleStore store;
    private final SessionNumbers numbers;
    /** Replaced only by tests, before the session starts. */
    BirthClock clock = new BirthClock(System::currentTimeMillis);
    /** Runs after each read of a stored sample; only tests set it. */
    Runnable storeRead = () -> { };
    private final BlockingQueue<Signal> queue = new LinkedBlockingQueue<>();
    private final ExecutorService connector = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "mqtt-connect");
        t.setDaemon(true);
        return t;
    });

    private final String stream = UUID.randomUUID().toString();
    private long nextNumber;
    private EdgeSession.Birth birth;
    private String definitionSha256;

    private volatile State state = State.BACKOFF;
    private Link link;
    private int generation;
    private int bdSeq;
    /** Whether the current CONNECT attempt has not reported how it ended. */
    private boolean connecting;
    private SessionNumbers.BirthNumber number;
    private long seq;
    private boolean hostOnline;
    private final HostTimes host = new HostTimes();
    /** The birth of this connection may begin once the registry was asked. */
    private boolean birthDue;
    /** The connection whose Rebirth request no birth has answered yet, or 0. */
    private final AtomicInteger asked = new AtomicInteger();
    private long wait;
    private long retryAt;
    /** When the last publish that the link took began. */
    private long publishedAt;
    private long liveSince;
    private long bornAt;
    private long nextSample;
    private int cycles;

    /** What this session still owes, by store ordinal. */
    private final TreeMap<Long, SampleStore.Entry> due = new TreeMap<>();
    /** Owed samples the disk did not give back; they are tried again. */
    private final TreeMap<Long, SampleStore.Entry> unread = new TreeMap<>();
    /** Owed samples read under another definition than the current birth's; kept across connections. */
    private final TreeMap<Long, SampleStore.Entry> parked = new TreeMap<>();
    /** Read but not stored when a Rebirth was asked for: sent after that birth. */
    private final List<SampleRecord> held = new ArrayList<>();
    /** Where the replay of the next connection starts, or -1. The store's own mark also covers {@link #parked}. */
    private long planFrom = -1;
    private long markRetryAt = Long.MIN_VALUE;
    /** The governed inputs are refused: nothing more is sent, only stored. */
    private boolean refused;
    private long diskRetryAt;
    private long replayDoneAt = -1;
    private long lastProgress = Long.MIN_VALUE;
    private long nextRetryScan;
    private long nextConfirmedSave;
    private long rebirthAllowedAt = Long.MIN_VALUE;
    private long rebirthWait;
    /** The newest refused send already answered with a new session; wall clocks may step back. */
    private long unbornAnswered = -1;
    private String lastSampleError;

    /** Null in the sampling mode. */
    private final EventSource source;
    /** The next record of {@link #source}, numbered but not on disk yet. */
    private SampleRecord pending;
    private String lastStoreError;

    /** A session of event records; {@code o.periodMs()} is how often they are taken over. */
    ReconnectSession(LinkFactory links, RegistryWatch registry, EventSource source, String group, String edge,
            SampleStore store, SessionNumbers numbers, Options options)
            throws ProvenanceException {
        this(links, registry, null, java.util.Objects.requireNonNull(source), group, edge,
                java.util.Objects.requireNonNull(store), numbers, options);
    }

    /** @param store null to number the samples only */
    ReconnectSession(LinkFactory links, RegistryWatch registry, EdgeSession.Sampler sampler, String group,
            String edge, SampleStore store, SessionNumbers numbers, Options options)
            throws ProvenanceException {
        this(links, registry, sampler, null, group, edge, store, numbers, options);
    }

    private ReconnectSession(LinkFactory links, RegistryWatch registry, EdgeSession.Sampler sampler,
            EventSource source, String group, String edge, SampleStore store,
            SessionNumbers numbers, Options options) throws ProvenanceException {
        this.numbers = numbers;
        EdgeSession.Birth first = registry.latest();
        if (first.device() == null) {
            throw new IllegalArgumentException("sample numbers need a device");
        }
        this.links = links;
        this.device = first.device();
        this.registry = registry;
        this.sampler = sampler;
        this.source = source;
        this.group = group;
        this.edge = edge;
        this.store = store;
        this.o = options;
        this.wait = options.firstWaitMs();
        this.rebirthWait = options.rebirthWaitMs();
        use(first);
    }

    String stream() {
        return stream;
    }

    State state() {
        return state;
    }

    int cycles() {
        return cycles;
    }

    /** Asks the loop to end: NDEATH if connected, then disconnect. Any thread. */
    void requestStop() {
        queue.add(new Signal(ANY, new EdgeSession.Stop()));
    }

    /**
     * Runs until {@code maxCycles} samples were taken ({@code 0} = until {@link #requestStop}); the exit
     * code is 0 after a stop and 1 when the governed inputs no longer verify.
     */
    int run() throws Exception {
        try {
            if (store != null) {
                oweFromStart();
            }
            planFrom = store == null ? -1 : store.replayFrom();
            registry.start(() -> queue.add(new Signal(ANY, new EdgeSession.RegistryNews())));
            beginConnect();
            nextSample = mono();
            while (true) {
                long now = mono();
                if (state == State.BACKOFF && now >= retryAt) {
                    beginConnect();
                }
                if (now >= nextSample) {
                    // A slow read or publish skips periods instead of catching up in a burst: a cycle that
                    // did not run takes no number (W9).
                    nextSample = Math.max(nextSample + o.periodMs(), now);
                    cycle();
                    if (o.maxCycles() > 0 && cycles >= o.maxCycles()) {
                        stop();
                        return registry.ended() == null ? 0 : 1;
                    }
                    Signal ready;
                    while ((ready = queue.poll()) != null) {
                        Integer code = handle(ready);
                        if (code != null) {
                            return code;
                        }
                    }
                    continue;
                }
                long until = state == State.BACKOFF ? Math.min(nextSample, retryAt) : nextSample;
                Signal s = queue.poll(Math.max(0, until - mono()), TimeUnit.MILLISECONDS);
                if (s != null) {
                    Integer code = handle(s);
                    if (code != null) {
                        return code;
                    }
                }
            }
        } catch (Exception | Error e) {
            if (link != null) {
                connector.execute(link::abandon);   // the broker then publishes the Will
            }
            throw e;
        } finally {
            registry.close();
            connector.shutdown();
            connector.awaitTermination(2, TimeUnit.SECONDS);   // an attempt that is still open then counts as sent
            for (Signal s; (s = queue.poll()) != null;) {
                if (connecting && s.generation() == generation && s.what() instanceof ConnectFailed f && !f.sent()) {
                    numbers.bdSeqNotSent();   // the session ended before it looked
                }
            }
            if (store != null) {
                try {
                    store.saveConfirmed();
                } catch (IOException e) {
                    log("confirmed numbers not saved: " + e.getMessage());
                }
            }
        }
    }

    /** Applies one signal; an exit code when the session has ended. */
    private Integer handle(Signal s) throws Exception {
        if (s.what() instanceof EdgeSession.Stop) {
            stop();
            return 0;
        }
        if (s.what() instanceof EdgeSession.RegistryNews) {
            String why = registry.ended();
            if (why != null) {
                System.err.println("[MUNINN] refuse: " + why);
                refused = true;
                stop();
                return 1;
            }
            return birthIfReady();
        }
        if (s.generation() != generation || state == State.BACKOFF) {
            return null;
        }
        connecting &= !(s.what() instanceof Connected || s.what() instanceof ConnectFailed);
        if (s.what() instanceof byte[] confirmation) {
            confirmed(confirmation, s.at());
        } else if (s.what() instanceof Connected) {
            state = State.WAITING_HOST;
            log("broker connected, bdSeq " + bdSeq);
            registry.connected();
            birthDue = o.primaryHost() == null || hostOnline;
            return birthIfReady();
        } else if (s.what() instanceof ConnectFailed f) {
            if (!f.sent()) {
                numbers.bdSeqNotSent();
            }
            backOff("connect failed: " + f.cause());
        } else if (s.what() instanceof EdgeSession.ConnectionLost lost) {
            broken("connection lost: " + lost.cause(), s.at());
        } else if (s.what() instanceof EdgeSession.Rebirth) {
            return state == State.LIVE && asked.get() == generation ? birth(false, registry.useLatest()) : null;
        } else if (s.what() instanceof EdgeSession.HostState h && o.primaryHost() != null
                && host.accept(h)) {
            hostOnline = h.online();
            if (state == State.WAITING_HOST) {
                birthDue = hostOnline;
                return birthIfReady();
            } else if (!hostOnline && state == State.LIVE) {
                restart("host " + o.primaryHost() + " offline", s.at());
            }
        }
        return null;
    }

    // --- connection -------------------------------------------------------------------------------

    private void beginConnect() throws Exception {
        generation++;
        birthDue = false;
        state = State.CONNECTING;
        hostOnline = false;
        bdSeq = numbers.nextBdSeq();
        connecting = true;
        clock.connected();
        int g = generation;
        byte[] will = encode(SparkplugCodec.buildNdeath(bdSeq));
        Link l = links.open(e -> {
            // One waiting request is enough: the birth that answers it answers all of them (SB7).
            if (!(e instanceof EdgeSession.Rebirth) || asked.getAndAccumulate(g, Math::max) != g) {
                queue.add(new Signal(g, e));
            }
        }, c -> queue.add(new Signal(g, c)));
        link = l;
        connector.execute(() -> {
            try {
                l.connect(topic("NDEATH", null), will);
                l.subscribe(topic("NCMD", null));
                if (o.primaryHost() != null) {
                    l.subscribe(EdgeSession.stateTopic(o.primaryHost()));
                }
                if (o.confirm()) {
                    l.subscribe(StoreConfirmation.topic(edge, device));
                }
                queue.add(new Signal(g, new Connected()));
            } catch (Exception e) {
                l.abandon();
                queue.add(new Signal(g, new ConnectFailed(String.valueOf(e.getMessage()),
                        !(e instanceof EdgeSession.NotSent))));
            }
        });
    }

    /** The link is gone or not to be trusted: whatever was sent within the margin is owed again. */
    private void broken(String why, long at) {
        if (state == State.LIVE) {
            owe(at);
            if (mono() - liveSince >= o.stableMs()) {
                wait = o.firstWaitMs();
            }
        }
        backOff(why);
    }

    private void backOff(String why) {
        state = State.BACKOFF;
        forgetReplay();
        Link l = link;
        connector.execute(l::abandon);
        long w = wait + ThreadLocalRandom.current().nextLong(wait / 4 + 1);
        wait = Math.min(o.maxWaitMs(), wait * 2);
        retryAt = mono() + w;
        log(why + "; next attempt in " + w + " ms");
    }

    /** Ends the session in order and starts a new one at once, with the next bdSeq; a link that fails here is waited for (SB9). */
    private void restart(String why, long at) throws Exception {
        log(why + "; new session");
        owe(at);
        forgetReplay();
        if (close()) {
            beginConnect();
        } else {
            backOff("the connection failed at its end");
        }
    }

    private void stop() {
        if (source != null) {
            // What was received goes to disk; whatever is not confirmed is sent again after the next start.
            takeOver(mono() + LAST_TAKE_OVER_MS);
        }
        if (state == State.LIVE || state == State.WAITING_HOST) {
            close();
        } else if (link != null) {
            connector.execute(link::abandon);
        }
        state = State.BACKOFF;
    }

    /** NDEATH and disconnect; a link that does not take them is dropped, and its Will says the same. */
    private boolean close() {
        try {
            link.publish(topic("NDEATH", null), encode(SparkplugCodec.buildNdeath(bdSeq)), 1);
            link.disconnect();
            return true;
        } catch (Exception e) {
            log("no orderly disconnect: " + e.getMessage());
            connector.execute(link::abandon);
            return false;
        }
    }

    // --- birth ------------------------------------------------------------------------------------

    private void use(EdgeSession.Birth b) throws ProvenanceException {
        if (source != null) {
            source.use(b.definition());
        }
        birth = b;
        definitionSha256 = Sha256.hex(b.definitionBytes());
    }

    private Integer birthIfReady() throws Exception {
        EdgeSession.Birth inputs = birthDue && state == State.WAITING_HOST ? registry.useReady() : null;
        return inputs == null ? null : birth(true, inputs);
    }

    /**
     * From the inputs verified last (SB8).
     *
     * @param connected a new connection (which owes a replay), not a rebirth asked for by NCMD
     */
    private Integer birth(boolean connected, EdgeSession.Birth inputs) throws Exception {
        birthDue = false;
        String before = definitionSha256;
        try {
            use(inputs);
        } catch (ProvenanceException e) {
            System.err.println("[MUNINN] refuse: " + e.getMessage());
            refused = true;
            stop();
            return 1;
        }
        SessionNumbers.BirthNumber n = numbers.nextBirth();
        List<SampledMember> now = source == null ? sample() : null;
        if (registry.ended() != null) {
            return null;   // the news of it waits in the queue
        }
        if (n != null && now != null && now.isEmpty()) {
            broken("no birth: the instance has no member of the definition", publishedAt);
            return null;
        }
        try {
            number = n;
            seq = 0;
            bornAt = clock.next();   // may wait
            if (registry.ended() != null) {
                return null;
            }
            long at = mono();
            asked.set(0);   // a request from here on gets a birth of its own
            link.publish(topic("NBIRTH", null),
                    encode(SparkplugCodec.buildSessionNbirth(birth.definitionBytes(), bdSeq, bornAt)), 0);
            link.publish(topic("DBIRTH", birth.device()), encode(source == null
                    ? SparkplugCodec.buildDbirth(now, nextSeq())
                    : SparkplugCodec.buildJoiningDbirth(source.birth(bornAt), nextSeq())), 0);
            publishedAt = at;
        } catch (Exception e) {
            // As in send(): a Rebirth reads before it publishes, and the link may have been gone since before that.
            broken("birth failed: " + e.getMessage(), publishedAt);
            return null;
        }
        state = State.LIVE;
        if (connected) {
            liveSince = mono();
            log("born, bdSeq " + bdSeq + ", definition " + definitionSha256.substring(0, 12));
            planReplay();
        } else if (!before.equals(definitionSha256)) {
            replan();
        }
        while (state == State.LIVE && !held.isEmpty() && asked.get() != generation) {   // else after the next birth
            SampleRecord r = held.remove(0);
            if (r.definitionSha256().equals(definitionSha256)) {
                send(r, true, null);   // older than this birth, so never the current value
            } else {
                log("ALARM: not sent, read under another definition: " + r.stream() + ": " + r.seq());
            }
        }
        return null;
    }

    /** A sample just read: sent now, or after the birth that was asked for in the meantime (SB7). */
    private void sendNew(SampleRecord r, SampleStore.Entry e) {
        if (asked.get() != generation) {
            send(r, false, e);
        } else if (e != null) {
            due.put(e.ordinal, e);
        } else {
            held.add(r);
        }
    }

    // --- samples ----------------------------------------------------------------------------------

    /**
     * The conformant samples of one read. When the read as a whole fails (the OPC-UA server is away),
     * every member of the definition is an explicit missing reading with the reason of that failure.
     */
    private List<SampledMember> sample() {
        List<SampledMember> read;
        try {
            read = sampler.sample();
            if (lastSampleError != null) {
                log("reading again");
                lastSampleError = null;
            }
        } catch (Exception e) {
            String why = String.valueOf(e.getMessage());
            if (!why.equals(lastSampleError)) {
                log("read failed, samples are missing readings: " + why);
                lastSampleError = why;
            }
            String reason = OpcUaInstanceBrowser.failureReason(e);
            read = birth.definition().members().stream()
                    .map(m -> SampledMember.missing(m.name(), null, reason, null, null, null)).toList();
        }
        return read.stream()
                .map(s -> EgressValidator.declared(s, birth.definition()))
                .filter(s -> EgressValidator.conformant(s, birth.definition()))
                .map(SampleRecord::wire)
                .toList();
    }

    /** Numbers, stores and sends the records that wait, one after the other, at most until {@code until}. */
    private void takeOver(long until) {
        for (boolean first = true; first || mono() < until; first = false) {
            if (pending == null) {
                Content c = source.next(mono());
                if (c == null) {
                    return;
                }
                pending = new SampleRecord(stream, nextNumber, System.currentTimeMillis(), definitionSha256,
                        birth.device(), c.members(), c.kind());
            }
            SampleStore.Entry e;
            try {
                e = store.append(pending, mono());
            } catch (IOException x) {
                String why = String.valueOf(x.getMessage());
                if (!why.equals(lastStoreError)) {
                    log("record " + nextNumber + " not stored, nothing is sent before it is: " + why);
                    lastStoreError = why;
                }
                return;
            }
            if (lastStoreError != null) {
                log("storing again");
                lastStoreError = null;
            }
            SampleRecord r = pending;
            pending = null;
            nextNumber++;
            cycles++;
            source.stored(mono());
            if (state != State.LIVE || refused) {
                continue;   // stored; the next connection or process sends it
            }
            if (sendable(e)) {
                sendNew(r, e);
            } else {
                plan(List.of(e), Set.of());
            }
        }
    }

    private void cycle() throws Exception {
        if (source != null) {
            takeOver(nextSample);
            keepStore();
            return;
        }
        long readAt = System.currentTimeMillis();
        List<SampledMember> members = sample();
        if (!members.isEmpty()) {
            SampleRecord r = new SampleRecord(stream, nextNumber++, readAt, definitionSha256, birth.device(), members);
            SampleStore.Entry e = null;
            if (store != null) {
                try {
                    e = store.append(r, mono());
                } catch (IOException x) {
                    log("sample " + r.seq() + " not stored, it cannot be sent again: " + x.getMessage());
                }
            }
            cycles++;
            if (state == State.LIVE && !refused) {
                sendNew(r, e);
            }
        }
        keepStore();
    }

    private void keepStore() {
        if (store != null) {
            if (state == State.LIVE && !refused) {
                retryUnconfirmed();
                replay();
            }
            store.enforce(System.currentTimeMillis());
            while (!parked.isEmpty() && !store.holds(parked.firstEntry().getValue())) {
                parked.pollFirstEntry();
            }
            markParked();
            if (mono() >= nextConfirmedSave) {
                nextConfirmedSave = mono() + SAVE_CONFIRMED_MS;
                try {
                    store.saveConfirmed();
                } catch (IOException x) {
                    log("confirmed numbers not saved: " + x.getMessage());
                }
            }
        }
    }

    /** {@code false} when the link broke and the session is backing off, or when it is refused (SB8). */
    private boolean send(SampleRecord r, boolean replay, SampleStore.Entry e) {
        refused |= registry.ended() != null;   // may be decided at any time, also within a cycle
        if (refused) {
            return false;
        }
        long at = mono();
        if (e != null) {
            e.sentAt = at;   // before the attempt: one that fails is owed again by owe()
            e.sends++;
        }
        try {
            link.publish(topic("DDATA", r.device()), encode(SparkplugCodec.buildNumberedDdata(r, nextSeq(), replay)), 0);
        } catch (Exception x) {
            // The link may have been gone since the last publish it took: a slow read lies in between.
            broken("publish failed: " + x.getMessage(), publishedAt);
            return false;
        }
        publishedAt = at;
        return true;
    }

    // --- replay -----------------------------------------------------------------------------------

    /** A new process owes what the last one may have lost: from the margin before its last record. */
    private void oweFromStart() {
        List<SampleStore.Entry> all = store.entries();
        long from = store.nextOrdinal();
        if (!all.isEmpty()) {
            long since = all.get(all.size() - 1).readAt - o.marginMs();
            for (int i = all.size() - 1; i >= 0 && all.get(i).readAt >= since; i--) {
                from = all.get(i).ordinal;
            }
        }
        if (store.replayFrom() >= 0) {
            from = Math.min(from, store.replayFrom());
        }
        try {
            store.replayFrom(from, stream, 0);
        } catch (IOException e) {
            log("start of the replay not saved: " + e.getMessage());
        }
    }

    /**
     * The end of a live session: owed from the first sample that was read or sent within the margin, or
     * that this session had not sent again yet. What an earlier replay delivered longer ago is done, so a
     * link that keeps breaking still gets ahead.
     *
     * @param at when the break happened, not when the loop got to it
     */
    private void owe(long at) {
        if (store == null) {
            return;
        }
        long since = at - o.marginMs();
        due.putAll(unread);
        long from = due.isEmpty() ? store.nextOrdinal() : due.firstKey();
        for (SampleStore.Entry e : store.entries()) {
            if (e.ordinal >= from) {
                break;
            }
            if (!e.confirmed && (e.appendedAt >= since || e.sentAt >= since)) {
                from = e.ordinal;
                break;
            }
        }
        planFrom = from;
        try {
            // A new process does not know what is parked, so its replay starts there.
            store.replayFrom(parked.isEmpty() ? from : Math.min(from, parked.firstKey()), stream, nextNumber);
        } catch (IOException e) {
            log("start of the replay not saved: " + e.getMessage());
        }
    }

    private void forgetReplay() {
        due.clear();
        unread.clear();
        held.clear();
        replayDoneAt = -1;
    }

    private void planReplay() {
        forgetReplay();
        if (store == null || planFrom < 0 && parked.isEmpty()) {
            return;
        }
        TreeMap<Long, SampleStore.Entry> owed = new TreeMap<>(parked);
        if (planFrom >= 0) {
            store.from(planFrom).forEach(e -> owed.put(e.ordinal, e));
        }
        divide(owed);
        log("replay: " + due.size() + " samples owed, store " + store.bytes() + " bytes"
                + (due.isEmpty() ? "" : ", oldest " + (System.currentTimeMillis() - due.firstEntry().getValue().readAt)
                        + " ms"));
    }

    /** The definition changed at a birth on the same connection: what is owed is divided again. */
    private void replan() {
        TreeMap<Long, SampleStore.Entry> owed = new TreeMap<>(due);
        owed.putAll(unread);
        owed.putAll(parked);
        due.clear();
        unread.clear();
        replayDoneAt = -1;
        divide(owed);
    }

    private void divide(TreeMap<Long, SampleStore.Entry> owed) {
        Set<Long> said = Set.copyOf(parked.keySet());
        parked.clear();
        plan(owed.values(), said);
        if (planFrom < 0 && !due.isEmpty()) {
            planFrom = due.firstKey();
        }
    }

    /**
     * What cannot be sent under this definition is said by its numbers and kept, in case that definition returns.
     *
     * @param said ordinals an alarm has named already
     */
    private void plan(Iterable<SampleStore.Entry> owed, Set<Long> said) {
        Map<String, NumberRanges> other = new LinkedHashMap<>();
        for (SampleStore.Entry e : owed) {
            if (e.confirmed) {
                continue;
            }
            if (sendable(e)) {
                due.put(e.ordinal, e);
            } else {
                parked.put(e.ordinal, e);
                if (!said.contains(e.ordinal)) {
                    other.computeIfAbsent(e.stream, x -> new NumberRanges()).add(e.seq, e.seq);
                }
            }
        }
        other.forEach((s, r) -> log("ALARM: not sent, read under another definition or device: " + s + ": " + r));
        markParked();
    }

    /** The store's mark covers every parked sample, so that a new process under their definition sends them. */
    private void markParked() {
        if (store == null) {
            return;
        }
        boolean covered = parked.isEmpty() || store.replayFrom() >= 0 && store.replayFrom() <= parked.firstKey();
        if (covered && store.replayFromSaved() || mono() < markRetryAt) {
            return;
        }
        try {
            store.replayFrom(covered ? store.replayFrom() : parked.firstKey(), stream, nextNumber);
        } catch (IOException x) {
            log("start of the replay not saved, trying again: " + x.getMessage());
            markRetryAt = mono() + DISK_RETRY_MS;
        }
    }

    private boolean sendable(SampleStore.Entry e) {
        return e.definitionSha256.equals(definitionSha256) && e.device.equals(birth.device());
    }

    /** Live first, then at most a batch, and never into the next period except for one sample. */
    private void replay() {
        if (!unread.isEmpty() && mono() >= diskRetryAt) {
            due.putAll(unread);
            unread.clear();
        }
        for (int i = 0; i < o.replayBatch() && !due.isEmpty() && (i == 0 || mono() < nextSample); i++) {
            if (asked.get() == generation) {
                return;   // no replay before the birth that was asked for (SB7)
            }
            SampleStore.Entry e = due.pollFirstEntry().getValue();
            if (!store.holds(e) || e.confirmed || !sendable(e)) {
                i--;
                continue;
            }
            SampleRecord r;
            try {
                r = store.read(e);
                storeRead.run();
            } catch (SampleStore.Damaged x) {
                log("not sent again: " + x.getMessage());
                e.sends++;
                e.sentAt = mono();
                continue;
            } catch (IOException x) {
                if (unread.isEmpty()) {
                    log("stored samples cannot be read, trying again: " + x.getMessage());
                    diskRetryAt = mono() + DISK_RETRY_MS;
                }
                unread.put(e.ordinal, e);
                continue;
            }
            if (asked.get() == generation) {
                due.put(e.ordinal, e);   // asked for while the disk was read
                return;
            }
            if (!send(r, true, e)) {
                return;
            }
        }
        if (due.isEmpty() && unread.isEmpty() && (planFrom >= 0 || parked.isEmpty() && store.replayFrom() >= 0)) {
            if (replayDoneAt < 0) {
                replayDoneAt = mono();
                log("replay sent");
            } else if (mono() - replayDoneAt >= o.marginMs() && mono() >= diskRetryAt) {
                try {
                    // The link outlived the margin, so the end of the replay went out too.
                    if (parked.isEmpty()) {
                        store.clearReplayFrom();
                    } else {
                        store.replayFrom(parked.firstKey(), stream, nextNumber);
                    }
                    planFrom = -1;
                } catch (IOException x) {
                    log("end of the replay not saved, trying again: " + x.getMessage());
                    diskRetryAt = mono() + DISK_RETRY_MS;
                }
            }
        }
    }

    /**
     * Store confirmations only: an unconfirmed sample is due again once its retry time (doubling with
     * each send) is over and something was confirmed after it was last sent.
     */
    private void retryUnconfirmed() {
        if (!o.confirm() || lastProgress == Long.MIN_VALUE || mono() < nextRetryScan) {
            return;
        }
        long now = mono();
        nextRetryScan = now + Math.max(o.periodMs(), o.retryMs() / 4);
        for (SampleStore.Entry e : store.entries()) {
            if (!e.confirmed && lastProgress > e.sentAt && sendable(e)
                    && (e.sentAt == Long.MIN_VALUE || now - e.sentAt >= o.retryMs() << Math.min(e.sends - 1, 6))) {
                due.put(e.ordinal, e);
            }
        }
    }

    private void confirmed(byte[] payload, long at) throws Exception {
        if (store == null) {
            return;
        }
        StoreConfirmation c;
        try {
            c = StoreConfirmation.parse(payload);
        } catch (IOException e) {
            log("ignored a confirmation: " + e.getMessage());
            return;
        }
        List<long[]> ranges = c.stored();
        long highest = ranges.isEmpty() ? -1 : ranges.get(ranges.size() - 1)[1];
        if (!c.stream().equals(stream) && !store.knows(c.stream())) {
            return;   // an earlier process whose samples are all gone; the confirmer cannot know that
        }
        if (c.stream().equals(stream) && highest >= nextNumber) {
            log("ignored a confirmation of " + highest + ", which was never read");
            return;
        }
        if (store.confirm(c.stream(), ranges)) {
            lastProgress = mono();
            rebirthWait = o.rebirthWaitMs();
        }
        if (state == State.LIVE && c.unbornPublishTs() != null && c.unbornPublishTs() > bornAt
                && c.unbornPublishTs() > unbornAnswered && mono() >= rebirthAllowedAt) {
            unbornAnswered = c.unbornPublishTs();
            rebirthAllowedAt = mono() + rebirthWait;
            rebirthWait = Math.min(MAX_REBIRTH_WAIT_MS, rebirthWait * 2);
            restart("the bridge has no birth for this session", at);
        }
    }

    // --- helpers ----------------------------------------------------------------------------------

    private long nextSeq() {
        seq = (seq + 1) % 256;
        return seq;
    }

    private String topic(String type, String device) {
        return device == null ? MqttPublisher.topic(group, type, edge) : MqttPublisher.topic(group, type, edge, device);
    }

    /** Every message but the NDEATH, whose Will is registered before the birth, says which birth it belongs to. */
    private byte[] encode(SparkplugBPayload p) throws Exception {
        boolean death = p.getSeq() == null;
        return new SparkplugBPayloadEncoder().getBytes(death ? p : SparkplugCodec.numbered(p, number), false);
    }

    /** Milliseconds since this class was loaded; {@code nanoTime} itself may be negative. */
    private static long mono() {
        return (System.nanoTime() - START) / 1_000_000;
    }

    private static void log(String m) {
        System.out.println("[MUNINN] " + m);
    }
}
