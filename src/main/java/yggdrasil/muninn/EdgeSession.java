package yggdrasil.muninn;

import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.eclipse.tahu.message.SparkplugBPayloadEncoder;
import org.eclipse.tahu.message.model.SparkplugBPayload;

/**
 * A persistent Sparkplug B 3.0 edge-node session for the governed equipment ({@code feed --session}).
 *
 * <p>One thread owns every decision. MQTT callbacks only put {@link Event}s on a queue; this loop
 * takes them between data cycles, so a rebirth or a host going offline never interleaves with a
 * publish. Per Sparkplug 3.0:
 * <ul>
 *   <li>each MQTT CONNECT carries an NDEATH Will (QoS 1, not retained) with {@code bdSeq}; the
 *       NBIRTH repeats that {@code bdSeq}; the next CONNECT increments it, 255 wraps to 0;</li>
 *   <li>NBIRTH is {@code seq} 0; every later message is one more, 255 wraps to 0; NDEATH has none;</li>
 *   <li>NCMD {@code Node Control/Rebirth = true} stops data and sends a complete birth sequence with
 *       the same {@code bdSeq}, from the inputs verified last ({@link RegistryWatch}); inputs that no
 *       longer verify end the session with NDEATH and exit 1;</li>
 *   <li>with a Primary Host Application, birth waits for its STATE {@code online=true}; an
 *       {@code online=false} that counts ({@link HostTimes}) makes the node publish NDEATH,
 *       disconnect, and connect again with the next {@code bdSeq};</li>
 *   <li>an intentional stop publishes NDEATH before disconnecting; a lost connection ends the
 *       session (the broker publishes the Will) without reconnecting.</li>
 * </ul>
 * Every other NCMD metric and every DCMD is ignored: Muninn reads the plant, it never writes to it.
 */
public final class EdgeSession {

    /** What the session needs from MQTT. {@link PahoTransport} is the real one. */
    public interface Transport {
        /** Clean-session connect with the given NDEATH Will (QoS 1, not retained). */
        void connect(String willTopic, byte[] willPayload) throws Exception;

        void subscribe(String topicFilter) throws Exception;

        void publish(String topic, byte[] payload, int qos) throws Exception;

        void disconnect() throws Exception;
    }

    /**
     * One verification of the governed inputs.
     *
     * @param device    or null
     * @param head      or null when it is not signed
     * @param questions what the keys and the policy can be asked about these inputs later
     */
    record Birth(byte[] definitionBytes, UdtDefinition definition, String device, MappingAttestation.Head head,
            List<Question> questions) {
        Birth(byte[] definitionBytes, UdtDefinition definition, String device) {
            this(definitionBytes, definition, device, null, List.of());
        }
    }

    /** Re-reads and re-verifies the registry (and the hierarchy, when given). */
    @FunctionalInterface
    interface Verifier {
        Birth verify() throws ProvenanceException;
    }

    /**
     * Reads either the keys or the policy, so that one of them that cannot be read hides nothing of the other.
     *
     * @param name the same for the same question about another attestation
     * @param id   which attestation it is about
     */
    record Question(String name, String id, Ask ask) {
    }

    interface Ask {
        void of(RegistryReads reads) throws ProvenanceException;
    }

    /** Samples the live instance; egress validation is applied by the session. */
    @FunctionalInterface
    public interface Sampler {
        List<SampledMember> sample() throws Exception;
    }

    /** Inputs the loop reacts to. */
    public sealed interface Event {
    }

    /** NCMD carried {@code Node Control/Rebirth = true}. */
    public record Rebirth() implements Event {
    }

    /** STATE of the configured Primary Host Application. */
    public record HostState(boolean online, long timestamp) implements Event {
    }

    /** Stop intentionally (NDEATH, then disconnect). */
    public record Stop() implements Event {
    }

    /** The broker connection dropped; the broker publishes the Will and the session ends. */
    public record ConnectionLost(String cause) implements Event {
    }

    /** The {@link RegistryWatch} may have something new. */
    record RegistryNews() implements Event {
    }

    private final Transport transport;
    private final RegistryWatch registry;
    private final Sampler sampler;
    private final String group;
    private final String edge;
    private final String primaryHost;
    private final SessionNumbers numbers;
    /** Replaced only by tests, before the session starts. */
    BirthClock clock = new BirthClock(System::currentTimeMillis);

    private long bdSeq;
    private SessionNumbers.BirthNumber number;
    private long seq;
    private Birth birth;
    private boolean born;
    private final HostTimes host = new HostTimes();
    /** The birth of this connection may begin once the registry was asked. */
    private boolean birthDue;
    private BlockingQueue<Event> events = new LinkedBlockingQueue<>();
    private int dataCycles;

    EdgeSession(Transport transport, RegistryWatch registry, Sampler sampler, String group, String edge,
            String primaryHost, SessionNumbers numbers) {
        this.numbers = numbers;
        this.transport = transport;
        this.registry = registry;
        this.sampler = sampler;
        this.group = group;
        this.edge = edge;
        this.primaryHost = primaryHost;
    }

    /** A connect that failed before the CONNECT packet left: no broker was reached. */
    static final class NotSent extends Exception {
        NotSent(Exception cause) {
            super(cause.getMessage(), cause);
        }
    }

    public static String stateTopic(String hostId) {
        return "spBv1.0/STATE/" + hostId;
    }

    long bdSeq() {
        return bdSeq;
    }

    boolean born() {
        return born;
    }

    int dataCycles() {
        return dataCycles;
    }

    /**
     * Runs until {@code maxCycles} data messages were sent ({@code 0} = until a {@link Stop}),
     * returning the exit code: {@code 0} after an intentional stop, {@code 1} when the governed
     * inputs no longer verify. A lost broker connection throws.
     */
    public int run(BlockingQueue<Event> events, long periodMs, int maxCycles) throws Exception {
        this.events = events;
        try (registry) {
            registry.start(() -> events.add(new RegistryNews()));
            connect();
            long next = System.currentTimeMillis() + periodMs;
            while (true) {
                Event e = events.poll(Math.max(0, next - System.currentTimeMillis()), TimeUnit.MILLISECONDS);
                if (e == null) {
                    next += periodMs;
                    if (born) {
                        data();
                        if (maxCycles > 0 && dataCycles >= maxCycles) {
                            stop();
                            return 0;
                        }
                    }
                    continue;
                }
                boolean before = born;
                if (!handle(e)) {
                    return e instanceof Stop ? 0 : 1;
                }
                if (born && !before) {
                    next = System.currentTimeMillis() + periodMs;
                }
            }
        }
    }

    /** Applies one event; {@code false} when the session has ended. */
    boolean handle(Event e) throws Exception {
        if (e instanceof Stop) {
            stop();
            return false;
        }
        if (e instanceof RegistryNews) {
            String why = registry.ended();
            if (why != null) {
                System.err.println("[MUNINN] refuse: " + why);
                try {
                    stop();
                } catch (Exception x) {   // the broker has the Will; the refusal stays the reason
                    System.err.println("[MUNINN] no orderly disconnect: " + x.getMessage());
                }
                return false;
            }
            birthIfReady();
            return true;
        }
        if (e instanceof Rebirth) {
            if (born) {
                birth();
            }
            return true;
        }
        if (e instanceof ConnectionLost lost) {
            // No reconnect here: a restart is a new session with a fresh birth (exit 2).
            born = false;
            throw new IllegalStateException("broker connection lost: " + lost.cause());
        }
        HostState s = (HostState) e;
        if (primaryHost == null || !host.accept(s)) {
            return true;
        }
        birthDue = s.online() && !born;
        if (birthDue) {
            birthIfReady();
        } else if (!s.online() && born) {
            // The host went away: NDEATH, drop the connection, start a new session and wait for it.
            stop();
            connect();
        }
        return true;
    }

    private void birthIfReady() throws Exception {
        Birth inputs = birthDue ? registry.useReady() : null;
        if (inputs != null) {
            birth(inputs);
        }
    }

    void connect() throws Exception {
        // Whatever else waits is about the connection before.
        events.removeIf(e -> !(e instanceof Stop || e instanceof RegistryNews));
        bdSeq = numbers.nextBdSeq();
        clock.connected();
        try {
            transport.connect(topic("NDEATH", null), encode(SparkplugCodec.buildNdeath(bdSeq)));
        } catch (NotSent e) {
            numbers.bdSeqNotSent();
            throw e;
        }
        transport.subscribe(topic("NCMD", null));
        if (primaryHost != null) {
            transport.subscribe(stateTopic(primaryHost));
        }
        born = false;
        birthDue = primaryHost == null;
        registry.connected();
        // Printed once the broker accepted the connection and both subscriptions, so a watcher can tell
        // "connected and waiting" apart from "still connecting".
        System.out.println("[MUNINN] broker connected");
    }

    /** Complete birth sequence from the inputs verified last. */
    void birth() throws Exception {
        birth(registry.useLatest());
    }

    private void birth(Birth inputs) throws Exception {
        birthDue = false;
        birth = inputs;
        SessionNumbers.BirthNumber n = numbers.nextBirth();
        // With numbers, read first: a DBIRTH without a metric must not leave an NBIRTH behind (SB4).
        List<SampledMember> now = n == null || birth.device() == null ? null : conformant();
        long at = clock.next();   // may wait
        if (registry.ended() != null) {
            return;   // the news of it waits in the queue
        }
        if (now != null && now.isEmpty()) {
            throw new IllegalStateException("no birth: the instance has no member of the definition");
        }
        number = n;
        seq = 0;
        events.removeIf(Rebirth.class::isInstance);   // this birth answers every request so far (SB7)
        transport.publish(topic("NBIRTH", null),
                encode(SparkplugCodec.buildSessionNbirth(birth.definitionBytes(), bdSeq, at)), 0);
        if (birth.device() != null) {
            transport.publish(topic("DBIRTH", birth.device()),
                    encode(SparkplugCodec.buildDbirth(now == null ? conformant() : now, nextSeq())), 0);
        }
        born = true;
    }

    void data() throws Exception {
        List<SampledMember> ok = conformant();
        if (registry.ended() != null) {
            return;   // refused: no DATA before the NDEATH, whose turn is next (SB8)
        }
        if (events.contains(new Rebirth())) {
            return;   // asked for during the read: no DATA before that birth, whose DBIRTH reads again (SB7)
        }
        if (number != null && ok.isEmpty()) {
            dataCycles++;
            return;   // SB4: no message without a metric
        }
        if (birth.device() == null) {
            transport.publish(topic("NDATA", null), encode(SparkplugCodec.buildNdata(ok, nextSeq())), 0);
        } else {
            transport.publish(topic("DDATA", birth.device()), encode(SparkplugCodec.buildDdata(ok, nextSeq())), 0);
        }
        dataCycles++;
    }

    void stop() throws Exception {
        transport.publish(topic("NDEATH", null), encode(SparkplugCodec.buildNdeath(bdSeq)), 1);
        transport.disconnect();
        born = false;
    }

    /**
     * The conformant samples. A member that cannot be read stays in as an explicit missing reading
     * (Q-wire v1, W6), so the DBIRTH declares it as a missing metric (W7). The NBIRTH declares no
     * members (it carries the governed definition), so W7 applies to the DBIRTH only.
     */
    private List<SampledMember> conformant() throws Exception {
        List<SampledMember> ok = sampler.sample().stream()
                .map(s -> EgressValidator.declared(s, birth.definition()))
                .filter(s -> EgressValidator.conformant(s, birth.definition()))
                .toList();
        return ok;
    }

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
}
