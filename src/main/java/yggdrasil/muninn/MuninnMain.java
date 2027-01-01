package yggdrasil.muninn;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.eclipse.milo.opcua.sdk.client.OpcUaClient;
import org.eclipse.milo.opcua.stack.core.security.SecurityPolicy;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.Unsigned;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.eclipse.tahu.message.SparkplugBPayloadEncoder;
import org.eclipse.tahu.message.model.MetricDataType;

/**
 * Muninn CLI entrypoint (positional args; exit {@code 0} ok / {@code 1} governance-refuse /
 * {@code 2} usage-or-error). Mirrors mimir's live-shell discipline.
 *
 * <pre>
 *   feed    &lt;registryDir&gt; &lt;ref&gt; &lt;version&gt; &lt;opcEndpoint&gt; &lt;nsUri&gt; &lt;instanceNodeIdent&gt;
 *           &lt;mqttUrl&gt; &lt;group&gt; &lt;edge&gt; [--inject-bogus &lt;member&gt;]
 *           [--hierarchy &lt;mappingsDir&gt; &lt;stream&gt; &lt;equipmentInstanceId&gt;]
 *           [--session &lt;periodMs&gt; [--max-cycles N] [--primary-host &lt;hostId&gt;]
 *            [--session-store &lt;dir&gt;] [--no-birth-number]
 *            [--reconnect [--keepalive &lt;s&gt;] [--detect-margin &lt;duration&gt;]
 *             [--store &lt;dir&gt; --store-max-bytes N --store-max-age &lt;duration&gt; [--replay-batch N]
 *              [--confirm [--confirm-retry &lt;duration&gt;]]]]]
 *           [--hierarchy-floor &lt;file&gt;] [--require-attestation]
 *           [--allow-unsigned-recipe] [--allow-unsigned-hierarchy]
 *   observe &lt;mqttUrl&gt; &lt;group&gt; &lt;birthOutFile&gt; &lt;ndataOutFile&gt;
 *           [--expect-ndata N] [--timeout-ms M]
 *   host    &lt;mqttUrl&gt; state &lt;hostId&gt; &lt;online&gt; &lt;timestamp&gt;
 *   host    &lt;mqttUrl&gt; rebirth &lt;group&gt; &lt;edge&gt;
 *   survey-joining &lt;opcEndpoint&gt; &lt;seconds&gt; &lt;reportFile&gt;
 *   check-store &lt;storeDir&gt;      exit 0: every record of the stopped process is confirmed, 1: not
 * </pre>
 */
public final class MuninnMain {

    /**
     * Whether an unsigned recipe or hierarchy is refused when no flag says otherwise: it is. Callers that feed
     * unsigned input name {@code --allow-unsigned-recipe} / {@code --allow-unsigned-hierarchy}.
     * {@code --require-attestation} is kept, and changes nothing on its own, so existing callers still run.
     */
    static final boolean REQUIRE_BY_DEFAULT = true;

    private MuninnMain() {
    }

    /**
     * Which inputs must carry a valid attestation. Each allow flag narrows only its own input, so allowing an
     * unsigned recipe never lets an unsigned hierarchy through, and the other way round.
     */
    record Trust(boolean recipe, boolean hierarchy) {
        static Trust of(boolean requireAll, boolean allowUnsignedRecipe, boolean allowUnsignedHierarchy) {
            boolean required = REQUIRE_BY_DEFAULT || requireAll;
            return new Trust(required && !allowUnsignedRecipe, required && !allowUnsignedHierarchy);
        }
    }

    public static void main(String[] args) {
        try {
            if (args.length == 0) {
                usage();
                System.exit(2);
            }
            switch (args[0]) {
                case "feed" -> feed(args);
                case "observe" -> observe(args);
                case "host" -> host(args);
                case "survey-joining" -> surveyJoining(args);
                case "check-store" -> checkStore(args);
                default -> {
                    usage();
                    System.exit(2);
                }
            }
        } catch (ProvenanceException e) {
            System.err.println("[MUNINN] refuse: " + e.getMessage());
            System.exit(1);
        } catch (Exception e) {
            System.err.println("[MUNINN] error: " + e.getMessage());
            System.exit(2);
        }
    }

    private static void feed(String[] args) throws Exception {
        // feed <registryDir> <ref> <version> <opcEndpoint> <nsUri> <instanceNodeIdent> <mqttUrl> <group> <edge>
        if (args.length < 10) {
            usage();
            System.exit(2);
        }
        String registryDir = args[1];
        String ref = args[2];
        String version = args[3];
        String opcEndpoint = args[4];
        String nsUri = args[5];
        String instanceNodeIdent = args[6];
        String mqttUrl = args[7];
        String group = args[8];
        String edge = args[9];

        String injectBogus = null;
        String[] hierarchy = null;
        Path floor = null;
        long sessionPeriod = 0;
        int maxCycles = 0;
        String primaryHost = null;
        ReconnectFlags reconnect = new ReconnectFlags();
        long unreadableMs = 0;
        Path joining = null;
        Path sessionStore = null;
        boolean numberOn = false;
        boolean numberOff = false;
        boolean requireAll = false;
        boolean allowUnsignedRecipe = false;
        boolean allowUnsignedHierarchy = false;
        for (int i = 10; i < args.length; i++) {
            if ("--inject-bogus".equals(args[i]) && i + 1 < args.length) {
                injectBogus = args[++i];
            } else if ("--hierarchy".equals(args[i]) && i + 3 < args.length) {
                hierarchy = new String[] {args[i + 1], args[i + 2], args[i + 3]};
                i += 3;
            } else if ("--hierarchy-floor".equals(args[i]) && i + 1 < args.length) {
                floor = Path.of(args[++i]);
            } else if ("--session".equals(args[i]) && i + 1 < args.length) {
                sessionPeriod = Long.parseLong(args[++i]);
            } else if ("--max-cycles".equals(args[i]) && i + 1 < args.length) {
                maxCycles = Integer.parseInt(args[++i]);
            } else if ("--primary-host".equals(args[i]) && i + 1 < args.length) {
                primaryHost = args[++i];
            } else if ("--session-store".equals(args[i]) && i + 1 < args.length) {
                sessionStore = Path.of(args[++i]);
            } else if ("--registry-outage-limit".equals(args[i]) && i + 1 < args.length) {
                unreadableMs = ReconnectFlags.duration(args[i], args[++i]);
            } else if ("--birth-number".equals(args[i])) {
                numberOn = true;   // the default of a session; still taken, so existing callers run
            } else if ("--no-birth-number".equals(args[i])) {
                numberOff = true;
            } else if ("--joining-results".equals(args[i]) && i + 1 < args.length) {
                joining = Path.of(args[++i]);
            } else if (ReconnectFlags.takes(args[i])) {
                i = reconnect.read(args, i);
            } else if ("--require-attestation".equals(args[i])) {
                requireAll = true;
            } else if ("--allow-unsigned-recipe".equals(args[i])) {
                allowUnsignedRecipe = true;
            } else if ("--allow-unsigned-hierarchy".equals(args[i])) {
                allowUnsignedHierarchy = true;
            } else {
                System.err.println("unknown argument: " + args[i]);
                usage();
                System.exit(2);
            }
        }

        String refused = reconnect.check(sessionPeriod, hierarchy != null, primaryHost);
        if (refused == null && joining != null) {
            refused = !reconnect.on || reconnect.store == null || !reconnect.confirm
                    ? "--joining-results needs --reconnect, --store and --confirm"
                    : injectBogus != null || maxCycles != 0
                            ? "--joining-results does not go with --inject-bogus or --max-cycles"
                            : !"-".equals(nsUri) || !"-".equals(instanceNodeIdent)
                                    ? "--joining-results takes - for <nsUri> and <instanceNodeIdent>: the members come "
                                            + "from the intake configuration"
                                    : null;
        }
        if (refused == null && numberOn && numberOff) {
            refused = "--birth-number and --no-birth-number do not go together";
        }
        if (refused != null) {
            System.err.println(refused);
            usage();
            System.exit(2);
        }

        // An allow flag narrows --require-attestation: '--require-attestation --allow-unsigned-recipe' requires a
        // signed hierarchy only.
        Trust trust = Trust.of(requireAll, allowUnsignedRecipe, allowUnsignedHierarchy);
        boolean requireRecipe = trust.recipe();
        boolean requireHierarchy = trust.hierarchy();

        // 1. Provenance gate — refuse BEFORE any MQTT/OPC connect (CF-P2). A verified document that is not a
        //    UDT definition is refused here too.
        //    One verifier for the whole process: what it saw here counts for every later verification (SB8).
        //    Usage errors come first: a verification may already raise the head floor.
        if (sessionPeriod <= 0 && (maxCycles != 0 || primaryHost != null || sessionStore != null || numberOn || numberOff
                || unreadableMs != 0)) {
            System.err.println("--max-cycles, --primary-host, --session-store, --birth-number, --no-birth-number "
                    + "and --registry-outage-limit need --session");
            usage();
            System.exit(2);
        }
        if (floor != null && hierarchy == null) {
            System.err.println("--hierarchy-floor needs --hierarchy");
            usage();
            System.exit(2);
        }
        RegistryVerifier verifier = new RegistryVerifier(Path.of(registryDir), ref, version, hierarchy, floor,
                requireRecipe, requireHierarchy);
        boolean birthNumber = sendsBirthNumber(sessionPeriod, numberOff);
        if (birthNumber) {
            verifier.unusable = d -> d.members().isEmpty()
                    ? "the definition has no members, so no data could carry a birth number" : null;
        }
        EdgeSession.Birth first = null;
        ProvenanceException refusal = null;
        try {
            first = verifier.verify();
        } catch (ProvenanceException e) {
            refusal = e;
        }
        VerifiedDefinition v = verifier.recipe();
        if (v != null) {
            System.out.println(v.publisher() == null
                    ? "[MUNINN] " + ref + "@" + version + " is unsigned: content hash checked, publisher not verified"
                    : "[MUNINN] " + ref + "@" + version + " attested by " + v.publisher());
        }
        if (refusal != null) {
            System.err.println("[MUNINN] refuse: " + refusal.getMessage());
            System.exit(1);
        }

        // 1b. Optional ISA-95 location — resolved and verified before any connect, like provenance.
        String device = first.device();
        if (hierarchy != null) {
            System.out.println(describe(hierarchy[1], verifier.location()));
        }

        if (sessionPeriod > 0) {
            System.exit(session(verifier, first, opcEndpoint, nsUri, instanceNodeIdent, mqttUrl, group, edge,
                    injectBogus, sessionPeriod, maxCycles, primaryHost, reconnect, joining,
                    new Numbers(sessionStore, birthNumber), RegistryWatch.Options.of(unreadableMs)));
        }

        // 2. Re-parse the governed contract from the verified bytes.
        UdtDefinition def = DefinitionJson.fromBytes(v.bytes());

        // 3. NBIRTH — governed_definition carries the EXACT verified bytes (CF-P2/P4/B).
        MqttPublisher pub = new MqttPublisher(mqttUrl, edge);
        pub.publish(MqttPublisher.topic(group, "NBIRTH", edge),
                new SparkplugBPayloadEncoder().getBytes(SparkplugCodec.buildNbirth(v.bytes()), false),
                0, false);

        // 4. Sample the live equipment INSTANCE over OPC-UA (faithful browse).
        OpcUaClient c = OpcUaClient.create(opcEndpoint);
        c.connect();
        List<SampledMember> raw = OpcUaInstanceBrowser.sample(c, nsUri, instanceNodeIdent);

        // 5. Apply --inject-bogus HERE (assembly layer — CF-DROP): swap the named member's
        //    type to a deliberately WRONG MetricDataType.String; leave all others intact.
        final String bogus = injectBogus;
        List<SampledMember> injected = raw.stream()
                .map(s -> bogus != null && bogus.equals(s.name())
                        ? s.withType(MetricDataType.String)
                        : s)
                .map(s -> EgressValidator.declared(s, def))
                .toList();

        // 6. Egress-validate; drop + log non-conformant samples. A missing reading whose name and
        //    datatype match the definition is conformant and is kept (Q-wire v1, W6).
        List<SampledMember> ok = injected.stream()
                .filter(s -> EgressValidator.conformant(s, def))
                .toList();
        for (SampledMember s : injected) {
            if (!EgressValidator.conformant(s, def)) {
                System.out.println("[MUNINN] drop " + s.name()
                        + " (type " + s.type() + " not conformant)");
            }
        }

        // 7. Only conformant samples. Without a hierarchy: NDATA on the node, as before. With one:
        //    the equipment is a Sparkplug device named by its ISA-95 path — DBIRTH then DDATA.
        if (device == null) {
            pub.publish(MqttPublisher.topic(group, "NDATA", edge),
                    new SparkplugBPayloadEncoder().getBytes(SparkplugCodec.buildNdata(ok, 1L), false),
                    0, false);
        } else {
            pub.publish(MqttPublisher.topic(group, "DBIRTH", edge, device),
                    new SparkplugBPayloadEncoder().getBytes(SparkplugCodec.buildDbirth(ok, 1L), false),
                    0, false);
            pub.publish(MqttPublisher.topic(group, "DDATA", edge, device),
                    new SparkplugBPayloadEncoder().getBytes(SparkplugCodec.buildDdata(ok, 2L), false),
                    0, false);
            System.out.println("[MUNINN] device " + device);
        }
        System.out.println("[MUNINN] birthed " + v.bytes().length + " def bytes; published "
                + ok.size() + "/" + injected.size() + " members");

        c.disconnect();
        pub.close();
        System.exit(0);
    }

    /**
     * Whether messages carry a birth number (docs/contracts/q-wire-session.md, rollout step 1): every session does unless
     * {@code --no-birth-number} takes it back. A single run does not: it keeps no numbers.
     */
    static boolean sendsBirthNumber(long sessionPeriod, boolean off) {
        return sessionPeriod > 0 && !off;
    }

    /** {@code --session-store} (null: the default directory) and whether messages carry a birth number. */
    record Numbers(Path dir, boolean births) {

        /** @param samples the store of the samples, whose directory is then the default, or null */
        SessionNumbers open(String group, String edge, Path samplesDir, SampleStore samples) throws Exception {
            Path d = dir != null ? dir
                    : samplesDir != null ? samplesDir.resolve("session") : SessionNumbers.defaultDirectory(group, edge);
            return SessionNumbers.open(d, group, edge, births, samples == null ? -1 : samples.lastBdSeq());
        }
    }

    /**
     * {@code feed --session}: the inputs already verified once (refusal before any connect); the same
     * verifier goes on while the session runs. Ctrl-C or a stop signal ends it with NDEATH.
     */
    private static int session(RegistryVerifier verifier, EdgeSession.Birth first, String opcEndpoint, String nsUri,
            String instanceNodeIdent, String mqttUrl, String group, String edge, String injectBogus, long periodMs,
            int maxCycles, String primaryHost, ReconnectFlags reconnect, Path joining, Numbers stored,
            RegistryWatch.Options watch) throws Exception {
        if (!stored.births()) {
            System.out.println("[MUNINN] birth number off (--no-birth-number)");
        }
        if (joining != null) {
            return joining(verifier, first, opcEndpoint, mqttUrl, group, edge, periodMs, primaryHost, reconnect, joining,
                    stored, watch);
        }
        OpcUaClient c = OpcUaClient.create(opcEndpoint);
        c.connect();
        EdgeSession.Sampler sampler = () -> OpcUaInstanceBrowser.sample(c, nsUri, instanceNodeIdent).stream()
                .map(s -> injectBogus != null && injectBogus.equals(s.name())
                        ? s.withType(MetricDataType.String)
                        : s)
                .toList();

        if (reconnect.on) {
            try {
                return reconnecting(verifier, first, sampler, null, mqttUrl, group, edge, periodMs, maxCycles, primaryHost,
                        reconnect, stored, watch);
            } finally {
                c.disconnect();
            }
        }

        BlockingQueue<EdgeSession.Event> events = new LinkedBlockingQueue<>();
        SessionNumbers numbers = stored.open(group, edge, null, null);
        RegistryWatch registry = new RegistryWatch(verifier, first, watch);
        EdgeSession session = new EdgeSession(new PahoTransport(mqttUrl, edge, events), registry, sampler,
                group, edge, primaryHost, numbers);
        CountDownLatch done = new CountDownLatch(1);
        Thread hook = shutdownStop(events, done);
        Runtime.getRuntime().addShutdownHook(hook);
        int code;
        try {
            System.out.println("[MUNINN] session up: period " + periodMs + " ms"
                    + (primaryHost == null ? "" : ", waiting for host " + primaryHost));
            code = session.run(events, periodMs, maxCycles);
        } finally {
            numbers.close();
            done.countDown();
            c.disconnect();
        }
        System.out.println("[MUNINN] session ended after " + session.dataCycles() + " data cycles, exit " + code);
        try {
            Runtime.getRuntime().removeShutdownHook(hook);
        } catch (IllegalStateException alreadyShuttingDown) {
            // The hook asked for this stop; the JVM is exiting anyway.
        }
        return code;
    }

    /**
     * {@code feed --joining-results}: joining results instead of samples (Q-wire event v2, a draft). For tests: no real
     * joining controller has been checked. The process is an edge node of its own and sends no samples.
     */
    private static int joining(RegistryVerifier verifier, EdgeSession.Birth first, String opcEndpoint, String mqttUrl,
            String group, String edge, long periodMs, String primaryHost, ReconnectFlags reconnect, Path file, Numbers stored,
            RegistryWatch.Options watch) throws Exception {
        JoiningConfig config;
        try {
            config = JoiningConfig.parse(Files.readAllBytes(file));
        } catch (java.io.IOException e) {
            throw new IllegalArgumentException("intake configuration " + file + ": " + e.getMessage(), e);
        }
        String wrong = config.mismatch(first.definition());
        if (wrong != null) {
            throw new IllegalArgumentException("intake configuration " + file + " does not fit the governed definition: "
                    + wrong);
        }
        verifier.unusable = d -> {
            String m = config.mismatch(d);
            return m == null ? null : "the intake configuration does not fit the governed definition: " + m;
        };
        System.out.println("[MUNINN] joining results: test use only, not checked with a real joining controller; "
                + "intake configuration " + config.sha256());
        JoiningQueue queue = new JoiningQueue(config.buffer());
        OpcUaClient c = OpcUaClient.create(opcEndpoint, endpoints -> endpoints.stream()
                        .filter(e -> SecurityPolicy.None.getUri().equals(e.getSecurityPolicyUri())).findFirst(),
                transport -> transport.setConnectTimeout(Unsigned.uint(5_000)),
                o -> o.setRequestTimeout(Unsigned.uint(10_000)).setKeepAliveInterval(Unsigned.uint(2_000))
                        .setKeepAliveTimeout(Unsigned.uint(2_000)).setKeepAliveFailuresAllowed(Unsigned.uint(1)));
        c.connect();
        try (JoiningIntake intake = new JoiningIntake(c, config, queue)) {
            return reconnecting(verifier, first, null, new JoiningRecords(config, queue), mqttUrl, group, edge, periodMs, 0,
                    primaryHost, reconnect, stored, watch);
        } finally {
            c.disconnect();
        }
    }

    /** {@code feed --session --reconnect}: the session outlives its connections. */
    private static int reconnecting(EdgeSession.Verifier verifier, EdgeSession.Birth first, EdgeSession.Sampler sampler,
            ReconnectSession.EventSource source, String mqttUrl,
            String group, String edge, long periodMs, int maxCycles, String primaryHost, ReconnectFlags f,
            Numbers stored, RegistryWatch.Options watch) throws Exception {
        RegistryWatch registry = new RegistryWatch(verifier, first, watch);
        CountDownLatch done = new CountDownLatch(1);
        Thread hook = null;
        int code;
        try (SampleStore store = f.store == null ? null
                : SampleStore.open(f.store, group, edge, first.device(), f.storeMaxBytes, f.storeMaxAgeMs);
                SessionNumbers numbers = stored.open(group, edge, f.store, store)) {
            ReconnectSession.LinkFactory links = (events, confirmations) -> new PahoTransport(mqttUrl, edge, events,
                    confirmations, f.keepAliveS, ReconnectFlags.PUBLISH_LIMIT_MS);
            ReconnectSession.Options options = ReconnectSession.Options.of(periodMs, maxCycles, primaryHost,
                    f.marginMs(), f.replayBatch, f.confirm ? f.confirmRetryMs : 0);
            ReconnectSession session = source == null
                    ? new ReconnectSession(links, registry, sampler, group, edge, store, numbers, options)
                    : new ReconnectSession(links, registry, source, group, edge, store, numbers, options);
            hook = shutdownStop(session::requestStop, done);
            Runtime.getRuntime().addShutdownHook(hook);
            System.out.println("[MUNINN] session up: period " + periodMs + " ms, reconnecting, sample stream "
                    + session.stream() + (store == null ? ", no store" : ", store " + f.store)
                    + (primaryHost == null ? "" : ", waiting for host " + primaryHost));
            code = session.run();
            System.out.println("[MUNINN] session ended after " + session.cycles() + " samples, exit " + code);
        } finally {
            done.countDown();
        }
        try {
            Runtime.getRuntime().removeShutdownHook(hook);
        } catch (IllegalStateException alreadyShuttingDown) {
            // The hook asked for this stop; the JVM is exiting anyway.
        }
        return code;
    }

    /**
     * The shutdown hook (Ctrl-C, SIGTERM): asks the session loop to stop — NDEATH, then disconnect —
     * and holds the JVM up to 5 s until {@code done} says the loop has finished.
     */
    static Thread shutdownStop(BlockingQueue<EdgeSession.Event> events, CountDownLatch done) {
        return shutdownStop(() -> events.add(new EdgeSession.Stop()), done);
    }

    private static Thread shutdownStop(Runnable requestStop, CountDownLatch done) {
        return new Thread(() -> {
            requestStop.run();
            try {
                done.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        });
    }

    private static void observe(String[] args) throws Exception {
        // observe <mqttUrl> <group> <birthOutFile> <ndataOutFile>
        //         [--expect-ndata N] [--timeout-ms M] [--ndata-values <file>]
        if (args.length < 5) {
            usage();
            System.exit(2);
        }
        String mqttUrl = args[1];
        String group = args[2];
        String birthOutFile = args[3];
        String ndataOutFile = args[4];

        int expectNdata = 4;
        long timeoutMs = 20000L;
        String valuesOutFile = null;
        for (int i = 5; i < args.length; i++) {
            if ("--expect-ndata".equals(args[i]) && i + 1 < args.length) {
                expectNdata = Integer.parseInt(args[++i]);
            } else if ("--timeout-ms".equals(args[i]) && i + 1 < args.length) {
                timeoutMs = Long.parseLong(args[++i]);
            } else if ("--ndata-values".equals(args[i]) && i + 1 < args.length) {
                valuesOutFile = args[++i];
            } else {
                System.err.println("unknown argument: " + args[i]);
                usage();
                System.exit(2);
            }
        }

        MuninnConsumer consumer = new MuninnConsumer(mqttUrl, group,
                Path.of(birthOutFile), Path.of(ndataOutFile),
                valuesOutFile != null ? Path.of(valuesOutFile) : null, expectNdata);
        boolean got = consumer.awaitCapture(timeoutMs);
        consumer.close();
        System.exit(got ? 0 : 2);
    }

    /**
     * Gate harness acting as a Primary Host Application: publishes its STATE (QoS 1, retained,
     * as Sparkplug 3.0 requires) or an NCMD {@code Node Control/Rebirth = true} to one edge node.
     */
    private static void host(String[] args) throws Exception {
        if (args.length == 6 && "state".equals(args[2])) {
            String json = "{\"online\":" + Boolean.parseBoolean(args[4]) + ",\"timestamp\":"
                    + Long.parseLong(args[5]) + "}";
            hostPublish(args[1], EdgeSession.stateTopic(args[3]), json.getBytes(StandardCharsets.UTF_8), true);
        } else if (args.length == 5 && "rebirth".equals(args[2])) {
            hostPublish(args[1], MqttPublisher.topic(args[3], "NCMD", args[4]),
                    new SparkplugBPayloadEncoder().getBytes(SparkplugCodec.buildRebirthCommand(), false), false);
        } else {
            usage();
            System.exit(2);
        }
        System.exit(0);
    }

    private static void hostPublish(String mqttUrl, String topic, byte[] payload, boolean retained) throws Exception {
        MqttClient client = new MqttClient(mqttUrl, "muninn-host", new MemoryPersistence());
        MqttConnectOptions o = new MqttConnectOptions();
        o.setCleanSession(true);
        LateHangUpSockets.use(o, mqttUrl);
        client.connect(o);
        client.publish(topic, payload, 1, retained);
        client.disconnect();
        client.close();
        System.out.println("[HOST] published " + topic);
    }

    /** One line on what backs the hierarchy: signed approval and head, or the hash chain only. */
    static String describe(String stream, HierarchyLocator.Location loc) {
        String approval = loc.approvalId() == null ? "approval unsigned"
                : "approval " + loc.approvalId() + " attested";
        String head = loc.head() == null ? "head unsigned: release hash chain checked, signers not verified"
                : "head version " + loc.head().version() + " attested by " + loc.head().publishedBy() + " and "
                        + loc.head().approvedBy() + ", expires " + loc.head().expires();
        return "[MUNINN] hierarchy " + stream + ": " + approval + "; " + head;
    }

    private static void surveyJoining(String[] args) throws Exception {
        if (args.length != 4 || !args[2].matches("[1-9][0-9]{0,5}")) {
            usage();
            System.exit(2);
        }
        JoiningSurvey.run(args[1], Long.parseLong(args[2]), Path.of(args[3]));
    }

    /** Before a definition changes: records of the old one are not sent any more (Q-wire W16). */
    private static void checkStore(String[] args) throws Exception {
        if (args.length != 2) {
            usage();
            System.exit(2);
        }
        SampleStore.Check c = SampleStore.check(Path.of(args[1]));
        c.unconfirmed().forEach((stream, r) -> System.out.println("[MUNINN] not confirmed: " + stream + ": " + r));
        System.out.println("[MUNINN] store " + args[1] + ": " + c.records() + " records, "
                + (c.unconfirmed().isEmpty() ? "all confirmed" : "some not confirmed") + ", " + c.unreadable()
                + " unreadable places");
        System.exit(c.clean() ? 0 : 1);
    }

    private static void usage() {
        System.err.println("Usage:");
        System.err.println("  feed <registryDir> <ref> <version> <opcEndpoint> <nsUri> "
                + "<instanceNodeIdent> <mqttUrl> <group> <edge> [--inject-bogus <member>] "
                + "[--hierarchy <mappingsDir> <stream> <equipmentInstanceId>] "
                + "[--hierarchy-floor <file>] "
                + "[--session <periodMs> [--max-cycles N] [--primary-host <hostId>] "
                + "[--session-store <dir>] [--no-birth-number] [--registry-outage-limit <duration>] " + ReconnectFlags.USAGE + " [--joining-results <intakeConfig>]] [--require-attestation] "
                + "[--allow-unsigned-recipe] [--allow-unsigned-hierarchy]");
        System.err.println("  observe <mqttUrl> <group> <birthOutFile> <ndataOutFile> "
                + "[--expect-ndata N] [--timeout-ms M] [--ndata-values <file>]");
        System.err.println("  host <mqttUrl> state <hostId> <online> <timestamp>");
        System.err.println("  host <mqttUrl> rebirth <group> <edge>");
        System.err.println("  survey-joining <opcEndpoint> <seconds> <reportFile>");
        System.err.println("  check-store <storeDir>");
    }
}
