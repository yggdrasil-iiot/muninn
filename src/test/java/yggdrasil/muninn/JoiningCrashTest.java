package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static yggdrasil.muninn.JoiningFixtures.DEFINITION;
import static yggdrasil.muninn.JoiningFixtures.UDT;
import static yggdrasil.muninn.JoiningFixtures.config;
import static yggdrasil.muninn.JoiningFixtures.event;
import static yggdrasil.muninn.JoiningFixtures.result;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Ends a real process at one point of the way of a record and looks at what the next process sends (design 2026-12-25,
 * section 9, items 2 and 3). {@link Runtime#halt} runs no finally block and no shutdown hook. A power cut is not covered.
 */
class JoiningCrashTest {

    @TempDir
    Path dir;

    /** A session in a process of its own. It writes each DDATA to a file and halts at the given point of a record. */
    static final class Child {

        /**
         * args: directory, received | stored | published | none, which record (1 is `opened`), result ids. With none it
         * stops after it sent that many different records. A process that never gets there stops after 20 s.
         */
        public static void main(String[] a) throws Exception {
            Path dir = Path.of(a[0]);
            int at = Integer.parseInt(a[2]);
            JoiningQueue queue = new JoiningQueue(100);
            queue.add(new JoiningQueue.Opened(() -> { }));
            for (int i = 3; i < a.length; i++) {
                String id = a[i];
                queue.add(new JoiningQueue.Arrival(() -> event(result(id))));
            }
            ReconnectSession.EventSource real = new JoiningRecords(config(""), queue);
            ReconnectSession.EventSource source = new ReconnectSession.EventSource() {
                private int given;
                private int stored;

                @Override
                public void use(UdtDefinition d) throws ProvenanceException {
                    real.use(d);
                }

                @Override
                public ReconnectSession.Content next(long mono) {
                    ReconnectSession.Content c = real.next(mono);
                    halt(a[1].equals("received") && c != null && ++given == at);
                    return c;
                }

                @Override
                public void stored(long mono) {
                    halt(a[1].equals("stored") && ++stored == at);
                    real.stored(mono);
                }

                @Override
                public List<SampledMember> birth(long t) {
                    return real.birth(t);
                }
            };
            CountDownLatch done = new CountDownLatch(1);
            Set<Object> records = new HashSet<>();
            ReconnectSessionTest.Broker broker = new ReconnectSessionTest.Broker();
            ReconnectSession.LinkFactory links = (events, confirmations) -> {
                ReconnectSession.Link l = broker.open(events, confirmations);
                return new ReconnectSession.Link() {
                    private int sent;

                    @Override
                    public void connect(String topic, byte[] will) throws Exception {
                        l.connect(topic, will);
                    }

                    @Override
                    public void subscribe(String filter) throws Exception {
                        l.subscribe(filter);
                    }

                    @Override
                    public void publish(String topic, byte[] payload, int qos) throws Exception {
                        l.publish(topic, payload, qos);
                        if (topic.contains("/DDATA/")) {
                            Files.writeString(dir.resolve("wire"), Base64.getEncoder().encodeToString(payload) + "\n",
                                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
                            halt(a[1].equals("published") && ++sent == at);
                            Map<String, QWireEventCasesTest.P> p = QWireEventCasesTest.decode(payload).get(0).props();
                            records.add(List.of(p.get("sample_stream").value(), p.get("sample_seq").value()));
                            if (a[1].equals("none") && records.size() == at) {
                                done.countDown();
                            }
                        }
                    }

                    @Override
                    public void disconnect() throws Exception {
                        l.disconnect();
                    }

                    @Override
                    public void abandon() {
                        l.abandon();
                    }
                };
            };
            EdgeSession.Birth birth = new EdgeSession.Birth(DEFINITION, UDT, "d");
            try (SampleStore store = SampleStore.open(dir.resolve("store"), "g", "e", "d", 10_000_000, 1_000_000_000L)) {
                ReconnectSession session = new ReconnectSession(links, RegistryWatchTest.watch(() -> birth), source, "g", "e", store,
                        SessionNumbers.inMemory(true),
                        new ReconnectSession.Options(10, 0, "host", 60_000, 100, 300, 20, 80, 60_000, 200));
                Thread stop = new Thread(() -> {
                    try {
                        done.await(20, TimeUnit.SECONDS);
                        Thread.sleep(200);   // long enough to see a message that should not come
                    } catch (InterruptedException e) {
                        // stop at once
                    }
                    session.requestStop();
                });
                stop.setDaemon(true);
                stop.start();
                System.exit(session.run());
            }
        }

        private static void halt(boolean now) {
            if (now) {
                Runtime.getRuntime().halt(9);
            }
        }
    }

    private void process(int exit, String... args) throws Exception {
        List<String> c = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx128m", "-cp", System.getProperty("java.class.path"), Child.class.getName(), dir.toString()));
        c.addAll(List.of(args));
        Path log = dir.resolve("log");
        Process p = new ProcessBuilder(c).redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile())).start();
        assertTrue(p.waitFor(30, TimeUnit.SECONDS), "the process hangs");
        assertEquals(exit, p.exitValue(), () -> {
            try {
                return Files.readString(log);
            } catch (Exception e) {
                return e.toString();
            }
        });
    }

    /** The records of each stream in the order of their numbers, streams in the order of their first message. */
    private List<List<String>> wire(int[] messages) throws Exception {
        Map<String, TreeMap<Long, String>> streams = new LinkedHashMap<>();
        for (String line : Files.readAllLines(dir.resolve("wire"))) {
            messages[0]++;
            List<QWireEventCasesTest.M> ms = QWireEventCasesTest.decode(Base64.getDecoder().decode(line));
            assertEquals("accepted", new QWireEventCasesTest().judge(ms));
            String what = ms.stream().filter(m -> m.name().equals("Intake/Entry") || m.name().equals("ResultId"))
                    .map(m -> String.valueOf(m.value())).findFirst().orElseThrow();
            Map<String, QWireEventCasesTest.P> p = ms.get(0).props();
            String before = streams.computeIfAbsent((String) p.get("sample_stream").value(), x -> new TreeMap<>())
                    .put((Long) p.get("sample_seq").value(), what);
            assertTrue(before == null || before.equals(what), "two records with one number");
        }
        List<List<String>> all = new ArrayList<>();
        for (TreeMap<Long, String> s : streams.values()) {
            assertEquals(s.size() - 1L, s.lastKey(), "a hole");
            all.add(List.copyOf(s.values()));
        }
        return all;
    }

    @Test
    void aResultThatWasNotStoredIsGoneAndTheNextStreamStartsWithOpened() throws Exception {
        process(9, "received", "3", "R1", "R2");
        process(0, "none", "4", "R3");
        assertEquals(List.of(List.of("opened", "R1"), List.of("opened", "R3")), sorted(wire(new int[1])));
    }

    @Test
    void aStoredResultIsSentByTheNextProcess() throws Exception {
        process(9, "stored", "3", "R1", "R2");
        process(0, "none", "5", "R3");
        assertEquals(List.of(List.of("opened", "R1", "R2"), List.of("opened", "R3")), sorted(wire(new int[1])));
    }

    @Test
    void aPublishedResultKeepsItsNumberWhenItIsSentAgain() throws Exception {
        process(9, "published", "3", "R1", "R2");
        process(0, "none", "5", "R3");
        int[] messages = new int[1];
        assertEquals(List.of(List.of("opened", "R1", "R2"), List.of("opened", "R3")), sorted(wire(messages)));
        assertTrue(messages[0] >= 8, messages[0] + " messages: the three of the first process were not sent again");
    }

    @Test
    void endingTwiceBeforeOpenedLeavesNothingBehind() throws Exception {
        process(9, "received", "1", "R1");
        process(9, "received", "1", "R2");
        process(0, "none", "2", "R3");
        assertEquals(List.of(List.of("opened", "R3")), wire(new int[1]));
    }

    private static List<List<String>> sorted(List<List<String>> streams) {
        return streams.stream().sorted(java.util.Comparator.comparing(s -> s.get(1))).toList();
    }
}
