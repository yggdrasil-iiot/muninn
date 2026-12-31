package yggdrasil.muninn;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;

import org.eclipse.paho.client.mqttv3.MqttException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class BrokerHangUpTest {

    @Test
    void aBrokerThatHangsUpLeavesNoThreadBehind() throws Exception {
        AtomicInteger taken = new AtomicInteger();
        String edge = "hang-up-" + System.nanoTime();
        try (ServerSocket server = hangsUp(taken)) {
            PahoTransport transport = new PahoTransport("tcp://127.0.0.1:" + server.getLocalPort(), edge,
                    new LinkedBlockingQueue<>());
            for (int i = 0; i < 3; i++) {
                assertThrows(MqttException.class, () -> transport.connect("t/will", new byte[0]));
                transport.abandon();
            }
            assertEquals(3, taken.get(), "one CONNECT for each bdSeq, no second try with MQTT 3.1");
            assertEquals(0, leftAfterAWhile("muninn-edge-" + edge));
        }
    }

    /** Only an attempt that opened no connection says so; a broker that took one may have got the CONNECT. */
    @Test
    void aBrokerThatIsNotThereGetsNoConnect() throws Exception {
        int free;
        try (ServerSocket s = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            free = s.getLocalPort();
        }
        for (String broker : new String[] {"tcp://127.0.0.1:" + free, "tcp://no-such-host.invalid:1883"}) {
            PahoTransport t = new PahoTransport(broker, "gone", new LinkedBlockingQueue<>());
            assertThrows(EdgeSession.NotSent.class, () -> t.connect("t/will", new byte[0]), broker);
            t.abandon();
        }
    }

    /** An answer that breaks off inside is an answer: the broker has the CONNECT, so its bdSeq is used. */
    @Test
    void aBrokenAnswerIsNoConnectThatNeverLeft() throws Exception {
        for (byte[] answer : new byte[][] {{0x20, 1, 0}, {0x20, 0}, {0x20, 2, 0}, {0x30, 1, 0}, {(byte) 0xf0, 0}}) {
            try (ServerSocket server = new ServerSocket(0, 10, InetAddress.getLoopbackAddress())) {
                AtomicInteger first = new AtomicInteger();
                Thread t = new Thread(() -> {
                    try (java.net.Socket s = server.accept()) {
                        first.set(s.getInputStream().read());
                        s.getOutputStream().write(answer);
                        s.shutdownOutput();
                        s.getInputStream().readAllBytes();
                    } catch (Exception over) {
                        // the client went away
                    }
                });
                t.setDaemon(true);
                t.start();
                PahoTransport c = new PahoTransport("tcp://127.0.0.1:" + server.getLocalPort(), "broken", new LinkedBlockingQueue<>());
                assertThrows(MqttException.class, () -> c.connect("t/will", new byte[0]), java.util.Arrays.toString(answer));
                assertEquals(0x10, first.get(), "a CONNECT");
                c.abandon();
            }
        }
    }

    /** The handshake comes before the CONNECT, so a broker that fails it got none. */
    @Test
    void aTlsHandshakeThatFailsSendsNoConnect() throws Exception {
        for (boolean answers : new boolean[] {true, false}) {
            try (ServerSocket server = new ServerSocket(0, 10, InetAddress.getLoopbackAddress())) {
                Thread t = new Thread(() -> {
                    try (java.net.Socket s = server.accept()) {
                        if (answers) {
                            s.getOutputStream().write("this is no TLS".getBytes());
                            s.getInputStream().readNBytes(100);
                        }
                    } catch (Exception over) {
                        // the client went away
                    }
                });
                t.setDaemon(true);
                t.start();
                PahoTransport c = new PahoTransport("ssl://127.0.0.1:" + server.getLocalPort(), "tls", new LinkedBlockingQueue<>());
                assertThrows(EdgeSession.NotSent.class, () -> c.connect("t/will", new byte[0]), "answers " + answers);
                c.abandon();
            }
        }
    }

    /** A broker's proxy while the broker restarts: it takes the connection and closes it. */
    private static ServerSocket hangsUp(AtomicInteger taken) throws Exception {
        ServerSocket server = new ServerSocket(0, 10, InetAddress.getLoopbackAddress());
        Thread t = new Thread(() -> {
            try {
                while (true) {
                    server.accept().close();
                    taken.incrementAndGet();
                }
            } catch (Exception closed) {
                // the test is over
            }
        });
        t.setDaemon(true);
        t.start();
        return server;
    }

    private static long connectThreads(String clientId) {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.getName().startsWith("MQTT Con: " + clientId)).count();
    }

    /** Paho's own connect threads end a moment after the connect fails; one that is stuck never does. */
    private static long leftAfterAWhile(String clientId) throws Exception {
        for (int i = 0; i < 50 && connectThreads(clientId) > 0; i++) {
            Thread.sleep(100);
        }
        return connectThreads(clientId);
    }
}
