package yggdrasil.muninn;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;

import org.eclipse.paho.client.mqttv3.MqttException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
            assertTrue(taken.get() >= 3, "connections taken: " + taken);
            assertEquals(0, leftAfterAWhile("muninn-edge-" + edge));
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
