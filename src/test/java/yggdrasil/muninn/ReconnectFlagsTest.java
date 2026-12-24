package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** Which {@code --reconnect} flags run together; a wrong combination must not start. */
class ReconnectFlagsTest {

    private static ReconnectFlags read(String line) {
        ReconnectFlags f = new ReconnectFlags();
        String[] args = line.isEmpty() ? new String[0] : line.split(" ");
        for (int i = 0; i < args.length; i++) {
            assertTrue(ReconnectFlags.takes(args[i]), args[i]);
            i = f.read(args, i);
        }
        return f;
    }

    private static String check(String line) {
        return read(line).check(1000, true, "host");
    }

    @Test
    void whatIsCompleteRuns() {
        assertNull(check(""));
        assertNull(check("--reconnect"));
        assertNull(check("--reconnect --store d --store-max-bytes 100000 --store-max-age 24h"));
        assertNull(check("--reconnect --store d --store-max-bytes 100000 --store-max-age 24h --confirm"));
    }

    @Test
    void whatIsIncompleteIsNamed() {
        assertEquals("--keepalive needs --reconnect", check("--keepalive 5"));
        assertEquals("--confirm needs --store", check("--reconnect --confirm"));
        assertEquals("--confirm-retry needs --confirm",
                check("--reconnect --store d --store-max-bytes 100000 --store-max-age 1h --confirm-retry 5s"));
        assertTrue(check("--reconnect --store d --store-max-age 1h").contains("--store-max-bytes"));
        assertTrue(check("--reconnect --store d --store-max-bytes 9 --store-max-age 1h").contains("at least"));
        ReconnectFlags f = read("--reconnect --store d --store-max-bytes 100000 --store-max-age 24h");
        assertTrue(f.check(1000, true, null).contains("--primary-host"));
        assertTrue(f.check(1000, false, "host").contains("--hierarchy"));
        assertTrue(f.check(0, true, "host").contains("--session"));
    }

    @Test
    void valuesAreCheckedAndTheMarginFollowsTheKeepalive() {
        assertEquals(150_000, read("--reconnect").marginMs());
        assertEquals(105_000, read("--reconnect --keepalive 5").marginMs());
        assertEquals(15_000, read("--reconnect --detect-margin 15s").marginMs());
        for (String bad : new String[] {"--detect-margin 15", "--store-max-bytes -1", "--store-max-age 0h",
                "--replay-batch 0", "--keepalive 70000", "--store"}) {
            assertThrows(IllegalArgumentException.class, () -> read(bad), bad);
        }
    }
}
