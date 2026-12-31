package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The birth number flags on the command line, in a process of its own. The registry does not exist, so a run that gets as
 * far as reading it ends with 1 (refused); a usage error must end with 2 before that, because a verification may already
 * raise the head floor.
 */
class BirthNumberFlagsTest {

    @TempDir
    Path tmp;

    @Test
    void aFlagWithoutASessionIsAUsageErrorBeforeAnythingIsRead() throws Exception {
        for (String flag : List.of("--no-birth-number", "--birth-number")) {
            String out = feed(2, flag);
            assertTrue(out.contains("--no-birth-number and --registry-outage-limit need --session"), out);
        }
    }

    @Test
    void bothFlagsTogetherAreAUsageError() throws Exception {
        String out = feed(2, "--session", "1000", "--birth-number", "--no-birth-number");
        assertTrue(out.contains("--birth-number and --no-birth-number do not go together"), out);
    }

    @Test
    void eachFlagIsTakenWithASession() throws Exception {
        feed(1, "--session", "1000", "--birth-number");
        feed(1, "--session", "1000", "--no-birth-number");
    }

    private String feed(int code, String... flags) throws Exception {
        List<String> c = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-cp",
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                "yggdrasil.muninn.MuninnMain", "feed", tmp.resolve("absent").toString(), "R", "1.0.0", "opc.tcp://127.0.0.1:1",
                "urn:x", "I", "tcp://127.0.0.1:1", "g", "e"));
        c.addAll(List.of(flags));
        Path log = tmp.resolve("out.txt");
        Process p = new ProcessBuilder(c).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        assertTrue(p.waitFor(60, TimeUnit.SECONDS), "still running: " + c);
        String out = java.nio.file.Files.readString(log);
        assertEquals(code, p.exitValue(), out);
        return out;
    }
}
