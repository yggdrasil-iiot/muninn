package yggdrasil.muninn;

import java.nio.file.Path;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** The {@code feed --session} flags behind {@code --reconnect}: reading them, and what needs what. */
final class ReconnectFlags {

    static final String USAGE = "[--reconnect [--keepalive <s>] [--detect-margin <duration>] "
            + "[--store <dir> --store-max-bytes N --store-max-age <duration> [--replay-batch N] "
            + "[--confirm [--confirm-retry <duration>]]]]";

    /** One publish may hold up sampling this long before the link counts as dead. */
    static final long PUBLISH_LIMIT_MS = 2_000;

    /**
     * Added to the client's own detection time: a Primary Host that vanishes is announced only when the
     * broker gives up on it, 1.5 times its keepalive, which is 60 s for a default MQTT client.
     */
    private static final long HOST_DETECTION_MS = 90_000;

    private static final Set<String> VALUED = Set.of("--keepalive", "--detect-margin", "--store", "--store-max-bytes",
            "--store-max-age", "--replay-batch", "--confirm-retry");
    private static final Pattern DURATION = Pattern.compile("([1-9][0-9]{0,8})(ms|s|m|h|d)");

    boolean on;
    boolean confirm;
    int keepAliveS = 20;
    long detectMarginMs;
    Path store;
    long storeMaxBytes;
    long storeMaxAgeMs;
    int replayBatch = 20;
    long confirmRetryMs = 30_000;
    /** The first flag that means nothing without {@code --reconnect}, {@code --store} or {@code --confirm}. */
    private String needsReconnect;
    private String needsStore;
    private String needsConfirm;

    static boolean takes(String arg) {
        return "--reconnect".equals(arg) || "--confirm".equals(arg) || VALUED.contains(arg);
    }

    /** Reads the flag at {@code i}; returns the index of the last argument it took. */
    int read(String[] args, int i) {
        String flag = args[i];
        if ("--reconnect".equals(flag)) {
            on = true;
            return i;
        }
        needsReconnect = needsReconnect == null ? flag : needsReconnect;
        if (!Set.of("--keepalive", "--detect-margin", "--store").contains(flag)) {
            needsStore = needsStore == null ? flag : needsStore;
        }
        if ("--confirm".equals(flag)) {
            confirm = true;
            return i;
        }
        if (i + 1 >= args.length) {
            throw new IllegalArgumentException(flag + " needs a value");
        }
        String v = args[i + 1];
        switch (flag) {
            case "--keepalive" -> keepAliveS = (int) positive(flag, v, 65_535);
            case "--detect-margin" -> detectMarginMs = duration(flag, v);
            case "--store" -> store = Path.of(v);
            case "--store-max-bytes" -> storeMaxBytes = positive(flag, v, Long.MAX_VALUE);
            case "--store-max-age" -> storeMaxAgeMs = duration(flag, v);
            case "--replay-batch" -> replayBatch = (int) positive(flag, v, 100_000);
            default -> {
                needsConfirm = flag;
                confirmRetryMs = duration(flag, v);
            }
        }
        return i + 1;
    }

    /** Why these flags cannot run together, or null. */
    String check(long sessionPeriod, boolean hierarchy, String primaryHost) {
        if (!on) {
            return needsReconnect == null ? null : needsReconnect + " needs --reconnect";
        }
        if (sessionPeriod <= 0 || !hierarchy) {
            return "--reconnect needs --session <periodMs> and --hierarchy: sample numbers belong to a device";
        }
        if (store == null) {
            return needsStore == null ? null : needsStore + " needs --store";
        }
        if (primaryHost == null || storeMaxBytes == 0 || storeMaxAgeMs == 0) {
            return "--store needs --primary-host, --store-max-bytes and --store-max-age";
        }
        if (storeMaxBytes < SampleStore.MIN_BYTES) {
            return "--store-max-bytes must be at least " + SampleStore.MIN_BYTES;
        }
        return needsConfirm != null && !confirm ? needsConfirm + " needs --confirm" : null;
    }

    /** Paho notices a silent peer within two keepalive intervals; a third covers its timers. */
    long marginMs() {
        return detectMarginMs > 0 ? detectMarginMs : 3_000L * keepAliveS + HOST_DETECTION_MS;
    }

    private static long positive(String flag, String v, long max) {
        if (!v.matches("[1-9][0-9]{0,17}") || Long.parseLong(v) > max) {
            throw new IllegalArgumentException(flag + " needs a whole number from 1 to " + max + ", not " + v);
        }
        return Long.parseLong(v);
    }

    static long duration(String flag, String v) {
        Matcher m = DURATION.matcher(v);
        if (!m.matches()) {
            throw new IllegalArgumentException(flag + " needs a duration such as 500ms, 30s, 15m, 12h or 7d, not " + v);
        }
        long unit = switch (m.group(2)) {
            case "ms" -> 1L;
            case "s" -> 1_000L;
            case "m" -> 60_000L;
            case "h" -> 3_600_000L;
            default -> 86_400_000L;
        };
        return Long.parseLong(m.group(1)) * unit;
    }
}
