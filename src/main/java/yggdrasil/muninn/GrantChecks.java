package yggdrasil.muninn;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Whether the keys and the policy still allow the inputs in use and those for the next birth (SB8), apart from
 * {@link RegistryWatch}'s verification of what the registry offers now: neither waits for the other, and no result
 * of a verification clears a refusal here. Each question reads anew, on a thread of its own, on every new
 * connection, once a minute and as soon as there is another attestation to ask about. The count of refusals belongs
 * to one attestation.
 *
 * <p>A refusal puts the question in doubt, which holds the birth of a new connection until the question passes, and is
 * asked again; three in a row end the session. A question that cannot be read starts the count anew but stays in
 * doubt. A read that hangs cannot be stopped, so another one takes its place, up to {@link #MAX_READS} per question.
 *
 * <p>Every method is called with the lock of the {@link RegistryWatch} held.
 */
final class GrantChecks {

    /**
     * Reads of one question about one attestation that have not returned. Of the same question about all attestations,
     * replaced ones included, there are at most three times as many; the last third is for what is in use.
     */
    static final int MAX_READS = 3;

    private static final class Check {
        final EdgeSession.Question q;
        /** The session has it; otherwise it was verified for the next birth. */
        boolean used;
        /** Neither of the two any more. */
        boolean gone;
        int reads;
        /** Reads are numbered as they start: the last one, the last one that counts. */
        int started;
        int heard;
        long startedAt;
        /** The last read has been without an answer for too long. */
        boolean late;
        /** The birth of the last new connection waits for this read. */
        int awaited;
        int refused;
        boolean doubt;
        /** When the doubt began. */
        long since;
        /** The last look ended with a pass. */
        boolean passed;
        /** The last look could not read, or there was none yet and that was so for the attestation before. */
        boolean away;
        /** The next look after a refusal is scheduled; nothing else asks before. */
        boolean due;
        int plan;
        /** The limit of reads kept a look from starting, or keeps the next one; it starts when a read returns. */
        boolean full;

        Check(EdgeSession.Question q, boolean used) {
            this.q = q;
            this.used = used;
        }
    }

    private final RegistryWatch watch;
    private final RegistryWatch.Options o;
    private final Map<String, Check> checks = new HashMap<>();
    /** Reads that have not returned, by the name of the question. */
    private final Map<String, Integer> open = new HashMap<>();
    private final ExecutorService readers = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "registry-ask");
        t.setDaemon(true);
        return t;
    });

    GrantChecks(RegistryWatch watch, RegistryWatch.Options o, List<EdgeSession.Question> first) {
        this.watch = watch;
        this.o = o;
        for (EdgeSession.Question q : first) {
            checks.put(key(q), new Check(q, true));
        }
    }

    /**
     * What the session has and what its next birth takes. An attestation that is in both is asked about once. One that
     * is in neither any more is not asked about again. Its doubt passes on to what the next birth takes, until that
     * passes, and the time that it could not be read goes on, until that can be read.
     */
    void adopt(List<EdgeSession.Question> used, List<EdgeSession.Question> next) {
        List<Check> gone = new ArrayList<>();
        for (Check c : checks.values()) {
            c.used = has(used, c.q);
            if (!c.used && !has(next, c.q)) {
                gone.add(c);
            } else if (c.full) {
                ask(c);   // what is in use may read where the others may not
            }
        }
        for (Check c : gone) {
            c.gone = true;
            checks.remove(key(c.q));
            watch.forget(key(c.q));
        }
        for (EdgeSession.Question q : used) {
            add(q, true);
        }
        for (EdgeSession.Question q : next) {
            add(q, false);
        }
        for (Check c : gone) {
            for (Check other : checks.values()) {
                if (other.q.name().equals(c.q.name()) && has(next, other.q)) {
                    other.away |= c.away && other.heard == 0;
                    if (c.doubt && !other.passed) {
                        inherit(other, c.since);
                    }
                }
            }
            tellReadable(c.q.name());
        }
    }

    /** Like a refusal of its own: only a read that began after it ends the doubt. */
    private void inherit(Check c, long since) {
        doubt(c, since);
        if (c.started > 0 && c.startedAt - since > 0) {
            c.heard = Math.max(c.heard, c.started - 1);
        } else {
            c.heard = c.started;
            ask(c);
        }
    }

    private static void doubt(Check c, long since) {
        c.since = c.doubt ? c.since : since;
        c.doubt = true;
    }

    private void add(EdgeSession.Question q, boolean used) {
        if (checks.containsKey(key(q))) {
            return;
        }
        Check c = new Check(q, used);
        checks.put(key(q), c);
        ask(c);
        c.awaited = 1;
    }

    private static boolean has(List<EdgeSession.Question> in, EdgeSession.Question q) {
        return in.stream().anyMatch(other -> key(other).equals(key(q)));
    }

    private static String key(EdgeSession.Question q) {
        return q.name() + " " + q.id();
    }

    void regular() {
        checks.values().forEach(this::ask);
    }

    void connected() {
        for (Check c : checks.values()) {
            ask(c);
            c.awaited = c.started;
        }
    }

    boolean doubt() {
        return checks.values().stream().anyMatch(c -> c.doubt);
    }

    /** Whether every question has its answer for the last new connection, or is known to give none. */
    boolean answered() {
        return checks.values().stream().allMatch(c -> c.heard >= c.awaited || c.late);
    }

    void close() {
        readers.shutdownNow();
    }

    private void ask(Check c) {
        if (watch.over() || c.gone || c.due) {
            return;
        }
        boolean waiting = c.started > c.heard;
        if (waiting && !c.full) {   // one minute after the first read, two more after the second; the timer is not exact
            long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - c.startedAt);
            if (ms < o.everyMs() * c.reads - o.everyMs() / 2) {
                return;
            }
        }
        if (!mayRead(c)) {
            full(c);
            return;
        }
        int read = ++c.started;
        c.reads++;
        open.merge(c.q.name(), 1, Integer::sum);
        c.startedAt = System.nanoTime();
        c.late = false;
        c.full = false;
        readers.execute(() -> read(c, read));
        watch.schedule(() -> {
            synchronized (watch) {
                if (!watch.over() && !c.gone && c.started == read && c.heard < read) {
                    if (!mayRead(c)) {
                        full(c);
                    } else {
                        c.late = true;
                        unreadable(c, "no answer within " + o.answerMs() + " ms");
                    }
                }
            }
            watch.tell();
        }, o.answerMs());
    }

    private boolean mayRead(Check c) {
        return c.reads < MAX_READS && open.getOrDefault(c.q.name(), 0) < (c.used ? 3 : 2) * MAX_READS;
    }

    private void read(Check c, int read) {
        Throwable failure = null;
        try {
            c.q.ask().of(new RegistryReads());
        } catch (Throwable t) {
            failure = t;
        }
        synchronized (watch) {
            c.reads--;
            open.merge(c.q.name(), -1, Integer::sum);
            answer(c, read, failure);
            for (Check other : checks.values()) {
                if (other.full && other.q.name().equals(c.q.name())) {
                    ask(other);
                }
            }
        }
        watch.tell();
    }

    private void answer(Check c, int read, Throwable failure) {
        if (watch.over() || c.gone || read <= c.heard) {   // nothing depends on it, or older than what counts already
            return;
        }
        if (failure == null) {
            c.heard = read;
            c.refused = 0;
            c.doubt = false;
            if (read == c.started) {   // else a later one has no answer, so it cannot be read now
                c.passed = true;
                canRead(c);
            }
        } else if (failure instanceof RegistryUnreadableException || failure instanceof Error) {
            c.heard = read;
            c.refused = 0;
            unreadable(c, String.valueOf(failure.getMessage()));
        } else {
            if (read == c.started) {   // refused by what the file says, so it can be read
                canRead(c);
            }
            c.heard = c.started;   // a read under way neither confirms this nor clears it
            doubt(c, System.nanoTime());
            c.passed = false;
            refused(c, failure instanceof ProvenanceException ? failure.getMessage() : failure.toString());
        }
    }

    /** No further read may start until one returns. */
    private void full(Check c) {
        c.full = true;
        c.late = true;
        cannotRead(c, open.get(c.q.name()) + " reads have not returned, so the " + c.q.name() + " of "
                + inputs(c) + " cannot be checked");
    }

    private void unreadable(Check c, String why) {
        cannotRead(c, "cannot check the " + c.q.name() + " of " + inputs(c) + ", going on with them: "
                + why);
    }

    private void cannotRead(Check c, String text) {
        c.passed = false;
        c.away = true;
        watch.cannotRead(c.q.name(), key(c.q), text);
    }

    private void canRead(Check c) {
        c.away = false;
        watch.forget(key(c.q));
        tellReadable(c.q.name());
    }

    private void tellReadable(String name) {
        if (checks.values().stream().noneMatch(c -> c.away && c.q.name().equals(name))) {
            watch.canRead(name);
        }
    }

    private static String inputs(Check c) {
        return c.used ? "the inputs in use" : "the inputs for the next birth";
    }

    private void refused(Check c, String why) {
        if (++c.refused >= o.mismatches()) {
            watch.end(why);
            return;
        }
        RegistryWatch.log("ALARM: " + inputs(c) + " are refused (" + c.refused + " of " + o.mismatches()
                + " before the session ends): " + why);
        c.due = true;
        int plan = ++c.plan;
        watch.schedule(() -> {
            synchronized (watch) {
                if (c.plan == plan) {
                    c.due = false;
                    ask(c);
                }
            }
        }, o.recheckMs());
    }
}
