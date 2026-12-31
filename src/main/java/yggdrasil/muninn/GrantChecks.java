package yggdrasil.muninn;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Whether the keys and the policy still allow the inputs in use (SB8), apart from {@link RegistryWatch}'s
 * verification of what the registry offers now: neither waits for the other, and no result of a verification clears
 * a refusal here. Each question reads anew, on a thread of its own, on every new connection, once a minute and as
 * soon as its attestation is replaced.
 *
 * <p>A refusal puts the question in doubt, which holds the birth of a new connection until the question passes, and is
 * asked again; three in a row end the session. A question that cannot be read starts the count anew but stays in
 * doubt. A read that hangs cannot be stopped, so another one takes its place, up to {@link #MAX_READS} per question.
 *
 * <p>Every method is called with the lock of the {@link RegistryWatch} held.
 */
final class GrantChecks {

    /** Reads of one question that have not returned, those about replaced attestations included. */
    static final int MAX_READS = 3;

    private static final class Check {
        final String name;
        /** Null once the inputs in use have no such attestation. */
        EdgeSession.Question q;
        int reads;
        /** Reads are numbered as they start: the last one, the first one about {@link #q}, the last one that counts. */
        int started;
        int first = 1;
        int heard;
        long startedAt;
        /** The last read has been without an answer for too long. */
        boolean late;
        /** The birth of the last new connection waits for this read. */
        int awaited;
        int refused;
        boolean doubt;
        /** The next look after a refusal is scheduled; nothing else asks before. */
        boolean due;
        int plan;
        /** The limit of reads kept a look from starting, or keeps the next one; it starts when a read returns. */
        boolean full;

        Check(String name) {
            this.name = name;
        }
    }

    private final RegistryWatch watch;
    private final RegistryWatch.Options o;
    private final Map<String, Check> checks = new HashMap<>();
    private final ExecutorService readers = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "registry-ask");
        t.setDaemon(true);
        return t;
    });

    GrantChecks(RegistryWatch watch, RegistryWatch.Options o, List<EdgeSession.Question> first) {
        this.watch = watch;
        this.o = o;
        for (EdgeSession.Question q : first) {
            Check c = new Check(q.name());
            c.q = q;
            checks.put(q.name(), c);
        }
    }

    /** The session has other inputs. Only questions about another attestation start anew; doubt passes on to them. */
    void adopt(List<EdgeSession.Question> now) {
        for (Check c : checks.values()) {
            if (now.stream().noneMatch(q -> q.name().equals(c.name))) {
                replace(c, null);
                c.doubt = false;
                watch.canRead(c.name);
            }
        }
        for (EdgeSession.Question q : now) {
            Check c = checks.computeIfAbsent(q.name(), Check::new);
            if (c.q == null || !c.q.id().equals(q.id())) {
                replace(c, q);
                ask(c);
                c.awaited = c.first;
            }
        }
    }

    private static void replace(Check c, EdgeSession.Question q) {
        c.q = q;
        c.first = c.started + 1;
        c.refused = 0;
        c.due = false;
        c.full = false;
        c.plan++;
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
        return checks.values().stream().allMatch(c -> c.q == null || c.heard >= c.awaited || c.late);
    }

    void close() {
        readers.shutdownNow();
    }

    private void ask(Check c) {
        if (watch.over() || c.q == null || c.due) {
            return;
        }
        boolean waiting = c.started >= c.first && c.started > c.heard;
        if (waiting && !c.full) {   // one minute after the first read, two more after the second; the timer is not exact
            long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - c.startedAt);
            if (ms < o.everyMs() * c.reads - o.everyMs() / 2) {
                return;
            }
        }
        if (c.reads >= MAX_READS) {
            full(c);
            return;
        }
        EdgeSession.Question q = c.q;
        int read = ++c.started;
        c.reads++;
        c.startedAt = System.nanoTime();
        c.late = false;
        c.full = false;
        readers.execute(() -> read(c, q, read));
        watch.schedule(() -> {
            synchronized (watch) {
                if (!watch.over() && c.started == read && c.heard < read && c.first <= read) {
                    if (c.reads >= MAX_READS) {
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

    private void read(Check c, EdgeSession.Question q, int read) {
        Throwable failure = null;
        try {
            q.ask().of(new RegistryReads());
        } catch (Throwable t) {
            failure = t;
        }
        synchronized (watch) {
            c.reads--;
            answer(c, read, failure);
            if (c.full) {
                ask(c);
            }
        }
        watch.tell();
    }

    private void answer(Check c, int read, Throwable failure) {
        if (watch.over() || c.q == null) {
            return;
        }
        if (read < c.first || read <= c.heard) {   // about another attestation, or older than what counts already
            return;
        }
        if (failure == null) {
            c.heard = read;
            c.refused = 0;
            c.doubt = false;
            if (read == c.started) {   // else a later one has no answer, so it cannot be read now
                watch.canRead(c.name);
            }
        } else if (failure instanceof RegistryUnreadableException || failure instanceof Error) {
            c.heard = read;
            c.refused = 0;
            unreadable(c, String.valueOf(failure.getMessage()));
        } else {
            if (read == c.started) {   // refused by what the file says, so it can be read
                watch.canRead(c.name);
            }
            c.heard = c.started;   // a read under way neither confirms this nor clears it
            c.doubt = true;
            refused(c, failure instanceof ProvenanceException ? failure.getMessage() : failure.toString());
        }
    }

    /** No further read may start until one returns. */
    private void full(Check c) {
        c.full = true;
        c.late = true;
        watch.cannotRead(c.name, c.reads + " reads have not returned, so the " + c.name
                + " of the inputs in use cannot be checked");
    }

    private void unreadable(Check c, String why) {
        watch.cannotRead(c.name, "cannot check the " + c.name + " of the inputs in use, going on with them: " + why);
    }

    private void refused(Check c, String why) {
        if (++c.refused >= o.mismatches()) {
            watch.end(why);
            return;
        }
        RegistryWatch.log("ALARM: the inputs in use are refused (" + c.refused + " of " + o.mismatches()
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
