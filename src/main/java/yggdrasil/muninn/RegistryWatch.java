package yggdrasil.muninn;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Verifies the governed inputs while a session runs (SB8): on every new connection and once a minute, on a thread
 * of its own, so a registry that does not answer never holds up the session. The session takes {@link #latest} when
 * a birth begins and ends when {@link #ended} says why.
 *
 * <ul>
 *   <li>Verified: the last verified inputs from now on, used from the next birth.</li>
 *   <li>Cannot read (also: no answer in time): an alarm; the last verified inputs stay in use, for as long as the
 *       operator allows.</li>
 *   <li>Does not match: an alarm and two more checks. A registry being written looks the same for a moment, so only
 *       three mismatches in a row end the session. The birth of a new connection waits for that.</li>
 *   <li>The head attestation expired: an alarm, and the session goes on (the owner's decision, 2027-01-01).</li>
 * </ul>
 * All of this is about what the registry offers now. {@link GrantChecks} looks after what the session has.
 */
final class RegistryWatch implements AutoCloseable {

    /**
     * @param everyMs       between two regular verifications
     * @param answerMs      a verification without an answer for this long counts as "cannot read"
     * @param recheckMs     from one mismatch to the next check
     * @param mismatches    this many in a row end the session
     * @param unreadableMs  how long the registry may stay unreadable; 0 without a limit
     */
    record Options(long everyMs, long answerMs, long recheckMs, int mismatches, long unreadableMs) {

        static Options of(long unreadableMs) {
            return new Options(60_000, 5_000, 5_000, 3, unreadableMs);
        }
    }

    private static final String REGISTRY = "registry";
    private static final long REPEAT_ALARM_NS = TimeUnit.HOURS.toNanos(1);
    private static final int[] EXPIRY_ALARM_DAYS = {1, 7, 30};

    private record Alarm(String text, long at) {
    }

    private final EdgeSession.Verifier verifier;
    private final Options o;
    private final ExecutorService worker = Executors.newSingleThreadExecutor(r -> daemon(r, "registry-verify"));
    private final ScheduledExecutorService timer =
            Executors.newSingleThreadScheduledExecutor(r -> daemon(r, "registry-timer"));
    /** Replaced only by tests, before {@link #start}. */
    volatile Supplier<Instant> now = Instant::now;
    private Runnable news = () -> { };

    // Everything below is guarded by this.
    private EdgeSession.Birth latest;
    /** What the session has: its last birth, or what it started with. */
    private EdgeSession.Birth used;
    private String ended;
    private boolean closed;
    private boolean running;
    private boolean late;
    private int attempt;
    private int mismatched;
    /** Since a mismatch, until a verification finds none; a registry that cannot be read then says nothing. */
    private boolean doubt;
    /** About the last new connection: whether its verification has a result or is late, and whether its time is over. */
    private boolean answered = true;
    private boolean waited = true;
    private int connection;
    /** Counts the times the registry became unreadable; negative while it is readable. */
    private int outage = -1;
    private final Map<String, Alarm> alarms = new HashMap<>();
    private final Set<String> away = new HashSet<>();
    private final GrantChecks grants;

    /** @param first the verification that let the process start */
    RegistryWatch(EdgeSession.Verifier verifier, EdgeSession.Birth first, Options options) {
        this.verifier = verifier;
        this.latest = Objects.requireNonNull(first);
        this.used = first;
        this.o = options;
        this.grants = new GrantChecks(this, options, first.questions());
    }

    private static Thread daemon(Runnable r, String name) {
        Thread t = new Thread(r, name);
        t.setDaemon(true);
        return t;
    }

    /** @param news called from another thread whenever {@link #ready} or {@link #ended} may have changed */
    synchronized void start(Runnable news) {
        this.news = news;
        checkExpiry();
        timer.scheduleAtFixedRate(() -> {
            try {
                regular();
            } catch (RuntimeException e) {   // an exception would end the schedule without a word
                log("ALARM: the regular check of the registry failed: " + e);
            }
        }, o.everyMs(), o.everyMs(), TimeUnit.MILLISECONDS);
    }

    private synchronized void regular() {
        checkExpiry();
        if (running && late) {
            overdue();
        } else if (mismatched == 0) {   // else the next check is already due sooner
            verify();
        }
        grants.regular();
    }

    synchronized EdgeSession.Birth latest() {
        return latest;
    }

    /** For the birth that begins now: what it takes is in use from here on, and what was before is not any more. */
    synchronized EdgeSession.Birth useLatest() {
        if (used != latest) {
            boolean others = !attestations(used).equals(attestations(latest));
            used = latest;
            if (others) {
                log("this birth goes over to the attestations verified last: " + ids(used));
            }
            grants.adopt(used.questions(), latest.questions());
            checkExpiry();
        }
        return used;
    }

    /** The same once {@link #ready}, else null. */
    synchronized EdgeSession.Birth useReady() {
        return ready() == null ? null : useLatest();
    }

    private static String ids(EdgeSession.Birth b) {
        return String.join(", ", b.questions().stream()
                .map(q -> q.name() + " " + q.id().substring(0, Math.min(12, q.id().length()))).toList());
    }

    private static Set<String> attestations(EdgeSession.Birth b) {
        Set<String> ids = new HashSet<>();
        b.questions().forEach(q -> ids.add(q.id()));
        return ids;
    }

    /** Why the session has to end, or null. */
    synchronized String ended() {
        return ended;
    }

    /** A new MQTT connection: ask everything anew; its birth waits for the answers until {@link #ready}. */
    synchronized void connected() {
        int id = ++connection;
        waited = false;
        answered = running && late;
        if (!answered && mismatched == 0) {   // else the next check is due within seconds, and decides
            verify();
        }
        grants.connected();
        schedule(() -> {
            synchronized (this) {
                waited |= connection == id;
            }
            tell();
        }, o.answerMs());
    }

    /**
     * The inputs for the birth of the last new connection, or null while it may not begin: without an answer it
     * waits for a limited time, and with something in doubt until that is over.
     */
    synchronized EdgeSession.Birth ready() {
        return ended == null && trusted() && (waited || answered && grants.answered())
                ? latest : null;
    }

    /** Nothing is in doubt; the tests ask as well. */
    synchronized boolean trusted() {
        return !doubt && !grants.doubt();
    }

    boolean over() {
        return closed || ended != null;
    }

    @Override
    public synchronized void close() {
        closed = true;
        timer.shutdownNow();
        worker.shutdownNow();
        grants.close();
    }

    /** At most one at a time: one that hangs is not joined by others. */
    private void verify() {
        if (running || closed || ended != null) {
            return;
        }
        running = true;
        late = false;
        int id = ++attempt;
        try {
            worker.execute(() -> {
                EdgeSession.Birth b = null;
                Throwable failure = null;
                try {
                    b = verifier.verify();
                } catch (Throwable t) {
                    failure = t;
                }
                finished(b, failure);
            });
            timer.schedule(() -> overdue(id), o.answerMs(), TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException closed) {
            running = false;
        }
    }

    private void overdue(int id) {
        synchronized (this) {
            if (closed || !running || attempt != id) {
                return;
            }
            late = true;
            overdue();
            answered = true;
        }
        tell();
    }

    /** Not the result yet: what this verification says later still counts, and until then no mismatch is forgotten. */
    private void overdue() {
        unreadable("no answer within " + o.answerMs() + " ms");
    }

    private void finished(EdgeSession.Birth b, Throwable failure) {
        synchronized (this) {
            running = false;
            if (closed) {
                return;
            }
            if (failure == null && !Objects.equals(b.device(), latest.device())) {
                // The numbers, the store and the confirmations belong to one device; a new start names the new one.
                failure = new ProvenanceException("the hierarchy moved this instance from device " + latest.device()
                        + " to " + b.device());
            }
            if (failure == null) {
                verified(b);
            } else if (failure instanceof HeadProofExpiredException) {
                mismatched = 0;
                doubt = false;
                canRead(REGISTRY);   // everything was read to find this
                expired(failure.getMessage());
            } else if (failure instanceof RegistryUnreadableException || failure instanceof Error) {
                mismatched = 0;
                unreadable(String.valueOf(failure.getMessage()));
            } else {
                mismatch(failure instanceof ProvenanceException ? failure.getMessage() : failure.toString());
            }
            answered = true;
        }
        tell();
    }

    /** Outside the lock. */
    void tell() {
        Runnable r;
        synchronized (this) {
            r = closed ? () -> { } : news;
        }
        r.run();
    }

    /** The time that {@code unreadableMs} limits ends when nothing is unreadable any more. */
    boolean canRead(String what) {
        if (away.remove(what) && away.isEmpty()) {
            outage = -outage;
        }
        return forget(what);
    }

    /** Whether there was such an alarm. */
    boolean forget(String alarm) {
        return alarms.remove(alarm) != null;
    }

    private void verified(EdgeSession.Birth b) {
        if (canRead(REGISTRY) | alarms.remove("proof") != null | mismatched > 0) {
            log("registry verified again");
        }
        mismatched = 0;
        doubt = false;
        String before = Sha256.hex(latest.definitionBytes());
        String after = Sha256.hex(b.definitionBytes());
        if (!before.equals(after)) {
            log("ALARM: the governed definition changed under the same version, from " + before.substring(0, 12) + " to "
                    + after.substring(0, 12) + "; used from the next birth");
        }
        if (!attestations(latest).equals(attestations(b)) && !attestations(used).equals(attestations(b))) {
            log("other attestations verified, used from the next birth; until then a key or grant removed from those in"
                    + " use ends the session: " + ids(b));
        }
        latest = b;
        grants.adopt(used.questions(), b.questions());
        checkExpiry();
    }

    private void unreadable(String why) {
        cannotRead(REGISTRY, REGISTRY, "registry cannot be read, going on with the last verified definition: " + why);
    }

    void cannotRead(String what, String alarm, String text) {
        alarm(alarm, text);
        if (away.add(what) && away.size() == 1) {
            outage = 1 - outage;
            int id = outage;
            if (o.unreadableMs() > 0) {
                schedule(() -> {
                    synchronized (this) {
                        if (outage == id && !closed) {
                            end("the registry could not be read for " + o.unreadableMs() + " ms");
                        }
                    }
                    tell();
                }, o.unreadableMs());
            }
        }
    }

    private void mismatch(String why) {
        mismatched++;
        doubt = true;
        if (mismatched >= o.mismatches()) {
            end(why);
            return;
        }
        log("ALARM: the registry does not match (" + mismatched + " of " + o.mismatches()
                + " before the session ends): " + why);
        schedule(() -> {
            synchronized (this) {
                verify();
            }
        }, o.recheckMs());
    }

    /** The time of the attestation in use is known, so an unreadable registry does not hide that it is over. */
    private void checkExpiry() {
        MappingAttestation.Head inUse = used.head();
        if (inUse != null && !inUse.equals(latest.head()) && !now.get().isBefore(inUse.expires())) {
            alarm("used", "the head attestation in use expired at " + inUse.expires()
                    + "; the one verified since is used from the next birth, which a Rebirth request brings");
        } else {
            alarms.remove("used");
        }
        MappingAttestation.Head head = latest.head();
        if (head == null) {
            return;
        }
        Duration left = Duration.between(now.get(), head.expires());
        if (left.isZero() || left.isNegative()) {
            expired("head attestation refused: expired at " + head.expires());
            return;
        }
        for (int days : EXPIRY_ALARM_DAYS) {
            if (left.compareTo(Duration.ofDays(days)) <= 0) {
                alarm("expiry", "the head attestation expires within " + days + (days == 1 ? " day" : " days") + ", at "
                        + head.expires() + "; renew it with Bifrost's 'mapping sign-head'");
                return;
            }
        }
        alarms.remove("expiry");
    }

    private void expired(String why) {
        alarm("proof", why + "; going on with the last verified definition, but a restart would be refused");
    }

    void end(String why) {
        ended = ended == null ? why : ended;
    }

    /** Once when it changes, then every hour while it lasts. */
    private void alarm(String kind, String text) {
        Alarm a = alarms.get(kind);
        long t = System.nanoTime();
        if (a == null || !a.text().equals(text) || t - a.at() >= REPEAT_ALARM_NS) {
            alarms.put(kind, new Alarm(text, t));
            log("ALARM: " + text);
        }
    }

    void schedule(Runnable r, long ms) {
        try {
            timer.schedule(r, ms, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException closed) {
            // The session is over.
        }
    }

    static void log(String m) {
        System.out.println("[MUNINN] " + m);
    }
}
