package yggdrasil.muninn;

import java.util.HashSet;
import java.util.Set;
import java.util.function.LongSupplier;

/**
 * The payload times of the NBIRTHs of one connection. No two are the same (SB1): consumers tell births that share a
 * {@code bdSeq} apart by this time. It is always the time of sending, so a birth waits for the clock instead of
 * getting a time of its own.
 */
final class BirthClock {

    private final LongSupplier clock;
    private final Set<Long> used = new HashSet<>();

    BirthClock(LongSupplier clock) {
        this.clock = clock;
    }

    void connected() {
        used.clear();
    }

    long next() throws InterruptedException {
        long t;
        while (!used.add(t = clock.getAsLong())) {
            Thread.sleep(1);
        }
        return t;
    }
}
