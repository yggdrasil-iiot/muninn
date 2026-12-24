package yggdrasil.muninn;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** A set of sample numbers kept as disjoint inclusive ranges; numbers only ever join it. */
final class NumberRanges {

    private final TreeMap<Long, Long> ranges = new TreeMap<>();

    /** Adds {@code from..to}; {@code true} when at least one of them was new. */
    boolean add(long from, long to) {
        if (from > to) {
            throw new IllegalArgumentException("empty range " + from + ".." + to);
        }
        Map.Entry<Long, Long> before = ranges.floorEntry(from);
        if (before != null && before.getValue() >= to) {
            return false;
        }
        long lo = from;
        long hi = to;
        if (before != null && before.getValue() >= from - 1) {
            lo = before.getKey();
        }
        for (Map.Entry<Long, Long> e = ranges.ceilingEntry(lo); e != null && e.getKey() - 1 <= hi;
                e = ranges.ceilingEntry(lo)) {
            hi = Math.max(hi, e.getValue());
            ranges.remove(e.getKey());
        }
        ranges.put(lo, hi);
        return true;
    }

    boolean contains(long n) {
        Map.Entry<Long, Long> e = ranges.floorEntry(n);
        return e != null && e.getValue() >= n;
    }

    boolean isEmpty() {
        return ranges.isEmpty();
    }

    /** Ascending {@code [from, to]} pairs. */
    List<long[]> toList() {
        List<long[]> l = new ArrayList<>();
        ranges.forEach((a, b) -> l.add(new long[] {a, b}));
        return l;
    }

    @Override
    public String toString() {
        StringBuilder s = new StringBuilder();
        ranges.forEach((a, b) -> s.append(s.isEmpty() ? "" : ",").append(a.equals(b) ? "" + a : a + "-" + b));
        return s.toString();
    }
}
