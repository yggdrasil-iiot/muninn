package yggdrasil.muninn;

/**
 * Which STATE messages of the Primary Host count (SB22). Sparkplug asks that an online is not older than the STATE
 * before it and an offline not older than the online before it. Keeping the highest time of any accepted STATE is
 * stricter: without it, a late offline would lower the bar for an old online. Reconnects do not reset the times.
 */
final class HostTimes {

    private long highest = Long.MIN_VALUE;
    private long online = Long.MIN_VALUE;

    /** Whether to follow {@code s}; a STATE that is not followed changes nothing. */
    boolean accept(EdgeSession.HostState s) {
        if (s.timestamp() < (s.online() ? highest : online)) {
            return false;
        }
        highest = Math.max(highest, s.timestamp());
        if (s.online()) {
            online = s.timestamp();
        }
        return true;
    }
}
