package yggdrasil.muninn;

import java.util.ArrayDeque;

/**
 * What the intake received, in order, until it is stored. Results are dropped when {@code capacity} items wait; one
 * {@code store-failed} then stands where they would have stood (E15). A new subscription and a loss signal are never
 * dropped. The head stays until it is removed, so an item that could not be stored is tried again.
 */
final class JoiningQueue {

    sealed interface Item {
    }

    /** A new subscription. {@code stored} runs once its record is on disk. */
    record Opened(Runnable stored) implements Item {
    }

    record Lost(String reason) implements Item {
    }

    /** A received event. {@code read} decodes it; it is called on the session thread, not in the OPC UA callback. */
    record Arrival(java.util.function.Supplier<JoiningDecoder.Event> read) implements Item {
    }

    static final String STORE_FAILED = "store-failed";

    private final ArrayDeque<Item> items = new ArrayDeque<>();
    private final int capacity;
    private Item dropMark;

    JoiningQueue(int capacity) {
        this.capacity = capacity;
    }

    synchronized void add(Item item) {
        if (item instanceof Arrival && items.size() >= capacity) {
            if (dropMark == null || items.peekLast() != dropMark) {
                dropMark = new Lost(STORE_FAILED);
                items.add(dropMark);
            }
            return;
        }
        items.add(item);
    }

    synchronized Item peek() {
        return items.peek();
    }

    synchronized void remove() {
        items.remove();
    }

    synchronized int size() {
        return items.size();
    }
}
