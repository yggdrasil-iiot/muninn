package yggdrasil.muninn;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

import org.eclipse.milo.opcua.sdk.client.OpcUaClient;
import org.eclipse.milo.opcua.sdk.client.subscriptions.EventFilterBuilder;
import org.eclipse.milo.opcua.sdk.client.subscriptions.OpcUaMonitoredItem;
import org.eclipse.milo.opcua.sdk.client.subscriptions.OpcUaSubscription;
import org.eclipse.milo.opcua.stack.core.NamespaceTable;
import org.eclipse.milo.opcua.stack.core.NodeIds;
import org.eclipse.milo.opcua.stack.core.encoding.EncodingContext;
import org.eclipse.milo.opcua.stack.core.types.builtin.DateTime;
import org.eclipse.milo.opcua.stack.core.types.builtin.ExtensionObject;
import org.eclipse.milo.opcua.stack.core.types.builtin.NodeId;
import org.eclipse.milo.opcua.stack.core.types.builtin.QualifiedName;
import org.eclipse.milo.opcua.stack.core.types.builtin.StatusCode;
import org.eclipse.milo.opcua.stack.core.types.builtin.Variant;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.UShort;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.Unsigned;
import org.eclipse.milo.opcua.stack.core.types.enumerated.BrowseDirection;
import org.eclipse.milo.opcua.stack.core.types.enumerated.FilterOperator;
import org.eclipse.milo.opcua.stack.core.types.enumerated.TimestampsToReturn;
import org.eclipse.milo.opcua.stack.core.types.structured.BrowseDescription;
import org.eclipse.milo.opcua.stack.core.types.structured.ContentFilter;
import org.eclipse.milo.opcua.stack.core.types.structured.ContentFilterElement;
import org.eclipse.milo.opcua.stack.core.types.structured.LiteralOperand;
import org.eclipse.milo.opcua.stack.core.types.structured.ReferenceDescription;

/**
 * Subscribes to the result events of a joining server and puts them, with every loss signal, on a {@link JoiningQueue}
 * (Q-wire event v2, E11 to E17). It browses, reads and subscribes; it calls no method and writes nothing (design
 * 2026-12-25, D1).
 *
 * <p>Each subscription is a {@link Generation}. One that ended is replaced once; what it still delivers afterwards is
 * kept (E16), its later loss signals are not (E15). The client re-establishes a lost connection by itself.
 */
final class JoiningIntake implements AutoCloseable {

    static final long KEEP_ALIVE_MS = 1_000;
    /** A server was seen that drops events from a queue of one without an overflow event; from two on it sent one. */
    static final long MIN_QUEUE = 2;
    private static final double PUBLISHING_MS = 100;
    private static final long RETRY_MS = 1_000;
    private static final long CHECK_LIMIT_S = 5;

    /** Numeric ids of the model files: ResultReadyEventType and ResultDataType in {@link JoiningSurvey#RESULT}. */
    private static final int BASE_EVENT = 1002;
    private static final int RESULT_TYPE = 3008;
    /** JoiningSystemResultReadyEventType and RequestedResultEventType in {@link JoiningSurvey#IJT}. */
    private static final int RESULT_READY = 1007;
    private static final int REQUESTED = 1035;

    private static final class Generation {
        /** What arrived before {@code opened} was queued; null from then on (E12). */
        List<JoiningQueue.Item> early = new ArrayList<>();
        boolean ended;
        OpcUaSubscription subscription;
        volatile long heardAt = System.nanoTime();
    }

    private final OpcUaClient client;
    private final JoiningConfig config;
    private final JoiningQueue queue;
    private final ScheduledExecutorService renewals = Executors.newSingleThreadScheduledExecutor(daemon("joining-renew"));
    private final ScheduledExecutorService watch = Executors.newSingleThreadScheduledExecutor(daemon("joining-watch"));
    /** Guarded by this: the subscription in use, and whether the intake is being closed. */
    private Generation current;
    private boolean closed;

    /** Starts the intake; fails when the first subscription cannot be made (E11). */
    JoiningIntake(OpcUaClient client, JoiningConfig config, JoiningQueue queue) throws Exception {
        this.client = client;
        this.config = config;
        this.queue = queue;
        try {
            subscribe(null);
        } catch (Exception | Error e) {
            close();
            throw e;
        }
        long every = Math.max(100, config.silentMs() / 4);
        watch.scheduleWithFixedDelay(this::check, every, every, TimeUnit.MILLISECONDS);
    }

    private static ThreadFactory daemon(String name) {
        return r -> {
            Thread t = new Thread(r, name);
            t.setDaemon(true);
            return t;
        };
    }

    // --- subscription -----------------------------------------------------------------------------

    private void subscribe(Generation old) throws Exception {
        NamespaceTable table = client.readNamespaceTable();   // a restarted server may number its namespaces anew
        UShort ijt = table.getIndex(JoiningSurvey.IJT);
        UShort result = table.getIndex(JoiningSurvey.RESULT);
        if (ijt == null || result == null) {
            throw new IllegalStateException("the server has no namespace "
                    + (ijt == null ? JoiningSurvey.IJT : JoiningSurvey.RESULT));
        }
        client.resetDataTypeTree();
        client.resetDynamicEncodingContext();
        var type = client.getDataTypeTree().getDataType(new NodeId(result, Unsigned.uint(RESULT_TYPE)));
        if (type == null || type.getDataTypeDefinition() == null) {
            throw new IllegalStateException("the server does not publish the definition of ResultDataType");
        }
        EncodingContext context = client.getDynamicEncodingContext();
        Set<NodeId> requested = subtypes(new NodeId(ijt, Unsigned.uint(REQUESTED)), table);

        Generation g = new Generation();
        OpcUaSubscription s = new OpcUaSubscription(client, PUBLISHING_MS);
        g.subscription = s;
        s.setLifetimeAndKeepAliveCalculated(false);
        s.setMaxKeepAliveCount(Unsigned.uint((long) (KEEP_ALIVE_MS / PUBLISHING_MS)));
        s.setLifetimeCount(Unsigned.uint((long) (config.lifetimeMs() / PUBLISHING_MS)));
        s.setSubscriptionListener(listener(g));
        s.create();
        try {
            // Only one OfType: a server was seen that lets nothing through a filter with Not(OfType requested) and
            // reports no error (design, section 4). Requested results are told apart after they arrive.
            OpcUaMonitoredItem item = OpcUaMonitoredItem.newEventItem(NodeIds.Server, new EventFilterBuilder()
                    .select(NodeIds.BaseEventType, new QualifiedName(0, "EventType"))
                    .select(NodeIds.BaseEventType, new QualifiedName(0, "Time"))
                    .select(new NodeId(result, Unsigned.uint(BASE_EVENT)), new QualifiedName(result, "Result"))
                    .where(new ContentFilter(new ContentFilterElement[] {new ContentFilterElement(FilterOperator.OfType,
                            new ExtensionObject[] {ExtensionObject.encode(client.getStaticEncodingContext(),
                                    new LiteralOperand(new Variant(new NodeId(ijt, Unsigned.uint(RESULT_READY)))))})}))
                    .build());
            item.setQueueSize(Unsigned.uint(config.queueSize()));
            item.setDiscardOldest(true);
            item.setEventValueListener((i, f) -> onEvent(g, context, requested, f));
            s.addMonitoredItem(item);
            s.synchronizeMonitoredItems();
            if (!item.getCreateResult().map(StatusCode::isGood).orElse(false)) {
                throw new IllegalStateException("the server refused the event subscription: " + item.getCreateResult());
            }
            long revised = item.getRevisedQueueSize().map(q -> q.longValue()).orElse(0L);
            if (revised < MIN_QUEUE) {
                throw new IllegalStateException("the server gives an event queue of " + revised
                        + ", which can lose results without a signal");
            }
            log("subscribed: event queue " + revised + ", lifetime "
                    + (long) (s.getRevisedLifetimeCount().orElseThrow().longValue()
                            * s.getRevisedPublishingInterval().orElseThrow()) + " ms");
        } catch (Exception | Error e) {
            synchronized (this) {
                g.ended = true;   // the caller tries again; a late signal of this one must not start a second renewal
            }
            delete(s);
            throw e;
        }
        synchronized (this) {
            if (closed) {
                return;
            }
            // The old subscription goes only when this record is on disk (design, D5).
            queue.add(new JoiningQueue.Opened(() -> {
                if (old != null) {
                    later(() -> delete(old.subscription), 0);
                }
            }));
            g.early.forEach(queue::add);
            g.early = null;
            current = g;
        }
    }

    private static void delete(OpcUaSubscription s) {
        try {
            s.delete();
        } catch (Exception gone) {
            // It ended on the server already.
        }
    }

    private Set<NodeId> subtypes(NodeId of, NamespaceTable table) throws Exception {
        Set<NodeId> all = new HashSet<>(Set.of(of));
        List<NodeId> open = new ArrayList<>(all);
        while (!open.isEmpty()) {
            ReferenceDescription[] refs = client.browse(new BrowseDescription(open.remove(0), BrowseDirection.Forward,
                    NodeIds.HasSubtype, true, Unsigned.uint(0), Unsigned.uint(63))).getReferences();
            for (ReferenceDescription r : refs == null ? new ReferenceDescription[0] : refs) {
                r.getNodeId().toNodeId(table).filter(all::add).ifPresent(open::add);
            }
        }
        return Set.copyOf(all);
    }

    private OpcUaSubscription.SubscriptionListener listener(Generation g) {
        return new OpcUaSubscription.SubscriptionListener() {
            @Override
            public void onEventReceived(OpcUaSubscription s, List<OpcUaMonitoredItem> items, List<Variant[]> events) {
                g.heardAt = System.nanoTime();
            }

            @Override
            public void onKeepAliveReceived(OpcUaSubscription s) {
                g.heardAt = System.nanoTime();
            }

            @Override
            public void onNotificationDataLost(OpcUaSubscription s) {
                lost(g, "notification-lost", false);
            }

            @Override
            public void onStatusChanged(OpcUaSubscription s, StatusCode status) {
                lost(g, "subscription-lost", true);
            }

            @Override
            public void onTransferFailed(OpcUaSubscription s, StatusCode status) {
                lost(g, "subscription-lost", true);
            }
        };
    }

    // --- what arrives -----------------------------------------------------------------------------

    private void onEvent(Generation g, EncodingContext context, Set<NodeId> requested, Variant[] f) {
        Object type = f[0].getValue();
        if (NodeIds.EventQueueOverflowEventType.equals(type)) {
            lost(g, "queue-overflow", false);
            return;
        }
        Object body = f[2].getValue();
        Long time = f[1].getValue() instanceof DateTime t && !t.isNull() ? (Long) t.getJavaTime() : null;
        put(g, new JoiningQueue.Arrival(() -> new JoiningDecoder.Event(requested.contains(type), time,
                plain(body, context))));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> plain(Object body, EncodingContext context) {
        try {
            return JoiningSurvey.plain(body, context) instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
        } catch (RuntimeException e) {
            log("a result could not be decoded: " + e);
            return null;
        }
    }

    private synchronized void put(Generation g, JoiningQueue.Item item) {
        if (closed) {
            return;
        }
        if (g.early != null) {
            g.early.add(item);
        } else {
            queue.add(item);
        }
    }

    private synchronized void lost(Generation g, String reason, boolean ends) {
        if (closed || g.early == null && current != g) {
            return;   // already replaced: its loss was reported (E15). One given up but not replaced yet still counts.
        }
        log("loss signal: " + reason);
        put(g, new JoiningQueue.Lost(reason));
        if (ends && !g.ended) {
            g.ended = true;
            renew(g);
        }
    }

    private void renew(Generation old) {
        later(() -> {
            try {
                subscribe(old);
            } catch (Exception e) {
                log("cannot subscribe again yet: " + e.getMessage());
                renew(old, RETRY_MS);
            }
        }, 0);
    }

    private void renew(Generation old, long inMs) {
        later(() -> renew(old), inMs);
    }

    private void later(Runnable r, long ms) {
        try {
            renewals.schedule(r, ms, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException closing) {
            // nothing is left to renew
        }
    }

    /** E17: a subscription that says nothing although the server answers is given up. */
    private void check() {
        Generation g;
        synchronized (this) {
            g = current;
            if (g == null || g.ended || closed) {
                return;
            }
        }
        long heard = g.heardAt;
        if (silentFor(heard) < config.silentMs()) {
            return;
        }
        try {
            boolean answers = client.readValuesAsync(0, TimestampsToReturn.Neither,
                    List.of(NodeIds.Server_ServerStatus_CurrentTime)).get(CHECK_LIMIT_S, TimeUnit.SECONDS).get(0)
                    .getStatusCode().isGood();
            if (answers && g.heardAt == heard) {
                lost(g, "subscription-silent", true);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception away) {
            // No connection. The full time starts again, so a subscription that comes back has time to speak.
            g.heardAt = System.nanoTime();
        }
    }

    private static long silentFor(long since) {
        return (System.nanoTime() - since) / 1_000_000;
    }

    private static void log(String m) {
        System.out.println("[MUNINN] joining: " + m);
    }

    /** Stops taking events. What is queued stays there for the session to store. */
    @Override
    public void close() {
        Generation g;
        synchronized (this) {
            closed = true;
            g = current;
        }
        watch.shutdownNow();
        renewals.shutdownNow();
        if (g != null) {
            delete(g.subscription);
        }
    }
}
