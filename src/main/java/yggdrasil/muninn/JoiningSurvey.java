package yggdrasil.muninn;

import java.lang.reflect.Array;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import org.eclipse.milo.opcua.sdk.client.OpcUaClient;
import org.eclipse.milo.opcua.sdk.client.subscriptions.EventFilterBuilder;
import org.eclipse.milo.opcua.sdk.client.subscriptions.OpcUaMonitoredItem;
import org.eclipse.milo.opcua.sdk.client.subscriptions.OpcUaSubscription;
import org.eclipse.milo.opcua.sdk.core.types.DynamicEnumType;
import org.eclipse.milo.opcua.sdk.core.types.DynamicStructType;
import org.eclipse.milo.opcua.stack.core.AttributeId;
import org.eclipse.milo.opcua.stack.core.NamespaceTable;
import org.eclipse.milo.opcua.stack.core.NodeIds;
import org.eclipse.milo.opcua.stack.core.encoding.EncodingContext;
import org.eclipse.milo.opcua.stack.core.types.UaEnumeratedType;
import org.eclipse.milo.opcua.stack.core.types.builtin.ByteString;
import org.eclipse.milo.opcua.stack.core.types.builtin.DateTime;
import org.eclipse.milo.opcua.stack.core.types.builtin.ExtensionObject;
import org.eclipse.milo.opcua.stack.core.types.builtin.LocalizedText;
import org.eclipse.milo.opcua.stack.core.types.builtin.NodeId;
import org.eclipse.milo.opcua.stack.core.types.builtin.QualifiedName;
import org.eclipse.milo.opcua.stack.core.types.builtin.StatusCode;
import org.eclipse.milo.opcua.stack.core.types.builtin.Variant;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.UByte;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.UShort;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.Unsigned;
import org.eclipse.milo.opcua.stack.core.types.enumerated.BrowseDirection;
import org.eclipse.milo.opcua.stack.core.types.enumerated.MonitoringMode;
import org.eclipse.milo.opcua.stack.core.types.enumerated.NodeClass;
import org.eclipse.milo.opcua.stack.core.types.enumerated.TimestampsToReturn;
import org.eclipse.milo.opcua.stack.core.types.structured.BrowseDescription;
import org.eclipse.milo.opcua.stack.core.types.structured.ReadValueId;
import org.eclipse.milo.opcua.stack.core.types.structured.ReferenceDescription;
import org.eclipse.milo.opcua.stack.core.types.structured.StructureField;

/**
 * Reports what a joining endpoint (OPC 40450-1) sends, before anything is built on it. It browses, reads and subscribes;
 * it calls no method and writes nothing (design 2026-12-25, D1), and it publishes and stores nothing. It takes every event
 * of the Server object without a filter, so results that arrive under an unexpected type are seen too.
 */
final class JoiningSurvey {

    static final String IJT = "http://opcfoundation.org/UA/IJT/Base/";
    static final String RESULT = "http://opcfoundation.org/UA/Machinery/Result/";
    /** ResultReadyEventType, in the namespace {@link #RESULT}. It declares the result; the joining event is a subtype. */
    private static final int RESULT_READY = 1002;
    private static final int QUEUE = 1_000;
    private static final double POLL_MS = 250;      // the period Muninn polls with in the live loop
    private static final int LONG_LIST = 20;
    private static final int MOST_OBJECTS = 2_000;

    private final OpcUaClient client;
    private final NamespaceTable namespaces;
    private final EncodingContext context;
    private final JoiningSurveyReport report = new JoiningSurveyReport();
    private final Set<NodeId> eventTypes = ConcurrentHashMap.newKeySet();

    private JoiningSurvey(OpcUaClient client) throws Exception {
        this.client = client;
        this.namespaces = client.readNamespaceTable();
        this.context = client.getDynamicEncodingContext();
    }

    static void run(String endpoint, long seconds, Path out) throws Exception {
        OpcUaClient client = OpcUaClient.create(endpoint);
        client.connect();
        try {
            Map<String, Object> r = new JoiningSurvey(client).survey(endpoint, seconds);
            Files.writeString(out, new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT).writeValueAsString(r)
                    + "\n", StandardCharsets.UTF_8);
            System.out.println("[SURVEY] " + r.get("resultEvents") + " result events, report " + out);
        } finally {
            client.disconnect();
        }
    }

    private Map<String, Object> survey(String endpoint, long seconds) throws Exception {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("surveyVersion", 1);
        r.put("endpoint", endpoint);
        r.put("startedAt", Instant.now().toString());
        r.put("seconds", seconds);
        r.put("namespaces", models());
        UShort ijt = namespaces.getIndex(IJT);
        UShort result = namespaces.getIndex(RESULT);
        if (ijt == null || result == null) {
            throw new IllegalStateException("the server has no namespace " + (ijt == null ? IJT : RESULT));
        }
        r.put("resultTypeDefinitionsPublished", definitions(result));

        OpcUaSubscription s = new OpcUaSubscription(client, 100.0);
        s.setSubscriptionListener(new OpcUaSubscription.SubscriptionListener() {
            @Override
            public void onNotificationDataLost(OpcUaSubscription x) {
                report.signal("notification-data-lost");
            }

            @Override
            public void onStatusChanged(OpcUaSubscription x, StatusCode c) {
                report.signal("status-changed " + c);
            }

            @Override
            public void onTransferFailed(OpcUaSubscription x, StatusCode c) {
                report.signal("transfer-failed " + c);
            }
        });
        s.create();
        OpcUaMonitoredItem events = OpcUaMonitoredItem.newEventItem(NodeIds.Server, new EventFilterBuilder()
                .select(NodeIds.BaseEventType, new QualifiedName(0, "EventType"))
                .select(NodeIds.BaseEventType, new QualifiedName(0, "Time"))
                .select(new NodeId(result, Unsigned.uint(RESULT_READY)), new QualifiedName(result, "Result"))
                .build());
        events.setQueueSize(Unsigned.uint(QUEUE));
        events.setEventValueListener((i, f) -> onEvent(f));
        s.addMonitoredItem(events);
        Map<String, OpcUaMonitoredItem> variables = new LinkedHashMap<>();
        for (ReferenceDescription x : resultVariables(result)) {
            OpcUaMonitoredItem v = new OpcUaMonitoredItem(new ReadValueId(id(x), AttributeId.Value.uid(), null,
                    QualifiedName.NULL_VALUE), MonitoringMode.Reporting);
            v.setSamplingInterval(POLL_MS);
            v.setQueueSize(Unsigned.uint(1));
            v.setDataValueListener((i, value) -> onVariable(x.getBrowseName().getName(), value.getValue()));
            s.addMonitoredItem(v);
            variables.put(x.getBrowseName().getName(), v);
        }
        s.synchronizeMonitoredItems();
        if (!events.getCreateResult().orElseThrow().isGood()) {
            throw new IllegalStateException("the server refused the event subscription: " + events.getCreateResult());
        }
        Map<String, Object> terms = new LinkedHashMap<>();
        terms.put("queueAsked", QUEUE);
        terms.put("queueGranted", events.getRevisedQueueSize().map(Object::toString).orElse(null));
        terms.put("lifetimeMs", s.getRevisedLifetimeCount().orElseThrow().longValue()
                * s.getRevisedPublishingInterval().orElseThrow());
        Map<String, Object> sampling = new LinkedHashMap<>();
        variables.forEach((name, v) -> sampling.put(name, v.getRevisedSamplingInterval().orElse(null)));
        terms.put("resultVariableSamplingMs", sampling);
        r.put("subscription", terms);
        System.out.println("[SURVEY] listening for " + seconds + " s");
        Thread.sleep(seconds * 1_000);
        s.delete();
        r.putAll(report.json());
        Map<String, Object> typeNames = new LinkedHashMap<>();
        for (NodeId type : eventTypes) {
            var read = client.read(0, TimestampsToReturn.Neither, List.of(new ReadValueId(type,
                    AttributeId.BrowseName.uid(), null, QualifiedName.NULL_VALUE))).getResults()[0].getValue().getValue();
            typeNames.put(type.toParseableString(), read instanceof QualifiedName q ? q.getName() : null);
        }
        r.put("eventTypeNames", typeNames);
        return r;
    }

    private void onEvent(Variant[] f) {
        NodeId type = (NodeId) f[0].getValue();
        if (NodeIds.EventQueueOverflowEventType.equals(type)) {
            report.signal("event-queue-overflow");
        }
        if (type != null) {
            eventTypes.add(type);
        }
        report.event(String.valueOf(type == null ? null : type.toParseableString()));
        Object body = f[2].getValue();
        if (body == null) {
            return;
        }
        Long delay = f[1].getValue() instanceof DateTime t ? System.currentTimeMillis() - t.getJavaTime() : null;
        try {
            report.result(structure(body), delay);
        } catch (RuntimeException e) {
            report.undecodable(e.toString());
        }
    }

    private void onVariable(String name, Variant v) {
        try {
            if (v != null && v.getValue() != null) {
                report.variable(name, structure(v.getValue()));
            }
        } catch (RuntimeException e) {
            report.undecodable("variable " + name + ": " + e);
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> structure(Object body) {
        if (plain(body, context) instanceof Map<?, ?> m) {
            return (Map<String, Object>) m;
        }
        throw new IllegalArgumentException("the result is not a structure: " + body.getClass().getSimpleName());
    }

    /** Structures become maps with every declared field, null where the server sent none; long lists are cut. */
    static Object plain(Object o, EncodingContext context) {
        Object v = o instanceof Variant x ? x.getValue() : o;
        if (v instanceof ExtensionObject x) {
            v = x.isNull() ? null : x.decode(context);
        }
        if (v instanceof DynamicStructType s) {
            Map<String, Object> out = new LinkedHashMap<>();
            out.put(JoiningSurveyReport.TYPE, s.getTypeName());
            StructureField[] declared = s.getDataTypeDefinition().getFields();
            for (StructureField d : declared == null ? new StructureField[0] : declared) {
                out.put(d.getName(), null);
            }
            s.getMembers().forEach((k, m) -> out.put(k, plain(m, context)));
            return out;
        }
        if (v == null || v instanceof Boolean || v instanceof String) {
            return v;
        }
        if (v instanceof DynamicEnumType e) {
            return e.getValue();
        }
        if (v instanceof UaEnumeratedType e) {
            return e.getValue();
        }
        if (v instanceof UByte || v instanceof Number) {
            return v instanceof Double || v instanceof Float ? v : new java.math.BigInteger(v.toString());
        }
        if (v instanceof DateTime t) {
            return t.isNull() ? null : t.getJavaInstant().toString();
        }
        if (v instanceof LocalizedText t) {
            return t.getText();
        }
        if (v instanceof ByteString b) {
            return b.isNull() ? null : "bytes " + b.length();
        }
        if (v.getClass().isArray()) {
            List<Object> out = new ArrayList<>();
            int n = Array.getLength(v);
            boolean cut = v.getClass().getComponentType().isPrimitive() || n > 0 && Array.get(v, 0) instanceof Number;
            for (int i = 0; i < n && !(cut && i >= LONG_LIST); i++) {
                out.add(plain(Array.get(v, i), context));
            }
            if (cut && n > LONG_LIST) {
                out.add("... " + n + " in all");
            }
            return out;
        }
        return v.toString();
    }

    // --- what the server says about itself --------------------------------------------------------

    /** Version and date of every companion model, from Server/Namespaces. A namespace without metadata is left empty. */
    private List<Object> models() throws Exception {
        Map<String, Map<String, Object>> byUri = new LinkedHashMap<>();
        for (String uri : namespaces.toArray()) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("uri", uri);
            byUri.put(uri, m);
        }
        for (ReferenceDescription x : children(NodeIds.Server_Namespaces)) {
            Map<String, Object> read = new LinkedHashMap<>();
            for (ReferenceDescription p : children(id(x))) {
                read.put(p.getBrowseName().getName(), plain(client.readValue(0, TimestampsToReturn.Neither, id(p))
                        .getValue(), context));
            }
            Map<String, Object> m = byUri.get(String.valueOf(read.get("NamespaceUri")));
            if (m != null) {
                m.put("version", read.get("NamespaceVersion"));
                m.put("published", read.get("NamespacePublicationDate"));
            }
        }
        return new ArrayList<>(byUri.values());
    }

    /** Whether the server gives the definition of ResultDataType, without which no result can be read. */
    private boolean definitions(UShort result) throws Exception {
        var t = client.getDataTypeTree().getDataType(new NodeId(result, Unsigned.uint(3008)));
        return t != null && t.getDataTypeDefinition() != null;
    }

    /**
     * The variables in the {@code Results} folder of the first joining system. The model leaves their names, and the
     * namespace of the names, to the server.
     */
    private List<ReferenceDescription> resultVariables(UShort result) throws Exception {
        Queue<NodeId> open = new ArrayDeque<>(List.of(NodeIds.ObjectsFolder));
        Set<NodeId> seen = new HashSet<>(open);
        for (int read = 0; !open.isEmpty() && read < MOST_OBJECTS; read++) {
            for (ReferenceDescription x : children(open.remove())) {
                NodeId id = id(x);
                if (id == null || x.getNodeClass() != NodeClass.Object || NodeIds.Server.equals(id) || !seen.add(id)) {
                    continue;
                }
                if (x.getBrowseName().equals(new QualifiedName(result, "Results"))) {
                    return children(id).stream().filter(c -> c.getNodeClass() == NodeClass.Variable).toList();
                }
                open.add(id);
            }
        }
        return List.of();
    }

    private List<ReferenceDescription> children(NodeId of) throws Exception {
        ReferenceDescription[] refs = client.browse(new BrowseDescription(of, BrowseDirection.Forward,
                NodeIds.HierarchicalReferences, true, Unsigned.uint(3), Unsigned.uint(63))).getReferences();
        return refs == null ? List.of() : Arrays.asList(refs);
    }

    private NodeId id(ReferenceDescription x) {
        return x.getNodeId().toNodeId(namespaces).orElse(null);
    }
}
