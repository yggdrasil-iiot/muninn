package yggdrasil.muninn;

import java.util.ArrayList;
import java.util.List;

import org.eclipse.milo.opcua.sdk.client.OpcUaClient;
import org.eclipse.milo.opcua.stack.core.AttributeId;
import org.eclipse.milo.opcua.stack.core.NamespaceTable;
import org.eclipse.milo.opcua.stack.core.OpcUaDataType;
import org.eclipse.milo.opcua.stack.core.StatusCodes;
import org.eclipse.milo.opcua.stack.core.UaException;
import org.eclipse.milo.opcua.stack.core.types.builtin.DataValue;
import org.eclipse.milo.opcua.stack.core.types.builtin.DateTime;
import org.eclipse.milo.opcua.stack.core.types.builtin.NodeId;
import org.eclipse.milo.opcua.stack.core.types.builtin.QualifiedName;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.UInteger;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.UShort;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.Unsigned;
import org.eclipse.milo.opcua.stack.core.types.enumerated.BrowseDirection;
import org.eclipse.milo.opcua.stack.core.types.enumerated.NodeClass;
import org.eclipse.milo.opcua.stack.core.types.enumerated.TimestampsToReturn;
import org.eclipse.milo.opcua.stack.core.types.structured.BrowseDescription;
import org.eclipse.milo.opcua.stack.core.types.structured.BrowseResult;
import org.eclipse.milo.opcua.stack.core.types.structured.ReadValueId;
import org.eclipse.milo.opcua.stack.core.types.structured.ReferenceDescription;
import org.eclipse.tahu.message.model.MetricDataType;

/**
 * Live shell (Milo 1.1.8): FAITHFULLY sample a governed equipment INSTANCE's member
 * Variables into pure {@link SampledMember} facts (name + resolved Tahu {@link MetricDataType}
 * + live value + its StatusCode and source/server timestamps). Mirrors mimir's {@code OpcUaMixerBrowser} browse + DataType-read idioms; the
 * difference is that muninn browses an INSTANCE and additionally reads each member's live VALUE
 * (and does NOT need EURange).
 *
 * <p>No business logic and no test/omit hooks live here (CF-E). The {@code --inject-bogus}
 * projection is applied by the caller ({@link MuninnMain}), never in this browser.
 */
public final class OpcUaInstanceBrowser {

    // OPC-UA standard NodeIds (numeric, ns=0)
    private static final NodeId HAS_COMPONENT = new NodeId(0, 47);

    private static final UInteger NODECLASS_ALL = Unsigned.uint(0xFF);
    private static final UInteger RESULT_ALL    = Unsigned.uint(0x3F);

    private OpcUaInstanceBrowser() {
    }

    /**
     * Sample the declared member Variables of the instance node whose NodeId string identifier
     * (what follows {@code s=}) is {@code instanceNodeIdent} in namespace {@code nsUri}.
     *
     * @param instanceNodeIdent the NodeId string identifier (e.g. {@code "Line1/Mixer1"}), NOT the
     *                          browseName ({@code "Mixer1"}) — the browseName resolves to no node.
     */
    public static List<SampledMember> sample(OpcUaClient client, String nsUri, String instanceNodeIdent)
            throws Exception {
        NamespaceTable nt = client.getNamespaceTable();
        UShort ns = nt.getIndex(nsUri);
        if (ns == null) {
            // CF-D: fail loudly rather than NPE on a null namespace index.
            throw new IllegalStateException("namespace URI '" + nsUri + "' not found on server");
        }
        NodeId instance = new NodeId(ns, instanceNodeIdent);

        List<SampledMember> samples = new ArrayList<>();

        BrowseResult res = client.browse(new BrowseDescription(
                instance, BrowseDirection.Forward, HAS_COMPONENT, false, NODECLASS_ALL, RESULT_ALL));
        for (ReferenceDescription r : safeRefs(res)) {
            if (r.getNodeClass() != NodeClass.Variable) continue;
            String name = r.getBrowseName().getName();
            NodeId memberNode = r.getNodeId().toNodeId(nt).orElse(null);
            if (memberNode == null) continue;

            samples.add(readMember(name,
                    () -> readDataType(client, memberNode),
                    () -> client.readValue(0.0, TimestampsToReturn.Both, memberNode)));
        }
        return samples;
    }

    /** One OPC-UA read the browser makes; the seam the reason mapping is tested through. */
    @FunctionalInterface
    interface Read {
        DataValue read() throws Exception;
    }

    /**
     * One member's sample from its DataType attribute read and its Value read (Q-wire v1).
     * Nothing is synthesised: a reading that cannot be used becomes an explicit missing reading
     * with its reason and whatever status and timestamps arrived, checked in the order of the
     * contract's table:
     * <ul>
     *   <li>{@code read-timeout}: a read raised a {@code Bad_Timeout} UaException. Muninn sets no
     *       read time limit of its own; this is the Milo client's request timeout;</li>
     *   <li>{@code read-failed}: a read raised any other error, or returned no DataValue (for the
     *       DataType attribute, also a DataValue without a value: no declared type was read);</li>
     *   <li>{@code status-absent}: the value DataValue has no StatusCode object;</li>
     *   <li>{@code value-absent}: the value DataValue has no value (for example, a Bad read);</li>
     *   <li>{@code type-mismatch}: the value's class is not the backing class of the member's
     *       DataType attribute.</li>
     * </ul>
     * When the DataType attribute could not be read, the missing reading has no type; egress
     * declares it from the governed definition. A DataType that Muninn does not map still throws
     * (CF-V, never guess), as before.
     */
    static SampledMember readMember(String name, Read dataTypeRead, Read valueRead) {
        DataValue dtDv;
        try {
            dtDv = dataTypeRead.read();
        } catch (Exception e) {
            return SampledMember.missing(name, null, failureReason(e), null, null, null);
        }
        if (dtDv == null || dtDv.getValue() == null || dtDv.getValue().getValue() == null) {
            return SampledMember.missing(name, null, SampledMember.READ_FAILED, null, null, null);
        }
        NodeId dtNode = (NodeId) dtDv.getValue().getValue();
        int dataTypeId = ((UInteger) dtNode.getIdentifier()).intValue();
        MetricDataType type = UaMetricTypes.of(dataTypeId); // CF-V

        DataValue dv;
        try {
            dv = valueRead.read();
        } catch (Exception e) {
            return SampledMember.missing(name, type, failureReason(e), null, null, null);
        }
        if (dv == null) {
            return SampledMember.missing(name, type, SampledMember.READ_FAILED, null, null, null);
        }
        Long status = dv.getStatusCode() != null ? dv.getStatusCode().getValue() : null;
        Long source = epochMillis(dv.getSourceTime());
        Long server = epochMillis(dv.getServerTime());
        if (status == null) {
            return SampledMember.missing(name, type, SampledMember.STATUS_ABSENT, null, source, server);
        }
        Object value = dv.getValue() != null ? dv.getValue().getValue() : null;
        if (value == null) {
            return SampledMember.missing(name, type, SampledMember.VALUE_ABSENT, status, source, server);
        }
        if (!OpcUaDataType.getBackingClass(dataTypeId).isInstance(value)) {
            return SampledMember.missing(name, type, SampledMember.TYPE_MISMATCH, status, source, server);
        }
        return new SampledMember(name, type, value, status, source, server);
    }

    /** {@code read-timeout} for a {@code Bad_Timeout} anywhere in the cause chain, else {@code read-failed}. */
    static String failureReason(Exception e) {
        return UaException.extractStatusCode(e)
                .filter(s -> s.getValue() == StatusCodes.Bad_Timeout)
                .isPresent() ? SampledMember.READ_TIMEOUT : SampledMember.READ_FAILED;
    }

    /** A DataValue timestamp in epoch milliseconds; {@code null} when the server returned none. */
    static Long epochMillis(DateTime t) {
        return t == null || t.isNull() ? null : t.getJavaTime();
    }

    /** Read the member's DataType attribute; {@code null} when the response carries no result. */
    private static DataValue readDataType(OpcUaClient client, NodeId memberNode) throws Exception {
        ReadValueId rvid = new ReadValueId(
                memberNode, AttributeId.DataType.uid(), null, QualifiedName.NULL_VALUE);
        var resp = client.read(0.0, TimestampsToReturn.Neither, List.of(rvid));
        DataValue[] results = resp.getResults();
        return results != null && results.length > 0 ? results[0] : null;
    }

    private static ReferenceDescription[] safeRefs(BrowseResult res) {
        ReferenceDescription[] refs = res != null ? res.getReferences() : null;
        return refs != null ? refs : new ReferenceDescription[0];
    }
}
