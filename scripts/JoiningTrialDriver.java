import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Scanner;

import org.eclipse.milo.opcua.sdk.client.OpcUaClient;
import org.eclipse.milo.opcua.sdk.client.subscriptions.EventFilterBuilder;
import org.eclipse.milo.opcua.sdk.client.subscriptions.OpcUaMonitoredItem;
import org.eclipse.milo.opcua.sdk.client.subscriptions.OpcUaSubscription;
import org.eclipse.milo.opcua.sdk.core.types.DynamicStructType;
import org.eclipse.milo.opcua.stack.core.NodeIds;
import org.eclipse.milo.opcua.stack.core.encoding.EncodingContext;
import org.eclipse.milo.opcua.stack.core.types.builtin.DateTime;
import org.eclipse.milo.opcua.stack.core.types.builtin.ExtensionObject;
import org.eclipse.milo.opcua.stack.core.types.builtin.NodeId;
import org.eclipse.milo.opcua.stack.core.types.builtin.QualifiedName;
import org.eclipse.milo.opcua.stack.core.types.builtin.Variant;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.Unsigned;
import org.eclipse.milo.opcua.stack.core.types.structured.CallMethodRequest;
import org.eclipse.milo.opcua.stack.core.util.EndpointUtil;

/**
 * Drives the joining simulator for joining_trial.py and prints every result event it sees itself, as the reference.
 * This is a test tool: Muninn itself calls no method. It connects to the given port whatever address the server names.
 *
 * <pre>java -cp muninn.jar JoiningTrialDriver.java &lt;port&gt;   then lines on stdin: Method,arg,arg...   (u2 bfalse y3 U10 l5)</pre>
 */
public class JoiningTrialDriver {

    private static final String IJT = "http://opcfoundation.org/UA/IJT/Base/";
    private static final String RESULT = "http://opcfoundation.org/UA/Machinery/Result/";
    private static final String SIMULATOR = "urn:AtlasCopco:IJT:Tightening:Server/";

    public static void main(String[] a) throws Exception {
        int port = Integer.parseInt(a[0]);
        OpcUaClient c = OpcUaClient.create("opc.tcp://localhost:" + port, e -> Optional.of(
                EndpointUtil.updateUrl(e.get(0), "localhost", port)), t -> { }, o -> { });
        c.connect();
        var table = c.readNamespaceTable();
        var result = table.getIndex(RESULT);
        NodeId ready = new NodeId(table.getIndex(IJT), Unsigned.uint(1007));
        EncodingContext context = c.getDynamicEncodingContext();
        OpcUaSubscription s = new OpcUaSubscription(c, 100);
        s.create();
        OpcUaMonitoredItem item = OpcUaMonitoredItem.newEventItem(NodeIds.Server, new EventFilterBuilder()
                .select(NodeIds.BaseEventType, new QualifiedName(0, "EventType"))
                .select(NodeIds.BaseEventType, new QualifiedName(0, "Time"))
                .select(new NodeId(result, Unsigned.uint(1002)), new QualifiedName(result, "Result")).build());
        item.setQueueSize(Unsigned.uint(10_000));
        item.setEventValueListener((i, f) -> {
            Map<?, ?> r = members(f[2].getValue(), context);
            if (r != null) {
                Map<?, ?> m = members(r.get("ResultMetaData"), context);
                say("EVENT " + ready.equals(f[0].getValue()) + " " + ((DateTime) f[1].getValue()).getJavaTime() + " "
                        + m.get("Classification") + " " + m.get("ResultId"));
            }
        });
        s.addMonitoredItem(item);
        s.synchronizeMonitoredItems();
        say("READY");
        var names = table.getIndex(SIMULATOR);
        Scanner in = new Scanner(System.in);
        while (in.hasNextLine()) {
            String[] p = in.nextLine().trim().split(",");
            List<Variant> args = new ArrayList<>();
            for (String x : Arrays.asList(p).subList(1, p.length)) {
                String v = x.substring(1);
                args.add(new Variant(switch (x.charAt(0)) {
                    case 'u' -> Unsigned.uint(Integer.parseInt(v));
                    case 'y' -> Unsigned.ubyte(Integer.parseInt(v));
                    case 'U' -> Unsigned.ulong(Long.parseLong(v));
                    case 'l' -> Long.valueOf(v);
                    case 'b' -> Boolean.valueOf(v);
                    default -> throw new IllegalArgumentException(x);
                }));
            }
            boolean request = p[0].equals("RequestResults");    // first and last SequenceNumber; any time, no limit
            if (request) {
                args.addAll(List.of(new Variant(DateTime.MIN_VALUE), new Variant(DateTime.MIN_VALUE), new Variant(100.0)));
            }
            String on = "TighteningSystem/" + (request ? "ResultManagement" : "Simulations/SimulateResults");
            var status = c.call(List.of(new CallMethodRequest(new NodeId(names, on), new NodeId(names, on + "/" + p[0]),
                    args.toArray(new Variant[0])))).getResults()[0].getStatusCode();
            say("CALLED " + p[0] + " " + status.isGood());
        }
        c.disconnect();
    }

    private static Map<?, ?> members(Object v, EncodingContext context) {
        Object x = v instanceof Variant y ? y.getValue() : v;
        x = x instanceof ExtensionObject y ? y.isNull() ? null : y.decode(context) : x;
        return x instanceof DynamicStructType d ? d.getMembers() : null;
    }

    private static synchronized void say(String line) {
        System.out.println(line);
        System.out.flush();
    }
}
