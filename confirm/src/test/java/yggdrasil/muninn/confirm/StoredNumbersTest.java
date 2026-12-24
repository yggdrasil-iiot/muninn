package yggdrasil.muninn.confirm;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.charset.StandardCharsets;
import java.util.List;

import org.eclipse.tahu.protobuf.SparkplugBProto;
import org.junit.jupiter.api.Test;

/** The confirmations made from the bridge's records; the records are written here from their contract. */
class StoredNumbersTest {

    private static final String S = "0f8fad5b-d9cb-469f-a165-70867728950e";

    private final StoredNumbers n = new StoredNumbers();

    private static byte[] message(String stream, Object seq) {
        return ("{\"edge\":\"e\",\"device\":\"site:d\",\"seq\":3,\"sampleStream\":\"" + stream + "\",\"sampleSeq\":" + seq
                + ",\"members\":[]}").getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] ddata(String stream, long ts) {
        var set = SparkplugBProto.Payload.PropertySet.newBuilder().addKeys("Quality")
                .addValues(SparkplugBProto.Payload.PropertyValue.newBuilder().setType(3).setIntValue(192))
                .addKeys("sample_stream")
                .addValues(SparkplugBProto.Payload.PropertyValue.newBuilder().setType(12).setStringValue(stream));
        return SparkplugBProto.Payload.newBuilder().setTimestamp(ts).setSeq(4)
                .addMetrics(SparkplugBProto.Payload.Metric.newBuilder().setName("Rpm").setProperties(set)).build()
                .toByteArray();
    }

    private List<String> take(boolean all) {
        return n.pending(all).stream().map(c -> {
            n.sent(c);
            return c.topic() + " " + new String(c.payload(), StandardCharsets.UTF_8);
        }).toList();
    }

    private static String expected(String stored, String rest) {
        return "yggdrasil/stored/v1/e/site:d {\"version\":1,\"sample_stream\":\"" + S + "\",\"stored\":" + stored + rest
                + "}";
    }

    @Test
    void numbersBecomeRangesInAnyOrderAndOnlyChangesAreSent() {
        for (long i : new long[] {0, 1, 5, 3, 3, 2, 7}) {
            n.message(message(S, i), 1);
        }
        assertEquals(List.of(expected("[[0,3],[5,5],[7,7]]", "")), take(false));
        n.message(message(S, 5), 1);
        assertEquals(List.of(), take(false), "a repeated record is no news");
        assertEquals(1, take(true).size());
        n.message(message(S, 6), 1);
        assertEquals(List.of(expected("[[0,3],[5,7]]", "")), take(false));
    }

    @Test
    void whatIsNoNumberedRecordSaysNothing() {
        n.message("{\"edge\":\"e\",\"device\":\"d\",\"seq\":1,\"members\":[]}".getBytes(), 1);
        n.message("not json".getBytes(), 1);
        n.message(message(S, -1), 1);
        n.message(message(S, "\"4\""), 1);
        n.message(message(S, "9007199254740992"), 1);
        n.message(message("X", 4), 1);
        n.message(new String(message(S, 4)).replace("site:d", "a/b").getBytes(), 1);
        n.message(new String(message(S, 4)).replace("site:d", "#").getBytes(), 1);
        n.deadLetter("birthless", "e", "site:d", "junk".getBytes(), 1);
        n.deadLetter("malformed", "e", "site:d", ddata(S, 50), 1);
        n.deadLetter("birthless", "e", null, ddata(S, 50), 1);
        assertEquals(List.of(), take(true));
    }

    @Test
    void dataRefusedForWantOfABirthCarriesItsNewestSendTime() {
        n.deadLetter("birthless", "e", "site:d", ddata(S, 50), 1);
        assertEquals(List.of(expected("[]", ",\"unborn_publish_ts\":50")), take(false));
        n.deadLetter("missing-birth", "e", "site:d", ddata(S, 70), 1);
        n.deadLetter("birthless", "e", "site:d", ddata(S, 60), 1);
        n.message(message(S, 0), 1);
        assertEquals(List.of(expected("[[0,0]]", ",\"unborn_publish_ts\":70")), take(false));
    }

    @Test
    void manyHolesKeepTheNewestRangesAndOldStreamsAreForgotten() {
        for (long i = 0; i < 2L * StoredNumbers.MAX_RANGES + 10; i += 2) {
            n.message(message(S, i), 5);
        }
        String c = take(false).get(0);
        assertEquals(StoredNumbers.MAX_RANGES, c.split("\\],\\[").length);
        assertEquals(true, c.contains("[[10,10],"));
        n.expire(5);
        List<String> all = take(true);
        assertEquals(2, all.size(), "the refresh brings the older ranges too");
        assertEquals(expected("[[0,0],[2,2],[4,4],[6,6],[8,8]]", ""), all.get(1));
        n.expire(6);
        assertEquals(0, take(true).size());
    }
}
