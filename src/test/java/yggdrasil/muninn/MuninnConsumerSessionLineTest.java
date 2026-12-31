package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;

import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.MetricDataType;
import org.eclipse.tahu.message.model.PropertyDataType;
import org.eclipse.tahu.message.model.PropertySet;
import org.eclipse.tahu.message.model.PropertyValue;
import org.eclipse.tahu.message.model.SparkplugBPayload;
import org.junit.jupiter.api.Test;

/** The observer's per-message line the session gate greps for. */
class MuninnConsumerSessionLineTest {

    private static final byte[] DEF = "{}".getBytes();

    @Test
    void nbirthCarriesSeqAndBdSeq() throws Exception {
        assertEquals("[OBSERVE] NBIRTH seq=0 bdSeq=7",
                MuninnConsumer.sessionLine("NBIRTH", SparkplugCodec.buildSessionNbirth(DEF, 7)));
    }

    @Test
    void ndeathCarriesBdSeqOnly() throws Exception {
        assertEquals("[OBSERVE] NDEATH bdSeq=7",
                MuninnConsumer.sessionLine("NDEATH", SparkplugCodec.buildNdeath(7)));
    }

    @Test
    void dataCarriesSeqOnly() throws Exception {
        assertEquals("[OBSERVE] NDATA seq=42",
                MuninnConsumer.sessionLine("NDATA", SparkplugCodec.buildNdata(List.of(), 42)));
    }

    /** A birth number counts only when both properties are on the first metric; anything else must not look like none. */
    @Test
    void aMisplacedBirthNumberIsReported() throws Exception {
        String stream = "0f8fad5b-d9cb-469f-a165-70867728950e";
        assertEquals(null, line(List.of(), List.of()));
        assertEquals("[OBSERVE] birth NDATA " + stream + "/7", line(List.of("birth_stream", "birth_seq"), List.of()));
        assertEquals("[OBSERVE] birth NDATA misplaced", line(List.of("birth_stream"), List.of()));
        assertEquals("[OBSERVE] birth NDATA misplaced", line(List.of("birth_seq"), List.of()));
        assertEquals("[OBSERVE] birth NDATA misplaced", line(List.of(), List.of("birth_stream", "birth_seq")));
        assertEquals("[OBSERVE] birth NDATA misplaced", line(List.of("birth_stream", "birth_seq"), List.of("birth_seq")));
    }

    private static String line(List<String> first, List<String> second) throws Exception {
        SparkplugBPayload p = new SparkplugBPayload.SparkplugBPayloadBuilder().createPayload();
        for (List<String> keys : List.of(first, second)) {
            PropertySet.PropertySetBuilder b = new PropertySet.PropertySetBuilder();
            for (String k : keys) {
                b.addProperty(k, k.equals("birth_seq") ? new PropertyValue<>(PropertyDataType.Int64, 7L)
                        : new PropertyValue<>(PropertyDataType.String, "0f8fad5b-d9cb-469f-a165-70867728950e"));
            }
            p.addMetric(new Metric.MetricBuilder("m", MetricDataType.Double, 1.0).properties(b.createPropertySet())
                    .createMetric());
        }
        return MuninnConsumer.birthNumberLine("NDATA", p);
    }
}
