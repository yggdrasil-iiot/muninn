package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.UUID;

import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.PropertyDataType;

/** Reads the birth number of a metric as strictly as a consumer that requires it (q-wire-session, SB13). */
final class BirthNumbers {

    /** {@code stream/seq}, or null when the metric has neither of the two properties; anything else fails the test. */
    static String of(Metric m) {
        var s = m.getProperties();
        var stream = s == null ? null : s.getPropertyValue("birth_stream");
        var seq = s == null ? null : s.getPropertyValue("birth_seq");
        assertEquals(stream == null, seq == null, "one of the two only: " + m.getName());
        if (seq == null) {
            return null;
        }
        assertEquals(PropertyDataType.String, stream.getType());
        assertEquals(PropertyDataType.Int64, seq.getType());
        assertEquals(UUID.fromString((String) stream.getValue()).toString(), stream.getValue());
        assertTrue((Long) seq.getValue() >= 1);
        return stream.getValue() + "/" + seq.getValue();
    }

    private BirthNumbers() {
    }
}
