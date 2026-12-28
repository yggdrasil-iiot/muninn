package yggdrasil.muninn;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;

import org.eclipse.milo.opcua.stack.core.types.builtin.DateTime;
import org.eclipse.tahu.message.model.MetricDataType;

/**
 * One numbered read cycle of one device (Q-wire v2, W9 to W12): what is stored, sent live, and sent
 * again. {@code readAt} is Muninn's clock at the start of the read. Values are the wire types Tahu
 * takes, so the stored record and the live one encode to the same metrics. {@code kind} is the
 * {@code record_kind} of Q-wire event v2, null for a read cycle.
 */
record SampleRecord(String stream, long seq, long readAt, String definitionSha256, String device,
        List<SampledMember> members, String kind) {

    /** A read cycle: no {@code record_kind}. */
    SampleRecord(String stream, long seq, long readAt, String definitionSha256, String device,
            List<SampledMember> members) {
        this(stream, seq, readAt, definitionSha256, device, members, null);
    }

    /** Largest number a consumer has to accept (W9, W22). */
    static final long MAX_SEQ = (1L << 53) - 1;

    private static final byte FORMAT = 1;
    /** Format 1 with the kind at its end. A read cycle stays in format 1, which older versions can read. */
    private static final byte FORMAT_KIND = 2;

    /**
     * The member with its value as Tahu takes it: Milo hands UInt32 over as {@code UInteger} and
     * DateTime as its own class, which Tahu refuses.
     */
    static SampledMember wire(SampledMember s) {
        Object v = s.value();
        if (v instanceof DateTime t) {
            v = t.getJavaDate();
        } else if (MetricDataType.UInt32.equals(s.type()) && v instanceof Number n) {
            v = n.longValue();
        }
        return v == s.value() ? s : new SampledMember(s.name(), s.type(), v, s.statusCode(), s.sourceTimestamp(),
                s.serverTimestamp(), s.missingReason());
    }

    byte[] toBytes() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream o = new DataOutputStream(bytes);
        o.writeByte(kind == null ? FORMAT : FORMAT_KIND);
        text(o, stream);
        o.writeLong(seq);
        o.writeLong(readAt);
        text(o, definitionSha256);
        text(o, device);
        o.writeInt(members.size());
        for (SampledMember m : members) {
            text(o, m.name());
            text(o, m.type().toString());
            value(o, m.value());
            number(o, m.statusCode());
            number(o, m.sourceTimestamp());
            number(o, m.serverTimestamp());
            text(o, m.missingReason());
        }
        if (kind != null) {
            text(o, kind);
        }
        return bytes.toByteArray();
    }

    static SampleRecord fromBytes(byte[] b) throws IOException {
        DataInputStream i = new DataInputStream(new ByteArrayInputStream(b));
        byte format = i.readByte();
        if (format != FORMAT && format != FORMAT_KIND) {
            throw new IOException("record format " + format);
        }
        String stream = text(i);
        long seq = i.readLong();
        long readAt = i.readLong();
        String sha = text(i);
        String device = text(i);
        int n = i.readInt();
        List<SampledMember> members = new ArrayList<>();
        for (int k = 0; k < n; k++) {
            String name = text(i);
            String literal = text(i);
            MetricDataType type = UaMetricTypes.named(literal);
            if (type == null) {
                throw new IOException("record type " + literal);
            }
            members.add(new SampledMember(name, type, value(i), number(i), number(i), number(i), text(i)));
        }
        return new SampleRecord(stream, seq, readAt, sha, device, List.copyOf(members),
                format == FORMAT_KIND ? text(i) : null);
    }

    private static void text(DataOutputStream o, String s) throws IOException {
        if (s == null) {
            o.writeInt(-1);
            return;
        }
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        o.writeInt(b.length);
        o.write(b);
    }

    private static String text(DataInputStream i) throws IOException {
        int n = i.readInt();
        if (n < 0) {
            return null;
        }
        if (n > i.available()) {
            throw new IOException("text of " + n + " bytes in a shorter record");
        }
        return new String(i.readNBytes(n), StandardCharsets.UTF_8);
    }

    private static void number(DataOutputStream o, Long v) throws IOException {
        o.writeBoolean(v != null);
        if (v != null) {
            o.writeLong(v);
        }
    }

    private static Long number(DataInputStream i) throws IOException {
        return i.readBoolean() ? i.readLong() : null;
    }

    private static void value(DataOutputStream o, Object v) throws IOException {
        if (v == null) {
            o.writeByte('0');
        } else if (v instanceof Boolean x) {
            o.writeByte('Z');
            o.writeBoolean(x);
        } else if (v instanceof Integer x) {
            o.writeByte('I');
            o.writeInt(x);
        } else if (v instanceof Long x) {
            o.writeByte('J');
            o.writeLong(x);
        } else if (v instanceof Float x) {
            o.writeByte('F');
            o.writeInt(Float.floatToRawIntBits(x));
        } else if (v instanceof Double x) {
            o.writeByte('D');
            o.writeLong(Double.doubleToRawLongBits(x));
        } else if (v instanceof String x) {
            o.writeByte('S');
            text(o, x);
        } else if (v instanceof Date x) {
            o.writeByte('T');
            o.writeLong(x.getTime());
        } else {
            throw new IOException("a value of " + v.getClass().getName() + " cannot be stored");
        }
    }

    private static Object value(DataInputStream i) throws IOException {
        byte tag = i.readByte();
        return switch (tag) {
            case '0' -> null;
            case 'Z' -> i.readBoolean();
            case 'I' -> i.readInt();
            case 'J' -> i.readLong();
            case 'F' -> Float.intBitsToFloat(i.readInt());
            case 'D' -> Double.longBitsToDouble(i.readLong());
            case 'S' -> text(i);
            case 'T' -> new Date(i.readLong());
            default -> throw new IOException("record value tag " + tag);
        };
    }
}
