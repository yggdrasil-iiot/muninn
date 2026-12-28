package yggdrasil.muninn;

import java.util.ArrayList;
import java.util.List;

import org.eclipse.tahu.message.model.MetricDataType;

/**
 * The records of a joining device (Q-wire event v2): results and entries about the intake, in the order of the
 * {@link JoiningQueue}. Session thread only.
 */
final class JoiningRecords implements ReconnectSession.EventSource {

    static final String INTAKE = "Intake/";
    static final String RESULT_KIND = "joining-result";
    static final String INTAKE_KIND = "intake-coverage";
    static final String DECLARATION_KIND = "declaration";

    /** The intake metrics in the order of the contract. */
    private enum Metric {
        Entry(MetricDataType.String), ConfigSha256(MetricDataType.String), Reason(MetricDataType.String),
        EventTime(MetricDataType.Int64), ResultId(MetricDataType.String), SequenceNumber(MetricDataType.String);

        private final MetricDataType type;

        Metric(MetricDataType type) {
            this.type = type;
        }

        SampledMember of(Object value, long at) {
            return value == null ? SampledMember.missing(INTAKE + name(), type, SampledMember.NOT_PROVIDED, null, at, null)
                    : new SampledMember(INTAKE + name(), type, value, null, at, null);
        }
    }

    private final JoiningConfig config;
    private final JoiningQueue queue;
    private final JoiningDecoder decoder;
    private UdtDefinition definition;
    /** What {@link #next} gave out last: an item of the queue, or null for an idle entry. */
    private JoiningQueue.Item given;
    private long quietSince = Long.MIN_VALUE;
    private int unused;

    JoiningRecords(JoiningConfig config, JoiningQueue queue) {
        this.config = config;
        this.queue = queue;
        this.decoder = new JoiningDecoder(config);
    }

    @Override
    public void use(UdtDefinition d) throws ProvenanceException {
        String wrong = config.mismatch(d);
        if (wrong != null) {
            throw new ProvenanceException("the intake configuration does not fit the governed definition: " + wrong);
        }
        definition = d;
    }

    @Override
    public ReconnectSession.Content next(long mono) {
        long at = System.currentTimeMillis();
        given = queue.peek();
        if (given == null) {
            // Never before the first `opened`, which is record 0 (E4).
            return quietSince == Long.MIN_VALUE || mono - quietSince < config.idleMs() ? null
                    : new ReconnectSession.Content(INTAKE_KIND, List.of(Metric.Entry.of("idle", at)));
        }
        if (given instanceof JoiningQueue.Opened) {
            return intake(Metric.Entry.of("opened", at), Metric.ConfigSha256.of(config.sha256(), at));
        }
        if (given instanceof JoiningQueue.Lost lost) {
            return intake(Metric.Entry.of("lost", at), Metric.Reason.of(lost.reason(), at));
        }
        JoiningDecoder.Outcome o = decoder.decode(((JoiningQueue.Arrival) given).read().get(), definition);
        if (o instanceof JoiningDecoder.Result r) {
            if (r.unused() != unused) {   // one line per change, not one per result
                unused = r.unused();
                System.out.println("[MUNINN] joining: measured values per result that the definition does not take: "
                        + unused);
            }
            return new ReconnectSession.Content(RESULT_KIND, r.members());
        }
        JoiningDecoder.Rejected x = (JoiningDecoder.Rejected) o;
        return intake(Metric.Entry.of("rejected", at), Metric.Reason.of(x.reason(), at),
                Metric.EventTime.of(x.time(), at), Metric.ResultId.of(x.resultId(), at),
                Metric.SequenceNumber.of(x.sequenceNumber(), at));
    }

    private static ReconnectSession.Content intake(SampledMember... metrics) {
        return new ReconnectSession.Content(INTAKE_KIND, List.of(metrics));
    }

    @Override
    public void stored(long mono) {
        quietSince = mono;
        if (given != null) {
            queue.remove();
            if (given instanceof JoiningQueue.Opened o) {
                o.stored().run();
            }
        }
    }

    /** Every member and every intake metric, without a value (E2). */
    @Override
    public List<SampledMember> birth(long at) {
        List<SampledMember> l = new ArrayList<>();
        for (Member m : definition.members()) {
            l.add(SampledMember.missing(m.name(), UaMetricTypes.named(m.type()), SampledMember.NO_RECORD, null, at, null));
        }
        for (Metric m : Metric.values()) {
            l.add(SampledMember.missing(INTAKE + m.name(), m.type, SampledMember.NO_RECORD, null, at, null));
        }
        return l;
    }
}
