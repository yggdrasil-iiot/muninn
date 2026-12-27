package yggdrasil.muninn;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Muninn's reading of Bifrost's {@code <registry>/identity/activation-policy.json}: deny by default,
 * first match wins, a rule field that is absent, {@code null} or {@code "*"} matches anything (Bifrost
 * docs, activation authorization). Muninn implements the published format itself and imports no Bifrost
 * code.
 *
 * <p>Fail-closed like Bifrost's loader: an absent file grants nothing; a file that does not parse, a
 * {@code default} other than {@code "deny"}, a rule without id, principal or a known action, and a
 * principal holding both {@code approve} and {@code break_glass_approve} over overlapping resources are
 * refused.
 */
final class ActivationPolicy {

    static final String FILE = "activation-policy.json";
    private static final Set<String> ACTIONS = Set.of("activate", "approve", "break_glass_approve", "publish",
            "propose_command", "approve_command", "attest_work_order");
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private record Rule(String id, String principal, String action, String target, String kind, String ref) {
        boolean matches(String p, String a, String t, String k, String r) {
            return action.equals(a) && field(principal, p) && field(target, t) && field(kind, k) && field(ref, r);
        }
    }

    private final List<Rule> rules;

    private ActivationPolicy(List<Rule> rules) {
        this.rules = rules;
    }

    static ActivationPolicy load(Path registryDir) throws ProvenanceException {
        Path f = registryDir.resolve("identity").resolve(FILE);
        if (!Files.isRegularFile(f)) {
            return new ActivationPolicy(List.of());
        }
        JsonNode root;
        try {
            root = MAPPER.readTree(Files.readAllBytes(f));
        } catch (IOException e) {
            throw new ProvenanceException("policy refused: " + FILE + " does not parse", e);
        }
        if (root == null || !"deny".equals(root.path("default").asText(null))) {
            throw new ProvenanceException("policy refused: " + FILE + " default must be \"deny\"");
        }
        List<Rule> rules = new ArrayList<>();
        for (JsonNode r : root.path("rules")) {
            String id = text(r, "id");
            String principal = text(r, "principal");
            String action = text(r, "action");
            String normalized = action == null ? null : action.trim().toLowerCase(Locale.ROOT);
            if (id == null || principal == null || normalized == null || !ACTIONS.contains(normalized)) {
                throw new ProvenanceException("policy refused: rule " + id
                        + " needs an id, a principal and a known action (got action " + action + ")");
            }
            rules.add(new Rule(id, principal, normalized, text(r, "target"), text(r, "kind"), text(r, "ref")));
        }
        rejectDualApproveRole(rules);
        return new ActivationPolicy(List.copyOf(rules));
    }

    /** The id of the first rule that grants {@code action}, or {@code null} when none does. */
    String grant(String principal, String action, String target, String kind, String ref) {
        for (Rule r : rules) {
            if (r.matches(principal, action, target, kind, ref)) {
                return r.id();
            }
        }
        return null;
    }

    /**
     * A duty principal that can also approve normally could approve an emergency as an ordinary
     * activation, so Bifrost refuses such a policy and so does Muninn.
     */
    private static void rejectDualApproveRole(List<Rule> rules) throws ProvenanceException {
        for (Rule a : rules) {
            if (!"approve".equals(a.action())) {
                continue;
            }
            for (Rule b : rules) {
                if ("break_glass_approve".equals(b.action()) && a.principal().equals(b.principal())
                        && overlaps(a.target(), b.target()) && overlaps(a.kind(), b.kind())
                        && overlaps(a.ref(), b.ref())) {
                    throw new ProvenanceException("policy refused: principal '" + a.principal()
                            + "' holds both approve [" + a.id() + "] and break_glass_approve [" + b.id() + "]");
                }
            }
        }
    }

    private static boolean field(String rule, String actual) {
        return rule == null || "*".equals(rule) || rule.equals(actual);
    }

    private static boolean overlaps(String x, String y) {
        return x == null || y == null || "*".equals(x) || "*".equals(y) || x.equals(y);
    }

    private static String text(JsonNode n, String field) {
        JsonNode v = n.path(field);
        return v.isTextual() ? v.asText() : null;
    }
}
