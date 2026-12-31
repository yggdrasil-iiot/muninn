package yggdrasil.muninn;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Resolves an equipment instance to its ISA-95 location path from the equipment hierarchy
 * (contract 2.23.0) Bifrost publishes in a mapping release. Muninn's own reader — no Bifrost code.
 *
 * <p>Chain, each link checked by raw-byte SHA-256 the way any consumer outside Bifrost verifies a
 * release: {@code heads/<stream>.json} names {@code releases/<id>/<version>/release.json} and its
 * digest; {@code release.json} lists every payload file with its digest; the payload's
 * {@code proposal.json} names the one {@code equipment-hierarchy} file. Any break refuses.
 *
 * <p>Then the two attestations Bifrost writes for the release, each checked when present
 * ({@link MappingAttestation}): the approval, {@code attestations/<approvalId>.dsse.json}, and the head,
 * {@code head-attestations/<stream>.dsse.json}. One that is present and fails refuses; with
 * {@code requireAttestation} a missing one refuses too. Keys and policy are read from the registry root,
 * the parent of {@code mappingsDir}. With a floor file ({@link HeadFloor}) a head version lower than one
 * trusted before refuses.
 *
 * <p>The path is the {@code equipmentInstanceId}s from the root down to the instance, joined by
 * {@code ':'} — the Sparkplug {@code device_id} form UMH's Sparkplug B input reads as a location
 * path (Modified Parris Method: {@code a:b:c} becomes {@code a.b.c}). An ID that contains
 * {@code '/'} cannot be a Sparkplug topic token and one that contains {@code '.'} would be read as
 * an extra level, so either refuses rather than being rewritten.
 */
public final class HierarchyLocator {

    static final String KIND = "equipment-hierarchy";
    static final String SCHEMA_VERSION = "2.23.0";
    static final int MAX_DEPTH = 64;

    private static final Pattern SHA256 = Pattern.compile("[0-9a-f]{64}");
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private HierarchyLocator() {
    }

    /**
     * A resolved location. {@code approvalId} is null when the approval is unsigned, {@code head} when the
     * head is unsigned.
     */
    public record Location(String device, String approvalId, MappingAttestation.Head head, Proof proof) {
    }

    /** What a location was verified from; an envelope is null when that attestation was absent. */
    record Proof(byte[] headBytes, JsonNode head, JsonNode release, byte[] approval, byte[] headAttestation) {
    }

    /** Which attestations one process has verified, whatever else was wrong at the time: none is dispensable later. */
    static final class Signed {
        private boolean approval;
        private boolean head;
    }

    /** Location of {@code equipmentInstanceId} in the hierarchy published on {@code stream}. */
    public static Location locate(Path mappingsDir, String stream, String equipmentInstanceId,
            boolean requireAttestation, Path floorFile, Instant now) throws ProvenanceException {
        HeadFloor floor = floorFile == null ? null : new HeadFloor(floorFile, stream);
        Location loc = locate(new RegistryReads(), mappingsDir, stream, equipmentInstanceId, requireAttestation, floor,
                null, new Signed(), () -> now);
        if (floor != null) {
            floor.commit(() -> holds(loc, null, now));
        }
        return loc;
    }

    /**
     * The same, but the floor is only compared: the caller commits it once it accepts the location.
     *
     * <p>That the head attestation does not hold at {@code now} is said only when nothing else is wrong.
     *
     * @param last what this process verified last, or null
     * @param signed what it has seen signed, and is not accepted unsigned any more
     */
    static Location locate(RegistryReads reads, Path mappingsDir, String stream, String equipmentInstanceId,
            boolean requireAttestation, HeadFloor floor, Location last, Signed signed, Supplier<Instant> now)
            throws ProvenanceException {
        segment(stream);
        byte[] headBytes = read(mappingsDir.resolve("heads").resolve(stream + ".json"));
        JsonNode head = json(headBytes, "head " + stream);
        String id = segment(text(head, "id"));
        String version = segment(text(head, "version"));
        if (!SHA256.matcher(text(head, "sha256")).matches()) {
            throw new ProvenanceException("malformed sha256 in head " + stream);
        }
        byte[] envelope = RegistryReads.optional(mappingsDir.resolve("head-attestations").resolve(stream + ".dsse.json"));
        // Before anything of the new release is judged: until it is attested, it is no candidate.
        if (envelope != null && last != null && Arrays.equals(envelope, last.proof().headAttestation())
                && !Arrays.equals(headBytes, last.proof().headBytes()) && unfinished(mappingsDir, stream, headBytes)) {
            throw new RegistryUnreadableException("the publication of " + id + "@" + version + " on " + stream
                    + " did not finish: its head has no attestation yet; run Bifrost's 'mapping recover'");
        }
        Path releaseDir = mappingsDir.resolve("releases").resolve(id).resolve(version);

        byte[] releaseBytes = read(releaseDir.resolve("release.json"));
        verify(releaseBytes, text(head, "sha256"), "release.json of " + id + "@" + version);
        JsonNode release = json(releaseBytes, "release.json");
        if (!stream.equals(release.path("streamId").asText())) {
            throw new ProvenanceException("release " + id + "@" + version + " is not on stream " + stream);
        }

        Map<String, String> files = new HashMap<>();
        for (JsonNode f : release.path("files")) {
            files.put(text(f, "path"), text(f, "sha256"));
        }

        JsonNode proposal = json(payload(releaseDir, files, "proposal.json"), "proposal.json");
        List<JsonNode> hierarchies = new ArrayList<>();
        for (JsonNode e : proposal.path("files")) {
            if (KIND.equals(e.path("kind").asText())) {
                hierarchies.add(e);
            }
        }
        if (hierarchies.size() != 1) {
            throw new ProvenanceException("release " + id + "@" + version + " has "
                    + hierarchies.size() + " equipment hierarchies, expected 1");
        }
        JsonNode hierarchy = json(payload(releaseDir, files, text(hierarchies.get(0), "path")), KIND);
        if (!KIND.equals(hierarchy.path("kind").asText())
                || !SCHEMA_VERSION.equals(hierarchy.path("schemaVersion").asText())) {
            throw new ProvenanceException("not an equipment-hierarchy " + SCHEMA_VERSION + " document");
        }
        String device = path(hierarchy, equipmentInstanceId);
        if (last != null && !last.device().equals(device)) {
            throw new ProvenanceException("the hierarchy moved this instance from device " + last.device() + " to "
                    + device);
        }

        Path registryDir = registryDir(mappingsDir);
        String approvalId = segment(text(release.path("approval").path("payload"), "approvalId"));
        Path approvalFile = mappingsDir.resolve("attestations").resolve(approvalId + ".dsse.json");
        byte[] approval = RegistryReads.optional(approvalFile);
        String approved = null;
        if (approval != null) {
            approved = MappingAttestation.approval(reads, registryDir, release, approval);
            signed.approval = true;
        } else if (requireAttestation || signed.approval) {
            throw new RegistryUnreadableException("release " + id + "@" + version + " has no approval attestation");
        }
        MappingAttestation.Head attested = null;
        if (envelope != null) {
            attested = MappingAttestation.head(reads, registryDir, stream, headBytes, head, release, envelope);
            signed.head = true;
        } else if (requireAttestation) {
            throw new RegistryUnreadableException("head of " + stream + " is unsigned (no head attestation)");
        }
        if (envelope == null && signed.head) {
            throw new RegistryUnreadableException("head of " + stream + " has lost its attestation");
        }
        if (floor != null) {
            floor.check(attested, headBytes);
        }
        Location loc = new Location(device, approved, attested,
                new Proof(headBytes, head, release, approval, envelope));
        holds(loc, last, now.get());   // the time after all the reading, which may have been slow
        return loc;
    }

    /** Whether the head attestation of {@code loc}, if it has one, holds at {@code now}. */
    static void holds(Location loc, Location last, Instant now) throws ProvenanceException {
        if (loc.head() == null) {
            return;
        }
        try {
            MappingAttestation.holds(loc.head(), now);
        } catch (HeadProofExpiredException e) {
            if (e.early && (last == null
                    || !Arrays.equals(loc.proof().headAttestation(), last.proof().headAttestation()))) {
                throw new ProvenanceException(e.getMessage(), e);   // a new proof is wrong, not this clock
            }
            throw e;
        }
    }

    private static Path registryDir(Path mappingsDir) throws ProvenanceException {
        Path d = mappingsDir.toAbsolutePath().normalize().getParent();
        if (d == null) {
            throw new ProvenanceException("mappings directory " + mappingsDir + " has no registry root");
        }
        return d;
    }

    /**
     * Whether Bifrost's publication journal names exactly this head: the file is, byte for byte, what Bifrost writes
     * for it, which is also what the attestation to come covers. A journal that does not parse names none.
     */
    private static boolean unfinished(Path mappingsDir, String stream, byte[] headBytes) throws ProvenanceException {
        List<Path> journals;
        try (Stream<Path> files = Files.list(mappingsDir.resolve("transactions"))) {
            journals = files.filter(f -> f.getFileName().toString().endsWith(".json")).toList();
        } catch (NoSuchFileException e) {
            return false;
        } catch (IOException | UncheckedIOException e) {
            throw new RegistryUnreadableException("failed to read the publication journal: " + e, e);
        }
        for (Path f : journals) {
            try {
                JsonNode j = RegistryReads.STRICT.readTree(RegistryReads.required(f));
                if ("mapping-publication-intent".equals(j.path("kind").textValue())
                        && stream.equals(j.path("streamId").textValue())
                        && Arrays.equals(headBytes, MAPPER.writeValueAsBytes(MAPPER.createObjectNode()
                                .put("id", j.path("id").textValue()).put("sha256", j.path("sha256").textValue())
                                .put("version", j.path("releaseVersion").textValue())))) {
                    return true;
                }
            } catch (RegistryUnreadableException e) {
                throw e;
            } catch (IOException | ProvenanceException e) {   // no JSON, or no regular file
                continue;
            }
        }
        return false;
    }

    /** What the present keys and policy can be asked about a verified location. */
    static List<EdgeSession.Question> questions(Path mappingsDir, String stream, Location loc) {
        Proof p = loc.proof();
        List<EdgeSession.Question> asked = new ArrayList<>();
        if (p.approval() != null) {
            asked.add(new EdgeSession.Question("approval signatures", Sha256.hex(p.approval()),
                    reads -> MappingAttestation.approval(reads, registryDir(mappingsDir), p.release(), p.approval())));
        }
        if (p.headAttestation() != null) {
            String id = Sha256.hex(p.headAttestation());
            asked.add(new EdgeSession.Question("head grants", id, reads -> MappingAttestation.granted(reads,
                    registryDir(mappingsDir), stream, loc.head().publishedBy(), loc.head().approvedBy())));
            asked.add(new EdgeSession.Question("head signatures", id, reads -> MappingAttestation.headSigned(reads,
                    registryDir(mappingsDir), stream, p.headBytes(), p.head(), p.release(), p.headAttestation())));
        }
        return asked;
    }

    /** Root-to-node IDs joined by {@code ':'}; refuses unknown nodes, broken parents, cycles, bad IDs. */
    static String path(JsonNode hierarchy, String equipmentInstanceId) throws ProvenanceException {
        Map<String, JsonNode> byId = new HashMap<>();
        for (JsonNode n : hierarchy.path("nodes")) {
            if (byId.putIfAbsent(n.path("equipmentInstanceId").asText(), n) != null) {
                throw new ProvenanceException("duplicate equipment node " + n.path("equipmentInstanceId").asText());
            }
        }
        if (!byId.containsKey(equipmentInstanceId)) {
            throw new ProvenanceException("equipment " + equipmentInstanceId + " is not in the hierarchy");
        }
        Deque<String> ids = new ArrayDeque<>();
        Set<String> seen = new HashSet<>();
        String current = equipmentInstanceId;
        while (current != null) {
            JsonNode node = byId.get(current);
            if (node == null) {
                throw new ProvenanceException("parent " + current + " is not in the hierarchy");
            }
            if (!seen.add(current)) {
                throw new ProvenanceException("cycle in the hierarchy at " + current);
            }
            if (seen.size() > MAX_DEPTH) {
                throw new ProvenanceException("hierarchy deeper than " + MAX_DEPTH);
            }
            if (current.isEmpty() || current.contains("/") || current.contains(".")
                    || current.contains(":") || current.contains("+") || current.contains("#")) {
                throw new ProvenanceException("equipment id '" + current + "' cannot be a location level");
            }
            ids.addFirst(current);
            JsonNode parent = node.path("parentEquipmentInstanceId");
            current = parent.isNull() || parent.isMissingNode() ? null : parent.asText();
        }
        return String.join(":", ids);
    }

    private static byte[] payload(Path releaseDir, Map<String, String> files, String rel)
            throws ProvenanceException {
        String listed = files.get("payload/" + rel);
        if (listed == null) {
            throw new ProvenanceException("release.json does not list payload/" + rel);
        }
        byte[] bytes = read(releaseDir.resolve("payload").resolve(rel));
        verify(bytes, listed, "payload/" + rel);
        return bytes;
    }

    /** A head names one directory level; anything that could leave {@code mappingsDir} refuses. */
    private static String segment(String s) throws ProvenanceException {
        if (s.isEmpty() || s.contains("/") || s.contains("\\") || s.contains("..")) {
            throw new ProvenanceException("'" + s + "' is not a single path segment");
        }
        return s;
    }

    private static void verify(byte[] bytes, String expected, String what) throws ProvenanceException {
        String computed = Sha256.hex(bytes);
        if (!computed.equals(expected)) {
            throw new ProvenanceException("provenance mismatch on " + what + ": computed " + computed
                    + " != listed " + expected);
        }
    }

    private static byte[] read(Path file) throws ProvenanceException {
        return RegistryReads.required(file);
    }

    private static JsonNode json(byte[] bytes, String what) throws ProvenanceException {
        try {
            return MAPPER.readTree(bytes);
        } catch (IOException e) {
            throw new ProvenanceException("malformed " + what, e);
        }
    }

    private static String text(JsonNode node, String field) throws ProvenanceException {
        JsonNode v = node.path(field);
        if (!v.isTextual() || v.asText().isEmpty()) {
            throw new ProvenanceException("missing field " + field);
        }
        return v.asText();
    }
}
