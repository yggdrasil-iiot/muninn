package yggdrasil.muninn;

import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Every verification of one process: the definition first, then the hierarchy. A refused definition (bad
 * provenance, or not a UDT) stops here, before the hierarchy is read or its floor file written.
 *
 * <p>It remembers what it verified before (SB8): what was signed once is not accepted unsigned later, the
 * device stays the same, and the head floor rises only once every other check has passed. A registry that cannot
 * be read does not hide a key or a grant that is gone. One thread at a time.
 */
final class RegistryVerifier implements EdgeSession.Verifier {

    private final Path registryDir;
    private final String ref;
    private final String version;
    private final String[] hierarchy;
    private final HeadFloor floor;
    private final boolean requireRecipe;
    private final boolean requireHierarchy;
    /** Why this process could not use a definition, or null. Set before the session starts. */
    Function<UdtDefinition, String> unusable = d -> null;
    Supplier<Instant> now = Instant::now;

    /** Verified last, even when the hierarchy after it was refused. */
    private VerifiedDefinition recipe;
    /** Whether one had an attestation that verified, whatever the hierarchy after it said. */
    private boolean signedRecipe;
    private HierarchyLocator.Location last;
    private final HierarchyLocator.Signed signed = new HierarchyLocator.Signed();

    /** @param hierarchy mappings directory, stream and equipment instance, or null */
    RegistryVerifier(Path registryDir, String ref, String version, String[] hierarchy, Path floor,
            boolean requireRecipe, boolean requireHierarchy) {
        this.registryDir = registryDir;
        this.ref = ref;
        this.version = version;
        this.hierarchy = hierarchy;
        this.floor = floor == null ? null : new HeadFloor(floor, hierarchy[1]);
        this.requireRecipe = requireRecipe;
        this.requireHierarchy = requireHierarchy;
    }

    VerifiedDefinition recipe() {
        return recipe;
    }

    HierarchyLocator.Location location() {
        return last;
    }

    private List<EdgeSession.Question> questions(VerifiedDefinition r, HierarchyLocator.Location loc) {
        List<EdgeSession.Question> asked = new ArrayList<>();
        if (r.publisher() != null) {
            String id = Sha256.hex(r.envelope());
            asked.add(new EdgeSession.Question("recipe grant", id, reads -> PublisherAttestation.granted(reads,
                    registryDir, r.publisher(), r.manifest(), ref)));
            asked.add(new EdgeSession.Question("recipe signature", id, reads -> PublisherAttestation.signed(reads,
                    registryDir, ref, version, r.bytes(), r.manifestBytes(), r.manifest(), r.envelope())));
        }
        if (loc != null) {
            asked.addAll(HierarchyLocator.questions(Path.of(hierarchy[0]), hierarchy[1], loc));
        }
        return List.copyOf(asked);
    }

    @Override
    public EdgeSession.Birth verify() throws ProvenanceException {
        RegistryReads reads = new RegistryReads();
        VerifiedDefinition v = ProvenanceVerifier.verify(reads, registryDir, ref, version,
                requireRecipe || signedRecipe);
        recipe = v;
        signedRecipe |= v.publisher() != null;
        UdtDefinition d;
        try {
            d = DefinitionJson.fromBytes(v.bytes());
        } catch (Exception e) {
            throw new ProvenanceException("governed definition does not parse", e);
        }
        String why = unusable.apply(d);
        if (why != null) {
            throw new ProvenanceException(why);
        }
        HierarchyLocator.Location loc = null;
        if (hierarchy != null) {
            loc = HierarchyLocator.locate(reads, Path.of(hierarchy[0]), hierarchy[1], hierarchy[2], requireHierarchy,
                    floor, last, signed, now);
            if (floor != null) {
                HierarchyLocator.Location found = loc;
                floor.commit(() -> HierarchyLocator.holds(found, last, now.get()));
                HierarchyLocator.holds(found, last, now.get());   // the record may have been slow to write
            }
        }
        last = loc;
        return new EdgeSession.Birth(v.bytes(), d, loc == null ? null : loc.device(), loc == null ? null : loc.head(),
                questions(v, loc));
    }
}
