package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.eclipse.tahu.message.model.MetricDataType;
import org.junit.jupiter.api.Test;

/**
 * Egress governance: a sample is birthed only if the governed def has a member
 * matching by NAME and TYPE. Type match compares the def's String literal (e.g.
 * "Double") against the Tahu constant's {@code .toString()} — case-sensitive.
 */
class EgressValidatorTest {

    private static final UdtDefinition MIXER = new UdtDefinition(
            "Line1-Mixer", "1.0.0",
            List.of(
                    new Member("Rpm", "Double", null, null),
                    new Member("Running", "Boolean", null, null),
                    new Member("Secret", "Double", null, null)),
            List.of(), null);

    @Test
    void conformantSampleIsAdmitted() {
        assertTrue(EgressValidator.conformant(
                new SampledMember("Rpm", MetricDataType.Double, 1535.0, 0L, null, null), MIXER));
    }

    @Test
    void unknownMemberIsDropped() {
        assertFalse(EgressValidator.conformant(
                new SampledMember("Ghost", MetricDataType.Double, 0.0, 0L, null, null), MIXER));
    }

    @Test
    void typeMismatchIsDropped() {
        // The --inject-bogus shape: right name, wrong type.
        assertFalse(EgressValidator.conformant(
                new SampledMember("Secret", MetricDataType.String, "x", 0L, null, null), MIXER));
    }

    // --- Q-wire v1, W6 ---

    @Test
    void missingReadingWithDeclaredNameAndTypeIsConformant() {
        for (String reason : SampledMember.REASONS) {
            assertTrue(EgressValidator.conformant(
                    SampledMember.missing("Rpm", MetricDataType.Double, reason, null, null, null), MIXER), reason);
        }
    }

    @Test
    void missingReadingIsStillJudgedByNameAndType() {
        assertFalse(EgressValidator.conformant(
                SampledMember.missing("Ghost", MetricDataType.Double, SampledMember.READ_FAILED, null, null, null),
                MIXER));
        assertFalse(EgressValidator.conformant(
                SampledMember.missing("Secret", MetricDataType.String, SampledMember.VALUE_ABSENT,
                        0x80000000L, null, null), MIXER));
    }

    @Test
    void missingReadingWithoutTypeTakesTheDeclaredDatatype() {
        SampledMember untyped = SampledMember.missing("Running", null, SampledMember.READ_FAILED, null, null, null);
        assertFalse(EgressValidator.conformant(untyped, MIXER));
        SampledMember declared = EgressValidator.declared(untyped, MIXER);
        assertEquals(SampledMember.missing("Running", MetricDataType.Boolean, SampledMember.READ_FAILED, null, null, null),
                declared);
        assertTrue(EgressValidator.conformant(declared, MIXER));
    }

    @Test
    void declaredLeavesEverythingElseAlone() {
        SampledMember present = new SampledMember("Rpm", MetricDataType.Double, 1535.0, 0L, null, null);
        assertSame(present, EgressValidator.declared(present, MIXER));
        SampledMember typed = SampledMember.missing("Rpm", MetricDataType.String, SampledMember.TYPE_MISMATCH,
                0L, null, null);
        assertSame(typed, EgressValidator.declared(typed, MIXER), "a type that was read is never replaced");
        SampledMember ghost = SampledMember.missing("Ghost", null, SampledMember.READ_FAILED, null, null, null);
        assertSame(ghost, EgressValidator.declared(ghost, MIXER));
        assertFalse(EgressValidator.conformant(ghost, MIXER));
    }
}
