package yggdrasil.muninn;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

/** M2-01: each allow flag narrows only its own input; with no flag both inputs must be signed. */
class TrustFlagsTest {

    @Test
    void withNoFlagBothInputsMustBeSigned() {
        assertEquals(new MuninnMain.Trust(true, true), MuninnMain.Trust.of(false, false, false));
        assertEquals(new MuninnMain.Trust(true, true), MuninnMain.Trust.of(true, false, false));
    }

    @Test
    void allowingAnUnsignedRecipeStillRequiresASignedHierarchy() {
        assertEquals(new MuninnMain.Trust(false, true), MuninnMain.Trust.of(false, true, false));
        assertEquals(new MuninnMain.Trust(false, true), MuninnMain.Trust.of(true, true, false));
    }

    @Test
    void allowingAnUnsignedHierarchyStillRequiresASignedRecipe() {
        assertEquals(new MuninnMain.Trust(true, false), MuninnMain.Trust.of(false, false, true));
        assertEquals(new MuninnMain.Trust(true, false), MuninnMain.Trust.of(true, false, true));
    }

    @Test
    void bothFlagsTogetherAllowBothUnsignedInputs() {
        assertEquals(new MuninnMain.Trust(false, false), MuninnMain.Trust.of(false, true, true));
    }
}
