package diesel;

import diesel.fts.Language;
import diesel.fts.TsVector;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class TsVectorTest {

    @Test
    void keepsRawPositionsWithStopWordGaps() {
        TsVector vector = TsVector.from("The quick brown fox", Language.EN);
        assertEquals(List.of(new TsVector.Entry("quick", 2), new TsVector.Entry("brown", 3),
                new TsVector.Entry("fox", 4)), vector.entries());
        assertEquals("'quick':2 'brown':3 'fox':4", vector.toString());
    }

    @Test
    void storesStemmedTerms() {
        TsVector vector = TsVector.from("running dogs", Language.EN);
        assertEquals(List.of("run", "dog"), vector.terms());
        assertEquals(2, vector.size());
    }

    @Test
    void handlesEmptyInput() {
        assertTrue(TsVector.from("", Language.EN).isEmpty());
        assertTrue(TsVector.from(null, Language.RU).isEmpty());
        assertTrue(new TsVector().entries().isEmpty());
    }
}
