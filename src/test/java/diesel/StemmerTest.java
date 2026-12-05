package diesel;

import diesel.fts.Language;
import diesel.fts.Stemmer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Tag("query")
class StemmerTest {

    @Test
    void stemsRussianPresentParticiple() {
        assertEquals("бег", Stemmer.stem("бегущий", Language.RU));
    }

    @Test
    void stemsEnglishIngForm() {
        assertEquals("run", Stemmer.stem("running", Language.EN));
    }

    @Test
    void stemsRussianAdjectiveAndNoun() {
        assertEquals("красив", Stemmer.stem("красивый", Language.RU));
        assertEquals("машин", Stemmer.stem("машины", Language.RU));
    }

    @Test
    void stemsEnglishPlural() {
        assertEquals("jump", Stemmer.stem("jumps", Language.EN));
        assertEquals("dog", Stemmer.stem("dogs", Language.EN));
    }

    @Test
    void normalizesRussianYoAndCase() {
        assertEquals("бег", Stemmer.stem("БЕГУЩИЙ", Language.RU));
        assertEquals(Stemmer.stem("елка", Language.RU), Stemmer.stem("ёлка", Language.RU));
    }

    @Test
    void handlesEmptyInput() {
        assertEquals("", Stemmer.stem(null, Language.EN));
        assertEquals("", Stemmer.stem("", Language.RU));
    }
}
