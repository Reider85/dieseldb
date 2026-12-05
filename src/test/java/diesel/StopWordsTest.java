package diesel;

import diesel.fts.Language;
import diesel.fts.StopWords;
import diesel.fts.Tokenizer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class StopWordsTest {

    @Test
    void removesEnglishStopWord() {
        assertEquals(List.of("cat"), new Tokenizer(Language.EN).tokenize("the cat"));
    }

    @Test
    void removesAllStopWordOccurrences() {
        assertEquals(List.of("cat", "dog"), new Tokenizer(Language.EN).tokenize("the cat and the dog"));
    }

    @Test
    void removesRussianStopWord() {
        assertEquals(List.of("котик"), new Tokenizer(Language.RU).tokenize("и котик"));
    }

    @Test
    void exposesResourceBackedSets() {
        assertTrue(StopWords.contains(Language.EN, "the"));
        assertFalse(StopWords.contains(Language.EN, "cat"));
        assertFalse(StopWords.forLanguage(Language.RU).isEmpty());
    }

    @Test
    void acceptsCustomStopWords() {
        Tokenizer tokenizer = new Tokenizer(Language.EN, Set.of("cat"), false);
        assertEquals(List.of("the"), tokenizer.tokenize("the cat"));
        assertFalse(tokenizer.isStopWord("the"));
        assertTrue(tokenizer.isStopWord("cat"));
    }
}
