package diesel;

import diesel.fts.Language;
import diesel.fts.Tokenizer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class TokenizerTest {

    @Test
    void tokenizesHelloWorld() {
        assertEquals(List.of("hello", "world"), new Tokenizer(Language.EN).tokenize("Hello, World!"));
    }

    @Test
    void lowercasesCyrillicAndLatin() {
        assertEquals(List.of("привет", "мир"), new Tokenizer(Language.RU).tokenize("Привет, МИР!"));
    }

    @Test
    void splitsPunctuationAndKeepsDigits() {
        assertEquals(List.of("abc", "123", "test", "example", "com"),
                new Tokenizer(Language.EN, null, false).tokenize("abc-123, test@example.com!"));
    }

    @Test
    void stemmingCanBeDisabled() {
        assertEquals(List.of("running", "jumps"),
                new Tokenizer(Language.EN, null, false).tokenize("running jumps"));
    }

    @Test
    void customStopWordsReplaceDefaults() {
        assertEquals(List.of("the"), new Tokenizer(Language.EN, Set.of("cat"), false).tokenize("the cat"));
    }

    @Test
    void nullAndEmptyTextProduceNoTokens() {
        Tokenizer tokenizer = new Tokenizer(Language.EN);
        assertTrue(tokenizer.tokenize(null).isEmpty());
        assertTrue(tokenizer.tokenize("").isEmpty());
    }

    @Test
    void lexemesCarryRawPositionsAndOffsets() {
        List<Tokenizer.Lexeme> lexemes = new Tokenizer(Language.EN, null, false).lexemes("Hello, World!");
        assertEquals(2, lexemes.size());
        assertEquals(new Tokenizer.Lexeme("hello", 1, 0), lexemes.get(0));
        assertEquals(new Tokenizer.Lexeme("world", 2, 7), lexemes.get(1));
    }
}
