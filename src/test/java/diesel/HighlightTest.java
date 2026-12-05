package diesel;

import diesel.fts.Highlighter;
import diesel.fts.Language;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class HighlightTest {

    private final Highlighter highlighter = new Highlighter();

    @Test
    void wrapsMatchedTermInBoldTags() {
        assertEquals("The quick brown <b>fox</b> jumps",
                highlighter.highlight("The quick brown fox jumps", Set.of("fox"), Language.EN));
    }

    @Test
    void highlightsSeveralTermsAndRepeatedOccurrences() {
        assertEquals("<b>alpha</b> beta <b>gamma</b> <b>alpha</b>",
                highlighter.highlight("alpha beta gamma alpha",
                        List.of("alpha", "gamma"), Language.EN));
    }

    @Test
    void matchesStemmedTermsCaseInsensitively() {
        assertEquals("<b>Running</b> dogs <b>run</b>",
                highlighter.highlight("Running dogs run", Set.of("run"), Language.EN));
    }

    @Test
    void truncatesAroundTheFirstMatchWithinMaxLength() {
        String prefix = "word ".repeat(30);
        String text = prefix + "needle tail words here and more words after that";
        String snippet = highlighter.highlight(text, Set.of("needle"), Language.EN, 40);

        assertTrue(snippet.startsWith("..."), snippet);
        assertTrue(snippet.endsWith("..."), snippet);
        assertTrue(snippet.contains("<b>needle</b>"), snippet);
        assertTrue(snippet.length() < text.length(), snippet);
        assertFalse(snippet.contains("<b>word</b>"), snippet);
    }

    @Test
    void returnsPlainTextWhenNothingMatches() {
        assertEquals("hello world", highlighter.highlight("hello world", Set.of("missing"), Language.EN));
        assertEquals("", highlighter.highlight(null, Set.of("missing"), Language.EN));
    }
}
