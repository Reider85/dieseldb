package diesel;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class CodeStyleGuidePublishedTest {

    @Test
    void codeStyleGuideIsPublishedAndCoversJava21Patterns() throws IOException {
        Path guide = Path.of("docs", "code-style-guide.md");
        assertTrue(Files.exists(guide), "docs/code-style-guide.md should exist");
        String text = Files.readString(guide);
        assertTrue(text.contains("## Records"));
        assertTrue(text.contains("## Sealed hierarchies"));
        assertTrue(text.contains("## Pattern matching for switch"));
        assertTrue(text.contains("## Record patterns"));
        assertTrue(text.contains("scripts/tia-mapping.txt"));
    }
}
