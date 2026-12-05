package diesel.fts;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public final class StopWords {

    private static final Map<Language, Set<String>> CACHE = new ConcurrentHashMap<>();

    private StopWords() {
    }

    public static Set<String> forLanguage(Language language) {
        if (language == null) {
            throw new IllegalArgumentException("FTS language is required");
        }
        return CACHE.computeIfAbsent(language, StopWords::load);
    }

    public static boolean contains(Language language, String token) {
        return token != null && forLanguage(language).contains(token);
    }

    private static Set<String> load(Language language) {
        String resource = "/stopwords_" + language.code() + ".txt";
        try (InputStream in = StopWords.class.getResourceAsStream(resource)) {
            if (in == null) {
                throw new IllegalStateException("Missing FTS stop-word resource: " + resource);
            }
            Set<String> words = new LinkedHashSet<>();
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    String word = line.trim().toLowerCase(Locale.ROOT);
                    if (words.isEmpty() && !word.isEmpty() && word.charAt(0) == '\ufeff') {
                        word = word.substring(1).trim();
                    }
                    if (!word.isEmpty() && !word.startsWith("#")) {
                        words.add(word);
                    }
                }
            }
            return Collections.unmodifiableSet(words);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot read FTS stop-word resource: " + resource, e);
        }
    }
}
