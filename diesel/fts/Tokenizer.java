package diesel.fts;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

public final class Tokenizer implements Serializable {

    public record Lexeme(String term, int position, int startOffset) {
    }

    private final Language language;
    private final Set<String> stopWords;
    private final boolean stemming;

    public Tokenizer(Language language) {
        this(language, null, true);
    }

    public Tokenizer(Language language, Set<String> stopWords) {
        this(language, stopWords, true);
    }

    public Tokenizer(Language language, Set<String> stopWords, boolean stemming) {
        if (language == null) {
            throw new IllegalArgumentException("FTS language is required");
        }
        this.language = language;
        Set<String> configured = stopWords == null ? StopWords.forLanguage(language) : stopWords;
        Set<String> normalized = new LinkedHashSet<>();
        for (String word : configured) {
            if (word != null && !word.isBlank()) {
                normalized.add(word.trim().toLowerCase(Locale.ROOT));
            }
        }
        this.stopWords = Collections.unmodifiableSet(normalized);
        this.stemming = stemming;
    }

    public Language language() {
        return language;
    }

    public boolean isStopWord(String term) {
        return term != null && stopWords.contains(term.toLowerCase(Locale.ROOT));
    }

    public String stem(String term) {
        return stemming ? Stemmer.stem(term, language) : term;
    }

    public List<Lexeme> lexemes(String text) {
        if (text == null || text.isEmpty()) {
            return List.of();
        }
        List<Lexeme> result = new ArrayList<>();
        int position = 0;
        int i = 0;
        while (i < text.length()) {
            int codePoint = text.codePointAt(i);
            if (!isTokenCharacter(codePoint)) {
                i += Character.charCount(codePoint);
                continue;
            }
            int start = i;
            i = tokenEnd(text, start);
            position++;
            addLexeme(result, text, start, i, position);
        }
        return List.copyOf(result);
    }

    private void addLexeme(List<Lexeme> result, String text, int start, int end, int position) {
        String term = text.substring(start, end).toLowerCase(Locale.ROOT);
        if (!isStopWord(term)) {
            String lexeme = stem(term);
            // Prompt 50 (java:S2259): stem() is declared nullable.
            if (lexeme != null && !lexeme.isEmpty()) {
                result.add(new Lexeme(lexeme, position, start));
            }
        }
    }

    public List<String> tokenize(String text) {
        List<Lexeme> lexemes = lexemes(text);
        List<String> terms = new ArrayList<>(lexemes.size());
        for (Lexeme lexeme : lexemes) {
            terms.add(lexeme.term());
        }
        return List.copyOf(terms);
    }

    public List<int[]> matchRanges(String text, Collection<String> terms) {
        if (text == null || text.isEmpty() || terms == null || terms.isEmpty()) {
            return List.of();
        }
        Set<String> wanted = normalizeTerms(terms);
        if (wanted.isEmpty()) {
            return List.of();
        }
        List<int[]> ranges = new ArrayList<>();
        for (Lexeme lexeme : lexemes(text)) {
            if (wanted.contains(lexeme.term())) {
                ranges.add(new int[]{lexeme.startOffset(), tokenEnd(text, lexeme.startOffset())});
            }
        }
        ranges.sort(Comparator.comparingInt(range -> range[0]));
        return mergeRanges(ranges);
    }

    private Set<String> normalizeTerms(Collection<String> terms) {
        Set<String> wanted = new HashSet<>();
        for (String term : terms) {
            if (term != null && !term.isEmpty()) {
                wanted.add(stem(term.toLowerCase(Locale.ROOT)));
            }
        }
        return wanted;
    }

    private static int tokenEnd(String text, int start) {
        int end = start;
        while (end < text.length()) {
            int codePoint = text.codePointAt(end);
            if (!isTokenCharacter(codePoint)) {
                break;
            }
            end += Character.charCount(codePoint);
        }
        return end;
    }

    private static List<int[]> mergeRanges(List<int[]> ranges) {
        List<int[]> merged = new ArrayList<>();
        for (int[] range : ranges) {
            if (!merged.isEmpty() && range[0] <= merged.get(merged.size() - 1)[1]) {
                int[] last = merged.get(merged.size() - 1);
                last[1] = Math.max(last[1], range[1]);
            } else {
                merged.add(range);
            }
        }
        return List.copyOf(merged);
    }

    private static boolean isTokenCharacter(int codePoint) {
        return Character.isLetterOrDigit(codePoint)
                || Character.getType(codePoint) == Character.NON_SPACING_MARK
                || Character.getType(codePoint) == Character.COMBINING_SPACING_MARK;
    }
}
