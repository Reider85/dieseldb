package diesel.fts;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.ToIntFunction;

public final class RelevanceScorer {

    private final InvertedIndex index;
    private final Tokenizer tokenizer;

    public RelevanceScorer(InvertedIndex index, Language language) {
        this.index = Objects.requireNonNull(index, "index");
        this.tokenizer = new Tokenizer(language == null ? index.language() : language);
    }

    public static RelevanceScorer fromTexts(List<String> texts, Language language) {
        InvertedIndex index = new InvertedIndex(language);
        if (texts != null) {
            for (int i = 0; i < texts.size(); i++) {
                String text = texts.get(i);
                if (text != null) {
                    index.add(text, i);
                }
            }
        }
        return new RelevanceScorer(index, language);
    }

    public double score(String text, TsQuery query) {
        if (text == null || text.isEmpty() || query == null || query.isEmpty()) {
            return 0.0;
        }
        Set<String> terms = positiveTerms(query);
        if (terms.isEmpty()) {
            return 0.0;
        }
        Map<String, Integer> counts = new HashMap<>();
        int documentLength = 0;
        for (Tokenizer.Lexeme lexeme : tokenizer.lexemes(text)) {
            documentLength++;
            counts.merge(lexeme.term(), 1, Integer::sum);
        }
        return scoreTerms(terms, term -> counts.getOrDefault(term, 0), documentLength);
    }

    public double score(int rowId, TsQuery query) {
        if (query == null || query.isEmpty()) {
            return 0.0;
        }
        Set<String> terms = positiveTerms(query);
        if (terms.isEmpty()) {
            return 0.0;
        }
        return scoreTerms(terms, term -> index.termFrequency(term, rowId), index.documentLength(rowId));
    }

    public static Set<String> positiveTerms(TsQuery query) {
        Set<String> terms = new LinkedHashSet<>();
        collectTerms(query, terms);
        return terms;
    }

    private static void collectTerms(TsQuery query, Set<String> terms) {
        if (query == null) {
            return;
        }
        switch (query.kind()) {
            case TERM -> {
                if (!query.terms().isEmpty()) {
                    terms.add(query.terms().get(0));
                }
            }
            case PHRASE -> terms.addAll(query.terms());
            case AND, OR -> query.children().forEach(child -> collectTerms(child, terms));
            case EMPTY, NOT -> {
                // intentionally empty: empty and negated queries contribute no positive terms
            }
        }
    }

    private double scoreTerms(Set<String> terms, ToIntFunction<String> termFrequency, int documentLength) {
        int documentCount = index.indexedRowCount();
        double averageLength = index.averageDocumentLength();
        double total = 0.0;
        for (String term : terms) {
            total += Bm25Calculator.score(termFrequency.applyAsInt(term), index.documentFrequency(term),
                    documentCount, documentLength, averageLength);
        }
        return total;
    }
}
