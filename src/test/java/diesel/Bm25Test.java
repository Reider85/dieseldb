package diesel;

import diesel.fts.Bm25Calculator;
import diesel.fts.InvertedIndex;
import diesel.fts.Language;
import diesel.fts.RelevanceScorer;
import diesel.fts.TsQuery;
import diesel.fts.TsQueryParser;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class Bm25Test {

    @Test
    void exactRepeatedMatchesRankAbovePartialOnes() {
        List<String> documents = List.of(
                "alpha beta gamma delta",
                "alpha alpha alpha beta",
                "alpha beta epsilon zeta");
        RelevanceScorer scorer = RelevanceScorer.fromTexts(documents, Language.EN);
        TsQuery query = TsQueryParser.parse("alpha", Language.EN, true);

        double repeated = scorer.score(documents.get(1), query);
        double single = scorer.score(documents.get(0), query);

        assertTrue(repeated > single, "repeated alpha should outrank a single alpha: " + repeated + " vs " + single);
        assertTrue(single > 0.0);
    }

    @Test
    void rareTermsScoreHigherThanCommonTerms() {
        List<String> documents = List.of(
                "alpha needle beta",
                "alpha gamma delta",
                "alpha epsilon needle",
                "alpha zeta needle");
        RelevanceScorer scorer = RelevanceScorer.fromTexts(documents, Language.EN);
        String text = "alpha needle beta";

        assertTrue(scorer.score(text, TsQueryParser.parse("needle", Language.EN, true))
                > scorer.score(text, TsQueryParser.parse("alpha", Language.EN, true)));
        assertTrue(Bm25Calculator.idf(1, 100) > Bm25Calculator.idf(50, 100));
    }

    @Test
    void shorterDocumentsRankHigherForTheSameTermFrequency() {
        List<String> documents = List.of(
                "needle alpha",
                "needle alpha beta gamma delta epsilon zeta eta theta iota kappa");
        RelevanceScorer scorer = RelevanceScorer.fromTexts(documents, Language.EN);
        TsQuery query = TsQueryParser.parse("needle", Language.EN, true);

        assertTrue(scorer.score(documents.get(0), query) > scorer.score(documents.get(1), query));
    }

    @Test
    void booleanQueriesScoreOnlyPositiveTerms() {
        List<String> documents = List.of("alpha beta", "alpha gamma", "beta gamma");
        RelevanceScorer scorer = RelevanceScorer.fromTexts(documents, Language.EN);
        TsQuery query = TsQueryParser.parse("alpha & !gamma", Language.EN, false);

        assertEquals(java.util.Set.of("alpha"), RelevanceScorer.positiveTerms(query));
        assertTrue(scorer.score("alpha beta", query) > 0.0);
        assertEquals(0.0, scorer.score("gamma only", query));
    }

    @Test
    void indexStatisticsFeedTheCalculator() {
        InvertedIndex index = new InvertedIndex(Language.EN);
        index.add("alpha beta beta", 0);
        index.add("alpha gamma", 1);

        assertEquals(2, index.documentFrequency("alpha"));
        assertEquals(1, index.documentFrequency("gamma"));
        assertEquals(2, index.termFrequency("beta", 0));
        assertEquals(0, index.termFrequency("beta", 1));
        assertEquals(3, index.documentLength(0));
        assertEquals(2, index.documentLength(1));
        assertEquals(2.5, index.averageDocumentLength());
        assertTrue(Bm25Calculator.score(2, 1, 2, 3, 2.5) > Bm25Calculator.score(1, 1, 2, 3, 2.5));

        index.remove("alpha beta beta", 0);
        assertEquals(1, index.documentFrequency("alpha"));
        assertEquals(2.0, index.averageDocumentLength());
    }
}
