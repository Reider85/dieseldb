package diesel;

import diesel.fts.InvertedIndex;
import diesel.fts.Language;
import diesel.fts.TsQuery;
import diesel.fts.TsQueryParser;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class FtsIndexTest {

    @Test
    void searchesOneMillionDocumentsWithinFiftyMilliseconds() {
        InvertedIndex index = new InvertedIndex(Language.EN);
        for (int i = 0; i < 1_000_000; i++) {
            index.add(i % 10 == 0 ? "needle" : "hay", i);
        }
        assertEquals(1_000_000, index.indexedRowCount());

        TsQuery query = TsQueryParser.parse("needle", Language.EN, true);
        index.search(query);

        long started = System.nanoTime();
        List<Integer> hits = index.search(query);
        long elapsedMs = (System.nanoTime() - started) / 1_000_000;

        assertTrue(elapsedMs < 50, "search took " + elapsedMs + " ms for 1M documents");
        assertEquals(100_000, hits.size());
        assertEquals(List.of(0, 10, 20, 30, 40, 50, 60, 70, 80, 90), hits.subList(0, 10));
    }

    @Test
    void indexesMultipleTermsPerDocument() {
        InvertedIndex index = new InvertedIndex(Language.EN);
        index.add("running dogs", 0);
        index.add("walking cats", 1);
        assertEquals(List.of(0), index.search(TsQuery.term("run")));
        assertEquals(List.of(1), index.search(TsQuery.term("cat")));
        assertEquals(List.of(0, 1), index.search(TsQuery.or(List.of(
                TsQuery.term("run"), TsQuery.term("cat")))));
    }

    @Test
    void removesRowsFromAllPostings() {
        InvertedIndex index = new InvertedIndex(Language.EN);
        index.add("alpha beta", 0);
        index.add("alpha gamma", 1);
        index.remove("alpha beta", 0);
        assertEquals(List.of(1), index.search(TsQuery.term("alpha")));
        assertTrue(index.search(TsQuery.term("beta")).isEmpty());
        assertEquals(1, index.indexedRowCount());
    }
}
