package diesel.benchmarks.tpch;

import diesel.Database;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("perf")
class TpcHCorrectnessTest {

    @TempDir
    Path tempDir;

    private Database database;
    private Map<Integer, List<String>> reference;

    @BeforeEach
    void setUp() {
        diesel.BenchmarkSupport.setMaxResultRows(0);
        database = new Database(tempDir.resolve("data").toString());
        TpcHConfig config = TpcHConfig.ci();
        TpcHDataset dataset = TpcHDataGenerator.generate(config);
        TpcHDataGenerator.createSchema(database);
        TpcHDataGenerator.load(database, dataset);
        reference = TpcHReferenceCalculator.compute(dataset);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void allTwentyTwoQueriesMatchTheReference() {
        List<String> failures = new ArrayList<>();
        for (int query = 1; query <= 22; query++) {
            try {
                Object raw = TpcHEngineExecutor.run(database, query);
                List<Map<String, Object>> rows = (List<Map<String, Object>>) raw;
                TpcHResultsVerifier.verify(query, rows, reference);
            } catch (AssertionError | RuntimeException e) {
                failures.add("Q" + query + ": " + e.getClass().getSimpleName() + ": " + e.getMessage());
            }
        }
        assertTrue(failures.isEmpty(), () -> "TPC-H correctness failures (" + failures.size() + "):\n"
                + String.join("\n", failures));
        assertEquals(22, reference.size());
    }
}
