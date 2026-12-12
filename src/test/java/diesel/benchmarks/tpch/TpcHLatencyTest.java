package diesel.benchmarks.tpch;

import diesel.BenchmarkSupport;
import diesel.Database;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("perf")
class TpcHLatencyTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        BenchmarkSupport.setMaxResultRows(0);
        database = new Database(tempDir.resolve("data").toString());
        TpcHConfig config = TpcHConfig.ci();
        TpcHDataset dataset = TpcHDataGenerator.generate(config);
        TpcHDataGenerator.createSchema(database);
        TpcHDataGenerator.load(database, dataset);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void measuresAllTwentyTwoQueries() {
        List<TpcHLatencyRunner.Latency> results = new ArrayList<>();
        for (int query = 1; query <= 22; query++) {
            results.add(TpcHLatencyRunner.measure(database, query, 0, 2));
        }
        assertEquals(22, results.size());
        for (TpcHLatencyRunner.Latency latency : results) {
            assertTrue(latency.micros() > 0, "Q" + latency.query() + " has no timing");
            assertTrue(latency.rows() >= 0, "Q" + latency.query() + " has invalid row count");
        }
    }
}
