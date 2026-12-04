package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class ExplainShowsMvTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE SALES (id LONG, amount LONG)", null);
        database.executeQuery("INSERT INTO SALES (id, amount) VALUES (1, 100)", null);
        database.executeQuery("CREATE MATERIALIZED VIEW MV_SALES AS SELECT id, amount FROM SALES", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void rewrittenQueryShowsMaterializedViewScan() {
        String plan = (String) database.executeQuery("EXPLAIN SELECT amount FROM SALES", null);
        assertTrue(plan.contains("MaterializedView Scan MV_SALES"), plan);
        assertTrue(plan.contains("Execution Plan"), plan);
    }

    @Test
    void plainTableDoesNotShowMaterializedViewScan() {
        String plan = (String) database.executeQuery("EXPLAIN SELECT SUM(amount) FROM SALES", null);
        assertFalse(plan.contains("MaterializedView Scan"), plan);
    }

    @Test
    void explainAnalyzeOnRewrittenQueryRuns() {
        String plan = (String) database.executeQuery("EXPLAIN ANALYZE SELECT amount FROM SALES", null);
        assertTrue(plan.contains("MaterializedView Scan MV_SALES"), plan);
        assertTrue(plan.contains("Actual metrics (ANALYZE):"), plan);
    }
}
