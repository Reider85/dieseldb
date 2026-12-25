package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class VolatileNotInlinedTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE FUNCTION mynow() RETURNS DATETIME LANGUAGE SQL VOLATILE "
                + "AS $$ SELECT NOW() $$", null);
        database.executeQuery("CREATE FUNCTION stable_answer() RETURNS INT LANGUAGE SQL STABLE "
                + "AS $$ SELECT 42 $$", null);
        database.executeQuery("CREATE FUNCTION default_answer() RETURNS INT LANGUAGE SQL "
                + "AS $$ SELECT 7 $$", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    private Object scalar(String sql) {
        return select(sql).get(0).values().iterator().next();
    }

    private String explain(String sql) {
        return String.valueOf(database.executeQuery("EXPLAIN " + sql, null));
    }

    @Test
    void volatileFunctionIsEvaluatedEveryTime() throws InterruptedException {
        Object first = scalar("SELECT mynow()");
        TestWaits.sleepForTiming(10); // distinct timestamp for volatility check
        Object second = scalar("SELECT mynow()");
        assertTrue(first instanceof LocalDateTime, String.valueOf(first));
        assertTrue(second instanceof LocalDateTime, String.valueOf(second));
        assertNotEquals(first, second);
    }

    @Test
    void volatileFunctionIsNotInlinedInExplain() {
        String plan = explain("SELECT mynow()");
        assertTrue(plan.contains("not inlined"), plan);
        assertTrue(plan.contains("VOLATILE"), plan);
    }

    @Test
    void stableAndDefaultFunctionsAreNotInlined() {
        String stablePlan = explain("SELECT stable_answer()");
        assertTrue(stablePlan.contains("STABLE"), stablePlan);
        String defaultPlan = explain("SELECT default_answer()");
        assertTrue(defaultPlan.contains("VOLATILE"), defaultPlan);
        assertEquals(42L, ((Number) scalar("SELECT stable_answer()")).longValue());
        assertEquals(7L, ((Number) scalar("SELECT default_answer()")).longValue());
    }
}
