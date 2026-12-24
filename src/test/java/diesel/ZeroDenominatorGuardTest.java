package diesel;

import diesel.optimizer.ColumnFilter;
import diesel.optimizer.ColumnStatistics;
import diesel.optimizer.CostEstimator;
import diesel.optimizer.JoinCostModel;
import diesel.storage.avro.AdaptiveCompressionManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Regression coverage for SonarQube java:S3518 (zero as a possible denominator)
 * in the cost estimators and adaptive compression pattern classification.
 */
@Tag("query")
class ZeroDenominatorGuardTest {

    @TempDir
    Path tempDir;

    private Database database;

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void joinCostEstimateHandlesZeroRowsAndZeroDistinct() {
        JoinCostModel model = JoinCostModel.fromConfig();

        assertEquals(0L, model.estimateJoinRows(0, 0, 0, 0));
        assertEquals(0L, model.estimateJoinRows(0, 100, 0, 0));
        assertEquals(0L, model.estimateJoinRows(100, 0, 0, 0));
        assertEquals(0L, model.estimateJoinRows(-5, 10, -1, 0));
        assertEquals(500L, model.estimateJoinRows(100, 50, 10, 10));
        assertEquals(50L, model.estimateJoinRows(100, 50, 0, 100));
    }

    @Test
    void shouldAutoIndexHandlesEmptyTableWithColumnStatistics() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE ZERO_DENOM_TBL (ID LONG PRIMARY KEY, VAL LONG)", null);
        Table table = database.getTable("ZERO_DENOM_TBL");
        table.setColumnStatistics(Map.of("VAL",
                new ColumnStatistics("VAL", 0, 0, 0, List.of(), List.of(), 0L)));

        // totalRows == 0 must not divide by zero when estimating bitmap pages.
        assertDoesNotThrow(() -> CostEstimator.fromConfig()
                .shouldAutoIndex(table, "VAL", ColumnFilter.equality("VAL", 1)));
    }

    @Test
    void analyzeDataPatternHandlesZeroTextValues() {
        assertEquals("numeric", AdaptiveCompressionManager.analyzeDataPattern(
                List.of(Map.of("ID", 1, "SCORE", 2.5, "FLAG", true))));
        // knownValues > 0, textValues == 0: repeatedRatio must not divide by zero.
        assertEquals("numeric", AdaptiveCompressionManager.analyzeDataPattern(
                List.of(Map.of("ID", 1, "EMPTY", ""))));
        assertEquals("mixed", AdaptiveCompressionManager.analyzeDataPattern(List.of()));
    }
}
