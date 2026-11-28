package diesel.optimizer;

import diesel.Database;
import diesel.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query-full")
class PlanStabilityTest {
    @TempDir
    Path tempDir;
    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        Map<String, Class<?>> types = new HashMap<>();
        types.put("ID", Long.class);
        types.put("NAME", String.class);
        types.put("AGE", Long.class);
        database.createTable("STAB_T", List.of("ID", "NAME", "AGE"), types, null);
        Table table = database.getTable("STAB_T");
        List<Map<String, Object>> rows = new ArrayList<>();
        for (int i = 1; i <= 500; i++) {
            Map<String, Object> row = new HashMap<>();
            row.put("ID", (long) i);
            row.put("NAME", "N" + (i % 50));
            row.put("AGE", (long) (20 + i % 60));
            rows.add(row);
        }
        table.bulkInsert(rows);
        database.executeQuery("CREATE INDEX ON STAB_T (NAME)", null);
        database.executeQuery("ANALYZE TABLE STAB_T", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void hundredRandomQueriesHaveDeterministicPlans() {
        Random random = new Random(69L);
        for (int i = 0; i < 100; i++) {
            int id = 1 + random.nextInt(500);
            int age = 20 + random.nextInt(60);
            String sql = switch (i % 4) {
                case 0 -> "EXPLAIN SELECT ID, NAME FROM STAB_T WHERE ID = " + id;
                case 1 -> "EXPLAIN SELECT ID FROM STAB_T WHERE NAME = 'N" + id % 50 + "'";
                case 2 -> "EXPLAIN SELECT NAME FROM STAB_T WHERE AGE = " + age + " ORDER BY ID";
                default -> "EXPLAIN SELECT ID, NAME, AGE FROM STAB_T WHERE ID = " + id
                        + " AND NAME = 'N" + id % 50 + "'";
            };
            String first = (String) database.executeQuery(sql, null);
            String second = (String) database.executeQuery(sql, null);
            assertEquals(first, second, "plan changed for " + sql);
        }
    }

    @Test
    void statisticsVersionChangesOnlyWhenStatisticsAreRecollected() {
        long before = StatisticsCollector.currentVersion();
        database.executeQuery("SELECT ID FROM STAB_T WHERE ID = 1", null);
        assertEquals(before, StatisticsCollector.currentVersion());
        database.executeQuery("ANALYZE TABLE STAB_T", null);
        assertTrue(StatisticsCollector.currentVersion() > before);
    }
}
