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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query-full")
class UnnestTest {
    @TempDir
    Path tempDir;
    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        Map<String, Class<?>> outerTypes = new HashMap<>();
        outerTypes.put("ID", Long.class);
        outerTypes.put("NAME", String.class);
        database.createTable("UN_OUTER", List.of("ID", "NAME"), outerTypes, null);
        Map<String, Class<?>> innerTypes = new HashMap<>();
        innerTypes.put("ID", Long.class);
        innerTypes.put("O_ID", Long.class);
        innerTypes.put("TAG", String.class);
        database.createTable("UN_INNER", List.of("ID", "O_ID", "TAG"), innerTypes, null);

        Table outer = database.getTable("UN_OUTER");
        Table inner = database.getTable("UN_INNER");
        List<Map<String, Object>> outerRows = new ArrayList<>();
        List<Map<String, Object>> innerRows = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            outerRows.add(Map.of("ID", (long) i, "NAME", "N" + i));
            innerRows.add(Map.of("ID", (long) i, "O_ID", (long) i, "TAG", i <= 2 ? "A" : "B"));
        }
        outer.bulkInsert(outerRows);
        inner.bulkInsert(innerRows);
        database.executeQuery("ANALYZE TABLE UN_OUTER", null);
        database.executeQuery("ANALYZE TABLE UN_INNER", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> query(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    @Test
    void correlatedInIsDetectedAndDecorrelated() {
        String sql = "SELECT O_ID FROM UN_INNER WHERE TAG = 'A' AND O_ID = UN_OUTER.ID";
        SubqueryUnnester.Correlation correlation = SubqueryUnnester.detect(sql);
        assertNotNull(correlation);
        assertEquals("UN_OUTER.ID", correlation.outerReference());
        assertEquals("O_ID", correlation.innerColumn());
        assertTrue(correlation.decorrelatedSql().startsWith("SELECT O_ID, O_ID FROM"), correlation.decorrelatedSql());
        assertTrue(correlation.decorrelatedSql().contains("TAG = 'A'"), correlation.decorrelatedSql());
        assertFalse(correlation.decorrelatedSql().contains("UN_OUTER.ID"), correlation.decorrelatedSql());
    }

    @Test
    void nonFlattenableSubqueryFallsBackToCorrelatedExecution() {
        assertNull(SubqueryUnnester.detect("SELECT DISTINCT O_ID FROM UN_INNER WHERE O_ID = UN_OUTER.ID"));
        assertNull(SubqueryUnnester.detect("SELECT COUNT(*) FROM UN_INNER WHERE O_ID = UN_OUTER.ID"));
        assertNull(SubqueryUnnester.detect("SELECT O_ID FROM UN_INNER"));
    }

    @Test
    void correlatedInReturnsTheSameRowsAsTheEquivalentJoin() {
        List<Map<String, Object>> viaSubquery = query("SELECT NAME FROM UN_OUTER WHERE ID IN "
                + "(SELECT O_ID FROM UN_INNER WHERE TAG = 'A' AND O_ID = UN_OUTER.ID)");
        List<Map<String, Object>> viaJoin = query("SELECT UN_OUTER.NAME FROM UN_OUTER "
                + "INNER JOIN UN_INNER ON UN_OUTER.ID = UN_INNER.O_ID WHERE UN_INNER.TAG = 'A'");
        assertEquals(2, viaSubquery.size(), viaSubquery.toString());
        assertEquals(viaJoin.size(), viaSubquery.size());
        assertEquals("N1", viaSubquery.get(0).get("NAME"));
    }

    @Test
    void explainVerboseShowsUnnestedSemiJoinAndCostBreakdown() {
        String plan = (String) database.executeQuery("EXPLAIN VERBOSE SELECT NAME FROM UN_OUTER WHERE ID IN "
                + "(SELECT O_ID FROM UN_INNER WHERE TAG = 'A' AND O_ID = UN_OUTER.ID)", null);
        assertTrue(plan.contains("Unnested semi-join:"), plan);
        assertTrue(plan.contains("Cost breakdown:"), plan);
        assertTrue(plan.contains("CBO: enabled"), plan);

        String plain = (String) database.executeQuery("EXPLAIN SELECT NAME FROM UN_OUTER WHERE ID IN "
                + "(SELECT O_ID FROM UN_INNER WHERE TAG = 'A' AND O_ID = UN_OUTER.ID)", null);
        assertFalse(plain.contains("Unnested semi-join:"), plain);
    }
}
