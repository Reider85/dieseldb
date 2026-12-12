package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt4 #138: SQL-standard INCLUDE is an alias of COVERING. */
@Tag("index")
public class IncludeColumnsTest {

    private Database database;

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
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

    private String explain(String sql) {
        return (String) database.executeQuery(sql, null);
    }

    private void createTable(String name) {
        database.executeQuery("CREATE TABLE " + name
                + " (ID LONG PRIMARY KEY, KEY_COL LONG, NAME STRING, SALARY DOUBLE)", null);
        for (int i = 1; i <= 200; i++) {
            Map<String, Object> row = new HashMap<>();
            row.put("ID", (long) i);
            row.put("KEY_COL", (long) (i % 10));
            row.put("NAME", "name" + i);
            row.put("SALARY", i * 100.0);
            database.getTable(name).addRow(row);
        }
    }

    @Test
    void includeSyntaxCreatesCoveringIndexWithIncludeColumnsOffTheKeyPath() {
        createTable("INC_A");
        database.executeQuery("CREATE INDEX INC_A_KEY ON INC_A(KEY_COL) INCLUDE (NAME, SALARY)", null);

        Index index = database.getTable("INC_A").getIndex("KEY_COL");
        CoveringBTreeIndex covering = assertInstanceOf(CoveringBTreeIndex.class, index);
        assertEquals("KEY_COL", covering.getIndexColumn());
        assertEquals(List.of("NAME", "SALARY"), covering.getCoverColumns());
        assertTrue(covering.coversColumns(Set.of("KEY_COL", "NAME", "SALARY")));
        assertFalse(covering.coversColumns(Set.of("ID")));
    }

    @Test
    void includeColumnsDoNotAffectBtreeNavigation() {
        createTable("INC_A");
        createTable("INC_B");
        database.executeQuery("CREATE INDEX INC_A_KEY ON INC_A(KEY_COL) INCLUDE (NAME, SALARY)", null);
        database.executeQuery("CREATE INDEX INC_B_KEY ON INC_B(KEY_COL)", null);

        Index covering = database.getTable("INC_A").getIndex("KEY_COL");
        Index plain = database.getTable("INC_B").getIndex("KEY_COL");
        assertEquals(plain.search(5L), covering.search(5L),
                "INCLUDE columns must stay out of the B-tree key/navigation path");
        assertEquals(plain.search(-1L), covering.search(-1L));
    }

    @Test
    void showCreateIndexesRendersRealIncludeColumns() {
        createTable("INC_A");
        database.executeQuery("CREATE INDEX INC_A_KEY ON INC_A(KEY_COL) INCLUDE (NAME, SALARY)", null);

        List<Map<String, Object>> rows = query("SHOW CREATE INDEXES INC_A");
        assertFalse(rows.isEmpty());
        String ddl = String.valueOf(rows.get(0).get("create_index"));
        assertTrue(ddl.contains("INCLUDE (NAME, SALARY)"), "DDL was: " + ddl);
        assertFalse(ddl.contains("(...)"), "placeholder must be replaced: " + ddl);
    }

    @Test
    void includeIndexServesIndexOnlyScanWithoutHeapReads() {
        createTable("INC_A");
        database.executeQuery("CREATE INDEX INC_A_KEY ON INC_A(KEY_COL) INCLUDE (NAME, SALARY)", null);

        List<Map<String, Object>> rows = query("SELECT KEY_COL, NAME, SALARY FROM INC_A WHERE KEY_COL = 5");
        assertFalse(rows.isEmpty());
        for (Map<String, Object> row : rows) {
            assertEquals(5L, row.get("KEY_COL"));
            assertNotNull(row.get("NAME"));
        }

        String plan = explain("EXPLAIN ANALYZE SELECT KEY_COL, NAME, SALARY FROM INC_A WHERE KEY_COL = 5");
        assertTrue(plan.contains("Access path: INDEX_ONLY_SCAN (KEY_COL)"), "plan was: " + plan);
        assertTrue(plan.contains("index-only scans: 1") || plan.contains("index-only scans: 2"),
                "plan was: " + plan);
        assertTrue(plan.contains("heap row reads: 0"), "plan was: " + plan);
    }
}
