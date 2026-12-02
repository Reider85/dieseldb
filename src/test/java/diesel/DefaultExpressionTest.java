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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class DefaultExpressionTest {
    @TempDir
    Path tempDir;

    private Database database;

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

    @Test
    void nowFillsTimestampColumn() {
        database.executeQuery("CREATE TABLE DE1 (id LONG PRIMARY KEY, created DATETIME DEFAULT NOW())", null);
        database.executeQuery("INSERT INTO DE1 (id) VALUES (1)", null);
        Object value = select("SELECT created FROM DE1").get(0).get("created");
        assertNotNull(value);
        assertInstanceOf(LocalDateTime.class, value);
    }

    @Test
    void nowFillsStringColumn() {
        database.executeQuery("CREATE TABLE DE2 (id LONG PRIMARY KEY, created STRING DEFAULT NOW())", null);
        database.executeQuery("INSERT INTO DE2 (id) VALUES (1)", null);
        String value = (String) select("SELECT created FROM DE2").get(0).get("created");
        assertTrue(value.contains("-"), value);
    }

    @Test
    void deterministicArithmeticExpression() {
        database.executeQuery("CREATE TABLE DE3 (id LONG PRIMARY KEY, value LONG DEFAULT 1 + 2 * 3)", null);
        database.executeQuery("INSERT INTO DE3 (id) VALUES (1)", null);
        assertEquals(7L, ((Number) select("SELECT value FROM DE3").get(0).get("value")).longValue());
    }

    @Test
    void columnReferenceExpressionUsesInsertedRow() {
        database.executeQuery("CREATE TABLE DE4 (id LONG PRIMARY KEY, base LONG, doubled LONG DEFAULT base * 2)", null);
        database.executeQuery("INSERT INTO DE4 (id, base) VALUES (1, 5)", null);
        assertEquals(10L, ((Number) select("SELECT doubled FROM DE4").get(0).get("doubled")).longValue());
    }

    @Test
    void subqueryInDefaultIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> database.executeQuery("CREATE TABLE DE5 (id LONG PRIMARY KEY,"
                        + " other LONG DEFAULT (SELECT 1))", null));
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
