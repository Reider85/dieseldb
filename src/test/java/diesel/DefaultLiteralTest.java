package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class DefaultLiteralTest {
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
    void numericAndStringDefaultsAreApplied() {
        database.executeQuery("CREATE TABLE DL1 (id LONG PRIMARY KEY, score LONG DEFAULT 0,"
                + " label STRING DEFAULT 'new')", null);
        database.executeQuery("INSERT INTO DL1 (id) VALUES (1)", null);
        Map<String, Object> row = select("SELECT score, label FROM DL1").get(0);
        assertEquals(0L, ((Number) row.get("score")).longValue());
        assertEquals("new", row.get("label"));
    }

    @Test
    void commaInsideStringDefaultIsKept() {
        database.executeQuery("CREATE TABLE DL2 (id LONG PRIMARY KEY, label STRING DEFAULT 'a,b')", null);
        database.executeQuery("INSERT INTO DL2 (id) VALUES (1)", null);
        assertEquals("a,b", select("SELECT label FROM DL2").get(0).get("label"));
    }

    @Test
    void explicitNullOverridesDefault() {
        database.executeQuery("CREATE TABLE DL3 (id LONG PRIMARY KEY, score LONG DEFAULT 0)", null);
        database.executeQuery("INSERT INTO DL3 (id, score) VALUES (1, NULL)", null);
        assertNull(select("SELECT score FROM DL3").get(0).get("score"));
    }

    @Test
    void explicitDefaultNullStaysNull() {
        database.executeQuery("CREATE TABLE DL4 (id LONG PRIMARY KEY, score LONG DEFAULT NULL)", null);
        database.executeQuery("INSERT INTO DL4 (id) VALUES (1)", null);
        assertNull(select("SELECT score FROM DL4").get(0).get("score"));
    }

    @Test
    void defaultsSurviveRestartAndAppearInShowCreateTable() {
        database.executeQuery("CREATE TABLE DL5 (id LONG PRIMARY KEY, score LONG DEFAULT 7)", null);
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> ddl = (List<Map<String, Object>>) database.executeQuery(
                "SHOW CREATE TABLE DL5", null);
        assertTrue(String.valueOf(ddl.get(0).get("create_table")).contains("DEFAULT 7"), ddl.toString());
        database.close();

        database = new Database(tempDir.toString());
        database.executeQuery("INSERT INTO DL5 (id) VALUES (1)", null);
        assertEquals(7L, ((Number) select("SELECT score FROM DL5").get(0).get("score")).longValue());
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
