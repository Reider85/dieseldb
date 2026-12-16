package diesel;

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

@Tag("query")
class SequenceExpressionTest {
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
    void nextValInProjectionAdvancesPerRow() {
        database.executeQuery("CREATE SEQUENCE proj START 1 INCREMENT 1", null);
        database.executeQuery("CREATE TABLE EXP1 (id LONG PRIMARY KEY)", null);
        for (int i = 1; i <= 3; i++) {
            database.executeQuery("INSERT INTO EXP1 (id) VALUES (" + i + ")", null);
        }
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT NEXTVAL('proj') AS n FROM EXP1", null);
        List<Long> values = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            Object value = null;
            for (Object candidate : row.values()) {
                if (candidate instanceof Number) {
                    value = candidate;
                    break;
                }
            }
            values.add(((Number) value).longValue());
        }
        assertEquals(3, values.size());
        assertEquals(List.of(1L, 2L, 3L), values);
    }

    @Test
    void nextValInWhereConditionIsEvaluatedPerRow() {
        database.executeQuery("CREATE SEQUENCE wh START 1 INCREMENT 1", null);
        database.executeQuery("CREATE TABLE EXP2 (id LONG PRIMARY KEY)", null);
        for (int i = 1; i <= 3; i++) {
            database.executeQuery("INSERT INTO EXP2 (id) VALUES (" + i + ")", null);
        }
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT id FROM EXP2 WHERE id = NEXTVAL('wh')", null);
        assertEquals(3, rows.size());
    }

    @Test
    void insertValuesAndDefaultResolveGlobalSequence() {
        database.executeQuery("CREATE SEQUENCE iv START 100 INCREMENT 10", null);
        database.executeQuery("CREATE TABLE EXP3 (id LONG PRIMARY KEY, code LONG DEFAULT NEXTVAL(iv))", null);
        database.executeQuery("INSERT INTO EXP3 (id, code) VALUES (NEXTVAL('iv'), 0)", null);
        database.executeQuery("INSERT INTO EXP3 (id) VALUES (1)", null);
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT id, code FROM EXP3 ORDER BY id", null);
        assertEquals(2, rows.size());
        assertEquals(1L, ((Number) rows.get(0).get("id")).longValue());
        assertEquals(110L, ((Number) rows.get(0).get("code")).longValue());
        assertEquals(100L, ((Number) rows.get(1).get("id")).longValue());
        assertEquals(0L, ((Number) rows.get(1).get("code")).longValue());
    }
}
