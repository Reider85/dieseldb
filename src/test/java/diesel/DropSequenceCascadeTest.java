package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class DropSequenceCascadeTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE SEQUENCE ds_cascade START 1", null);
        database.executeQuery("CREATE TABLE DC_T (id LONG PRIMARY KEY, code LONG DEFAULT NEXTVAL(ds_cascade))", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void cascadeRemovesDefaultButKeepsColumn() {
        database.executeQuery("DROP SEQUENCE ds_cascade CASCADE", null);
        assertFalse(database.getSequenceManager().hasSequence("ds_cascade"));
        assertTrue(database.getTable("DC_T").getColumns().contains("code"));
        assertNull(database.getTable("DC_T").getDefaultExpression("code"));
        assertThrows(IllegalArgumentException.class,
                () -> database.executeQuery("SELECT NEXTVAL('ds_cascade')", null));
        database.executeQuery("INSERT INTO DC_T (id, code) VALUES (1, NULL)", null);
        assertNull(value("SELECT code FROM DC_T WHERE id = 1"));
    }

    @Test
    void cascadeRemovalSurvivesRestart() {
        database.executeQuery("DROP SEQUENCE ds_cascade CASCADE", null);
        database.close();
        database = new Database(tempDir.toString());
        assertFalse(database.getSequenceManager().hasSequence("ds_cascade"));
        assertTrue(database.getTable("DC_T").getColumns().contains("code"));
        assertNull(database.getTable("DC_T").getDefaultExpression("code"));
    }

    private Object value(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows.get(0).values().iterator().next();
    }
}
