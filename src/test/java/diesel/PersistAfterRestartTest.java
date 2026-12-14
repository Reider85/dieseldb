package diesel;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt4 #148: the added column and its DEFAULT survive a database restart. */
@Tag("query")
public class PersistAfterRestartTest {

    private static final String TABLE = "ALTER_ADD_PERSIST_T";

    @TempDir
    Path tempDir;
    private Database database;

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
        }
    }

    @Test
    void schemaAndDefaultSurviveRestart() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE " + TABLE + " (ID INTEGER)", null);
        database.executeQuery("INSERT INTO " + TABLE + " (ID) VALUES (1)", null);
        database.executeQuery("ALTER TABLE " + TABLE + " ADD COLUMN SCORE INTEGER DEFAULT 7", null);

        database.close();
        database = new Database(tempDir.toString());

        Table table = database.getTable(TABLE);
        assertTrue(table.getColumns().contains("SCORE"));
        assertEquals("7", table.getDefaultExpression("SCORE"));

        List<Map<String, Object>> rows = select("SELECT ID, SCORE FROM " + TABLE);
        assertEquals(1, rows.size());
        assertEquals(Integer.valueOf(7), rows.get(0).get("SCORE"));

        database.executeQuery("INSERT INTO " + TABLE + " (ID) VALUES (2)", null);
        rows = select("SELECT ID, SCORE FROM " + TABLE + " ORDER BY ID");
        assertEquals(2, rows.size());
        assertEquals(Integer.valueOf(7), rows.get(1).get("SCORE"));
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
