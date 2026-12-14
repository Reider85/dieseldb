package diesel;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/** Prompt4 #148: INSERT sees the new column immediately after ADD COLUMN. */
@Tag("query")
public class InsertAfterAddTest {

    private static final String TABLE = "ALTER_ADD_INSERT_T";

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
    void insertCanUseOmitOrSetTheAddedColumn() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE " + TABLE + " (ID INTEGER)", null);
        database.executeQuery("ALTER TABLE " + TABLE + " ADD COLUMN AGE INTEGER", null);

        database.executeQuery("INSERT INTO " + TABLE + " (ID, AGE) VALUES (1, 25)", null);
        database.executeQuery("INSERT INTO " + TABLE + " (ID) VALUES (2)", null);

        List<Map<String, Object>> rows = select("SELECT ID, AGE FROM " + TABLE + " ORDER BY ID");
        assertEquals(2, rows.size());
        assertEquals(Integer.valueOf(25), rows.get(0).get("AGE"));
        assertNull(rows.get(1).get("AGE"));
    }

    @Test
    void insertOmitsDefaultedColumn() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE " + TABLE + " (ID INTEGER)", null);
        database.executeQuery("ALTER TABLE " + TABLE + " ADD COLUMN LABEL STRING DEFAULT 'x'", null);

        database.executeQuery("INSERT INTO " + TABLE + " (ID) VALUES (1)", null);

        List<Map<String, Object>> rows = select("SELECT ID, LABEL FROM " + TABLE);
        assertEquals(1, rows.size());
        assertEquals("x", rows.get(0).get("LABEL"));
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
