package diesel;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Prompt4 #148: ADD COLUMN DEFAULT backfills the default into existing rows. */
@Tag("query")
public class AddColumnWithDefaultTest {

    private static final String TABLE = "ALTER_ADD_DEFAULT_T";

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
    void numericDefaultBackfillsExistingRows() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE " + TABLE + " (ID INTEGER)", null);
        for (int i = 1; i <= 3; i++) {
            database.executeQuery("INSERT INTO " + TABLE + " (ID) VALUES (" + i + ")", null);
        }

        database.executeQuery("ALTER TABLE " + TABLE + " ADD COLUMN SCORE INTEGER DEFAULT 0", null);

        List<Map<String, Object>> rows = select("SELECT ID, SCORE FROM " + TABLE + " ORDER BY ID");
        assertEquals(3, rows.size());
        for (Map<String, Object> row : rows) {
            assertEquals(Integer.valueOf(0), row.get("SCORE"));
        }
        assertEquals("0", database.getTable(TABLE).getDefaultExpression("SCORE"));
    }

    @Test
    void stringDefaultAndAlterOptionsAreSupported() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE " + TABLE + " (ID INTEGER)", null);
        database.executeQuery("INSERT INTO " + TABLE + " (ID) VALUES (1)", null);

        database.executeQuery("ALTER TABLE " + TABLE
                + " ADD COLUMN LABEL STRING DEFAULT 'N/A' ALGORITHM=INPLACE, LOCK=NONE", null);

        List<Map<String, Object>> rows = select("SELECT ID, LABEL FROM " + TABLE);
        assertEquals(1, rows.size());
        assertEquals("N/A", rows.get(0).get("LABEL"));
    }

    @Test
    void insertUsesDefaultUntilAnExplicitValueIsGiven() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE " + TABLE + " (ID INTEGER)", null);
        database.executeQuery("INSERT INTO " + TABLE + " (ID) VALUES (1)", null);
        database.executeQuery("ALTER TABLE " + TABLE + " ADD COLUMN SCORE INTEGER DEFAULT 7", null);

        database.executeQuery("INSERT INTO " + TABLE + " (ID) VALUES (2)", null);
        database.executeQuery("INSERT INTO " + TABLE + " (ID, SCORE) VALUES (3, 42)", null);

        List<Map<String, Object>> rows = select("SELECT ID, SCORE FROM " + TABLE + " ORDER BY ID");
        assertEquals(3, rows.size());
        assertEquals(Integer.valueOf(7), rows.get(0).get("SCORE"));
        assertEquals(Integer.valueOf(7), rows.get(1).get("SCORE"));
        assertEquals(Integer.valueOf(42), rows.get(2).get("SCORE"));
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
