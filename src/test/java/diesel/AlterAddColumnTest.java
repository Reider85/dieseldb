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
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt4 #148: plain ADD COLUMN gives existing rows NULL for the new column. */
@Tag("query")
public class AlterAddColumnTest {

    private static final String TABLE = "ALTER_ADD_BASIC_T";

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
    void existingRowsSeeNullForAddedColumn() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE " + TABLE + " (ID INTEGER, NAME STRING)", null);
        database.executeQuery("INSERT INTO " + TABLE + " (ID, NAME) VALUES (1, 'first')", null);
        database.executeQuery("INSERT INTO " + TABLE + " (ID, NAME) VALUES (2, 'second')", null);

        database.executeQuery("ALTER TABLE " + TABLE + " ADD COLUMN AGE INTEGER", null);

        Table table = database.getTable(TABLE);
        assertTrue(table.getColumns().contains("AGE"));
        assertEquals(Integer.class, table.getColumnTypes().get("AGE"));

        List<Map<String, Object>> rows = select("SELECT ID, AGE FROM " + TABLE + " ORDER BY ID");
        assertEquals(2, rows.size());
        assertNull(rows.get(0).get("AGE"));
        assertNull(rows.get(1).get("AGE"));
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
