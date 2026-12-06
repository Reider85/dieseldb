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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt 4 #108: CREATE TYPE ... AS ENUM and type-safe INSERTs. */
@Tag("query")
class EnumTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE TYPE color AS ENUM ('red', 'green', 'blue')");
        execute("CREATE TABLE T_ENUM (ID LONG PRIMARY KEY, C color)");
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    private void execute(String sql) {
        database.executeQuery(sql, null);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    @Test
    void declaredLabelsAreStoredAndReadable() {
        execute("INSERT INTO T_ENUM (ID, C) VALUES (1, 'red')");
        execute("INSERT INTO T_ENUM (ID, C) VALUES (2, 'blue')");
        List<Map<String, Object>> rows = select("SELECT ID, C FROM T_ENUM ORDER BY ID");
        assertEquals(2, rows.size());
        assertEquals("red", rows.get(0).get("C"));
        assertEquals("blue", rows.get(1).get("C"));
    }

    @Test
    void insertOfNonMemberThrows() {
        assertThrows(Exception.class,
                () -> execute("INSERT INTO T_ENUM (ID, C) VALUES (3, 'purple')"));
        assertTrue(select("SELECT C FROM T_ENUM").isEmpty());
    }

    @Test
    void updateToNonMemberThrows() {
        execute("INSERT INTO T_ENUM (ID, C) VALUES (1, 'red')");
        assertThrows(Exception.class, () -> execute("UPDATE T_ENUM SET C = 'purple' WHERE ID = 1"));
        assertEquals("red", select("SELECT C FROM T_ENUM").get(0).get("C"));
    }

    @Test
    void enumTypeAndColumnMappingSurviveRestart() {
        execute("INSERT INTO T_ENUM (ID, C) VALUES (1, 'green')");
        database.close();
        database = new Database(tempDir.toString());
        assertEquals("green", select("SELECT C FROM T_ENUM").get(0).get("C"));
        assertThrows(Exception.class,
                () -> execute("INSERT INTO T_ENUM (ID, C) VALUES (2, 'purple')"));
        execute("INSERT INTO T_ENUM (ID, C) VALUES (3, 'blue')");
        assertEquals("blue", select("SELECT C FROM T_ENUM WHERE ID = 3").get(0).get("C"));
    }

    @Test
    void showCreateTableRendersEnumTypeName() {
        String ddl = String.valueOf(select("SHOW CREATE TABLE T_ENUM").get(0).get("create_table"));
        assertTrue(ddl.contains("C COLOR"), ddl);
    }
}
