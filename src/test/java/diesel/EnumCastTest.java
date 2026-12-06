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

/** Prompt 4 #108: postfix casts to named ENUM types. */
@Tag("query")
class EnumCastTest {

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
    void castLiteralInBareSelect() {
        assertEquals("red", select("SELECT 'red'::color AS c").get(0).get("c"));
        assertEquals("green", select("SELECT 'green'::color").get(0).get("COLOR"));
    }

    @Test
    void castRejectsNonMember() {
        assertThrows(Exception.class, () -> select("SELECT 'purple'::color AS c"));
    }

    @Test
    void castWorksInInsertAndWhere() {
        execute("INSERT INTO T_ENUM (ID, C) VALUES (1, 'red'::color)");
        assertEquals("red", select("SELECT C FROM T_ENUM WHERE C = 'red'").get(0).get("C"));
        assertEquals(0, select("SELECT C FROM T_ENUM WHERE C = 'blue'::color").size());
    }
}
