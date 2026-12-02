package diesel;

import diesel.constraint.NotNullViolationException;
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

@Tag("query")
class NotNullUpdateTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE NU1 (id LONG PRIMARY KEY, name STRING NOT NULL)", null);
        database.executeQuery("INSERT INTO NU1 (id, name) VALUES (1, 'alice')", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void updateToNullFailsAndLeavesRowUnchanged() {
        assertThrows(NotNullViolationException.class,
                () -> database.executeQuery("UPDATE NU1 SET name = NULL WHERE id = 1", null));
        assertEquals("alice", select("SELECT name FROM NU1").get(0).get("name"));
    }

    @Test
    void updateToNonNullSucceeds() {
        database.executeQuery("UPDATE NU1 SET name = 'bob' WHERE id = 1", null);
        assertEquals("bob", select("SELECT name FROM NU1").get(0).get("name"));
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
