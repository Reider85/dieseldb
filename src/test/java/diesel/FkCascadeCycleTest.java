package diesel;

import diesel.constraint.ForeignKeyViolationException;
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
class FkCascadeCycleTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CP_A (id LONG PRIMARY KEY, b_id LONG)", null);
        database.executeQuery("CREATE TABLE CP_B (id LONG PRIMARY KEY, a_id LONG)", null);
        database.executeQuery("ALTER TABLE CP_A ADD CONSTRAINT fk_cp_a "
                + "FOREIGN KEY (b_id) REFERENCES CP_B(id) ON DELETE CASCADE", null);
        database.executeQuery("ALTER TABLE CP_B ADD CONSTRAINT fk_cp_b "
                + "FOREIGN KEY (a_id) REFERENCES CP_A(id) ON DELETE CASCADE", null);
        database.executeQuery("INSERT INTO CP_A (id, b_id) VALUES (1, NULL)", null);
        database.executeQuery("INSERT INTO CP_B (id, a_id) VALUES (1, 1)", null);
        database.executeQuery("UPDATE CP_A SET b_id = 1 WHERE id = 1", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void cyclicForeignKeyThrowsInsteadOfLooping() {
        ForeignKeyViolationException failure = assertThrows(ForeignKeyViolationException.class,
                () -> database.executeQuery("DELETE FROM CP_A WHERE id = 1", null));
        assertEquals(true, failure.getMessage().contains("cycle"));
        assertEquals(1, select("SELECT id FROM CP_A").size());
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
