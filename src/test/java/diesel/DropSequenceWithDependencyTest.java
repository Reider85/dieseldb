package diesel;

import diesel.constraint.ConstraintDependencyException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class DropSequenceWithDependencyTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE SEQUENCE ds_dep START 1", null);
        database.executeQuery("CREATE TABLE DD_T (id LONG PRIMARY KEY, code LONG DEFAULT NEXTVAL(ds_dep))", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void defaultNextvalBlocksDropWithoutCascade() {
        ConstraintDependencyException error = assertThrows(ConstraintDependencyException.class,
                () -> database.executeQuery("DROP SEQUENCE ds_dep", null));
        assertTrue(error.getMessage().contains("use CASCADE"), error.getMessage());
        assertTrue(error.getMessage().contains("DD_T.code"), error.getMessage());
    }

    @Test
    void blockedDropLeavesSequenceAndDefaultUsable() {
        assertThrows(ConstraintDependencyException.class,
                () -> database.executeQuery("DROP SEQUENCE ds_dep", null));
        assertNotNull(database.getTable("DD_T").getDefaultExpression("code"));
        assertEquals(1L, next("ds_dep"));
        database.executeQuery("INSERT INTO DD_T (id) VALUES (1)", null);
        assertEquals(2L, code(1));
    }

    private long next(String name) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT NEXTVAL('" + name + "')", null);
        return ((Number) rows.get(0).values().iterator().next()).longValue();
    }

    private long code(long id) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT code FROM DD_T WHERE id = " + id, null);
        return ((Number) rows.get(0).get("code")).longValue();
    }
}
