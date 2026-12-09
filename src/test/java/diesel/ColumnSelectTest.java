package diesel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import diesel.security.AccessDeniedException;
import diesel.security.Authenticator;
import diesel.security.Session;
import diesel.security.UserStore;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Prompt4 #122: SELECT (col1, col2) works with column-scoped grants. */
@Tag("query")
public class ColumnSelectTest {

    @TempDir Path tempDir;
    private Database database;
    private Authenticator authenticator;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        UserStore users = database.getUserStore();
        authenticator = new Authenticator(users);
        database.executeQuery("CREATE TABLE employees (ID INTEGER, NAME STRING, SALARY INTEGER)", null);
        database.executeQuery("INSERT INTO employees (ID, NAME, SALARY) VALUES (1, 'Alice', 100)", null);
        users.createRole("clerk");
        users.createUser("clerk_user", "password");
        users.grantRoleToUser("clerk_user", "clerk");
        database.executeQuery("GRANT SELECT (ID, NAME) ON employees TO clerk", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void parenthesizedProjectionReturnsExactlyTheGrantedColumns() {
        Session clerk = authenticator.authenticate("clerk_user", "password");
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT (ID, NAME) FROM employees", null, clerk);
        assertEquals(1, rows.size());
        assertEquals(1, ((Number) rows.get(0).get("ID")).intValue());
        assertEquals("Alice", rows.get(0).get("NAME"));
        assertEquals(2, rows.get(0).size());
    }

    @Test
    void ordinaryProjectionWorksToo() {
        Session clerk = authenticator.authenticate("clerk_user", "password");
        assertThrows(AccessDeniedException.class,
                () -> database.executeQuery("SELECT (ID, SALARY) FROM employees", null, clerk));
    }
}
