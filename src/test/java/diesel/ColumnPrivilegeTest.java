package diesel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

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

/** Prompt4 #122: column-scoped SELECT/UPDATE privileges. */
@Tag("query")
public class ColumnPrivilegeTest {

    @TempDir Path tempDir;
    private Database database;
    private Authenticator authenticator;
    private UserStore users;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        users = database.getUserStore();
        authenticator = new Authenticator(users);
        database.executeQuery("CREATE TABLE users (ID INTEGER, NAME STRING, SALARY INTEGER)", null);
        database.executeQuery("INSERT INTO users (ID, NAME, SALARY) VALUES (1, 'Alice', 100)", null);
        users.createRole("intern");
        users.createUser("intern_user", "password");
        users.grantRoleToUser("intern_user", "intern");
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
        }
    }

    @Test
    void selectWithoutColumnGrantIsDenied() {
        database.executeQuery("GRANT SELECT (ID, NAME) ON users TO intern", null);

        Session intern = authenticator.authenticate("intern_user", "password");
        assertThrows(AccessDeniedException.class,
                () -> database.executeQuery("SELECT SALARY FROM users", null, intern));
        assertEquals(1, rows(intern, "SELECT ID, NAME FROM users").size());
    }

    @Test
    void selectStarRequiresTableWideGrant() {
        database.executeQuery("GRANT SELECT (ID, NAME) ON users TO intern", null);

        Session intern = authenticator.authenticate("intern_user", "password");
        assertThrows(AccessDeniedException.class,
                () -> database.executeQuery("SELECT * FROM users", null, intern));
    }

    @Test
    void updateIsRestrictedToGrantedColumns() {
        database.executeQuery("GRANT SELECT (ID, NAME) ON users TO intern", null);
        database.executeQuery("GRANT UPDATE (NAME) ON users TO intern", null);

        Session intern = authenticator.authenticate("intern_user", "password");
        database.executeQuery("UPDATE users SET NAME = 'Alicia' WHERE ID = 1", null, intern);
        assertThrows(AccessDeniedException.class,
                () -> database.executeQuery("UPDATE users SET SALARY = 200 WHERE ID = 1", null, intern));
        assertEquals("Alicia", rows(intern, "SELECT NAME FROM users").get(0).get("NAME"));
    }

    @Test
    void revokeColumnGrantRemovesOnlyThatColumn() {
        database.executeQuery("GRANT SELECT (ID, NAME) ON users TO intern", null);
        database.executeQuery("REVOKE SELECT (ID) ON users FROM intern", null);

        Session intern = authenticator.authenticate("intern_user", "password");
        assertThrows(AccessDeniedException.class,
                () -> database.executeQuery("SELECT ID FROM users", null, intern));
        assertTrue(!rows(intern, "SELECT NAME FROM users").isEmpty());
    }

    @Test
    void tableWideGrantStillCoversEveryColumn() {
        database.executeQuery("GRANT SELECT ON users TO intern", null);

        Session intern = authenticator.authenticate("intern_user", "password");
        assertEquals(100, ((Number) rows(intern, "SELECT SALARY FROM users").get(0).get("SALARY")).intValue());
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> rows(Session session, String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null, session);
    }
}
