package diesel;

import diesel.security.Authenticator;
import diesel.security.Session;
import diesel.security.UserStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Tag("smoke")
class DefaultCurrentUserTest {
    @TempDir
    Path tempDir;

    private Database database;
    private UserStore userStore;
    private Authenticator authenticator;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        userStore = database.getUserStore();
        authenticator = new Authenticator(userStore);
        database.executeQuery("CREATE TABLE CU1 (id LONG PRIMARY KEY, owner STRING DEFAULT CURRENT_USER)", null);
        userStore.createUser("alice", "password");
        userStore.createRole("analyst");
        userStore.grantRoleToUser("alice", "analyst");
        database.executeQuery("GRANT SELECT, INSERT ON cu1 TO analyst", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void embeddedInsertUsesEmbeddedUser() {
        database.executeQuery("INSERT INTO CU1 (id) VALUES (1)", null);
        assertEquals("embedded", owner(1));
    }

    @Test
    void authenticatedInsertUsesSessionUser() {
        Session alice = authenticator.authenticate("alice", "password");
        database.executeQuery("INSERT INTO CU1 (id) VALUES (2)", null, alice);
        assertEquals("alice", owner(2));
    }

    @Test
    void sessionUserDoesNotLeakIntoLaterEmbeddedInsert() {
        Session alice = authenticator.authenticate("alice", "password");
        database.executeQuery("INSERT INTO CU1 (id) VALUES (3)", null, alice);
        database.executeQuery("INSERT INTO CU1 (id) VALUES (4)", null);
        assertEquals("alice", owner(3));
        assertEquals("embedded", owner(4));
    }

    private String owner(long id) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT owner FROM CU1 WHERE id = " + id, null);
        return (String) rows.get(0).get("owner");
    }
}
