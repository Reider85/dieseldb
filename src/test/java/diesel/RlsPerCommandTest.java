package diesel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import diesel.security.AccessDeniedException;
import diesel.security.Authenticator;
import diesel.security.Privilege;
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

/** Prompt4 #119: SELECT/INSERT/UPDATE/DELETE policies are evaluated independently. */
@Tag("query")
public class RlsPerCommandTest {

    @TempDir Path tempDir;
    private Database database;
    private Authenticator authenticator;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        UserStore users = database.getUserStore();
        authenticator = new Authenticator(users);
        database.executeQuery("CREATE TABLE tenant_rows (ID INTEGER, TENANT_ID STRING, NAME STRING)", null);
        for (int i = 0; i < 4; i++) {
            database.executeQuery("INSERT INTO tenant_rows (ID, TENANT_ID, NAME) VALUES ("
                    + i + ", 'tenant_a', 'a" + i + "')", null);
            database.executeQuery("INSERT INTO tenant_rows (ID, TENANT_ID, NAME) VALUES ("
                    + (i + 10) + ", 'tenant_b', 'b" + i + "')", null);
        }
        users.createRole("tenant_role");
        users.createUser("tenant_a", "password");
        users.createUser("tenant_b", "password");
        users.grantRoleToUser("tenant_a", "tenant_role");
        users.grantRoleToUser("tenant_b", "tenant_role");
        for (Privilege.Action action : List.of(Privilege.Action.SELECT, Privilege.Action.INSERT,
                Privilege.Action.UPDATE, Privilege.Action.DELETE)) {
            users.grantPrivilege("tenant_role", action, "tenant_rows");
        }
        database.executeQuery("CREATE POLICY p_select ON tenant_rows FOR SELECT USING (ID >= 0)", null);
        database.executeQuery("CREATE POLICY p_insert ON tenant_rows FOR INSERT "
                + "USING (TENANT_ID = CURRENT_USER)", null);
        database.executeQuery("CREATE POLICY p_update ON tenant_rows FOR UPDATE "
                + "USING (TENANT_ID = 'tenant_b')", null);
        database.executeQuery("CREATE POLICY p_delete ON tenant_rows FOR DELETE "
                + "USING (TENANT_ID = 'tenant_b')", null);
        database.executeQuery("ALTER TABLE tenant_rows ENABLE ROW LEVEL SECURITY", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
        }
    }

    @Test
    void selectPolicyAppliesToEverySession() {
        assertEquals(8, count(session("tenant_a")));
        assertEquals(8, count(session("tenant_b")));
    }

    @Test
    void insertPolicyUsesTheActingUser() {
        database.executeQuery("INSERT INTO tenant_rows (ID, TENANT_ID, NAME) "
                + "VALUES (20, 'tenant_a', 'a20')", null, session("tenant_a"));
        database.executeQuery("INSERT INTO tenant_rows (ID, TENANT_ID, NAME) "
                + "VALUES (22, 'tenant_b', 'b22')", null, session("tenant_b"));
        assertThrows(AccessDeniedException.class, () -> database.executeQuery(
                "INSERT INTO tenant_rows (ID, TENANT_ID, NAME) VALUES (21, 'tenant_b', 'b21')",
                null, session("tenant_a")));
        assertEquals(10, count(session("tenant_a")));
    }

    @Test
    void updatePolicyRestrictsWhichRowsCanChange() {
        database.executeQuery("UPDATE tenant_rows SET NAME = 'changed' WHERE ID = 0", null, session("tenant_a"));
        assertEquals("a0", name(0));
        database.executeQuery("UPDATE tenant_rows SET NAME = 'changed' WHERE ID = 10", null, session("tenant_a"));
        assertEquals("changed", name(10));
    }

    @Test
    void deletePolicyRestrictsWhichRowsCanBeRemoved() {
        database.executeQuery("DELETE FROM tenant_rows WHERE ID = 0", null, session("tenant_a"));
        assertEquals(8, count(session("tenant_a")));
        database.executeQuery("DELETE FROM tenant_rows WHERE ID = 10", null, session("tenant_b"));
        assertEquals(7, count(session("tenant_a")));
    }

    private Session session(String user) {
        return authenticator.authenticate(user, "password");
    }

    private int count(Session session) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT ID, TENANT_ID FROM tenant_rows", null, session);
        return rows.size();
    }

    private String name(int id) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT NAME FROM tenant_rows WHERE ID = " + id, null, session("tenant_a"));
        return rows.isEmpty() ? null : String.valueOf(rows.get(0).get("NAME"));
    }
}
