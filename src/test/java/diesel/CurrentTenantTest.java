package diesel;

import static org.junit.jupiter.api.Assertions.assertEquals;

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

/** Prompt4 #121: current_tenant() from the session and tenant-scoped policies. */
@Tag("query")
public class CurrentTenantTest {

    @TempDir Path tempDir;
    private Database database;
    private Authenticator authenticator;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        UserStore users = database.getUserStore();
        authenticator = new Authenticator(users);
        database.executeQuery("CREATE TABLE tenant_rows (ID INTEGER, TENANT_ID STRING)", null);
        for (int i = 0; i < 4; i++) {
            database.executeQuery("INSERT INTO tenant_rows (ID, TENANT_ID) VALUES ("
                    + i + ", 'tenant_a')", null);
            database.executeQuery("INSERT INTO tenant_rows (ID, TENANT_ID) VALUES ("
                    + (i + 4) + ", 'tenant_b')", null);
        }
        users.createRole("reader");
        users.createUser("alice", "password");
        users.grantRoleToUser("alice", "reader");
        users.grantPrivilege("reader", Privilege.Action.SELECT, "tenant_rows");
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
        }
    }

    @Test
    void currentTenantReturnsSessionTenant() {
        Session session = session();
        execute("SET SESSION TENANT_ID = 'tenant_a'", session);
        assertEquals("tenant_a", scalar(session));
        execute("SET TENANT_ID = 'tenant_b'", session);
        assertEquals("tenant_b", scalar(session));
        execute("RESET TENANT_ID", session);
        assertEquals("", scalar(session));
    }

    @Test
    void policyUsesCurrentTenant() {
        Session session = session();
        database.executeQuery("CREATE POLICY tenant_filter ON tenant_rows FOR SELECT "
                + "USING (TENANT_ID = current_tenant())", null);
        database.executeQuery("ALTER TABLE tenant_rows ENABLE ROW LEVEL SECURITY", null);

        execute("SET SESSION TENANT_ID = 'tenant_a'", session);
        assertEquals(4, count(session));
        execute("SET SESSION TENANT_ID = 'tenant_b'", session);
        assertEquals(4, count(session));
        execute("RESET TENANT_ID", session);
        assertEquals(0, count(session));
    }

    private Session session() {
        return authenticator.authenticate("alice", "password");
    }

    private void execute(String sql, Session session) {
        database.executeQuery(sql, null, session);
    }

    private String scalar(Session session) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT current_tenant()", null, session);
        return String.valueOf(rows.get(0).values().iterator().next());
    }

    private int count(Session session) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT ID FROM tenant_rows", null, session);
        return rows.size();
    }
}
