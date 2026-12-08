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

/** Prompt4 #121: SET ROLE switches both the RLS identity and effective privileges. */
@Tag("query")
public class SetRoleTest {

    @TempDir Path tempDir;
    private Database database;
    private Authenticator authenticator;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        UserStore users = database.getUserStore();
        authenticator = new Authenticator(users);
        database.executeQuery("CREATE TABLE tenant_rows (ID INTEGER, TENANT_ID STRING)", null);
        database.executeQuery("CREATE TABLE other_table (ID INTEGER)", null);
        for (int i = 0; i < 4; i++) {
            database.executeQuery("INSERT INTO tenant_rows (ID, TENANT_ID) VALUES ("
                    + i + ", 'tenant_a')", null);
            database.executeQuery("INSERT INTO tenant_rows (ID, TENANT_ID) VALUES ("
                    + (i + 4) + ", 'tenant_b')", null);
        }
        for (String role : List.of("tenant_a", "tenant_b")) {
            users.createRole(role);
            users.grantPrivilege(role, Privilege.Action.SELECT, "tenant_rows");
        }
        users.createRole("limited");
        users.grantPrivilege("limited", Privilege.Action.SELECT, "other_table");
        users.createRole("stranger");
        users.grantPrivilege("stranger", Privilege.Action.SELECT, "tenant_rows");
        users.createUser("alice", "password");
        for (String role : List.of("tenant_a", "tenant_b", "limited")) {
            users.grantRoleToUser("alice", role);
        }
        database.executeQuery("CREATE POLICY tenant_filter ON tenant_rows FOR SELECT "
                + "USING (TENANT_ID = CURRENT_USER)", null);
        database.executeQuery("ALTER TABLE tenant_rows ENABLE ROW LEVEL SECURITY", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
        }
    }

    @Test
    void setRoleSwitchesRlsIdentity() {
        Session session = session();
        assertEquals(0, count(session));
        execute("SET ROLE tenant_a", session);
        assertEquals(4, count(session));
        execute("RESET ROLE", session);
        assertEquals(0, count(session));
        execute("SET ROLE tenant_b", session);
        assertEquals(4, count(session));
        execute("SET ROLE NONE", session);
        assertEquals(0, count(session));
    }

    @Test
    void setRoleSwitchesEffectivePrivileges() {
        Session session = session();
        execute("SET ROLE limited", session);
        assertThrows(AccessDeniedException.class, () -> count(session));
        execute("RESET ROLE", session);
        assertEquals(0, count(session));
    }

    @Test
    void setRoleRejectsNonMemberRole() {
        Session session = session();
        assertThrows(AccessDeniedException.class, () -> execute("SET ROLE stranger", session));
        assertEquals(0, count(session));
    }

    private Session session() {
        return authenticator.authenticate("alice", "password");
    }

    private void execute(String sql, Session session) {
        database.executeQuery(sql, null, session);
    }

    private int count(Session session) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT ID FROM tenant_rows", null, session);
        return rows.size();
    }
}
