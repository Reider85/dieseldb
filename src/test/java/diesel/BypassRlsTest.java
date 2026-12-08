package diesel;

import static org.junit.jupiter.api.Assertions.assertEquals;

import diesel.security.Authenticator;
import diesel.security.Privilege;
import diesel.security.Session;
import diesel.security.UserStore;
import java.nio.file.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Prompt4 #121: BYPASSRLS role attribute and superuser bypass. */
@Tag("query")
public class BypassRlsTest {

    @TempDir Path tempDir;
    private Database database;
    private Authenticator authenticator;
    private UserStore users;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        users = database.getUserStore();
        authenticator = new Authenticator(users);
        database.executeQuery("CREATE TABLE tenant_rows (ID INTEGER, TENANT_ID STRING, NAME STRING)", null);
        for (int i = 0; i < 4; i++) {
            database.executeQuery("INSERT INTO tenant_rows (ID, TENANT_ID, NAME) VALUES ("
                    + i + ", 'tenant_a', 'a" + i + "')", null);
            database.executeQuery("INSERT INTO tenant_rows (ID, TENANT_ID, NAME) VALUES ("
                    + (i + 4) + ", 'tenant_b', 'b" + i + "')", null);
        }
        users.createRole("tenant_role");
        users.createRole("bypass_role", true);
        users.createUser("tenant_a", "password");
        users.grantRoleToUser("tenant_a", "tenant_role");
        users.grantRoleToUser("tenant_a", "bypass_role");
        users.grantPrivilege("tenant_role", Privilege.Action.SELECT, "tenant_rows");
        users.grantPrivilege("bypass_role", Privilege.Action.SELECT, "tenant_rows");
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
    void bypassRoleSeesAllRows() {
        assertEquals(8, count("tenant_a"));
    }

    @Test
    void alterRoleNobypassRlsRestoresFiltering() {
        database.executeQuery("ALTER ROLE bypass_role NOBYPASSRLS", null);
        assertEquals(4, count("tenant_a"));
        database.executeQuery("ALTER ROLE bypass_role WITH BYPASSRLS", null);
        assertEquals(8, count("tenant_a"));
    }

    @Test
    void adminSeesAllRows() {
        users.resetAdminPassword();
        Session pending = authenticator.authenticate(UserStore.ADMIN_NAME, UserStore.DEFAULT_ADMIN_PASSWORD);
        database.executeQuery("ALTER USER admin PASSWORD 'adminpass'", null, pending);
        assertEquals(8, count(UserStore.ADMIN_NAME, "adminpass"));
    }

    private int count(String user) {
        return count(user, "password");
    }

    private int count(String user, String password) {
        Session session = authenticator.authenticate(user, password);
        @SuppressWarnings("unchecked")
        var rows = (java.util.List<java.util.Map<String, Object>>) database.executeQuery(
                "SELECT ID FROM tenant_rows", null, session);
        return rows.size();
    }
}
