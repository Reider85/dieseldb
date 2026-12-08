package diesel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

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

/** Prompt4 #119: basic per-tenant row visibility through CREATE POLICY + ENABLE RLS. */
@Tag("query")
public class RlsBasicTest {

    @TempDir Path tempDir;
    private Database database;
    private Authenticator authenticator;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        UserStore users = database.getUserStore();
        authenticator = new Authenticator(users);
        database.executeQuery("CREATE TABLE tenant_rows (ID INTEGER, TENANT_ID STRING, NAME STRING)", null);
        for (int i = 0; i < 10; i++) {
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
        users.grantPrivilege("tenant_role", Privilege.Action.SELECT, "tenant_rows");
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
        }
    }

    @Test
    void tenantSeesOnlyOwnRows() {
        database.executeQuery("CREATE POLICY tenant_a_select ON tenant_rows FOR SELECT "
                + "USING (TENANT_ID = CURRENT_USER)", null);
        database.executeQuery("CREATE POLICY tenant_b_select ON tenant_rows FOR SELECT "
                + "USING (TENANT_ID = CURRENT_USER)", null);
        database.executeQuery("ALTER TABLE tenant_rows ENABLE ROW LEVEL SECURITY", null);

        List<Map<String, Object>> aRows = rows("tenant_a");
        List<Map<String, Object>> bRows = rows("tenant_b");
        assertEquals(10, aRows.size());
        assertEquals(10, bRows.size());
        assertTrue(aRows.stream().allMatch(row -> "tenant_a".equals(String.valueOf(row.get("TENANT_ID")))));
        assertTrue(bRows.stream().allMatch(row -> "tenant_b".equals(String.valueOf(row.get("TENANT_ID")))));
    }

    @Test
    void embeddedSessionUsesTheEmbeddedUser() {
        database.executeQuery("CREATE POLICY tenant_a_select ON tenant_rows FOR SELECT "
                + "USING (TENANT_ID = 'tenant_a')", null);
        database.executeQuery("ALTER TABLE tenant_rows ENABLE ROW LEVEL SECURITY", null);
        assertEquals(10, rows("tenant_a").size());
    }

    private List<Map<String, Object>> rows(String user) {
        Session session = authenticator.authenticate(user, "password");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> result = (List<Map<String, Object>>) database.executeQuery(
                "SELECT ID, TENANT_ID FROM tenant_rows", null, session);
        return result;
    }
}
