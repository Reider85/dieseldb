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

/** Prompt4 #120: restrictive policies are AND-ed with each other and with permissive ones. */
@Tag("query")
public class RestrictivePoliciesTest {

    @TempDir Path tempDir;
    private Database database;
    private Authenticator authenticator;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        UserStore users = database.getUserStore();
        authenticator = new Authenticator(users);
        database.executeQuery("CREATE TABLE tenant_rows (ID INTEGER, TENANT_ID STRING, DEPT STRING)", null);
        for (int i = 0; i < 8; i++) {
            String tenant = i < 4 ? "tenant_a" : "tenant_b";
            String dept = i % 2 == 0 ? "x" : "y";
            database.executeQuery("INSERT INTO tenant_rows (ID, TENANT_ID, DEPT) VALUES ("
                    + i + ", '" + tenant + "', '" + dept + "')", null);
        }
        users.createRole("tenant_role");
        users.createUser("tenant_a", "password");
        users.createUser("tenant_b", "password");
        users.grantRoleToUser("tenant_a", "tenant_role");
        users.grantRoleToUser("tenant_b", "tenant_role");
        for (Privilege.Action action : List.of(Privilege.Action.SELECT, Privilege.Action.INSERT,
                Privilege.Action.UPDATE)) {
            users.grantPrivilege("tenant_role", action, "tenant_rows");
        }
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
        }
    }

    @Test
    void restrictivePoliciesAreCombinedWithAnd() {
        database.executeQuery("CREATE POLICY r_tenant ON tenant_rows AS RESTRICTIVE FOR SELECT "
                + "USING (TENANT_ID = 'tenant_a')", null);
        database.executeQuery("CREATE POLICY r_dept ON tenant_rows FOR SELECT AS RESTRICTIVE "
                + "USING (DEPT = 'x')", null);
        database.executeQuery("ALTER TABLE tenant_rows ENABLE ROW LEVEL SECURITY", null);

        assertEquals(2, count());
    }

    @Test
    void permissiveOrIsAndedWithRestrictive() {
        database.executeQuery("CREATE POLICY p_a ON tenant_rows AS PERMISSIVE FOR SELECT "
                + "USING (TENANT_ID = 'tenant_a')", null);
        database.executeQuery("CREATE POLICY p_y ON tenant_rows FOR SELECT USING (DEPT = 'y')", null);
        database.executeQuery("CREATE POLICY r_id ON tenant_rows AS RESTRICTIVE FOR SELECT "
                + "USING (ID >= 2)", null);
        database.executeQuery("ALTER TABLE tenant_rows ENABLE ROW LEVEL SECURITY", null);

        assertEquals(4, count());
    }

    @Test
    void forAllPolicyAppliesToSelectInsertAndUpdate() {
        database.executeQuery("CREATE POLICY all_x ON tenant_rows FOR ALL USING (DEPT = 'x')", null);
        database.executeQuery("ALTER TABLE tenant_rows ENABLE ROW LEVEL SECURITY", null);
        assertEquals(4, count());

        assertThrows(AccessDeniedException.class, () -> database.executeQuery(
                "INSERT INTO tenant_rows (ID, TENANT_ID, DEPT) VALUES (8, 'tenant_a', 'y')",
                null, session()));
        database.executeQuery("INSERT INTO tenant_rows (ID, TENANT_ID, DEPT) VALUES (8, 'tenant_a', 'x')",
                null, session());
        assertEquals(5, count());

        database.executeQuery("UPDATE tenant_rows SET DEPT = 'x' WHERE ID = 1", null, session());
        assertEquals(5, count());
        database.executeQuery("UPDATE tenant_rows SET DEPT = 'y' WHERE ID = 0", null, session());
        assertEquals(4, count());
    }

    private Session session() {
        return authenticator.authenticate("tenant_a", "password");
    }

    private int count() {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT ID, TENANT_ID FROM tenant_rows", null, session());
        return rows.size();
    }
}
