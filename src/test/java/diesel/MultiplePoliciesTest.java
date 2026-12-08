package diesel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.security.Authenticator;
import diesel.security.Privilege;
import diesel.security.UserStore;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Prompt4 #120: permissive policies on one table are combined with OR. */
@Tag("query")
public class MultiplePoliciesTest {

    @TempDir Path tempDir;
    private Database database;
    private Authenticator authenticator;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        UserStore users = database.getUserStore();
        authenticator = new Authenticator(users);
        database.executeQuery("CREATE TABLE tenant_rows (ID INTEGER, TENANT_ID STRING, NAME STRING)", null);
        for (int i = 0; i < 8; i++) {
            String tenant = i < 4 ? "tenant_a" : "tenant_b";
            database.executeQuery("INSERT INTO tenant_rows (ID, TENANT_ID, NAME) VALUES ("
                    + i + ", '" + tenant + "', 'name" + i + "')", null);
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
    void twoPermissivePoliciesAreCombinedWithOr() {
        database.executeQuery("CREATE POLICY p_a ON tenant_rows FOR SELECT "
                + "USING (TENANT_ID = 'tenant_a')", null);
        database.executeQuery("CREATE POLICY p_b ON tenant_rows FOR SELECT "
                + "USING (TENANT_ID = 'tenant_b')", null);
        database.executeQuery("ALTER TABLE tenant_rows ENABLE ROW LEVEL SECURITY", null);

        assertEquals(8, count("tenant_a"));
        assertEquals(8, count("tenant_b"));
    }

    @Test
    void unionCanBeWiderThanAnySinglePolicy() {
        database.executeQuery("CREATE POLICY p_own ON tenant_rows FOR SELECT "
                + "USING (TENANT_ID = CURRENT_USER)", null);
        database.executeQuery("CREATE POLICY p_shared ON tenant_rows FOR SELECT "
                + "USING (ID < 2)", null);
        database.executeQuery("ALTER TABLE tenant_rows ENABLE ROW LEVEL SECURITY", null);

        List<Map<String, Object>> aRows = rows("tenant_a");
        List<Map<String, Object>> bRows = rows("tenant_b");
        assertEquals(4, aRows.size());
        assertEquals(6, bRows.size());
        assertTrue(bRows.stream().allMatch(row -> "tenant_a".equals(String.valueOf(row.get("TENANT_ID")))
                || "tenant_b".equals(String.valueOf(row.get("TENANT_ID")))));
    }

    private int count(String user) {
        return rows(user).size();
    }

    private List<Map<String, Object>> rows(String user) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> result = (List<Map<String, Object>>) database.executeQuery(
                "SELECT ID, TENANT_ID FROM tenant_rows", null,
                authenticator.authenticate(user, "password"));
        return result;
    }
}
