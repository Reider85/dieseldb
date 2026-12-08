package diesel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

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

/** Prompt4 #120: DROP POLICY removes a named policy and leaves the others in force. */
@Tag("query")
public class DropPolicyTest {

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
        users.grantPrivilege("tenant_role", Privilege.Action.SELECT, "tenant_rows");
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
        }
    }

    @Test
    void droppedPolicyStopsApplyingAndRemainingOnesStay() {
        database.executeQuery("CREATE POLICY p_a ON tenant_rows FOR SELECT "
                + "USING (TENANT_ID = 'tenant_a')", null);
        database.executeQuery("CREATE POLICY p_b ON tenant_rows FOR SELECT "
                + "USING (TENANT_ID = 'tenant_b')", null);
        database.executeQuery("ALTER TABLE tenant_rows ENABLE ROW LEVEL SECURITY", null);
        assertEquals(8, count("tenant_a"));

        database.executeQuery("DROP POLICY p_a ON tenant_rows", null);
        assertEquals(4, count("tenant_a"));

        database.executeQuery("DROP POLICY p_b ON tenant_rows", null);
        assertEquals(8, count("tenant_a"));
    }

    @Test
    void droppedPolicyAndRestrictiveKindSurviveRestart() {
        database.executeQuery("CREATE POLICY p_a ON tenant_rows FOR SELECT "
                + "USING (TENANT_ID = 'tenant_a')", null);
        database.executeQuery("CREATE POLICY p_b ON tenant_rows FOR SELECT "
                + "USING (TENANT_ID = 'tenant_b')", null);
        database.executeQuery("CREATE POLICY r_x ON tenant_rows AS RESTRICTIVE FOR ALL "
                + "USING (DEPT = 'x')", null);
        database.executeQuery("ALTER TABLE tenant_rows ENABLE ROW LEVEL SECURITY", null);
        assertEquals(4, count("tenant_a"));

        database.executeQuery("DROP POLICY p_b ON tenant_rows", null);
        assertEquals(2, count("tenant_a"));

        database.close();
        database = new Database(tempDir.toString());
        authenticator = new Authenticator(database.getUserStore());
        assertEquals(2, count("tenant_a"));
    }

    @Test
    void droppingPolicyOnMissingTableFails() {
        assertThrows(TableNotFoundException.class,
                () -> database.executeQuery("DROP POLICY p ON missing_table", null));
    }

    private int count(String user) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT ID, TENANT_ID FROM tenant_rows", null,
                authenticator.authenticate(user, "password"));
        return rows.size();
    }
}
