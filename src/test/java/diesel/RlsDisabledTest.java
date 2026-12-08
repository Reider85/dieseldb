package diesel;

import static org.junit.jupiter.api.Assertions.assertEquals;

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

/** Prompt4 #119: a policy is inert until ENABLE ROW LEVEL SECURITY is issued. */
@Tag("query")
public class RlsDisabledTest {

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
                    + i + ", 'A', 'a" + i + "')", null);
            database.executeQuery("INSERT INTO tenant_rows (ID, TENANT_ID, NAME) VALUES ("
                    + (i + 4) + ", 'B', 'b" + i + "')", null);
        }
        users.createRole("tenant_role");
        users.createUser("tenant_a", "password");
        users.grantRoleToUser("tenant_a", "tenant_role");
        users.grantPrivilege("tenant_role", Privilege.Action.SELECT, "tenant_rows");
        database.executeQuery("CREATE POLICY only_a ON tenant_rows FOR SELECT USING (TENANT_ID = 'A')", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
        }
    }

    @Test
    void policyIsNotAppliedWhileRlsIsDisabled() {
        assertEquals(8, count());
        database.executeQuery("ALTER TABLE tenant_rows DISABLE ROW LEVEL SECURITY", null);
        assertEquals(8, count());
        database.executeQuery("ALTER TABLE tenant_rows ENABLE ROW LEVEL SECURITY", null);
        assertEquals(4, count());
        database.executeQuery("ALTER TABLE tenant_rows DISABLE ROW LEVEL SECURITY", null);
        assertEquals(8, count());
    }

    private int count() {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> result = (List<Map<String, Object>>) database.executeQuery(
                "SELECT ID, TENANT_ID FROM tenant_rows", null,
                authenticator.authenticate("tenant_a", "password"));
        return result.size();
    }
}
