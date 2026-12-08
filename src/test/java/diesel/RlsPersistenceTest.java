package diesel;

import static org.junit.jupiter.api.Assertions.assertEquals;

import diesel.security.Authenticator;
import diesel.security.Privilege;
import diesel.security.UserStore;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.io.TempDir;

/** Prompt4 #119: policies and the enable flag survive a database restart. */
@Tag("query")
public class RlsPersistenceTest {

    @TempDir Path tempDir;
    private Database database;

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
        }
    }

    @Test
    void policiesAndEnableFlagSurviveRestart() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE tenant_rows (ID INTEGER, TENANT_ID STRING)", null);
        for (int i = 0; i < 4; i++) {
            database.executeQuery("INSERT INTO tenant_rows (ID, TENANT_ID) VALUES (" + i + ", 'tenant_a')", null);
            database.executeQuery("INSERT INTO tenant_rows (ID, TENANT_ID) VALUES ("
                    + (i + 4) + ", 'tenant_b')", null);
        }
        UserStore users = database.getUserStore();
        users.createRole("tenant_role");
        users.createUser("tenant_a", "password");
        users.createUser("tenant_b", "password");
        users.grantRoleToUser("tenant_a", "tenant_role");
        users.grantRoleToUser("tenant_b", "tenant_role");
        users.grantPrivilege("tenant_role", Privilege.Action.SELECT, "tenant_rows");
        database.executeQuery("CREATE POLICY tenant_a_select ON tenant_rows FOR SELECT "
                + "USING (TENANT_ID = CURRENT_USER)", null);
        database.executeQuery("CREATE POLICY tenant_b_select ON tenant_rows FOR SELECT "
                + "USING (TENANT_ID = CURRENT_USER)", null);
        database.executeQuery("ALTER TABLE tenant_rows ENABLE ROW LEVEL SECURITY", null);

        database.close();
        database = new Database(tempDir.toString());
        Authenticator authenticator = new Authenticator(database.getUserStore());
        assertEquals(4, count(authenticator, "tenant_a"));
        assertEquals(4, count(authenticator, "tenant_b"));

        database.executeQuery("ALTER TABLE tenant_rows DISABLE ROW LEVEL SECURITY", null);
        assertEquals(8, count(authenticator, "tenant_a"));
    }

    @Test
    void restrictiveAndForAllPoliciesSurviveRestart() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE scoped_rows (ID INTEGER, TENANT_ID STRING, DEPT STRING)", null);
        for (int i = 0; i < 8; i++) {
            String tenant = i < 4 ? "tenant_a" : "tenant_b";
            String dept = i % 2 == 0 ? "x" : "y";
            database.executeQuery("INSERT INTO scoped_rows (ID, TENANT_ID, DEPT) VALUES ("
                    + i + ", '" + tenant + "', '" + dept + "')", null);
        }
        UserStore users = database.getUserStore();
        users.createRole("tenant_role");
        users.createUser("tenant_a", "password");
        users.grantRoleToUser("tenant_a", "tenant_role");
        users.grantPrivilege("tenant_role", Privilege.Action.SELECT, "scoped_rows");
        database.executeQuery("CREATE POLICY p_a ON scoped_rows FOR SELECT "
                + "USING (TENANT_ID = 'tenant_a')", null);
        database.executeQuery("CREATE POLICY r_x ON scoped_rows AS RESTRICTIVE FOR ALL "
                + "USING (DEPT = 'x')", null);
        database.executeQuery("ALTER TABLE scoped_rows ENABLE ROW LEVEL SECURITY", null);

        database.close();
        database = new Database(tempDir.toString());
        Authenticator authenticator = new Authenticator(database.getUserStore());
        assertEquals(2, count(authenticator, "tenant_a", "scoped_rows"));
    }

    @Test
    void bypassRlsAttributeSurvivesRestart() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE scoped_rows (ID INTEGER, TENANT_ID STRING)", null);
        for (int i = 0; i < 8; i++) {
            String tenant = i < 4 ? "tenant_a" : "tenant_b";
            database.executeQuery("INSERT INTO scoped_rows (ID, TENANT_ID) VALUES ("
                    + i + ", '" + tenant + "')", null);
        }
        UserStore users = database.getUserStore();
        database.executeQuery("CREATE ROLE bypass_role WITH BYPASSRLS", null);
        users.createUser("tenant_a", "password");
        users.grantRoleToUser("tenant_a", "bypass_role");
        users.grantPrivilege("bypass_role", Privilege.Action.SELECT, "scoped_rows");
        database.executeQuery("CREATE POLICY tenant_filter ON scoped_rows FOR SELECT "
                + "USING (TENANT_ID = CURRENT_USER)", null);
        database.executeQuery("ALTER TABLE scoped_rows ENABLE ROW LEVEL SECURITY", null);

        database.close();
        database = new Database(tempDir.toString());
        Authenticator authenticator = new Authenticator(database.getUserStore());
        assertEquals(8, count(authenticator, "tenant_a", "scoped_rows"));
        database.executeQuery("ALTER ROLE bypass_role NOBYPASSRLS", null);
        assertEquals(4, count(authenticator, "tenant_a", "scoped_rows"));
    }

    private int count(Authenticator authenticator, String user) {
        return count(authenticator, user, "tenant_rows");
    }

    private int count(Authenticator authenticator, String user, String table) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT ID, TENANT_ID FROM " + table, null,
                authenticator.authenticate(user, "password"));
        return rows.size();
    }
}
