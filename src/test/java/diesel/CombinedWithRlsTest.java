package diesel;

import static org.junit.jupiter.api.Assertions.assertEquals;

import diesel.security.Authenticator;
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

/** Prompt4 #122: RLS row filtering and column masking apply together. */
@Tag("query")
public class CombinedWithRlsTest {

    @TempDir Path tempDir;
    private Database database;
    private Authenticator authenticator;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        UserStore users = database.getUserStore();
        authenticator = new Authenticator(users);
        database.executeQuery("CREATE TABLE employees (ID INTEGER, TENANT_ID STRING, SALARY INTEGER)", null);
        for (int i = 1; i <= 3; i++) {
            database.executeQuery("INSERT INTO employees (ID, TENANT_ID, SALARY) VALUES ("
                    + i + ", 'tenant_a', " + (i * 100) + ")", null);
            database.executeQuery("INSERT INTO employees (ID, TENANT_ID, SALARY) VALUES ("
                    + (i + 3) + ", 'tenant_b', " + ((i + 3) * 100) + ")", null);
        }
        users.createRole("tenant_role");
        users.createUser("tenant_a", "password");
        users.createUser("tenant_b", "password");
        users.grantRoleToUser("tenant_a", "tenant_role");
        users.grantRoleToUser("tenant_b", "tenant_role");
        database.executeQuery("GRANT SELECT ON employees TO tenant_role", null);

        database.executeQuery("CREATE POLICY tenant_filter ON employees FOR SELECT "
                + "USING (TENANT_ID = CURRENT_USER)", null);
        database.executeQuery("ALTER TABLE employees ENABLE ROW LEVEL SECURITY", null);
        Session admin = loginAdmin();
        database.executeQuery("CREATE MASKING POLICY salary_mask ON employees COLUMN SALARY "
                + "USING (case when current_user() = 'admin' then SALARY else '***' end)", null, admin);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void rlsFiltersRowsAndMaskingHidesSalary() {
        Session a = authenticator.authenticate("tenant_a", "password");
        List<Map<String, Object>> aRows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT ID, SALARY FROM employees", null, a);
        assertEquals(3, aRows.size());
        assertEquals("***", String.valueOf(aRows.get(0).get("SALARY")));

        Session b = authenticator.authenticate("tenant_b", "password");
        List<Map<String, Object>> bRows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT ID, SALARY FROM employees", null, b);
        assertEquals(3, bRows.size());
        assertEquals("***", String.valueOf(bRows.get(0).get("SALARY")));

        Session admin = loginAdmin();
        List<Map<String, Object>> adminRows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT ID, SALARY FROM employees", null, admin);
        assertEquals(6, adminRows.size());
        assertEquals(100, ((Number) adminRows.get(0).get("SALARY")).intValue());
    }

    private Session loginAdmin() {
        UserStore users = database.getUserStore();
        users.resetAdminPassword();
        Session temp = authenticator.authenticate(UserStore.ADMIN_NAME, UserStore.DEFAULT_ADMIN_PASSWORD);
        database.executeQuery("ALTER USER admin PASSWORD 'adminpass'", null, temp);
        return authenticator.authenticate(UserStore.ADMIN_NAME, "adminpass");
    }
}
