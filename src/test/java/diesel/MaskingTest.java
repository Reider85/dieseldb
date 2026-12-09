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

/** Prompt4 #122: masking hides a column from interns but not from admins. */
@Tag("query")
public class MaskingTest {

    @TempDir Path tempDir;
    private Database database;
    private Authenticator authenticator;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        UserStore users = database.getUserStore();
        authenticator = new Authenticator(users);
        database.executeQuery("CREATE TABLE salaries (ID INTEGER, NAME STRING, SALARY INTEGER)", null);
        database.executeQuery("INSERT INTO salaries (ID, NAME, SALARY) VALUES (1, 'Alice', 100)", null);
        users.createRole("intern");
        users.createUser("intern_user", "password");
        users.grantRoleToUser("intern_user", "intern");
        database.executeQuery("GRANT SELECT ON salaries TO intern", null);

        Session admin = loginAdmin();
        database.executeQuery("CREATE MASKING POLICY salary_mask ON salaries COLUMN SALARY "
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
    void internSeesMaskAndAdminSeesRealValue() {
        Session intern = authenticator.authenticate("intern_user", "password");
        List<Map<String, Object>> internRows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT ID, SALARY FROM salaries", null, intern);
        assertEquals("***", String.valueOf(internRows.get(0).get("SALARY")));

        Session admin = loginAdmin();
        List<Map<String, Object>> adminRows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT ID, SALARY FROM salaries", null, admin);
        assertEquals(100, ((Number) adminRows.get(0).get("SALARY")).intValue());
    }

    @Test
    @SuppressWarnings("unchecked")
    void policySurvivesRestart() {
        database.close();
        database = new Database(tempDir.toString());
        authenticator = new Authenticator(database.getUserStore());
        Session intern = authenticator.authenticate("intern_user", "password");
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT ID, SALARY FROM salaries", null, intern);
        assertEquals("***", String.valueOf(rows.get(0).get("SALARY")));
    }

    private Session loginAdmin() {
        UserStore users = database.getUserStore();
        users.resetAdminPassword();
        Session temp = authenticator.authenticate(UserStore.ADMIN_NAME, UserStore.DEFAULT_ADMIN_PASSWORD);
        database.executeQuery("ALTER USER admin PASSWORD 'adminpass'", null, temp);
        return authenticator.authenticate(UserStore.ADMIN_NAME, "adminpass");
    }
}
