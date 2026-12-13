package diesel;

import com.google.gson.JsonObject;
import diesel.observability.AdminApiHandler;
import diesel.observability.MetricsHttpServer;
import diesel.security.Authenticator;
import diesel.security.Privilege;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("network")
class AuthTest {

    @TempDir
    Path tempDir;

    private Database database;
    private Authenticator authenticator;
    private MetricsHttpServer server;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE AU_USERS (ID LONG PRIMARY KEY, NAME STRING)", null);
        database.executeQuery("CREATE TABLE AU_ORDERS (ID LONG PRIMARY KEY, USER_ID LONG)", null);
        database.getUserStore().ensureDefaultAdmin();
        authenticator = new Authenticator(database.getUserStore());
        server = new MetricsHttpServer("127.0.0.1", 0, null,
                AdminUiSupport.forDatabase(database, authenticator));
        assertTrue(server.start());
    }

    @AfterEach
    void tearDown() {
        server.stop();
        database.close();
    }

    @Test
    void loginIssuesSessionToken() throws IOException {
        AdminHttp.Response response = login("admin", "admin");
        assertEquals(200, response.status());
        JsonObject body = response.body();
        assertEquals("admin", body.get("userName").getAsString());
        assertTrue(body.get("token").getAsString().length() > 10);
        assertTrue(body.get("mustChangePassword").getAsBoolean());
    }

    @Test
    void wrongPasswordReturnsUnauthorizedWithRedirect() throws IOException {
        AdminHttp.Response response = login("admin", "wrong");
        assertEquals(401, response.status());
        assertEquals("/login", response.body().get("redirectTo").getAsString());
    }

    @Test
    void mustChangePasswordBlocksSchemaAccess() throws IOException {
        String token = login("admin", "admin").body().get("token").getAsString();
        AdminHttp.Response response = request("GET", AdminApiHandler.TABLES_PATH, token, null);
        assertEquals(403, response.status());
    }

    @Test
    void afterPasswordChangeSchemaAccessWorks() throws IOException {
        database.getUserStore().updatePassword("admin", "fresh-secret");
        String token = login("admin", "fresh-secret").body().get("token").getAsString();
        assertEquals(200, request("GET", AdminApiHandler.TABLES_PATH, token, null).status());
    }

    @Test
    void tableScopedGrantCannotReadOtherTableSchema() throws IOException {
        database.getUserStore().createUser("viewer", "viewer-secret");
        database.getUserStore().createRole("viewer_role");
        database.getUserStore().grantRoleToUser("viewer", "viewer_role");
        database.getUserStore().grantPrivilege("viewer_role", Privilege.Action.SELECT, "AU_USERS");

        String token = login("viewer", "viewer-secret").body().get("token").getAsString();
        assertEquals(200, request("GET", AdminApiHandler.SCHEMA_PATH + "?table=AU_USERS",
                token, null).status());
        assertEquals(403, request("GET", AdminApiHandler.SCHEMA_PATH + "?table=AU_ORDERS",
                token, null).status());
    }

    @Test
    void logoutInvalidatesSessionToken() throws IOException {
        database.getUserStore().createUser("viewer", "viewer-secret");
        String token = login("viewer", "viewer-secret").body().get("token").getAsString();
        assertEquals(401, login("viewer", "wrong").status());
        assertEquals(200, request("POST", AdminApiHandler.LOGOUT_PATH, token, "{}").status());
        assertEquals(401, request("GET", AdminApiHandler.TABLES_PATH, token, null).status());
    }

    private AdminHttp.Response login(String userName, String password) throws IOException {
        String payload = "{\"username\":\"" + userName + "\",\"password\":\"" + password + "\"}";
        return request("POST", AdminApiHandler.LOGIN_PATH, null, payload);
    }

    private AdminHttp.Response request(String method, String path, String token, String payload)
            throws IOException {
        return AdminHttp.request(server.getPort(), method, path, token, payload);
    }
}
