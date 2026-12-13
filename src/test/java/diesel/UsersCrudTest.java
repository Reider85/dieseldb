package diesel;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import diesel.observability.AdminApiHandler;
import diesel.observability.MetricsHttpServer;
import diesel.security.AccessDeniedException;
import diesel.security.AuthException;
import diesel.security.Authenticator;
import diesel.security.Session;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Admin UI user/role CRUD over the JSON API (prompt4 #144). */
@Tag("network")
class UsersCrudTest {

    @TempDir
    Path tempDir;

    private Database database;
    private Authenticator authenticator;
    private MetricsHttpServer server;
    private String token;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.getUserStore().ensureDefaultAdmin();
        database.getUserStore().updatePassword("admin", "uc-secret");
        authenticator = new Authenticator(database.getUserStore());
        token = authenticator.authenticate("admin", "uc-secret").getToken().getId().toString();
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
    void createListAndDeleteUser() throws IOException {
        assertEquals(200, request("POST", AdminApiHandler.USERS_PATH, token,
                "{\"name\":\"alice\",\"password\":\"pw123\",\"roles\":\"\"}").status());
        assertEquals(200, request("POST", AdminApiHandler.ROLES_PATH, token,
                "{\"name\":\"analyst\"}").status());
        assertEquals(200, request("POST", AdminApiHandler.USERS_PATH, token,
                "{\"name\":\"bob\",\"password\":\"pw123\",\"roles\":\"analyst\"}").status());

        JsonObject body = request("GET", AdminApiHandler.USERS_PATH, token, null).body();
        JsonArray users = body.getAsJsonArray("users");
        assertTrue(hasUser(users, "alice"));
        assertTrue(hasUser(users, "bob"));
        assertTrue(hasRole(body.getAsJsonArray("roles"), "analyst"));
        for (com.google.gson.JsonElement entry : users) {
            if ("bob".equals(entry.getAsJsonObject().get("name").getAsString())) {
                assertEquals("analyst", entry.getAsJsonObject().getAsJsonArray("roles").get(0).getAsString());
            }
        }

        assertEquals(200, request("DELETE", AdminApiHandler.USERS_PATH + "?name=alice",
                token, null).status());
        assertEquals(200, request("DELETE", AdminApiHandler.ROLES_PATH + "?name=analyst",
                token, null).status());
        body = request("GET", AdminApiHandler.USERS_PATH, token, null).body();
        assertFalse(hasUser(body.getAsJsonArray("users"), "alice"));
        assertFalse(hasRole(body.getAsJsonArray("roles"), "analyst"));
    }

    @Test
    void nonAdminCannotManageUsers() throws IOException {
        database.getUserStore().createUser("bob", "pw123");
        JsonObject login = request("POST", AdminApiHandler.LOGIN_PATH, null,
                "{\"username\":\"bob\",\"password\":\"pw123\"}").body();
        String bobToken = login.get("token").getAsString();

        assertEquals(403, request("GET", AdminApiHandler.USERS_PATH, bobToken, null).status());
        assertEquals(403, request("POST", AdminApiHandler.USERS_PATH, bobToken,
                "{\"name\":\"carol\",\"password\":\"pw\"}").status());
        assertEquals(403, request("DELETE", AdminApiHandler.USERS_PATH + "?name=bob",
                bobToken, null).status());
    }

    @Test
    void dropUserSqlEnforcesAdminPrivilege() {
        database.getUserStore().createUser("charlie", "pw123");
        Session adminSession = authenticator.authenticate("admin", "uc-secret");
        Session charlieSession = authenticator.authenticate("charlie", "pw123");

        assertThrows(AccessDeniedException.class, () ->
                database.executeQuery("DROP USER charlie", null, charlieSession));
        database.executeQuery("DROP USER charlie", null, adminSession);
        assertThrows(AuthException.class, () -> authenticator.authenticate("charlie", "pw123"));

        database.executeQuery("CREATE ROLE temp_role", null, adminSession);
        database.executeQuery("DROP ROLE temp_role", null, adminSession);
        assertFalse(database.getUserStore().roleExists("temp_role"));
    }

    private AdminHttp.Response request(String method, String path, String authToken, String payload)
            throws IOException {
        return AdminHttp.request(server.getPort(), method, path, authToken, payload);
    }

    private static boolean hasUser(JsonArray users, String name) {
        for (com.google.gson.JsonElement entry : users) {
            if (name.equals(entry.getAsJsonObject().get("name").getAsString())) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasRole(JsonArray roles, String name) {
        for (com.google.gson.JsonElement entry : roles) {
            if (name.equals(entry.getAsJsonObject().get("name").getAsString())) {
                return true;
            }
        }
        return false;
    }
}
