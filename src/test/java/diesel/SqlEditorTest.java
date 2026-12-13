package diesel;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import diesel.observability.AdminApiHandler;
import diesel.observability.MetricsHttpServer;
import diesel.security.Authenticator;
import diesel.security.Session;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("network")
class SqlEditorTest {

    @TempDir
    Path tempDir;

    private Database database;
    private MetricsHttpServer server;
    private String token;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE SE_USERS (ID LONG PRIMARY KEY, NAME STRING)", null);
        for (int i = 1; i <= 10; i++) {
            database.executeQuery("INSERT INTO SE_USERS (ID, NAME) VALUES (" + i + ", 'user" + i + "')", null);
        }
        database.getUserStore().ensureDefaultAdmin();
        database.getUserStore().updatePassword("admin", "se-secret");
        Authenticator authenticator = new Authenticator(database.getUserStore());
        Session session = authenticator.authenticate("admin", "se-secret");
        token = session.getToken().getId().toString();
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
    void selectReturnsColumnsAndRows() throws IOException {
        AdminHttp.Response response = request("POST", AdminApiHandler.QUERY_PATH, token,
                "{\"sql\":\"SELECT * FROM SE_USERS LIMIT 10\"}");
        assertEquals(200, response.status());
        JsonObject body = response.body();
        assertEquals("rows", body.get("status").getAsString());
        assertEquals(10, body.get("rowCount").getAsInt());
        JsonArray columns = body.getAsJsonArray("columns");
        assertTrue(has(columns, "ID"));
        assertTrue(has(columns, "NAME"));
        JsonArray rows = body.getAsJsonArray("rows");
        assertEquals(10, rows.size());
        assertEquals(columns.size(), rows.get(0).getAsJsonArray().size());
        assertTrue(body.has("durationMs"));
    }

    @Test
    void authorizedDmlIsExecuted() throws IOException {
        AdminHttp.Response response = request("POST", AdminApiHandler.QUERY_PATH, token,
                "{\"sql\":\"INSERT INTO SE_USERS (ID, NAME) VALUES (11, 'user11')\"}");
        assertEquals(200, response.status());
        assertEquals("ok", response.body().get("status").getAsString());
    }

    @Test
    void invalidSqlReturnsError() throws IOException {
        AdminHttp.Response response = request("POST", AdminApiHandler.QUERY_PATH, token,
                "{\"sql\":\"SELECT * FROM NO_SUCH_TABLE\"}");
        assertEquals(400, response.status());
        assertTrue(response.body().has("error"));
    }

    @Test
    void requiresAuthentication() throws IOException {
        AdminHttp.Response response = request("POST", AdminApiHandler.QUERY_PATH, null,
                "{\"sql\":\"SELECT 1\"}");
        assertEquals(401, response.status());
        assertEquals("/login", response.body().get("redirectTo").getAsString());
    }

    private AdminHttp.Response request(String method, String path, String authToken, String payload)
            throws IOException {
        return AdminHttp.request(server.getPort(), method, path, authToken, payload);
    }

    private static boolean has(JsonArray values, String expected) {
        for (JsonElement element : values) {
            if (expected.toUpperCase(Locale.ROOT).equals(element.getAsString().toUpperCase(Locale.ROOT))) {
                return true;
            }
        }
        return false;
    }
}
