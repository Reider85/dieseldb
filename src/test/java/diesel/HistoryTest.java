package diesel;

import com.google.gson.JsonArray;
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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("network")
class HistoryTest {

    @TempDir
    Path tempDir;

    private Database database;
    private MetricsHttpServer server;
    private String token;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE HI_USERS (ID LONG PRIMARY KEY, NAME STRING)", null);
        for (int i = 1; i <= 5; i++) {
            database.executeQuery("INSERT INTO HI_USERS (ID, NAME) VALUES (" + i + ", 'user" + i + "')", null);
        }
        database.getUserStore().ensureDefaultAdmin();
        database.getUserStore().updatePassword("admin", "hi-secret");
        Authenticator authenticator = new Authenticator(database.getUserStore());
        Session session = authenticator.authenticate("admin", "hi-secret");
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
    void storesLastHundredQueriesAndAllowsRerun() throws IOException {
        for (int i = 0; i < 100; i++) {
            String sql = "SELECT * FROM HI_USERS WHERE ID = " + i;
            AdminHttp.Response response = request("POST", AdminApiHandler.QUERY_PATH, token,
                    "{\"sql\":\"" + sql + "\"}");
            assertEquals(200, response.status());
        }

        AdminHttp.Response response = request("GET", AdminApiHandler.HISTORY_PATH, token, null);
        assertEquals(200, response.status());
        JsonObject body = response.body();
        assertEquals(100, body.get("count").getAsInt());
        JsonArray entries = body.getAsJsonArray("entries");
        assertEquals(100, entries.size());
        String newest = entries.get(0).getAsJsonObject().get("sql").getAsString();
        assertEquals("SELECT * FROM HI_USERS WHERE ID = 99", newest);
        assertEquals("query", entries.get(0).getAsJsonObject().get("type").getAsString());
        assertTrue(newest.length() > 0);

        AdminHttp.Response rerun = request("POST", AdminApiHandler.QUERY_PATH, token,
                "{\"sql\":\"" + newest + "\"}");
        assertEquals(200, rerun.status());
        assertEquals(0, rerun.body().get("rowCount").getAsInt());
        assertEquals(100, request("GET", AdminApiHandler.HISTORY_PATH, token, null)
                .body().get("count").getAsInt());
    }

    @Test
    void requiresAuthentication() throws IOException {
        AdminHttp.Response response = request("GET", AdminApiHandler.HISTORY_PATH, null, null);
        assertEquals(401, response.status());
        assertEquals("/login", response.body().get("redirectTo").getAsString());
    }

    private AdminHttp.Response request(String method, String path, String authToken, String payload)
            throws IOException {
        return AdminHttp.request(server.getPort(), method, path, authToken, payload);
    }
}
