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
class ExplainVisualizerTest {

    @TempDir
    Path tempDir;

    private Database database;
    private MetricsHttpServer server;
    private String token;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE EV_USERS (ID LONG PRIMARY KEY, NAME STRING)", null);
        database.executeQuery("CREATE INDEX EV_IDX_NAME ON EV_USERS(NAME)", null);
        database.executeQuery("INSERT INTO EV_USERS (ID, NAME) VALUES (1, 'alice')", null);
        database.getUserStore().ensureDefaultAdmin();
        database.getUserStore().updatePassword("admin", "ev-secret");
        Authenticator authenticator = new Authenticator(database.getUserStore());
        Session session = authenticator.authenticate("admin", "ev-secret");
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
    void returnsPlanTreeWithNodesAndCardinality() throws IOException {
        AdminHttp.Response response = request("POST", AdminApiHandler.EXPLAIN_PATH, token,
                "{\"sql\":\"SELECT * FROM EV_USERS WHERE NAME = 'alice'\"}");
        assertEquals(200, response.status());
        JsonObject body = response.body();
        assertTrue(body.has("tree"));
        assertTrue(body.get("nodeCount").getAsInt() > 0);
        assertTrue(body.get("text").getAsString().contains("Execution Plan"));
        JsonObject tree = body.getAsJsonObject("tree");
        assertEquals("ROOT", tree.get("type").getAsString());
        assertTrue(tree.getAsJsonArray("children").size() > 0);
        assertTrue(hasNodeType(tree, "SCAN"));
        assertTrue(hasCardinality(tree));
    }

    @Test
    void acceptsAlreadyPrefixedExplain() throws IOException {
        AdminHttp.Response response = request("POST", AdminApiHandler.EXPLAIN_PATH, token,
                "{\"sql\":\"EXPLAIN SELECT * FROM EV_USERS\"}");
        assertEquals(200, response.status());
        assertTrue(response.body().has("tree"));
    }

    @Test
    void requiresAuthentication() throws IOException {
        AdminHttp.Response response = request("POST", AdminApiHandler.EXPLAIN_PATH, null,
                "{\"sql\":\"SELECT * FROM EV_USERS\"}");
        assertEquals(401, response.status());
        assertEquals("/login", response.body().get("redirectTo").getAsString());
    }

    private AdminHttp.Response request(String method, String path, String authToken, String payload)
            throws IOException {
        return AdminHttp.request(server.getPort(), method, path, authToken, payload);
    }

    private static boolean hasNodeType(JsonObject node, String expected) {
        JsonElement type = node.get("type");
        if (type != null && expected.equals(type.getAsString().toUpperCase(Locale.ROOT))) {
            return true;
        }
        for (JsonElement child : node.getAsJsonArray("children")) {
            if (hasNodeType(child.getAsJsonObject(), expected)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasCardinality(JsonObject node) {
        if (node.has("cardinality")) {
            return true;
        }
        for (JsonElement child : node.getAsJsonArray("children")) {
            if (hasCardinality(child.getAsJsonObject())) {
                return true;
            }
        }
        return false;
    }
}
