package diesel;

import com.google.gson.JsonObject;
import diesel.observability.AdminApiHandler;
import diesel.observability.MetricsHttpServer;
import diesel.security.Authenticator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt 4 #157: GET /api/bulk/status exposes the last load's progress. */
@ResourceLock("diesel.bulk.load.stats")
@Tag("network")
class BulkStatusApiTest {
    @TempDir
    Path tempDir;

    private Database database;
    private MetricsHttpServer server;
    private String token;

    @BeforeEach
    void setUp() throws IOException {
        database = new Database(tempDir.toString());
        Files.writeString(tempDir.resolve("checkpoint.json"), "{}");
        database.getUserStore().ensureDefaultAdmin();
        database.getUserStore().updatePassword("admin", "bulk-secret");
        Authenticator authenticator = new Authenticator(database.getUserStore());
        token = authenticator.authenticate("admin", "bulk-secret").getToken().getId().toString();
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
    void reportsCompletedLoadOverHttp() throws IOException {
        database.executeQuery("CREATE TABLE T (ID LONG PRIMARY KEY, NAME STRING)", null);
        Path file = tempDir.resolve("api.csv");
        Files.writeString(file, "ID,NAME\n1,A\n2,B\n3,C\n");
        database.executeQuery("COPY T FROM '" + sqlPath(file)
                + "' WITH (FORMAT csv, HEADER true, PROGRESS true)", null);

        AdminHttp.Response response = request("GET", AdminApiHandler.BULK_STATUS_PATH, token, null);
        assertEquals(200, response.status());
        JsonObject body = response.body();
        assertEquals("COMPLETED", body.get("state").getAsString());
        assertEquals(3, body.get("rowsLoaded").getAsInt());
        assertEquals(100, body.get("progressPercent").getAsInt());
    }

    @Test
    void requiresAuthentication() throws IOException {
        assertEquals(401, request("GET", AdminApiHandler.BULK_STATUS_PATH, null, null).status());
    }

    private AdminHttp.Response request(String method, String path, String authToken, String payload)
            throws IOException {
        return AdminHttp.request(server.getPort(), method, path, authToken, payload);
    }

    private static String sqlPath(Path path) {
        return path.toAbsolutePath().toString().replace('\\', '/');
    }
}
