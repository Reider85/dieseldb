package diesel;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import diesel.observability.AdminApiHandler;
import diesel.observability.MetricsHttpServer;
import diesel.security.Authenticator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Master/standby, lag and sync mode fields on the admin monitor (prompt4 #144). */
@Tag("network")
class ReplicationMonitorTest {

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
        database.getUserStore().updatePassword("admin", "rm-secret");
        authenticator = new Authenticator(database.getUserStore());
        token = authenticator.authenticate("admin", "rm-secret").getToken().getId().toString();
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
    void exposedStatusContainsRoleLagAndSyncMode() throws IOException {
        JsonObject body = request("GET", AdminApiHandler.REPLICATION_PATH, token, null).body();
        assertTrue(body.has("role"));
        assertTrue(body.has("connected"));
        assertTrue(body.has("lagMs"));
        assertTrue(body.has("lagBytes"));
        assertTrue(body.has("appliedLsn"));
        assertTrue(body.has("syncMode"));
        assertEquals("OFF", body.get("syncMode").getAsString().toUpperCase());
    }

    @Test
    void standbyStatusIsRendered() throws IOException {
        String status = "{\"role\":\"standby\",\"connected\":true,\"syncMode\":\"ON\","
                + "\"lagMs\":42,\"lagBytes\":128,\"appliedLsn\":1000,\"receivedEntries\":7}";
        AdminUiSupport support = AdminUiSupport.forDatabase(database, authenticator);
        MetricsHttpServer standbyServer = new MetricsHttpServer("127.0.0.1", 0, null,
                support.withReplicationStatus(() -> JsonParser.parseString(status).getAsJsonObject()));
        assertTrue(standbyServer.start());
        try {
            JsonObject body = AdminHttp.request(standbyServer.getPort(), "GET",
                    AdminApiHandler.REPLICATION_PATH, token, null).body();
            assertEquals("standby", body.get("role").getAsString());
            assertEquals("ON", body.get("syncMode").getAsString());
            assertEquals(42, body.get("lagMs").getAsInt());
            assertEquals(128, body.get("lagBytes").getAsInt());
            assertEquals(1000, body.get("appliedLsn").getAsLong());
            assertTrue(body.get("connected").getAsBoolean());
        } finally {
            standbyServer.stop();
        }
    }

    @Test
    void requiresAuthentication() throws IOException {
        assertEquals(401, request("GET", AdminApiHandler.REPLICATION_PATH, null, null).status());
    }

    private AdminHttp.Response request(String method, String path, String authToken, String payload)
            throws IOException {
        return AdminHttp.request(server.getPort(), method, path, authToken, payload);
    }
}
