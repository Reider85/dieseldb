package diesel;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import diesel.observability.AdminApiHandler;
import diesel.observability.MetricsHttpServer;
import diesel.security.Authenticator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 'Backup now' button + progress polling over the admin API (prompt4 #144). */
@Tag("network")
class BackupUiTest {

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
        database.getUserStore().updatePassword("admin", "bu-secret");
        Authenticator authenticator = new Authenticator(database.getUserStore());
        token = authenticator.authenticate("admin", "bu-secret").getToken().getId().toString();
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
    void backupNowReportsStagesAndSuccess() throws IOException, InterruptedException {
        Path backupDir = tempDir.resolve("ui-backup");
        AdminHttp.Response started = request("POST", AdminApiHandler.BACKUP_PATH, token,
                "{\"dir\":\"" + backupDir.toString().replace("\\", "\\\\") + "\"}");
        assertEquals(200, started.status());
        assertTrue(started.body().get("status").getAsString().equals("RUNNING")
                || started.body().get("status").getAsString().equals("SUCCESS"));

        TestWaitHelper.waitForConditionWithin(() -> {
            try {
                JsonObject current = request("GET", AdminApiHandler.BACKUP_PATH, token, null).body();
                return !"RUNNING".equals(current.get("status").getAsString());
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }, Duration.ofSeconds(5));
        JsonObject status = request("GET", AdminApiHandler.BACKUP_PATH, token, null).body();
        assertNotNull(status);
        assertEquals("SUCCESS", status.get("status").getAsString(), status.toString());
        assertEquals("Backup completed successfully!", status.get("progress").getAsString());
        assertTrue(Files.exists(backupDir.resolve("backup_manifest.json")));
        JsonArray steps = status.getAsJsonArray("steps");
        assertTrue(hasStep(steps, "Step 1: Triggering checkpoint..."));
        assertTrue(hasStep(steps, "Step 2: Copying data pages..."));
        assertTrue(hasStep(steps, "Step 3: Copying WAL segments..."));
        assertTrue(hasStep(steps, "Step 4: Creating backup manifest..."));
        assertFalse(status.has("error"));
    }

    @Test
    void backupRequiresAdminPrivilege() throws IOException {
        database.getUserStore().createUser("bob", "pw123");
        JsonObject login = request("POST", AdminApiHandler.LOGIN_PATH, null,
                "{\"username\":\"bob\",\"password\":\"pw123\"}").body();
        String bobToken = login.get("token").getAsString();

        assertEquals(403, request("GET", AdminApiHandler.BACKUP_PATH, bobToken, null).status());
        assertEquals(403, request("POST", AdminApiHandler.BACKUP_PATH, bobToken,
                "{\"dir\":\"\"}").status());
    }

    private AdminHttp.Response request(String method, String path, String authToken, String payload)
            throws IOException {
        return AdminHttp.request(server.getPort(), method, path, authToken, payload);
    }

    private static boolean hasStep(JsonArray steps, String expected) {
        for (com.google.gson.JsonElement step : steps) {
            if (expected.equals(step.getAsString())) {
                return true;
            }
        }
        return false;
    }
}
