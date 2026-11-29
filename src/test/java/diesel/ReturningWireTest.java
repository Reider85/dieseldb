package diesel;

import diesel.net.Message;
import diesel.net.WireProtocol;
import diesel.net.messages.QueryMessage;
import diesel.net.messages.QueryResultMessage;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("network")
class ReturningWireTest {

    private Database database;
    private DatabaseServer server;
    private Thread serverThread;
    private int port;
    private Path tempDir;

    @BeforeEach
    void setUp() throws Exception {
        tempDir = Files.createTempDirectory("dieseldb-returning-wire");
        port = freePort();
        database = new Database(tempDir.toString());
        server = new DatabaseServer(port, 15000, 0, database);
        serverThread = new Thread(server::start, "returning-wire-server");
        serverThread.start();
        TestWaitHelper.waitForCondition(() -> {
            try (Socket socket = new Socket("localhost", port)) {
                return true;
            } catch (IOException e) {
                return false;
            }
        }, Duration.ofSeconds(15));
    }

    @AfterEach
    void tearDown() {
        try {
            if (server != null) {
                server.stop();
            }
            if (serverThread != null) {
                serverThread.interrupt();
            }
            if (database != null) {
                database.close();
            }
        } finally {
            if (tempDir != null) {
                try (var walk = Files.walk(tempDir)) {
                    walk.sorted(java.util.Comparator.reverseOrder()).forEach(p -> {
                        try {
                            Files.deleteIfExists(p);
                        } catch (IOException ignored) {
                            // Intentionally ignored: best-effort cleanup.
                        }
                    });
                } catch (IOException ignored) {
                    // Intentionally ignored: best-effort cleanup.
                }
            }
        }
    }

    @Test
    void insertReturningArrivesAsRowSet() throws IOException {
        try (WireProbe probe = new WireProbe(port, 10000)) {
            probe.handshake();
            assertTrue(probe.auth("admin", "admin").isSuccess());
            Object passwordChange = probe.query("ALTER USER admin PASSWORD 'ret-wired-pw'");
            assertFalse(passwordChange instanceof String s && s.startsWith("Error:"), String.valueOf(passwordChange));
            Object created = probe.query("CREATE TABLE ret_wire (id LONG PRIMARY KEY, name STRING)");
            assertFalse(created instanceof String s && s.startsWith("Error:"), String.valueOf(created));

            probe.write(new QueryMessage(
                    "INSERT INTO ret_wire (id, name) VALUES (1, 'Alice') RETURNING *", null));
            WireProtocol.Frame frame = probe.readFrame();
            Message message = probe.decode(frame);
            assertTrue(message instanceof QueryResultMessage, String.valueOf(message));
            QueryResultMessage result = (QueryResultMessage) message;
            assertEquals(QueryResultMessage.STATUS_ROWS, result.getStatus());
            assertEquals(List.of("id", "name"), result.getColumnNames());
            assertEquals(1, result.getRows().size());
            assertEquals(1L, ((Number) result.getRows().get(0).get(0)).longValue());
            assertEquals("Alice", result.getRows().get(0).get(1));
        }
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
