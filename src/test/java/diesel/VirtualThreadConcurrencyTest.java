package diesel;

import diesel.concurrency.ThreadModeSelector;
import diesel.net.messages.AuthResponseMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("network")
@ResourceLock(ConfigLoader.CONCURRENCY_MODE)
public class VirtualThreadConcurrencyTest {

    @TempDir
    Path tempDir;

    private String originalMode;
    private Database database;
    private DatabaseServer server;
    private Thread serverThread;
    private int port;

    @BeforeEach
    void setUp() throws IOException {
        originalMode = System.getProperty(ConfigLoader.CONCURRENCY_MODE);
        System.setProperty(ConfigLoader.CONCURRENCY_MODE, "virtual");
        database = new Database(tempDir.toString());
        try (ServerSocket probe = new ServerSocket(0)) {
            port = probe.getLocalPort();
        }
        server = new DatabaseServer(port, 30000, database);
        serverThread = new Thread(server::start, "virtual-thread-test-server");
        serverThread.setDaemon(true);
        serverThread.start();
        TestWaitHelper.waitForCondition(() -> {
            try (java.net.Socket ignored = new java.net.Socket("localhost", port)) {
                return true;
            } catch (IOException e) {
                return false;
            }
        }, Duration.ofSeconds(15));
        server.getAuthenticator().getUserStore().createUser("vtuser", "vt-pw");
        server.getAuthenticator().getUserStore().createRole("vtreader");
        server.getAuthenticator().getUserStore().grantRoleToUser("vtuser", "vtreader");
        database.executeQuery("GRANT SELECT TO vtreader", null);
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop();
        }
        if (serverThread != null) {
            serverThread.interrupt();
        }
        if (database != null) {
            database.close();
        }
        if (originalMode == null) {
            System.clearProperty(ConfigLoader.CONCURRENCY_MODE);
        } else {
            System.setProperty(ConfigLoader.CONCURRENCY_MODE, originalMode);
        }
    }

    @Test
    @Timeout(300)
    void manyConcurrentSelectsRunOnVirtualHandlers() throws Exception {
        assertEquals(ThreadModeSelector.Mode.VIRTUAL, server.getThreadMode());
        Field executorField = DatabaseServer.class.getDeclaredField("executor");
        executorField.setAccessible(true);
        ExecutorService handlerExecutor = (ExecutorService) executorField.get(server);
        AtomicBoolean handlerVirtual = new AtomicBoolean(false);
        CountDownLatch probeDone = new CountDownLatch(1);
        handlerExecutor.execute(() -> {
            handlerVirtual.set(Thread.currentThread().isVirtual());
            probeDone.countDown();
        });
        assertTrue(probeDone.await(10, TimeUnit.SECONDS));
        assertTrue(handlerVirtual.get(), "client handlers must run on virtual threads");

        int connections = Integer.getInteger("diesel.virtual.connections", 400);
        ExecutorService clients = Executors.newFixedThreadPool(Math.min(32, connections));
        List<Future<?>> futures = new ArrayList<>();
        AtomicInteger succeeded = new AtomicInteger();

        for (int i = 0; i < connections; i++) {
            futures.add(clients.submit(() -> {
                try (WireProbe probe = new WireProbe(port, 30000)) {
                    probe.handshake();
                    AuthResponseMessage auth = probe.auth("vtuser", "vt-pw");
                    assertTrue(auth.isSuccess(), "auth must succeed: " + auth.getMessage());
                    Object result = probe.query("SELECT 1 AS one");
                    assertFalse(result instanceof String && ((String) result).startsWith("Error:"),
                            "SELECT must succeed, got: " + result);
                    succeeded.incrementAndGet();
                }
                return null;
            }));
        }

        for (Future<?> future : futures) {
            future.get(240, TimeUnit.SECONDS);
        }
        clients.shutdownNow();

        assertEquals(connections, succeeded.get());
    }
}
