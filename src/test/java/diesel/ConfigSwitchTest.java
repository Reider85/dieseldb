package diesel;

import diesel.concurrency.ThreadModeSelector;
import diesel.concurrency.VirtualThreadScheduler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("network")
@ResourceLock(ConfigLoader.CONCURRENCY_MODE)
@ResourceLock(ConfigLoader.CONCURRENCY_MAX_VIRTUAL_THREADS)
public class ConfigSwitchTest {

    @TempDir
    Path tempDir;

    private String originalMode;
    private String originalMax;
    private Database database;

    @BeforeEach
    void setUp() {
        originalMode = System.getProperty(ConfigLoader.CONCURRENCY_MODE);
        originalMax = System.getProperty(ConfigLoader.CONCURRENCY_MAX_VIRTUAL_THREADS);
        System.clearProperty(ConfigLoader.CONCURRENCY_MODE);
        System.clearProperty(ConfigLoader.CONCURRENCY_MAX_VIRTUAL_THREADS);
        database = new Database(tempDir.toString());
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
        }
        restore(ConfigLoader.CONCURRENCY_MODE, originalMode);
        restore(ConfigLoader.CONCURRENCY_MAX_VIRTUAL_THREADS, originalMax);
    }

    private static void restore(String key, String value) {
        if (value == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, value);
        }
    }

    @Test
    void defaultModeIsPlatform() {
        assertEquals("platform", ConfigLoader.getConcurrencyMode());
        assertEquals(ThreadModeSelector.Mode.PLATFORM, ThreadModeSelector.resolve(null));
    }

    @Test
    void syspropAndInstanceOverrideSwitchModes() {
        System.setProperty(ConfigLoader.CONCURRENCY_MODE, "virtual");
        assertEquals(ThreadModeSelector.Mode.VIRTUAL, ThreadModeSelector.resolve(null));
        assertEquals(ThreadModeSelector.Mode.VIRTUAL, new DatabaseServer(0, 30000, database).getThreadMode());

        Properties override = new Properties();
        override.setProperty(ConfigLoader.CONCURRENCY_MODE, "platform");
        assertEquals(ThreadModeSelector.Mode.PLATFORM, ThreadModeSelector.resolve(override));
        DatabaseServer server = new DatabaseServer(0, 30000, 0, database, override);
        assertEquals(ThreadModeSelector.Mode.PLATFORM, server.getThreadMode());

        System.setProperty(ConfigLoader.CONCURRENCY_MODE, " HYBRID ");
        assertEquals(ThreadModeSelector.Mode.HYBRID, ThreadModeSelector.resolve(null));
        assertEquals(ThreadModeSelector.Mode.PLATFORM, ThreadModeSelector.fromString("nonsense"));
    }

    @Test
    void platformModeKeepsFixedPoolRejection() throws Exception {
        ExecutorService executor = VirtualThreadScheduler.newClientExecutor(
                ThreadModeSelector.Mode.PLATFORM, 1, 1, 100);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        executor.execute(() -> {
            started.countDown();
            await(release);
        });
        assertTrue(started.await(10, TimeUnit.SECONDS));
        executor.execute(() -> await(release));
        assertThrows(RejectedExecutionException.class, () -> executor.execute(() -> { }));
        release.countDown();
        executor.shutdown();
        assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
    }

    @Test
    void hybridModeCapsVirtualHandlers() throws Exception {
        System.setProperty(ConfigLoader.CONCURRENCY_MAX_VIRTUAL_THREADS, "2");
        ExecutorService executor = VirtualThreadScheduler.newClientExecutor(
                ThreadModeSelector.Mode.HYBRID, 100, 100,
                ConfigLoader.getConcurrencyMaxVirtualThreads());
        CountDownLatch started = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean virtual = new AtomicBoolean(true);
        for (int i = 0; i < 2; i++) {
            executor.execute(() -> {
                virtual.set(virtual.get() && Thread.currentThread().isVirtual());
                started.countDown();
                await(release);
            });
        }
        assertTrue(started.await(10, TimeUnit.SECONDS));
        assertThrows(RejectedExecutionException.class, () -> executor.execute(() -> { }));
        assertTrue(virtual.get());
        release.countDown();
        executor.shutdown();
        assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
