package diesel.concurrency;

import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("concurrency")
@Isolated
public class VirtualThreadMemoryTest {

    @Test
    void tenThousandVirtualThreadsStayBelowHundredMegabytes() throws Exception {
        int count = 10000;
        Runtime runtime = Runtime.getRuntime();
        forceGc();
        long before = runtime.totalMemory() - runtime.freeMemory();

        ExecutorService executor = VirtualThreadScheduler.newClientExecutor(
                ThreadModeSelector.Mode.VIRTUAL);
        CountDownLatch allRunning = new CountDownLatch(count);
        CountDownLatch release = new CountDownLatch(1);
        for (int i = 0; i < count; i++) {
            executor.execute(() -> {
                allRunning.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }

        assertTrue(allRunning.await(120, TimeUnit.SECONDS));
        forceGc();
        long used = runtime.totalMemory() - runtime.freeMemory();
        long deltaMb = (used - before) / (1024L * 1024L);
        release.countDown();
        executor.shutdown();
        executor.awaitTermination(120, TimeUnit.SECONDS);

        assertTrue(deltaMb < 100,
                "10000 virtual threads must use <100 MB heap, measured " + deltaMb + " MB");
    }

    private static void forceGc() throws InterruptedException {
        for (int i = 0; i < 3; i++) {
            System.gc();
            diesel.TestWaits.sleepForTiming(100);
        }
    }
}
