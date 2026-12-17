package diesel.concurrency;

import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("concurrency")
@Isolated
public class VirtualThreadSchedulerTest {

    @Test
    void tenThousandHandlersRunConcurrentlyOnVirtualThreads() throws Exception {
        int count = 10000;
        ExecutorService executor = VirtualThreadScheduler.newClientExecutor(
                ThreadModeSelector.Mode.VIRTUAL);
        CountDownLatch allRunning = new CountDownLatch(count);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger virtualCount = new AtomicInteger();
        AtomicInteger interrupted = new AtomicInteger();

        for (int i = 0; i < count; i++) {
            executor.execute(() -> {
                if (Thread.currentThread().isVirtual()) {
                    virtualCount.incrementAndGet();
                }
                allRunning.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    interrupted.incrementAndGet();
                    Thread.currentThread().interrupt();
                }
            });
        }

        assertTrue(allRunning.await(120, TimeUnit.SECONDS),
                "10000 virtual handlers must all be running concurrently");
        assertEquals(count, virtualCount.get(), "every handler must run on a virtual thread");
        release.countDown();
        executor.shutdown();
        assertTrue(executor.awaitTermination(120, TimeUnit.SECONDS));
        assertEquals(0, interrupted.get());
    }
}
