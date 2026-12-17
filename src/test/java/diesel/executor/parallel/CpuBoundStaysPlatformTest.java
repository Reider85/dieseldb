package diesel.executor.parallel;

import diesel.concurrency.ThreadModeSelector;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("concurrency")
@Isolated
public class CpuBoundStaysPlatformTest {

    @Test
    void aggregationWorkersStayOnPlatformThreadsInEveryClientMode() throws Exception {
        assertTrue(ThreadModeSelector.cpuWorkersArePlatform());
        for (ThreadModeSelector.Mode ignored : List.of(
                ThreadModeSelector.Mode.PLATFORM,
                ThreadModeSelector.Mode.VIRTUAL,
                ThreadModeSelector.Mode.HYBRID)) {
            ExecutorService cpuExecutor = ParallelScanExecutor.executorFor(2);
            AtomicReference<Thread> worker = new AtomicReference<>();
            CountDownLatch done = new CountDownLatch(1);
            cpuExecutor.execute(() -> {
                worker.set(Thread.currentThread());
                done.countDown();
            });
            assertTrue(done.await(10, TimeUnit.SECONDS));
            assertFalse(worker.get().isVirtual());
            assertTrue(worker.get().getName().startsWith("diesel-parallel-scan-"));

            boolean virtualAggregationWorker = Thread.getAllStackTraces().keySet().stream()
                    .filter(thread -> thread.getName().startsWith("diesel-parallel-scan-"))
                    .anyMatch(Thread::isVirtual);
            assertFalse(virtualAggregationWorker,
                    "aggregation workers must never run on virtual threads");
        }
    }
}
