package diesel;

import diesel.concurrency.DeadlockPreventionPolicy;
import diesel.concurrency.LockManager;
import diesel.concurrency.LockMode;
import diesel.concurrency.LockTimeoutException;
import diesel.concurrency.NoWaitPolicy;
import diesel.concurrency.TransactionAbortedException;
import diesel.concurrency.WaitDiePolicy;
import diesel.concurrency.WaitForGraph;
import diesel.concurrency.WoundWaitPolicy;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("concurrency")
class NoDeadlockTest {

    private static final int WORKLOADS = 1000;
    private static final int TX_COUNT = 3;

    @Test
    @Timeout(300)
    void waitDieNeverProducesACycle() throws Exception {
        runWorkloads(new WaitDiePolicy(), "WaitDiePolicy");
    }

    @Test
    @Timeout(300)
    void woundWaitNeverProducesACycle() throws Exception {
        runWorkloads(new WoundWaitPolicy(), "WoundWaitPolicy");
    }

    @Test
    @Timeout(300)
    void noWaitNeverProducesACycle() throws Exception {
        runWorkloads(new NoWaitPolicy(), "NoWaitPolicy");
    }

    private static void runWorkloads(DeadlockPreventionPolicy policy, String label) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(TX_COUNT);
        Random random = new Random(145L);
        try {
            for (int workload = 0; workload < WORKLOADS; workload++) {
                LockManager manager = new LockManager(policy);
                CountDownLatch ready = new CountDownLatch(TX_COUNT);
                int shift = 1 + random.nextInt(TX_COUNT - 1);
                List<Future<?>> futures = new ArrayList<>();

                for (int t = 0; t < TX_COUNT; t++) {
                    long txid = t + 1L;
                    String held = resource(t);
                    String requested = resource((t + shift) % TX_COUNT);
                    futures.add(pool.submit(() -> {
                        try {
                            manager.tryAcquire(held, LockMode.X, txid);
                            ready.countDown();
                            if (!ready.await(5, TimeUnit.SECONDS)) {
                                return;
                            }
                            manager.acquire(requested, LockMode.X, txid);
                        } catch (TransactionAbortedException | LockTimeoutException | InterruptedException e) {
                            // intentionally empty: aborted or timed-out lock attempts are expected in this workload
                        } finally {
                            manager.release(txid);
                        }
                    }));
                }

                WaitForGraph graph = new WaitForGraph();
                long deadline = System.currentTimeMillis() + 5000;
                boolean done = false;
                while (!done && System.currentTimeMillis() < deadline) {
                    graph.rebuild(manager.getWaitForEdges());
                    assertTrue(graph.findCycle().isEmpty(),
                            label + " cycle in workload " + workload + ": " + graph.snapshot());
                    done = true;
                    for (Future<?> future : futures) {
                        if (!future.isDone()) {
                            done = false;
                            break;
                        }
                    }
                    if (!done) {
                        // Poll interval while checking for wait-for cycles in the live graph.
                        TestWaits.sleepForTiming(1);
                    }
                }
                assertTrue(done, label + " workload " + workload + " did not finish");
                for (Future<?> future : futures) {
                    future.get(1, TimeUnit.SECONDS);
                }
            }
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS), "Worker pool did not terminate");
        }
    }

    private static String resource(int index) {
        return "row:R" + index;
    }
}
