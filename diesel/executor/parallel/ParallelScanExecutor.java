package diesel.executor.parallel;

import diesel.ConfigLoader;
import diesel.MvccReadContext;
import diesel.Table;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Parallel single-table scan (prompt4 #132). The raw row-id space is divided
 * into disjoint ranges; each worker scans one range through the same public
 * MVCC-aware visibility API used by the sequential scan, and the per-range
 * results are gathered in range order. Rows are never mutated by workers and
 * the caller's MVCC reader context is propagated explicitly.
 */
public final class ParallelScanExecutor {

    private static final int MAX_POOL_THREADS = 32;
    private static final AtomicInteger THREAD_IDS = new AtomicInteger();
    private static final ThreadFactory THREAD_FACTORY = task -> {
        Thread thread = new Thread(task, "diesel-parallel-scan-" + THREAD_IDS.incrementAndGet());
        thread.setDaemon(true);
        return thread;
    };
    private static volatile ExecutorService pool;
    private static int poolSize;

    private ParallelScanExecutor() {
        throw new AssertionError("Utility class, do not instantiate");
    }

    /**
     * Scans the table's visible rows in parallel, returning one result list per
     * range in row-id order. The list may contain empty parts; every row-id
     * belongs to exactly one range. Row maps are the same shared maps used by
     * {@link Table#getLiveRows()} and must not be modified by callers in workers.
     */
    public static List<List<Map<String, Object>>> scan(Table table, int workers) {
        Objects.requireNonNull(table, "table");
        if (workers <= 0) {
            throw new IllegalArgumentException("Worker count must be positive: " + workers);
        }
        int rawRowCount = table.getRawRowCount();
        List<RangeSplitter.Range> ranges = RangeSplitter.split(rawRowCount, workers);
        if (ranges.isEmpty()) {
            return List.of();
        }
        MvccReadContext.Context readerContext = MvccReadContext.get();
        ExecutorService executor = executorFor(ranges.size());
        List<Future<List<Map<String, Object>>>> futures = new ArrayList<>(ranges.size());
        for (RangeSplitter.Range range : ranges) {
            futures.add(executor.submit(() -> scanRange(table, range, readerContext)));
        }
        List<List<Map<String, Object>>> parts = new ArrayList<>(futures.size());
        try {
            for (Future<List<Map<String, Object>>> future : futures) {
                parts.add(future.get());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Parallel scan interrupted", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new IllegalStateException("Parallel scan worker failed", cause);
        }
        return parts;
    }

    private static List<Map<String, Object>> scanRange(Table table, RangeSplitter.Range range,
                                                       MvccReadContext.Context readerContext) {
        MvccReadContext.Context previous = MvccReadContext.get();
        MvccReadContext.set(readerContext);
        try {
            List<Map<String, Object>> rows = new ArrayList<>(range.size());
            table.withReadLock(() -> {
                for (int row = range.start(); row < range.endExclusive(); row++) {
                    if (table.isRowVisibleToReader(row)) {
                        rows.add(table.getVisibleRowForReader(row));
                    }
                }
            });
            return rows;
        } finally {
            MvccReadContext.set(previous);
        }
    }

    static synchronized ExecutorService executorFor(int workers) {
        int configured = ConfigLoader.getMaxParallelWorkers();
        int needed = Math.clamp(configured, Math.min(workers, MAX_POOL_THREADS), MAX_POOL_THREADS);
        if (pool == null || poolSize < needed) {
            if (pool != null) {
                pool.shutdown();
            }
            pool = Executors.newFixedThreadPool(needed, THREAD_FACTORY);
            poolSize = needed;
        }
        return pool;
    }
}
