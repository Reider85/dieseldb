package diesel.executor.parallel;

import diesel.MvccReadContext;
import diesel.Table;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.function.Supplier;

/**
 * Fused parallel scan + local aggregation (prompt4 #133). Each range-scan
 * worker aggregates the rows it scans into its own {@link PartialAggregate};
 * only the partials travel back to the caller, where GatherNode merges them.
 */
public final class ParallelAggregationExecutor {

    private ParallelAggregationExecutor() {
        throw new AssertionError("Utility class, do not instantiate");
    }

    public static List<PartialAggregate> aggregate(Table table, int workers,
                                                   Supplier<PartialAggregate> accumulatorFactory) {
        Objects.requireNonNull(table, "table");
        Objects.requireNonNull(accumulatorFactory, "accumulatorFactory");
        if (workers <= 0) {
            throw new IllegalArgumentException("Worker count must be positive: " + workers);
        }
        List<RangeSplitter.Range> ranges = RangeSplitter.split(table.getRawRowCount(), workers);
        if (ranges.isEmpty()) {
            return List.of();
        }
        MvccReadContext.Context readerContext = MvccReadContext.get();
        ExecutorService executor = ParallelScanExecutor.executorFor(ranges.size());
        List<Future<PartialAggregate>> futures = new ArrayList<>(ranges.size());
        for (RangeSplitter.Range range : ranges) {
            futures.add(executor.submit(() -> aggregateRange(table, range, readerContext, accumulatorFactory)));
        }
        List<PartialAggregate> parts = new ArrayList<>(futures.size());
        try {
            for (Future<PartialAggregate> future : futures) {
                parts.add(future.get());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Parallel aggregation interrupted", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new IllegalStateException("Parallel aggregation worker failed", cause);
        }
        return parts;
    }

    private static PartialAggregate aggregateRange(Table table, RangeSplitter.Range range,
                                                   MvccReadContext.Context readerContext,
                                                   Supplier<PartialAggregate> accumulatorFactory) {
        MvccReadContext.Context previous = MvccReadContext.get();
        MvccReadContext.set(readerContext);
        try {
            PartialAggregate accumulator = accumulatorFactory.get();
            table.withReadLock(() -> {
                for (int row = range.start(); row < range.endExclusive(); row++) {
                    if (table.isRowVisibleToReader(row)) {
                        accumulator.accumulate(table.getVisibleRowForReader(row));
                    }
                }
            });
            return accumulator;
        } finally {
            MvccReadContext.set(previous);
        }
    }
}
