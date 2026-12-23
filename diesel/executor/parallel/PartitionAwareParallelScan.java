package diesel.executor.parallel;

import diesel.MvccReadContext;
import diesel.Table;
import diesel.partition.PartitionManager;
import diesel.partition.PartitionManager.Partition;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

/**
 * Partition-aware parallel scan for R3-040 step 3 (prompt4 #134). DieselDB
 * keeps DDL partition rows in the parent table, so a cheap read-lock pass first
 * assigns visible row-ids to their partition; one worker then materializes the
 * rows of exactly one partition. No raw row-id range split is needed.
 */
public final class PartitionAwareParallelScan {

    private PartitionAwareParallelScan() {
        throw new AssertionError("Utility class, do not instantiate");
    }

    /**
     * Returns one result list per non-empty partition, in partition order (the
     * default partition, if any, comes last). Non-partitioned tables fall back
     * to the range-based {@link ParallelScanExecutor}.
     */
    public static List<List<Map<String, Object>>> scan(Table table, int workers) {
        Objects.requireNonNull(table, "table");
        if (workers <= 0) {
            throw new IllegalArgumentException("Worker count must be positive: " + workers);
        }
        PartitionManager manager = table.getPartitionManager();
        if (!table.isPartitioned() || manager == null || manager.getPartitions().isEmpty()) {
            return ParallelScanExecutor.scan(table, workers);
        }

        List<List<Integer>> rowIds = assignRowsToPartitions(table, manager);
        List<Integer> nonEmpty = new ArrayList<>(rowIds.size());
        for (int i = 0; i < rowIds.size(); i++) {
            if (!rowIds.get(i).isEmpty()) {
                nonEmpty.add(i);
            }
        }
        if (nonEmpty.isEmpty()) {
            return List.of();
        }

        MvccReadContext.Context readerContext = MvccReadContext.get();
        ExecutorService executor = ParallelScanExecutor.executorFor(Math.min(workers, nonEmpty.size()));
        List<Future<List<Map<String, Object>>>> futures = new ArrayList<>(nonEmpty.size());
        for (Integer partitionIndex : nonEmpty) {
            List<Integer> assigned = rowIds.get(partitionIndex);
            futures.add(executor.submit(() -> scanPartition(table, assigned, readerContext)));
        }
        return collectFutures(futures);
    }

    private static List<List<Integer>> assignRowsToPartitions(Table table, PartitionManager manager) {
        List<Partition> partitions = new ArrayList<>(manager.getPartitions());
        Partition defaultPartition = manager.getDefaultPartition();
        if (defaultPartition != null && !partitions.contains(defaultPartition)) {
            partitions.add(defaultPartition);
        }
        Map<Partition, Integer> partitionIndexes = new IdentityHashMap<>();
        for (int i = 0; i < partitions.size(); i++) {
            partitionIndexes.put(partitions.get(i), i);
        }
        List<List<Integer>> rowIds = new ArrayList<>(partitions.size());
        for (int i = 0; i < partitions.size(); i++) {
            rowIds.add(new ArrayList<>());
        }
        table.withReadLock(() -> collectVisibleRowIds(table, manager, partitionIndexes, rowIds));
        return rowIds;
    }

    private static void collectVisibleRowIds(Table table, PartitionManager manager,
                                             Map<Partition, Integer> partitionIndexes,
                                             List<List<Integer>> rowIds) {
        for (int row = 0; row < table.getRawRowCount(); row++) {
            if (!table.isRowVisibleToReader(row)) {
                continue;
            }
            Partition partition = resolvePartition(manager, table.getVisibleRowForReader(row));
            Integer index = partition == null ? null : partitionIndexes.get(partition);
            if (index != null) {
                rowIds.get(index).add(row);
            }
        }
    }

    private static List<List<Map<String, Object>>> collectFutures(
            List<Future<List<Map<String, Object>>>> futures) {
        List<List<Map<String, Object>>> parts = new ArrayList<>(futures.size());
        try {
            for (Future<List<Map<String, Object>>> future : futures) {
                parts.add(future.get());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Partition-aware parallel scan interrupted", e);
        } catch (ExecutionException e) {
            throw unwrapExecutionFailure(e);
        }
        return parts;
    }

    private static RuntimeException unwrapExecutionFailure(ExecutionException e) {
        Throwable cause = e.getCause();
        if (cause instanceof RuntimeException runtime) {
            return runtime;
        }
        if (cause instanceof Error error) {
            throw error;
        }
        return new IllegalStateException("Partition-aware parallel scan worker failed", cause);
    }

    public static int partitionCount(Table table) {
        PartitionManager manager = table == null ? null : table.getPartitionManager();
        if (manager == null || manager.getPartitions().isEmpty()) {
            return 0;
        }
        return manager.getDefaultPartition() == null
                ? manager.getPartitions().size() : manager.getPartitions().size() + 1;
    }

    private static Partition resolvePartition(PartitionManager manager, Map<String, Object> row) {
        if (row == null) {
            return null;
        }
        String column = manager.getPartitionColumn();
        Object value = null;
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(column)) {
                value = entry.getValue();
                break;
            }
        }
        Map<String, Object> keyed = new HashMap<>();
        keyed.put(column, value);
        try {
            return manager.findPartition(keyed);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static List<Map<String, Object>> scanPartition(Table table, List<Integer> rowIds,
                                                           MvccReadContext.Context readerContext) {
        MvccReadContext.Context previous = MvccReadContext.get();
        MvccReadContext.set(readerContext);
        try {
            List<Map<String, Object>> rows = new ArrayList<>(rowIds.size());
            table.withReadLock(() -> {
                for (int rowId : rowIds) {
                    if (table.isRowVisibleToReader(rowId)) {
                        rows.add(table.getVisibleRowForReader(rowId));
                    }
                }
            });
            return rows;
        } finally {
            MvccReadContext.set(previous);
        }
    }
}
