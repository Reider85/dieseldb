package diesel;

import java.util.List;
import java.util.Map;
import diesel.cte.CteRegistry;
import diesel.optimizer.AdaptiveJoinExecutor;
import diesel.optimizer.ParallelCostModel;
import diesel.optimizer.PlanFeedbackStore;
import diesel.optimizer.RuntimeStatisticsCollector;
import diesel.optimizer.RuntimeStats;
import diesel.partition.PartitionManager;
import diesel.partition.PartitionPruningIntegration;
import diesel.partition.RangePartition;
import diesel.partition.ListPartition;
import diesel.partition.Subpartition;
import diesel.sharding.ShardRouter;
import diesel.storage.page.CatalogSchema;

/**
 * Executes an EXPLAIN statement: renders a textual execution-plan tree for a
 * SELECT / INSERT / UPDATE / DELETE statement without executing it. With the
 * ANALYZE keyword the statement is executed and the plan is followed by the
 * actual metrics (returned row count, hash-join metrics, affected rows and
 * elapsed time).
 *
 * @see SelectQuery
 * @see Query
 */
class ExplainQuery implements Query<String> {
    private final Query<?> innerQuery;
    private final boolean analyze;
    private final boolean verbose;
    private final String innerSql;

    ExplainQuery(Query<?> innerQuery, boolean analyze, String innerSql) {
        this(innerQuery, analyze, false, innerSql);
    }

    ExplainQuery(Query<?> innerQuery, boolean analyze, boolean verbose, String innerSql) {
        this.innerQuery = innerQuery;
        this.analyze = analyze;
        this.verbose = verbose;
        this.innerSql = innerSql;
    }

    @SuppressWarnings("unchecked")
    Query<Object> getInnerQuery() {
        return (Query<Object>) innerQuery;
    }

    String getInnerSql() {
        return innerSql;
    }

    boolean isAnalyze() {
        return analyze;
    }

    boolean isVerbose() {
        return verbose;
    }

    @Override
    public String execute(Table table) {
        if (innerQuery instanceof CteQuery cte) {
            CteRegistry.push(cte.getRegistry());
            try {
                String plan = executeInner(cte.getInner(), table);
                return plan + "\nCTE materialization decisions:\n" + cte.getRegistry().describeDecisions();
            } finally {
                CteRegistry.pop();
            }
        }
        return executeInner(innerQuery, table);
    }

    private String executeInner(Query<?> query, Table table) {
        if (query instanceof SelectQuery sq) {
            return executeSelect(sq, table);
        }
        if (query instanceof ConstantSelectQuery constantSelect) {
            return constantSelect.describePlan();
        }
        if (query instanceof diesel.function.RuntimeFunctionSelectQuery functionSelect) {
            return functionSelect.describePlan();
        }
        return executeDml(query, table);
    }

    private String executeSelect(SelectQuery select, Table table) {
        String feedbackHash = null;
        Database database = table.getDatabase();
        if (analyze && database != null && database.getPlanFeedbackStore().enabled()) {
            feedbackHash = Database.normalizedSqlKey(innerSql);
            PlanFeedbackStore.setCurrentQuery(database, feedbackHash);
        }
        try {
            StringBuilder sb = new StringBuilder(select.describePlan(table, verbose));
            appendPlanDecorations(sb, table, select);
            if (analyze) {
                appendAnalyzeMetrics(sb, select, table, database);
            }
            if ((verbose || analyze) && database != null) {
                appendQueryResultCacheInfo(sb, database);
            }
            return sb.toString();
        } finally {
            if (feedbackHash != null) {
                PlanFeedbackStore.clearCurrentQuery();
            }
        }
    }

    private void appendPlanDecorations(StringBuilder sb, Table table, SelectQuery select) {
        String shardRouting = ShardRouter.currentExplainRouting();
        if (shardRouting != null) {
            sb.append('\n').append(shardRouting);
        }
        replaceMaterializedViewScan(sb, table);
        // Add partition pruning information if the table is partitioned
        addPartitionPruningInfo(sb, table, select);
    }

    private void replaceMaterializedViewScan(StringBuilder sb, Table table) {
        CatalogSchema schema = table.getDatabase().getCatalog().getTableSchema(table.getName());
        if (schema == null || !schema.isMaterializedView()) {
            return;
        }
        int scan = sb.indexOf("  Scan ");
        if (scan < 0) {
            return;
        }
        int end = sb.indexOf("\n", scan);
        if (end < 0) {
            end = sb.length();
        }
        sb.replace(scan, end, "  MaterializedView Scan " + table.getName()
                + " (estimated rows: " + table.rowCount() + ")");
    }

    private void appendAnalyzeMetrics(StringBuilder sb, SelectQuery select, Table table, Database database) {
        long start = System.nanoTime();
        RuntimeStatisticsCollector.beginQuery();
        List<Map<String, Object>> rows;
        try {
            rows = select.execute(table);
        } finally {
            appendRuntimeStatistics(sb, database);
        }
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;
        sb.append('\n').append("Actual metrics (ANALYZE):").append('\n');
        sb.append("  rows: ").append(rows.size()).append('\n');
        sb.append("  elapsed: ").append(elapsedMs).append(" ms").append('\n');
        if (!select.getJoins().isEmpty()) {
            appendJoinMetrics(sb, select);
        }
        appendParallelAndIndexMetrics(sb, select);
    }

    private void appendRuntimeStatistics(StringBuilder sb, Database database) {
        List<RuntimeStats> runtimeSamples = RuntimeStatisticsCollector.endQuery();
        RuntimeStatisticsCollector.process(database, runtimeSamples);
        if (runtimeSamples.isEmpty()) {
            return;
        }
        sb.append('\n').append("Runtime statistics:").append('\n');
        for (RuntimeStats sample : runtimeSamples) {
            sb.append(sample.describe()).append('\n');
        }
    }

    private void appendJoinMetrics(StringBuilder sb, SelectQuery select) {
        sb.append("  hash join table size: ").append(select.getLastHashJoinTableSize()).append('\n');
        sb.append("  hash join build time: ").append(select.getLastHashJoinBuildTimeMs()).append(" ms").append('\n');
        sb.append("  hash join probe time: ").append(select.getLastHashJoinProbeTimeMs()).append(" ms").append('\n');
        sb.append("  hash join partitioned: ").append(select.isLastJoinUsedPartitioning()).append('\n');
        AdaptiveJoinExecutor.Decision decision = select.getLastAdaptiveJoinDecision();
        if (decision != null) {
            sb.append("  adaptive join: build rows=").append(decision.buildRows())
                    .append(", threshold=").append(decision.threshold())
                    .append(", algorithm=").append(decision.algorithm())
                    .append(", switched=").append(decision.switchedToNestedLoop()).append('\n');
        }
    }

    private void appendParallelAndIndexMetrics(StringBuilder sb, SelectQuery select) {
        ParallelCostModel.Decision parallelDecision = select.getLastParallelDecision();
        if (parallelDecision != null) {
            sb.append("  parallel plan: rows=").append(parallelDecision.rows())
                    .append(", threshold=").append(parallelDecision.threshold())
                    .append(", workers=").append(parallelDecision.workers())
                    .append(", sequential cost=")
                    .append(String.format(java.util.Locale.ROOT, "%.3f", parallelDecision.sequentialCost()))
                    .append(", parallel cost=")
                    .append(String.format(java.util.Locale.ROOT, "%.3f", parallelDecision.parallelCost()))
                    .append(", chosen=").append(parallelDecision.parallel() ? "parallel" : "sequential")
                    .append('\n');
        }
        sb.append("  index lookups: ").append(select.getLastIndexLookupCount()).append('\n');
        sb.append("  index-only scans: ").append(select.getLastIndexOnlyScanCount()).append('\n');
        sb.append("  heap row reads: ").append(select.getLastHeapRowReads()).append('\n');
    }

    private void appendQueryResultCacheInfo(StringBuilder sb, Database database) {
        diesel.cache.QueryResultCache resultCache = database.getQueryResultCache();
        if (sb.length() > 0 && sb.charAt(sb.length() - 1) != '\n') {
            sb.append('\n');
        }
        sb.append("Query result cache: hits=").append(resultCache.getHitCount())
                .append(", misses=").append(resultCache.getMissCount()).append('\n');
    }

    private String executeDml(Query<?> query, Table table) {
        String operation;
        if (query instanceof InsertQuery) {
            operation = SqlKeywords.INSERT;
        } else if (query instanceof UpdateQuery) {
            operation = SqlKeywords.UPDATE;
        } else {
            operation = SqlKeywords.DELETE;
        }
        StringBuilder sb = new StringBuilder("Execution Plan\n");
        sb.append("  Operation: ").append(operation).append('\n');
        sb.append("  Table: ").append(table.getName()).append(" (estimated rows: ").append(table.rowCount()).append(")\n");
        if (query instanceof InsertQuery iq) {
            sb.append("  Columns: ").append(iq.getColumns()).append('\n');
        } else if (query instanceof UpdateQuery uq) {
            sb.append("  Columns: ").append(uq.getUpdates().keySet()).append('\n');
            sb.append("  Conditions: ").append(formatConditions(uq.getConditions())).append('\n');
            sb.append(MessageConstants.SQL_INDEX_PREFIX).append(describeIndex(table, uq.getConditions())).append('\n');
        } else {
            DeleteQuery delete = (DeleteQuery) innerQuery;
            sb.append("  Conditions: ").append(formatConditions(delete.getConditions())).append('\n');
            sb.append(MessageConstants.SQL_INDEX_PREFIX).append(describeIndex(table, delete.getConditions())).append('\n');
        }

        if (analyze) {
            long start = System.nanoTime();
            query.execute(table);
            long elapsedMs = (System.nanoTime() - start) / 1_000_000;
            sb.append('\n').append("Actual metrics (ANALYZE):").append('\n');
            sb.append("  affected rows: ").append(affectedRows()).append('\n');
            sb.append("  elapsed: ").append(elapsedMs).append(" ms").append('\n');
        }
        return sb.toString();
    }

    private String formatConditions(List<QueryParser.Condition> conditions) {
        if (conditions == null || conditions.isEmpty()) {
            return "none";
        }
        return conditions.stream()
                .map(QueryParser.Condition::toString)
                .collect(java.util.stream.Collectors.joining(" "));
    }

    /**
     * Reports which secondary index a DML statement would use for its single
     * equality, IN, or range condition, mirroring {@link DeleteQuery#execute}
     * and {@link UpdateQuery#identifyRows}.
     */
    private String describeIndex(Table table, List<QueryParser.Condition> conditions) {
        if (conditions == null || conditions.size() != 1) {
            return ErrorMessages.NONE_FULL_SCAN;
        }
        QueryParser.Condition condition = conditions.get(0);
        if (condition.isGrouped() || condition.not || condition.rightColumn != null
                || condition.subQuery != null) {
            return ErrorMessages.NONE_FULL_SCAN;
        }
        if (!(condition.operator == QueryParser.Operator.EQUALS || condition.isInOperator()
                || condition.operator == QueryParser.Operator.GREATER_THAN_OR_EQUALS
                || condition.operator == QueryParser.Operator.LESS_THAN_OR_EQUALS)) {
            return ErrorMessages.NONE_FULL_SCAN;
        }
        Index index = table.getIndex(condition.column);
        if (index == null) {
            return ErrorMessages.NONE_FULL_SCAN;
        }
        return SelectQuery.indexTypeName(index) + MessageConstants.SQL_INDEX_ON + table.getName() + "." + condition.column;
    }

    private long affectedRows() {
        if (innerQuery instanceof InsertQuery iq) {
            return iq.getLastAffectedRows();
        }
        if (innerQuery instanceof UpdateQuery uq) {
            return uq.getLastAffectedRows();
        }
        if (innerQuery instanceof DeleteQuery dq) {
            return dq.getLastAffectedRows();
        }
        return 0;
    }
    
    /**
     * Adds partition pruning information to the explain output.
     */
    private void addPartitionPruningInfo(StringBuilder sb, Table table, SelectQuery select) {
        if (table.getPartitionManager() == null) {
            return; // Table is not partitioned
        }

        PartitionManager partitionManager = table.getPartitionManager();
        Map<String, Object> filterValues = extractPartitionFilterValues(select);
        if (filterValues.isEmpty()) {
            sb.append("\n  Partition pruning: No filter conditions on partition column - scanning all ")
              .append(partitionManager.getPartitions().size()).append(" partitions");
            appendSubpartitionInfo(sb, partitionManager, null);
            return;
        }

        if (partitionManager.hasSubpartitions()) {
            PartitionManager.TwoLevelPruningResult twoLevel =
                    partitionManager.routeSelectWithTwoLevelPruning(filterValues);
            sb.append("\n  Partition pruning: ").append(twoLevel.getPruningSummary());
            appendSubpartitionInfo(sb, partitionManager, twoLevel);
            return;
        }

        appendSingleLevelPruningInfo(sb, partitionManager, filterValues);
    }

    private Map<String, Object> extractPartitionFilterValues(SelectQuery select) {
        // Extract filter values from the WHERE clause conditions; the raw SQL
        // fallback covers condition lists that cannot yet be introspected.
        Map<String, Object> filterValues = PartitionPruningIntegration.extractFilterValuesFromConditions(
            select.getConditions());
        if (filterValues.isEmpty() && innerSql != null) {
            filterValues = PartitionPruningIntegration.extractFilterValues(innerSql);
        }
        return filterValues;
    }

    private void appendSingleLevelPruningInfo(StringBuilder sb, PartitionManager partitionManager,
                                              Map<String, Object> filterValues) {
        // Apply partition pruning
        PartitionManager.PartitionPruningResult pruningResult =
            partitionManager.routeSelectWithPruning(filterValues);

        sb.append("\n  Partition pruning: ").append(pruningResult.getPruningSummary());

        // Show detailed partition information if not too many partitions
        if (pruningResult.getPartitionsToScan().size() > 5) {
            return;
        }
        sb.append("\n  Partitions to scan:");
        for (PartitionManager.Partition partition : pruningResult.getPartitionsToScan()) {
            appendPartitionDetail(sb, partition);
        }
    }

    private void appendPartitionDetail(StringBuilder sb, PartitionManager.Partition partition) {
        sb.append("\n    - ").append(partition.getName());
        if (partition instanceof RangePartition) {
            RangePartition range = (RangePartition) partition;
            sb.append(" [").append(range.getMinValue()).append(" - ").append(range.getMaxValue()).append(")");
        } else if (partition instanceof ListPartition) {
            ListPartition list = (ListPartition) partition;
            if (!list.getPartitionValues().isEmpty()) {
                sb.append(" ").append(list.getPartitionValues());
            }
        }
    }

    private void appendSubpartitionInfo(StringBuilder sb, PartitionManager manager,
                                        PartitionManager.TwoLevelPruningResult result) {
        if (!manager.hasSubpartitions()) {
            return;
        }
        sb.append("\n  Subpartition pruning:");
        for (java.util.Map.Entry<String, Subpartition> entry : manager.getSubpartitions().entrySet()) {
            Subpartition sub = entry.getValue();
            Subpartition.PruningResult pruned = result == null ? null : result.getLevel2().get(entry.getKey());
            sb.append("\n    ").append(entry.getKey()).append(" -> ").append(sub.getName())
              .append(" (").append(sub.getType()).append(" on ").append(sub.getColumn()).append(")");
            if (pruned != null) {
                sb.append(": scan ").append(pruned.getPartitionsToScan().size())
                  .append(", skip ").append(pruned.getPartitionsSkipped())
                  .append(", total ").append(pruned.getTotalPartitions());
            }
        }
    }
}
