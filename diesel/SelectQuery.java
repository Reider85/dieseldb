package diesel;

import static diesel.ThreeValuedLogic.TRUE;
import static diesel.ThreeValuedLogic.FALSE;
import static diesel.ThreeValuedLogic.UNKNOWN;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiPredicate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Objects;
import java.util.stream.IntStream;

import diesel.expression.sql.SqlEvalContext;
import diesel.expression.sql.SqlExpression;
import diesel.expression.sql.SqlMarker;
import diesel.index.CoveringIndex;
import diesel.index.IndexOnlyScanExecutor;
import diesel.index.bitmap.BitmapOperations;
import diesel.index.bitmap.BitmapScanExecutor;
import diesel.fts.FtsPredicate;
import diesel.fts.FullTextIndex;
import diesel.fts.Highlighter;
import diesel.fts.InvertedIndex;
import diesel.fts.Language;
import diesel.fts.RelevanceScorer;
import diesel.fts.TsQuery;
import diesel.fts.TsQueryParser;
import diesel.jsonb.JsonbPredicate;
import diesel.jsonb.JsonbProjection;
import diesel.function.FunctionBodyEvaluator;
import diesel.function.FunctionCall;
import diesel.function.FunctionInliningRewriter;
import diesel.optimizer.IndexScanPath;
import diesel.types.JsonbType;
import diesel.types.JsonbValue;
import diesel.types.UuidType;
import diesel.storage.json.JsonParserConfig;
import diesel.storage.json.JsonPathResolver;
import diesel.storage.avro.AvroQueryExecutor;
import diesel.storage.avro.AvroRowStorage;
import diesel.optimizer.AccessPath;
import diesel.optimizer.AdaptiveJoinExecutor;
import diesel.optimizer.ColumnFilter;
import diesel.optimizer.CboSettings;
import diesel.optimizer.CostEstimator;
import diesel.optimizer.FilterOperator;
import diesel.optimizer.PlanCacheKey;
import diesel.optimizer.PlanDecision;
import diesel.optimizer.PlanFeedbackStore;
import diesel.optimizer.ParallelCostModel;
import diesel.optimizer.SubqueryUnnester;
import diesel.optimizer.JoinAlgorithm;
import diesel.optimizer.JoinCostModel;
import diesel.optimizer.JoinOrderEnumerator;
import diesel.optimizer.PredicatePushDown;
import diesel.optimizer.RuntimeStatisticsCollector;
import diesel.optimizer.RuntimeStats;
import diesel.window.WindowFunctionEvaluator;
import diesel.window.WindowSpec;
import diesel.join.CrossApplyExecutor;
import diesel.join.FullOuterJoinExecutor;
import diesel.join.LateralJoinExecutor;
import diesel.join.OuterApplyExecutor;
import diesel.executor.RowBatchAdapter;
import diesel.executor.parallel.GatherNode;
import diesel.executor.parallel.PartialAggregate;
import diesel.executor.parallel.ParallelAggregationExecutor;
import diesel.executor.parallel.ParallelScanExecutor;
import diesel.executor.parallel.PartitionAwareParallelScan;
import diesel.executor.parallel.RangeSplitter;
import diesel.executor.vectorized.Batch;
import diesel.executor.vectorized.VectorizedAggregate;
import diesel.executor.vectorized.VectorizedExpression;
import diesel.executor.vectorized.VectorizedFilter;
import diesel.executor.vectorized.VectorizedGroupBy;
import diesel.executor.vectorized.VectorizedProject;
import diesel.executor.vectorized.VectorizedScan;
import diesel.ErrorMessages;

/**
 * Executes a SELECT statement against a table: applies WHERE conditions
 * (optionally via an index), joins, GROUP BY / HAVING aggregation, ORDER BY,
 * LIMIT/OFFSET and the SELECT column/alias projection, including aggregate
 * functions and scalar/in-list subqueries.
 *
 * @see QueryParser
 * @see Query
 */
class SelectQuery implements Query<List<Map<String, Object>>> {
    private static final Logger LOGGER = LoggerFactory.getLogger(SelectQuery.class);
    private static final int AVG_SCALE = 12;
    static final String FTS_RELEVANCE_KEY = "__FTS_RELEVANCE__";
    static final String FTS_SNIPPET_PREFIX = "__FTS_SNIPPET_";
    static final String JSONB_PREFIX = "__JSONB_";
    static final String FUNCTION_PREFIX = "__FUNC_";
    private static final String MAIN_TABLE_REQUIRED = "Main table must not be null";

    private final List<String> columns;
    private Table derivedMainTable;
    private final List<QueryParser.AggregateFunction> aggregates;
    private final List<QueryParser.WindowFunctionCall> windowFunctions;
    private final List<QueryParser.Condition> conditions;
    private final List<FtsPredicate> ftsPredicates;
    private final List<JsonbPredicate> jsonbPredicates;
    private final List<JsonbProjection> jsonbProjections;
    private final List<FunctionCall> functionCalls;
    private final List<QueryParser.SnippetFunction> snippetFunctions;
    private transient List<JsonbPredicate> activeJsonb = List.of();
    private transient boolean jsonbPushedDown;
    private transient List<CompiledFts> activeFts = List.of();
    private transient List<RelevanceScorer> ftsScorers = List.of();
    private transient List<java.util.Set<String>> snippetTerms = List.of();
    private transient Language ftsLanguage = Language.EN;
    private transient boolean ftsPushedDown;
    private final List<QueryParser.JoinInfo> joins;
    private final String mainTableName;
    private final Integer limit;
    private final Integer offset;
    private final List<QueryParser.OrderByInfo> orderBy;
    private final List<String> groupBy;
    private final List<QueryParser.HavingCondition> havingConditions;
    private final Map<String, String> tableAliases;
    private final Map<String, String> groupBySubQueries;
    private final Map<String, Object> scalarSubQueryCache = new HashMap<>();
    private final Map<String, List<Object>> inSubQueryCache = new HashMap<>();
    private final Map<String, Map<Object, List<Object>>> unnestedInCache = new HashMap<>();
    private final Map<String, Object> groupBySubQueryCache = new HashMap<>();
    private final UUID transactionId; // Changed from String to UUID

    private static final class CompiledFts {
        final String lookupKey;
        final String columnKey;
        final TsQuery query;
        final FullTextIndex matcher;
        final FtsIndexAdapter adapter;

        CompiledFts(String lookupKey, String columnKey, TsQuery query, FullTextIndex matcher, FtsIndexAdapter adapter) {
            this.lookupKey = lookupKey;
            this.columnKey = columnKey;
            this.query = query;
            this.matcher = matcher;
            this.adapter = adapter;
        }
    }

    /** Prompt 82: adaptive optimizer singleton. */
    private static final QueryOptimizer OPTIMIZER = QueryOptimizer.getInstance();

    /** Prompt 67: cost-based access-path estimator. */
    private static final CostEstimator COST_ESTIMATOR = CostEstimator.fromConfig();

    private static final JoinCostModel JOIN_COST_MODEL = new JoinCostModel(COST_ESTIMATOR);
    private static final JoinOrderEnumerator JOIN_ORDER_ENUMERATOR = new JoinOrderEnumerator(JOIN_COST_MODEL);

    private transient Map<String, List<QueryParser.Condition>> pushedJoinConditions;

    private transient PlanCacheKey planCacheKey;
    private transient PlanDecision planDecision;

    /** Prompt 82: per-execution adaptive state (null when disabled or no joins). */
    private transient QueryOptimizer.QueryExecutionState adaptiveState;

    /**
     * Memoizes {@code normalizeColumnName} results so the millions of
     * repeated per-row normalizations in JOIN/WHERE hot loops collapse to a
     * single hash lookup. The cache is cleared at the start of {@link #execute}
     * because table aliases are resolved lazily during join setup.
     */
    private final Map<String, String> normalizeCache = new HashMap<>();

    /**
     * Caches the compiled {@link Pattern}s produced by {@link #likeComparison},
     * so a LIKE predicate evaluated once per joined pair (e.g. 360k pairs) no
     * longer re-compiles the same regex on every row. Cleared per execution.
     */
    private final Map<String, Pattern> likePatternCache = new HashMap<>();

/**
     * Memoizes the JSON Path resolution of each dotted column so the
     * per-row WHERE/projection lookups collapse to a single hash hit. The
     * row key set is constant within one execution, so a resolved path stays
     * valid for every row.
     */
    private final Map<String, JsonPathResolver.ResolvedPath> pathResolutionCache = new HashMap<>();

    /**
     * JSON configuration for JSON Path extraction. Uses the correct configuration
     * for the storage type (e.g., JSONL storage specific settings).
     */
    private final diesel.storage.json.JsonParserConfig jsonConfig;

    /**
     * Pre-resolved SELECT projection, built once per execution so the hot
     * per-row {@link #filterColumns} loop never re-splits/re-matches column
     * strings (the old code ran a regex split + alias match per column per row).
     */
    private List<ColumnProjection> projectionPlan;

    /**
     * Pre-resolved row keys for each ORDER BY clause, so {@link #compareRows}
     * never re-splits/rewrites column strings per comparison (external sort
     * performs O(n log n) comparisons).
     */
    private final List<String> orderByKeys = new ArrayList<>();

    private List<SqlMarker> sqlMarkers = List.of();
    private Database currentDatabase;

    /**
     * Aggregate result keys produced by the GROUP BY path (aggregate alias or
     * canonical name, e.g. {@code "COUNT(*)"}). They are not part of the plain
     * column projection, so they must be copied onto the final output rows
     * after {@link #filterColumns}.
     */
    private final List<String> groupAggregateKeys = new ArrayList<>();

    /**
     * Window function result keys, copied onto projected rows alongside
     * aggregate keys because window items are not part of the plain projection.
     */
    private final List<String> windowResultKeys = new ArrayList<>();

    /**
     * Hash-join metrics from the last executed join: the hash table size
     * (number of distinct keys), the build time and the probe time in
     * milliseconds, and whether the partitioned (spill-to-disk) variant was
     * used. Reset at the start of {@link #execute}.
     */
    private long lastHashJoinTableSize;
    private long lastHashJoinBuildTimeMs;
    private long lastHashJoinProbeTimeMs;
    private boolean lastJoinUsedPartitioning;
    private AdaptiveJoinExecutor.Decision lastAdaptiveJoinDecision;
    private ParallelCostModel.Decision lastParallelDecision;

    /**
     * Prompt 83: index-only scan metrics. {@code lastIndexLookupCount} tracks
     * the number of single-column index lookups performed during the last
     * execution; {@code lastIndexOnlyScanCount} tracks how many of those
     * lookups were served entirely from the covering index without touching
     * the table rows.
     */
    private long lastIndexLookupCount;
    private long lastIndexOnlyScanCount;
    /** Prompt4 #138: heap row reads made by the index row-materialisation path. */
    private long lastHeapRowReads;

    /**
     * Phase timings of the most recently executed query (Prompt 18): the plan
     * phase (join reordering, ORDER BY key resolution, projection plan), the
     * sort phase (the ORDER BY sort itself) and the execute phase (everything
     * else: scan, join, filter, grouping, projection). The values are in
     * nanoseconds and are reset at the start of {@link #execute}, so they are
     * meaningful only after a successful execution. {@link Database} combines
     * them with its own parse-time measurement and reports the breakdown to
     * {@link QueryProfiler}.
     */
    private long lastPlanNanos;
    private long lastExecuteNanos;
    private long lastSortNanos;

    long getLastPlanNanos() {
        return lastPlanNanos;
    }

    long getLastExecuteNanos() {
        return lastExecuteNanos;
    }

    long getLastSortNanos() {
        return lastSortNanos;
    }

    long getLastHashJoinTableSize() {
        return lastHashJoinTableSize;
    }

    long getLastHashJoinBuildTimeMs() {
        return lastHashJoinBuildTimeMs;
    }

    long getLastHashJoinProbeTimeMs() {
        return lastHashJoinProbeTimeMs;
    }

    boolean isLastJoinUsedPartitioning() {
        return lastJoinUsedPartitioning;
    }

    AdaptiveJoinExecutor.Decision getLastAdaptiveJoinDecision() {
        return lastAdaptiveJoinDecision;
    }

    ParallelCostModel.Decision getLastParallelDecision() {
        return lastParallelDecision;
    }

    /** @return the number of index lookups performed in the last execution (Prompt 83) */
    long getLastIndexLookupCount() {
        return lastIndexLookupCount;
    }

    /** @return the number of index-only scans in the last execution (Prompt 83) */
    long getLastIndexOnlyScanCount() {
        return lastIndexOnlyScanCount;
    }

    /** @return the number of table-row reads in the last execution (Prompt4 #138) */
    long getLastHeapRowReads() {
        return lastHeapRowReads;
    }

    void setPlanCacheKey(PlanCacheKey key) {
        this.planCacheKey = key;
    }

    void setCachedPlan(PlanDecision decision) {
        this.planDecision = decision;
    }

    PlanDecision getPlanDecision() {
        return planDecision;
    }

    PlanCacheKey getPlanCacheKey() {
        return planCacheKey;
    }

    void markUnnested() {
        if (planDecision != null) {
            planDecision = planDecision.withUnnested(true);
        }
    }

    /**
     * Maximum number of result rows kept in memory before the engine spills
     * overflow rows to temporary files on disk. Loaded from
     * {@code config.properties} ({@code max.inmemory.rows}), defaulting to 10000.
     * Streaming (spill-to-disk joins and external sort) only kicks in when an
     * estimated result set exceeds this threshold, so small queries keep their
     * current in-memory behaviour unchanged.
     *
     * <p>Also used as the hash-join memory guard: when the build side of a hash
     * join is estimated to exceed this many rows, the engine falls back to the
     * block nested loop join instead of materialising a large hash table.
     */
    private static long maxInMemoryRows = 10000;

    /**
     * Estimated upper bound (in bytes) of the in-memory hash table the engine
     * is willing to build for a hash join. When the estimate exceeds this,
     * the engine switches to the spill-to-disk partitioned hash join so a very
     * large build side cannot trigger an OutOfMemoryError. Loaded from
     * {@code config.properties} ({@code max.hash.table.size.mb}, defaulting
     * to 512 MB).
     */
    private static long maxHashTableSizeBytes = 512L * 1024L * 1024L;

    /**
     * Maximum number of rows a single SELECT result (or an intermediate join /
     * filter / group-by stage of it) may produce before execution aborts with an
     * exception. Guards against an accidental cross join silently generating
     * billions of rows and exhausting memory. Loaded from
     * {@code config.properties} ({@code max.result.rows}, defaulting to 1000000)
     * and overridable per query with the MAX_ROWS SQL comment hint
     * (&#47;* MAX_ROWS=N *&#47;), or disabled entirely with {@code /* MAX_ROWS=0 *&#47;}.
     */
    private static long maxResultRows = 1_000_000;

    /**
     * Fixed per-row-unit overhead of building and probing an in-memory hash
     * table, used by the statistics-based cost model in
     * {@link #preferNestedLoopByStatistics}: the hash join allocates the build
     * table and hashes every key, which only pays off once the inputs are
     * large enough that the nested-loop row product exceeds this constant.
     */
    private static long hashJoinOverheadRows = 1000;

    static {
        loadHashJoinConfig();
    }

    /**
     * (Re)loads {@code maxInMemoryRows}, {@code maxHashTableSizeBytes} and
     * {@code maxResultRows} from {@code config.properties}. Package-private so
     * tests can force the low-memory hash-join paths by pointing the thresholds
     * at tiny values.
     */
    static void loadHashJoinConfig() {
        long inMemoryRows = ConfigLoader.getLong("max.inmemory.rows", 10000);
        long hashMb = ConfigLoader.getLong("max.hash.table.size.mb", 512);
        hashJoinOverheadRows = ConfigLoader.getLong("hash.join.overhead.rows", 1000);
        memorySampleInterval = ConfigLoader.getLong("select.memory.sample.interval", 4096);
        maxInMemoryRows = inMemoryRows;
        maxHashTableSizeBytes = hashMb * 1024L * 1024L;
        maxResultRows = ConfigLoader.getLong("max.result.rows", 1_000_000);
    }

    /**
     * Test override for the hash-join memory thresholds.
     *
     * @param maxInMemoryRows new value for {@code max.inmemory.rows}
     * @param maxHashTableSizeMb new value for {@code max.hash.table.size.mb}
     */
    static void setHashJoinConfigForTest(long maxInMemoryRows, long maxHashTableSizeMb) {
        SelectQuery.maxInMemoryRows = maxInMemoryRows;
        maxHashTableSizeBytes = maxHashTableSizeMb * 1024L * 1024L;
    }

    /**
     * Test override for the maximum result row limit.
     *
     * @param rows new value for {@code max.result.rows}, or 0 for unlimited
     */
    static void setMaxResultRowsForTest(long rows) {
        maxResultRows = rows;
    }

    /** @return the configured default result row limit (0 means unlimited) */
    static long getMaxResultRows() {
        return maxResultRows;
    }

    /** Per-query row limit, taken from {@link #maxResultRows} unless overridden
     * by the MAX_ROWS SQL hint. A value of 0 (or less) disables the limit. */
    private long perQueryMaxRows = maxResultRows;

    /** True once the 80%-of-limit warning has been logged for this query. */
    private boolean resultLimitWarningLogged;

    /** Rows produced between two consecutive heap-memory samples. */
    private static long memorySampleInterval = 4096;

    /**
     * Per-thread snapshot of the peak memory and row-count metrics of the most
     * recently executed SELECT on that thread. Keyed by thread so that a server
     * worker can report the metrics of its own query after an OutOfMemoryError.
     */
    private static final ThreadLocal<QueryMemoryTracker> QUERY_MEMORY =
            ThreadLocal.withInitial(QueryMemoryTracker::new);

    /**
     * Tracks the peak heap usage observed while a SELECT grows its result rows.
     * Sampled periodically (every {@link #memorySampleInterval} rows) and at
     * pipeline boundaries, so the values are approximate but cheap: sampling
     * adds no per-row overhead.
     */
    private static final class QueryMemoryTracker {
        long peakBytes;
        long rowsAtPeak;
        long rowCount;

        void sample(long rows) {
            rowCount = rows;
            long usedBytes = Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory();
            // Ignore row-0 observations: the heap at query/pipeline start reflects
            // pre-query state (e.g. uncollected garbage from file-persisted inserts),
            // so treating it as the peak would freeze rowsAtPeak at 0.
            if (rows > 0 && usedBytes > peakBytes) {
                peakBytes = usedBytes;
                rowsAtPeak = rows;
            }
        }

        void reset() {
            peakBytes = 0;
            rowsAtPeak = 0;
            rowCount = 0;
        }
    }

    /** @return peak heap bytes used by the last SELECT on this thread (0 = none yet) */
    static long getLastQueryPeakMemoryBytes() {
        return QUERY_MEMORY.get().peakBytes;
    }

    /** @return number of rows produced when the peak heap usage was observed */
    static long getLastQueryRowsAtPeak() {
        return QUERY_MEMORY.get().rowsAtPeak;
    }

    /** @return rows produced by the last SELECT on this thread */
    static long getLastQueryRowCount() {
        return QUERY_MEMORY.get().rowCount;
    }

    /**
     * Overrides the result row limit for this query with the value of the
     * MAX_ROWS SQL comment hint. Called by {@link Database} after parsing.
     * Kept distinct from the static {@link #maxResultRows} configuration so
     * a per-query hint never mutates the global default.
     *
     * @param maxRows the limit, or 0 to disable
     */
    void setPerQueryMaxRows(long maxRows) {
        perQueryMaxRows = maxRows;
    }

    /**
     * Enforces {@link #perQueryMaxRows} on a growing row collection: logs a single
     * warning once the collection reaches 80% of the limit, and aborts the query
     * with an explanatory exception as soon as the limit is exceeded. Also keeps
     * the {@link #QUERY_MEMORY} metrics fresh with a cheap periodic heap sample.
     *
     * @param size   the current number of rows already materialised
     * @param stage  a short label for the pipeline stage in the error message
     * @throws IllegalArgumentException when {@code size} reaches the row limit
     */
    private void checkResultRowLimit(long size, String stage) {
        if ((size & (memorySampleInterval - 1)) == 0) {
            QUERY_MEMORY.get().sample(size);
        }
        if (perQueryMaxRows <= 0) {
            return;
        }
        if (!resultLimitWarningLogged && size >= perQueryMaxRows - perQueryMaxRows / 5) {
            LOGGER.warn("WARNING: query result is approaching the maximum allowed row limit: " + size
                    + " of " + perQueryMaxRows + " rows (80%). Consider adding LIMIT or a MAX_ROWS hint.");
            resultLimitWarningLogged = true;
        }
        if (size >= perQueryMaxRows) {
            throw new IllegalArgumentException("Query result exceeds the maximum allowed row limit of "
                    + perQueryMaxRows + " rows at stage '" + stage + "'. Add LIMIT or a /* MAX_ROWS=N */ hint to override.");
        }
    }

    /**
     * Creates a SELECT query over the given table, without subqueries in the
     * GROUP BY clause.
     *
     * @param tableName         the main table name
     * @param tableAlias        the main table alias, or null
     * @param columns           the selected columns (or aggregates/subqueries)
     * @param aggregates        the parsed aggregate functions
     * @param joins             the parsed join clauses
     * @param conditions        the WHERE conditions
     * @param groupBy           the GROUP BY columns
     * @param havingConditions  the HAVING conditions
     * @param orderBy           the ORDER BY list
     * @param limit             the LIMIT, or null
     * @param offset            the OFFSET, or null
     * @param tableAliases      the alias to table name mapping
     * @param extraTableAliases extra aliases from joins
     * @param columnTypes       the combined column types
     */
    /**
     * Creates a SELECT query over the given table, without subqueries in the
     * GROUP BY clause.
     *
     * @param tableName         the main table name
     * @param tableAlias        the main table alias, or null
     * @param columns           the selected columns (or aggregates/subqueries)
     * @param aggregates        the parsed aggregate functions
     * @param joins             the parsed join clauses
     * @param conditions        the WHERE conditions
     * @param groupBy           the GROUP BY columns
     * @param havingConditions  the HAVING conditions
     * @param orderBy           the ORDER BY list
     * @param limit             the LIMIT, or null
     * @param offset            the OFFSET, or null
     * @param tableAliases      the alias to table name mapping
     * @param extraTableAliases extra aliases from joins
     * @param columnTypes       the combined column types
     */
    private SelectQuery(String tableName, String tableAlias, List<String> columns,
                        List<QueryParser.AggregateFunction> aggregates, List<QueryParser.JoinInfo> joins,
                        List<QueryParser.Condition> conditions, List<String> groupBy,
                        List<QueryParser.HavingCondition> havingConditions, List<QueryParser.OrderByInfo> orderBy,
                         Integer limit, Integer offset,
                         Map<String, String> tableAliases, Map<String, String> extraTableAliases,
                         Map<String, Class<?>> columnTypes, diesel.storage.json.JsonParserConfig jsonConfig,
                         List<QueryParser.WindowFunctionCall> windowFunctions) {
        SelectQueryCore core = new SelectQueryCore(tableName, tableAlias, columns, aggregates);
        SelectQueryJoins joinsObj = new SelectQueryJoins(joins);
        SelectQueryWhere where = new SelectQueryWhere(conditions);
        SelectQueryGroupBy groupByObj = new SelectQueryGroupBy(groupBy, havingConditions, new HashMap<>());
        SelectQueryOrderBy orderByObj = new SelectQueryOrderBy(orderBy);
        SelectQueryLimitOffset limitOffset = new SelectQueryLimitOffset(limit, offset);
        SelectQueryMetadata metadata = new SelectQueryMetadata(tableAliases, extraTableAliases, columnTypes);
        
        this.columns = core.getColumns();
        this.aggregates = core.getAggregates();
        this.windowFunctions = windowFunctions != null ? new ArrayList<>(windowFunctions) : new ArrayList<>();
        this.conditions = where.getConditions();
        this.ftsPredicates = List.of();
        this.jsonbPredicates = List.of();
        this.jsonbProjections = List.of();
        this.functionCalls = List.of();
        this.snippetFunctions = List.of();
        this.joins = joinsObj.getJoins();
        this.mainTableName = core.getTableName(); // Используем tableName вместо mainTableName
        this.limit = limitOffset.getLimit();
        this.offset = limitOffset.getOffset();
        this.orderBy = orderByObj.getOrderBy();
        this.groupBy = groupByObj.getGroupBy();
        this.havingConditions = groupByObj.getHavingConditions();
        this.tableAliases = metadata.getTableAliases();
        this.groupBySubQueries = groupByObj.getGroupBySubQueries();
        this.transactionId = UUID.randomUUID(); // Генерируем UUID, если он не передан
        // Добавляем tableAlias в tableAliases, если он не null
        String aliasFromCore = core.getTableAlias();
        if (aliasFromCore != null && !aliasFromCore.isEmpty()) {
            this.tableAliases.put(aliasFromCore, this.mainTableName);
        }
        // Добавляем mainTableName в tableAliases
        this.tableAliases.putIfAbsent(this.mainTableName, this.mainTableName);
        // Обрабатываем extraTableAliases
        Map<String, String> extra = metadata.getExtraTableAliases();
        if (!extra.isEmpty()) {
            this.tableAliases.putAll(extra);
        }
        // Use provided JSON configuration or default
        this.jsonConfig = jsonConfig != null ? jsonConfig : diesel.storage.json.JsonParserConfig.defaults();
    }

    /**
     * Creates a SELECT query over the given table, including any subqueries in
     * the GROUP BY clause. Use {@link #builder()} to construct an instance
     * (java:S107, Prompt 32).
     */
    private SelectQuery(SelectQueryCore core, SelectQueryJoins joins,
                        SelectQueryWhere where, SelectQueryGroupBy groupBy,
                        SelectQueryOrderBy orderBy, SelectQueryLimitOffset limitOffset,
                        SelectQueryMetadata metadata, diesel.storage.json.JsonParserConfig jsonConfig,
                        List<QueryParser.WindowFunctionCall> windowFunctions) {
        this.columns = core.getColumns();
        this.aggregates = core.getAggregates();
        this.windowFunctions = windowFunctions != null ? new ArrayList<>(windowFunctions) : new ArrayList<>();
        this.conditions = where.getConditions();
        this.ftsPredicates = metadata.getFtsPredicates();
        this.jsonbPredicates = metadata.getJsonbPredicates();
        this.jsonbProjections = metadata.getJsonbProjections();
        this.functionCalls = metadata.getFunctionCalls();
        this.sqlMarkers = metadata.getSqlMarkers();
        this.snippetFunctions = metadata.getSnippetFunctions();
        this.joins = joins.getJoins();
        this.mainTableName = core.getTableName(); // Используем tableName вместо mainTableName
        this.limit = limitOffset.getLimit();
        this.offset = limitOffset.getOffset();
        this.orderBy = orderBy.getOrderBy();
        this.groupBy = groupBy.getGroupBy();
        this.havingConditions = groupBy.getHavingConditions();
        this.tableAliases = metadata.getTableAliases();
        this.groupBySubQueries = groupBy.getGroupBySubQueries();
        this.transactionId = UUID.randomUUID(); // Генерируем UUID, если он не передан
        // Добавляем tableAlias в tableAliases, если он не null
        String tableAlias = core.getTableAlias();
        if (tableAlias != null && !tableAlias.isEmpty()) {
            this.tableAliases.put(tableAlias, this.mainTableName);
        }
        // Добавляем mainTableName в tableAliases
        this.tableAliases.putIfAbsent(this.mainTableName, this.mainTableName);
        // Обрабатываем extraTableAliases
        Map<String, String> extra = metadata.getExtraTableAliases();
        if (!extra.isEmpty()) {
            this.tableAliases.putAll(extra);
        }
        // Use provided JSON configuration or default
        this.jsonConfig = jsonConfig != null ? jsonConfig : diesel.storage.json.JsonParserConfig.defaults();
    }

    /**
     * Parameter object for core SELECT query elements: table identification and selection.
     */
    public static final class SelectQueryCore {
        private final String tableName;
        private final String tableAlias;
        private final List<String> columns;
        private final List<QueryParser.AggregateFunction> aggregates;

        public SelectQueryCore(String tableName, String tableAlias,
                               List<String> columns, List<QueryParser.AggregateFunction> aggregates) {
            Objects.requireNonNull(tableName, "SelectQueryCore tableName must not be null");
            this.tableName = tableName;
            this.tableAlias = tableAlias;
            this.columns = columns != null ? new ArrayList<>(columns) : new ArrayList<>();
            this.aggregates = aggregates != null ? new ArrayList<>(aggregates) : new ArrayList<>();
        }

        public String getTableName() {
            return tableName;
        }

        public String getTableAlias() {
            return tableAlias;
        }

        public List<String> getColumns() {
            return new ArrayList<>(columns);
        }

        public List<QueryParser.AggregateFunction> getAggregates() {
            return new ArrayList<>(aggregates);
        }
    }

    /**
     * Parameter object for JOIN clauses in a SELECT query.
     */
    public static final class SelectQueryJoins {
        private final List<QueryParser.JoinInfo> joins;

        public SelectQueryJoins(List<QueryParser.JoinInfo> joins) {
            this.joins = joins != null ? new ArrayList<>(joins) : new ArrayList<>();
        }

        public List<QueryParser.JoinInfo> getJoins() {
            return new ArrayList<>(joins);
        }
    }

    /**
     * Parameter object for WHERE conditions in a SELECT query.
     */
    public static final class SelectQueryWhere {
        private final List<QueryParser.Condition> conditions;

        public SelectQueryWhere(List<QueryParser.Condition> conditions) {
            this.conditions = conditions != null ? new ArrayList<>(conditions) : new ArrayList<>();
        }

        public List<QueryParser.Condition> getConditions() {
            return new ArrayList<>(conditions);
        }
    }

    /**
     * Parameter object for GROUP BY and HAVING clauses in a SELECT query.
     */
    public static final class SelectQueryGroupBy {
        private final List<String> groupBy;
        private final List<QueryParser.HavingCondition> havingConditions;
        private final Map<String, String> groupBySubQueries;

        public SelectQueryGroupBy(List<String> groupBy,
                                  List<QueryParser.HavingCondition> havingConditions,
                                  Map<String, String> groupBySubQueries) {
            this.groupBy = groupBy != null ? new ArrayList<>(groupBy) : new ArrayList<>();
            this.havingConditions = havingConditions != null ? new ArrayList<>(havingConditions) : new ArrayList<>();
            this.groupBySubQueries = groupBySubQueries != null ? new HashMap<>(groupBySubQueries) : new HashMap<>();
        }

        public List<String> getGroupBy() {
            return new ArrayList<>(groupBy);
        }

        public List<QueryParser.HavingCondition> getHavingConditions() {
            return new ArrayList<>(havingConditions);
        }

        public Map<String, String> getGroupBySubQueries() {
            return new HashMap<>(groupBySubQueries);
        }
    }

    /**
     * Parameter object for ORDER BY clause in a SELECT query.
     */
    public static final class SelectQueryOrderBy {
        private final List<QueryParser.OrderByInfo> orderBy;

        public SelectQueryOrderBy(List<QueryParser.OrderByInfo> orderBy) {
            this.orderBy = orderBy != null ? new ArrayList<>(orderBy) : new ArrayList<>();
        }

        public List<QueryParser.OrderByInfo> getOrderBy() {
            return new ArrayList<>(orderBy);
        }
    }

    /**
     * Parameter object for LIMIT and OFFSET clauses in a SELECT query.
     */
    public static final class SelectQueryLimitOffset {
        private final Integer limit;
        private final Integer offset;

        public SelectQueryLimitOffset(Integer limit, Integer offset) {
            this.limit = limit;
            this.offset = offset;
        }

        public Integer getLimit() {
            return limit;
        }

        public Integer getOffset() {
            return offset;
        }
    }

    /**
     * Parameter object for table and column metadata in a SELECT query.
     */
    public static final class SelectQueryMetadata {
        private final Map<String, String> tableAliases;
        private final Map<String, String> extraTableAliases;
        private final Map<String, Class<?>> columnTypes;
        private final List<FtsPredicate> ftsPredicates;
        private final List<JsonbPredicate> jsonbPredicates;
        private final List<JsonbProjection> jsonbProjections;
        private final List<FunctionCall> functionCalls;
        private final List<QueryParser.SnippetFunction> snippetFunctions;
        private final List<SqlMarker> sqlMarkers;

        public SelectQueryMetadata(Map<String, String> tableAliases,
                                   Map<String, String> extraTableAliases,
                                   Map<String, Class<?>> columnTypes) {
            this(tableAliases, extraTableAliases, columnTypes, List.of(), List.of(), List.of(), List.of());
        }

        public SelectQueryMetadata(Map<String, String> tableAliases,
                                   Map<String, String> extraTableAliases,
                                   Map<String, Class<?>> columnTypes,
                                   List<FtsPredicate> ftsPredicates) {
            this(tableAliases, extraTableAliases, columnTypes, ftsPredicates, List.of(), List.of(), List.of());
        }

        public SelectQueryMetadata(Map<String, String> tableAliases,
                                   Map<String, String> extraTableAliases,
                                   Map<String, Class<?>> columnTypes,
                                   List<FtsPredicate> ftsPredicates,
                                   List<QueryParser.SnippetFunction> snippetFunctions) {
            this(tableAliases, extraTableAliases, columnTypes, ftsPredicates, snippetFunctions,
                    List.of(), List.of());
        }

        public SelectQueryMetadata(Map<String, String> tableAliases,
                                   Map<String, String> extraTableAliases,
                                   Map<String, Class<?>> columnTypes,
                                   List<FtsPredicate> ftsPredicates,
                                   List<QueryParser.SnippetFunction> snippetFunctions,
                                   List<JsonbPredicate> jsonbPredicates,
                                   List<JsonbProjection> jsonbProjections) {
            this(tableAliases, extraTableAliases, columnTypes, ftsPredicates, snippetFunctions,
                    jsonbPredicates, jsonbProjections, List.of());
        }

        public SelectQueryMetadata(Map<String, String> tableAliases,
                                   Map<String, String> extraTableAliases,
                                   Map<String, Class<?>> columnTypes,
                                   List<FtsPredicate> ftsPredicates,
                                   List<QueryParser.SnippetFunction> snippetFunctions,
                                   List<JsonbPredicate> jsonbPredicates,
                                   List<JsonbProjection> jsonbProjections,
                                   List<FunctionCall> functionCalls) {
            this(tableAliases, extraTableAliases, columnTypes, ftsPredicates, snippetFunctions,
                    jsonbPredicates, jsonbProjections, functionCalls, List.of());
        }

        public SelectQueryMetadata(Map<String, String> tableAliases,
                                   Map<String, String> extraTableAliases,
                                   Map<String, Class<?>> columnTypes,
                                   List<FtsPredicate> ftsPredicates,
                                   List<QueryParser.SnippetFunction> snippetFunctions,
                                   List<JsonbPredicate> jsonbPredicates,
                                   List<JsonbProjection> jsonbProjections,
                                   List<FunctionCall> functionCalls,
                                   List<SqlMarker> sqlMarkers) {
            this.tableAliases = tableAliases != null ? new HashMap<>(tableAliases) : new HashMap<>();
            this.extraTableAliases = extraTableAliases != null ? new HashMap<>(extraTableAliases) : new HashMap<>();
            this.columnTypes = columnTypes != null ? new HashMap<>(columnTypes) : new HashMap<>();
            this.ftsPredicates = ftsPredicates != null ? List.copyOf(ftsPredicates) : List.of();
            this.snippetFunctions = snippetFunctions != null ? List.copyOf(snippetFunctions) : List.of();
            this.jsonbPredicates = jsonbPredicates != null ? List.copyOf(jsonbPredicates) : List.of();
            this.jsonbProjections = jsonbProjections != null ? List.copyOf(jsonbProjections) : List.of();
            this.functionCalls = functionCalls != null ? List.copyOf(functionCalls) : List.of();
            this.sqlMarkers = sqlMarkers != null ? List.copyOf(sqlMarkers) : List.of();
        }

        public List<SqlMarker> getSqlMarkers() {
            return sqlMarkers;
        }

        public Map<String, String> getTableAliases() {
            return new HashMap<>(tableAliases);
        }

        public Map<String, String> getExtraTableAliases() {
            return new HashMap<>(extraTableAliases);
        }

        public Map<String, Class<?>> getColumnTypes() {
            return new HashMap<>(columnTypes);
        }

        public List<FtsPredicate> getFtsPredicates() {
            return ftsPredicates;
        }

        public List<QueryParser.SnippetFunction> getSnippetFunctions() {
            return snippetFunctions;
        }

        public List<JsonbPredicate> getJsonbPredicates() {
            return jsonbPredicates;
        }

        public List<JsonbProjection> getJsonbProjections() {
            return jsonbProjections;
        }

        public List<FunctionCall> getFunctionCalls() {
            return functionCalls;
        }
    }

    /**
     * Builder for {@link SelectQuery}, so callers never face the long
     * constructor (java:S107, Prompt 32).
     */
    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private String tableName;
        private String tableAlias;
        private List<String> columns;
        private List<QueryParser.AggregateFunction> aggregates;
        private List<QueryParser.WindowFunctionCall> windowFunctions;
        private List<QueryParser.SnippetFunction> snippetFunctions = List.of();
        private List<QueryParser.JoinInfo> joins;
        private List<QueryParser.Condition> conditions;
        private List<FtsPredicate> ftsPredicates = List.of();
        private List<JsonbPredicate> jsonbPredicates = List.of();
        private List<JsonbProjection> jsonbProjections = List.of();
        private List<FunctionCall> functionCalls = List.of();
        private List<SqlMarker> sqlMarkers = List.of();
        private List<String> groupBy;
        private List<QueryParser.HavingCondition> havingConditions;
        private List<QueryParser.OrderByInfo> orderBy;
        private Integer limit;
        private Integer offset;
        private Map<String, String> tableAliases;
        private Map<String, String> extraTableAliases;
        private Map<String, Class<?>> columnTypes;
        private Map<String, String> groupBySubQueries;
        private diesel.storage.json.JsonParserConfig jsonConfig;

        public Builder tableName(String tableName) {
            this.tableName = tableName;
            return this;
        }

        public Builder tableAlias(String tableAlias) {
            this.tableAlias = tableAlias;
            return this;
        }

        public Builder columns(List<String> columns) {
            this.columns = columns;
            return this;
        }

        public Builder aggregates(List<QueryParser.AggregateFunction> aggregates) {
            this.aggregates = aggregates;
            return this;
        }

        public Builder windowFunctions(List<QueryParser.WindowFunctionCall> windowFunctions) {
            this.windowFunctions = windowFunctions;
            return this;
        }

        public Builder snippetFunctions(List<QueryParser.SnippetFunction> snippetFunctions) {
            this.snippetFunctions = snippetFunctions;
            return this;
        }

        public Builder joins(List<QueryParser.JoinInfo> joins) {
            this.joins = joins;
            return this;
        }

        public Builder conditions(List<QueryParser.Condition> conditions) {
            this.conditions = conditions;
            return this;
        }

        public Builder ftsPredicates(List<FtsPredicate> ftsPredicates) {
            this.ftsPredicates = ftsPredicates;
            return this;
        }

        public Builder jsonbPredicates(List<JsonbPredicate> jsonbPredicates) {
            this.jsonbPredicates = jsonbPredicates;
            return this;
        }

        public Builder jsonbProjections(List<JsonbProjection> jsonbProjections) {
            this.jsonbProjections = jsonbProjections;
            return this;
        }

        public Builder functionCalls(List<FunctionCall> functionCalls) {
            this.functionCalls = functionCalls;
            return this;
        }

        public Builder sqlMarkers(List<SqlMarker> sqlMarkers) {
            this.sqlMarkers = sqlMarkers == null ? List.of() : sqlMarkers;
            return this;
        }

        public Builder groupBy(List<String> groupBy) {
            this.groupBy = groupBy;
            return this;
        }

        public Builder havingConditions(List<QueryParser.HavingCondition> havingConditions) {
            this.havingConditions = havingConditions;
            return this;
        }

        public Builder orderBy(List<QueryParser.OrderByInfo> orderBy) {
            this.orderBy = orderBy;
            return this;
        }

        public Builder limit(Integer limit) {
            this.limit = limit;
            return this;
        }

        public Builder offset(Integer offset) {
            this.offset = offset;
            return this;
        }

        public Builder tableAliases(Map<String, String> tableAliases) {
            this.tableAliases = tableAliases;
            return this;
        }

        public Builder extraTableAliases(Map<String, String> extraTableAliases) {
            this.extraTableAliases = extraTableAliases;
            return this;
        }

        public Builder columnTypes(Map<String, Class<?>> columnTypes) {
            this.columnTypes = columnTypes;
            return this;
        }

        public Builder jsonConfig(diesel.storage.json.JsonParserConfig jsonConfig) {
            this.jsonConfig = jsonConfig;
            return this;
        }

        public Builder groupBySubQueries(Map<String, String> groupBySubQueries) {
            this.groupBySubQueries = groupBySubQueries;
            return this;
        }

        public SelectQuery build() {
            SelectQueryCore core = new SelectQueryCore(tableName, tableAlias, columns, aggregates);
            SelectQueryJoins joinsObj = new SelectQueryJoins(joins);
            SelectQueryWhere where = new SelectQueryWhere(conditions);
            SelectQueryGroupBy groupByObj = new SelectQueryGroupBy(groupBy, havingConditions, groupBySubQueries);
            SelectQueryOrderBy orderByObj = new SelectQueryOrderBy(orderBy);
            SelectQueryLimitOffset limitOffset = new SelectQueryLimitOffset(limit, offset);
            SelectQueryMetadata metadata = new SelectQueryMetadata(tableAliases, extraTableAliases, columnTypes,
                    ftsPredicates, snippetFunctions, jsonbPredicates, jsonbProjections, functionCalls, sqlMarkers);
            
            return new SelectQuery(core, joinsObj, where, groupByObj, orderByObj, limitOffset, metadata, jsonConfig,
                    windowFunctions);
        }
    }

    /**
     * Parameter Object for the join execution pipeline (java:S107, Prompt 32).
     * The join helpers shared up to seventeen arguments; this holder carries
     * the execution-wide context (spill state, WHERE conditions, column types,
     * table map and row locks) plus the per-join state (join, equality and
     * streaming flags, table names). The per-join fields are set once per join
     * iteration in {@link #applyJoins}, so {@link #emitHashJoinMatch} - which
     * runs per (probe, build) pair millions of times - never allocates.
     */
    private static final class JoinContext {
        final boolean[] spillActive;
        final StreamingResultIterator spill;
        final List<Map<String, Object>> spillFallback;
        final List<QueryParser.Condition> whereConditions;
        final Map<String, Class<?>> combinedColumnTypes;
        final Map<String, Table> tables;
        final List<ReentrantReadWriteLock> acquiredLocks;

        QueryParser.JoinInfo join;
        boolean onlyEquality;
        boolean lastStream;
        String buildTableName;
        String probeTableName;

        JoinContext(StreamingResultIterator spill, boolean[] spillActive,
                    List<Map<String, Object>> spillFallback,
                    List<QueryParser.Condition> whereConditions,
                    Map<String, Class<?>> combinedColumnTypes,
                    Map<String, Table> tables,
                    List<ReentrantReadWriteLock> acquiredLocks) {
            Objects.requireNonNull(spillActive, "JoinContext spillActive must not be null");
            Objects.requireNonNull(whereConditions, "JoinContext whereConditions must not be null");
            Objects.requireNonNull(combinedColumnTypes, "JoinContext combinedColumnTypes must not be null");
            Objects.requireNonNull(tables, "JoinContext tables must not be null");
            Objects.requireNonNull(acquiredLocks, "JoinContext acquiredLocks must not be null");
            this.spill = spill;
            this.spillActive = spillActive;
            this.spillFallback = spillFallback;
            this.whereConditions = whereConditions;
            this.combinedColumnTypes = combinedColumnTypes;
            this.tables = tables;
            this.acquiredLocks = acquiredLocks;
        }

        void forJoin(QueryParser.JoinInfo join, boolean onlyEquality, boolean lastStream,
                     String buildTableName, String probeTableName) {
            this.join = join;
            this.onlyEquality = onlyEquality;
            this.lastStream = lastStream;
            this.buildTableName = buildTableName;
            this.probeTableName = probeTableName;
        }
    }

    /**
     * Sets the in-memory virtual table produced by a derived table
     * ({@code SELECT ... FROM (SELECT ...) AS subq}). When present, execution
     * scans this table instead of looking up a table by name.
     *
     * @param derivedMainTable the materialized derived table, or null
     */
    public void setDerivedMainTable(Table derivedMainTable) {
        this.derivedMainTable = derivedMainTable;
    }

    /**
     * @return the virtual table backing a derived main table, or null when this
     *         query scans a real table
     */
    public Table getDerivedMainTable() {
        return derivedMainTable;
    }

    /**
     * Executes the query against the table, resolving join tables through the
     * attached database.
     *
     * @param table the main table
     * @return the result rows as a list of column-to-value maps
     * @throws IllegalArgumentException if a join table is missing
     */
    @Override
    public List<Map<String, Object>> execute(Table table) {
        // LOCK=EXCLUSIVE ALTERs block readers for their (microsecond) window
        // (prompt4 #39); fast path is one volatile read when no gate is armed.
        table.awaitAlterReadersUnblocked();
        // Capture the main table's hidden dropped-column keys so SELECT * can
        // filter them (prompt4 #39); null fast path when nothing was dropped.
        this.droppedColumnFilter = table.getDroppedColumns();
        // Pin schema version for timeout bookkeeping (step 1: minimal protection)
        diesel.schema.SchemaVersionRegistry.PinnedSchema pin = table.getSchemaVersions().pinCurrent();
        try {
            // Prompt 22 (java:S2259): guard the public parameter and the
            // documented-nullable owning database before either is dereferenced
            // (a JOIN would NPE on database.getTable below).
            Objects.requireNonNull(table, MAIN_TABLE_REQUIRED);
            Database database = Objects.requireNonNull(table.getDatabase(),
                    ErrorMessages.TABLE_PREFIX + mainTableName + ErrorMessages.NOT_ATTACHED_TO_DB);
            return executeSelect(table, database);
        } finally {
            pin.close();
        }
    }

    /**
     * Hidden dropped-column keys of the main table (prompt4 #39): row maps may
     * still carry these keys until physical strip; SELECT * must not expose
     * them. Captured per execute() - null on the fast path.
     */
    private transient volatile java.util.Set<String> droppedColumnFilter;

    /**
     * Executes this SELECT and returns its result rows as an iterator, so a
     * server-side cursor (Prompt 81) can hand the client paginated batches
     * without the caller receiving the whole list at once. When streaming is
     * enabled, this uses an iterator-based pipeline that spills to disk when
     * memory limits are exceeded.
     *
     * @param table the main table
     * @return an iterator over the projected result rows
     * @throws IllegalArgumentException if a join table is missing
     */
    public Iterator<Map<String, Object>> executeAsIterator(Table table) {
        if (shouldUseStreaming(table)) {
            return executeStreaming(table);
        } else {
            List<Map<String, Object>> rows = execute(table);
            return rows.iterator();
        }
    }

    /**
     * Executes this SELECT with streaming enabled, using an iterator-based pipeline
     * that spills to disk when memory limits are exceeded.
     *
     * @param table the main table
     * @return an iterator over the projected result rows
     * @throws IllegalArgumentException if a join table is missing
     */
    private Iterator<Map<String, Object>> executeStreaming(Table table) {
        // Similar setup to executeSelect but working with iterators
        Objects.requireNonNull(table, MAIN_TABLE_REQUIRED);
        table.awaitAlterReadersUnblocked();
        this.droppedColumnFilter = table.getDroppedColumns();
        Database database = Objects.requireNonNull(table.getDatabase(),
                ErrorMessages.TABLE_PREFIX + mainTableName + ErrorMessages.NOT_ATTACHED_TO_DB);
        
        long planStart = System.nanoTime();
        long execStart;
        long beforeSort;
        long sortStart;
        lastPlanNanos = 0;
        lastExecuteNanos = 0;
        lastSortNanos = 0;
        List<ReentrantReadWriteLock> acquiredLocks = new ArrayList<>();
        Map<String, Table> tables = new HashMap<>();
        tables.put(mainTableName, table);

        Map<String, Class<?>> combinedColumnTypes = new HashMap<>();
        table.getColumnTypes().forEach((col, type) -> combinedColumnTypes.put(mainTableName + "." + col, type));

        for (QueryParser.JoinInfo join : joins) {
            if (QueryParser.isCorrelatedSubqueryJoin(join.joinType)) {
                tableAliases.put(join.tableName, join.tableName);
                continue;
            }
            Table joinTable = database.getTable(join.tableName);
            if (joinTable == null) {
                throw new IllegalArgumentException("Join table not found: " + join.tableName);
            }
            tables.put(join.tableName, joinTable);
            joinTable.getColumnTypes().forEach((col, type) -> combinedColumnTypes.put(join.tableName + "." + col, type));
            if (join.alias != null) {
                tableAliases.put(join.alias, join.tableName);
            }
        }

        reorderJoinsForNestedLoop(tables);
        normalizeCache.clear();
        likePatternCache.clear();
        pathResolutionCache.clear();
        groupAggregateKeys.clear();
        windowResultKeys.clear();
        orderByKeys.clear();
        groupBySubQueryCache.clear();
        unnestedInCache.clear();
        orderByKeys.addAll(resolveOrderByKeys());
        lastHashJoinTableSize = 0;
        lastHashJoinBuildTimeMs = 0;
        lastHashJoinProbeTimeMs = 0;
        lastJoinUsedPartitioning = false;
        lastAdaptiveJoinDecision = null;
        lastParallelDecision = null;
        lastIndexLookupCount = 0;
        lastIndexOnlyScanCount = 0;
        lastHeapRowReads = 0;
        resultLimitWarningLogged = false;
        QUERY_MEMORY.get().reset();
        QUERY_MEMORY.get().sample(0);

        if (!joins.isEmpty()) {
            List<String> tableNames = new ArrayList<>(tables.keySet());
            adaptiveState = OPTIMIZER.beginExecution(tableNames, joins);
        } else {
            adaptiveState = null;
        }
        projectionPlan = buildProjectionPlan();
        lastPlanNanos = System.nanoTime() - planStart;
        execStart = System.nanoTime();

        try {
            ensureWhereIndexes(table, conditions, mainTableName);
            
            // Create streaming iterator for the main scan
            StreamingResultIterator mainScanIterator;
            try {
                mainScanIterator = createMainScanIterator(table, conditions, combinedColumnTypes);
            } catch (IOException e) {
                throw new RuntimeException("Failed to create streaming iterator", e);
            }
            
            // Apply joins using iterator-based pipeline
            Iterator<Map<String, Object>> joinedIterator = applyJoinsStreaming(mainScanIterator, tables, combinedColumnTypes, acquiredLocks, database);
            
            // Apply WHERE filter
            Iterator<Map<String, Object>> filteredIterator = applyWhereFilterStreaming(joinedIterator, conditions, combinedColumnTypes, tables);
            
            // Apply GROUP BY
            Iterator<Map<String, Object>> groupedIterator = applyGroupByStreaming(filteredIterator, database, combinedColumnTypes);
            
            // Apply ORDER BY (with external sort if needed)
            Iterator<Map<String, Object>> sortedIterator;
            if (!orderBy.isEmpty()) {
                long orderByStart = System.nanoTime();
                sortedIterator = applyOrderByStreaming(groupedIterator, combinedColumnTypes);
                long orderByEnd = System.nanoTime();
                lastSortNanos = orderByEnd - orderByStart;
                lastExecuteNanos += orderByEnd - execStart;
                execStart = orderByEnd;
            } else {
                lastSortNanos = 0;
                sortedIterator = groupedIterator;
            }
            
            // Apply LIMIT/OFFSET
            Iterator<Map<String, Object>> limitedIterator = applyLimitOffsetStreaming(sortedIterator, combinedColumnTypes);

            LOGGER.debug("Selected streaming rows from table {} with joins {}, aggregates {}, groupBy={}, having={}, limit={}, offset={}, orderBy={}",
                    mainTableName, joins, aggregates, groupBy, havingConditions, limit, offset, orderBy);
            lastExecuteNanos += System.nanoTime() - execStart;
            QUERY_MEMORY.get().sample(0);

            if (adaptiveState != null) {
                OPTIMIZER.recordExecution(adaptiveState, 0); // Iterator doesn't know total size
            }

            return limitedIterator;
        } finally {
            for (ReentrantReadWriteLock lock : acquiredLocks) {
                lock.readLock().unlock();
            }
        }
    }

    // Prompt 29 (execute() complexity 59): the main flow is split into
    // focused phases, each under the complexity threshold - executeSelect
    // (setup + orchestration), applyJoins, applyWhereFilter, applyGroupBy,
    // applyOrderBy and applyLimitOffset. All phases are behavior-preserving.
    private List<Map<String, Object>> executeSelect(Table table, Database database) {
        currentDatabase = database;
        String feedbackHash = PlanFeedbackStore.currentHash();
        boolean feedbackStarted = false;
        if (feedbackHash != null && !RuntimeStatisticsCollector.isActive()) {
            RuntimeStatisticsCollector.beginQuery();
            feedbackStarted = true;
        }
        // Prompt 18: per-query phase timing. The plan phase covers the setup
        // below (join reordering, ORDER BY key resolution, projection plan);
        // the execute phase covers everything between the main scan and the
        // result projection minus the ORDER BY sort, which is timed separately.
        long planStart = System.nanoTime();
        long execStart;
        long beforeSort;
        long sortStart;
        lastPlanNanos = 0;
        lastExecuteNanos = 0;
        lastSortNanos = 0;
        List<ReentrantReadWriteLock> acquiredLocks = new ArrayList<>();
        Map<String, Table> tables = new HashMap<>();
        tables.put(mainTableName, table);

        Map<String, Class<?>> combinedColumnTypes = new HashMap<>();
        table.getColumnTypes().forEach((col, type) -> combinedColumnTypes.put(mainTableName + "." + col, type));
        collectJoinTables(database, tables, combinedColumnTypes);
        initializeExecutionState(tables);
        projectionPlan = buildProjectionPlan();
        lastPlanNanos = System.nanoTime() - planStart;
        execStart = System.nanoTime();

        try {
            boolean bitmapScan = bitmapScanEligible(table);
            List<Map<String, Object>> mainRows = resolveInitialMainRows(table, combinedColumnTypes, bitmapScan);
            // Prompt4 #133: a fused parallel scan+aggregate produces the result
            // rows directly, so main-row production is skipped entirely.
            boolean parallelAggregate = parallelAggregateEligible(table);
            mainRows = applyMainScanHooks(table, mainRows, bitmapScan, parallelAggregate);

            List<Map<String, Map<String, Object>>> joinedRows = wrapMainRows(mainRows);

            boolean useStreaming = shouldUseStreaming(table);
            SpillState spill = createSpillState(useStreaming);
            if (RuntimeStatisticsCollector.isActive()) {
                int scannedRows = parallelAggregate ? table.rowCount() : mainRows.size();
                RuntimeStatisticsCollector.record(table, RuntimeStats.SCAN,
                        RuntimeStatisticsCollector.estimatedRows(table, RuntimeStats.SCAN), scannedRows,
                        System.nanoTime() - execStart);
            }

            JoinContext joinCtx = new JoinContext(spill.iterator, spill.active, spill.fallback, conditions,
                    combinedColumnTypes, tables, acquiredLocks);
            long joinStart = System.nanoTime();
            joinedRows = applyJoins(mainRows, joinedRows, useStreaming, joinCtx, database);
            long joinNanos = System.nanoTime() - joinStart;
            recordJoinStatistics(table, tables, joinedRows.size(), joinNanos);

            List<Map<String, Object>> filteredRows = applyWhereFilter(joinedRows, useStreaming,
                    spill.iterator, spill.active, spill.fallback, combinedColumnTypes, tables);

            AggregationPhase aggregation = aggregateResultRows(table, combinedColumnTypes,
                    parallelAggregate, filteredRows, database);

            beforeSort = System.nanoTime();
            lastExecuteNanos += beforeSort - execStart;
            applyOrderBy(aggregation.finalRows, useStreaming);
            sortStart = System.nanoTime();
            if (!orderBy.isEmpty()) {
                lastSortNanos = sortStart - beforeSort;
            } else {
                lastSortNanos = 0;
            }
            execStart = sortStart;

            applyWindowFunctions(aggregation.finalRows);
            List<Map<String, Object>> result = applyLimitOffset(aggregation.finalRows, combinedColumnTypes,
                    aggregation.usedFusedAggregate);

            LOGGER.debug("Selected {} rows from table {} with joins {}, aggregates {}, groupBy={}, having={}, limit={}, offset={}, orderBy={}",
                    result.size(), mainTableName, joins, aggregates, groupBy, havingConditions, limit, offset, orderBy);
            lastExecuteNanos += System.nanoTime() - execStart;
            recordQueryCompletion(table, database, feedbackHash, feedbackStarted, result);

            return result;
        } finally {
            for (ReentrantReadWriteLock lock : acquiredLocks) {
                lock.readLock().unlock();
            }
        }
    }

    private static final class SpillState {
        final StreamingResultIterator iterator;
        final List<Map<String, Object>> fallback;
        final boolean[] active;

        SpillState(StreamingResultIterator iterator, List<Map<String, Object>> fallback, boolean[] active) {
            this.iterator = iterator;
            this.fallback = fallback;
            this.active = active;
        }
    }

    private static final class AggregationPhase {
        final List<Map<String, Object>> finalRows;
        final boolean usedFusedAggregate;

        AggregationPhase(List<Map<String, Object>> finalRows, boolean usedFusedAggregate) {
            this.finalRows = finalRows;
            this.usedFusedAggregate = usedFusedAggregate;
        }
    }

    private void collectJoinTables(Database database, Map<String, Table> tables,
            Map<String, Class<?>> combinedColumnTypes) {
        for (QueryParser.JoinInfo join : joins) {
            if (QueryParser.isCorrelatedSubqueryJoin(join.joinType)) {
                tableAliases.put(join.tableName, join.tableName);
                continue;
            }
            Table joinTable = database.getTable(join.tableName);
            if (joinTable == null) {
                throw new IllegalArgumentException("Join table not found: " + join.tableName);
            }
            tables.put(join.tableName, joinTable);
            joinTable.getColumnTypes().forEach((col, type) -> combinedColumnTypes.put(join.tableName + "." + col, type));
            if (join.alias != null) {
                tableAliases.put(join.alias, join.tableName);
            }
        }
    }

    private void initializeExecutionState(Map<String, Table> tables) {
        reorderJoinsForNestedLoop(tables);
        normalizeCache.clear();
        likePatternCache.clear();
        pathResolutionCache.clear();
        groupAggregateKeys.clear();
        windowResultKeys.clear();
        orderByKeys.clear();
        groupBySubQueryCache.clear();
        unnestedInCache.clear();
        orderByKeys.addAll(resolveOrderByKeys());
        lastHashJoinTableSize = 0;
        lastHashJoinBuildTimeMs = 0;
        lastHashJoinProbeTimeMs = 0;
        lastJoinUsedPartitioning = false;
        lastAdaptiveJoinDecision = null;
        lastParallelDecision = null;
        lastIndexLookupCount = 0;
        lastIndexOnlyScanCount = 0;
        lastHeapRowReads = 0;
        resultLimitWarningLogged = false;
        QUERY_MEMORY.get().reset();
        QUERY_MEMORY.get().sample(0);

        // Prompt 82: initialise adaptive execution state from the learned plan cache.
        // Skip entirely for single-table queries (no joins = no replanning possible).
        if (!joins.isEmpty()) {
            List<String> tableNames = new ArrayList<>(tables.keySet());
            adaptiveState = OPTIMIZER.beginExecution(tableNames, joins);
        } else {
            adaptiveState = null;
        }
    }

    private List<Map<String, Object>> resolveInitialMainRows(Table table,
            Map<String, Class<?>> combinedColumnTypes, boolean bitmapScan) {
        List<Map<String, Object>> mainRows = prepareFtsAndTryPushdown(table, mainTableName);
        if (mainRows == null && !bitmapScan) {
            ensureWhereIndexes(table, conditions, mainTableName);
            mainRows = selectAccessPathRows(table, combinedColumnTypes);
            if (mainRows == null) {
                mainRows = selectFallbackMainRows(table, combinedColumnTypes);
            }
        }
        return mainRows;
    }

    private List<Map<String, Object>> selectAccessPathRows(Table table,
            Map<String, Class<?>> combinedColumnTypes) {
        AccessPath selectedPath = chooseAccessPath(table, mainTableName);
        if (selectedPath == null) {
            return null;
        }
        if (selectedPath.getType() == AccessPath.Type.SEQ_SCAN) {
            return table.getLiveRows();
        }
        if (selectedPath.getType() == AccessPath.Type.BITMAP_SCAN) {
            return getBitmapRows(table, conditions, mainTableName);
        }
        return getIndexedRows(table, conditions, mainTableName, combinedColumnTypes);
    }

    private List<Map<String, Object>> selectFallbackMainRows(Table table,
            Map<String, Class<?>> combinedColumnTypes) {
        // Prompt 91: Avro pushdown — detect Avro-backed tables and use
        // the optimised path that applies column projection and predicate
        // pushdown at the Avro binary level.
        if (table.getStorage() instanceof AvroRowStorage avroStorage) {
            return selectAvroOrLiveRows(avroStorage, table, combinedColumnTypes);
        }
        // Non-Avro tables: in-memory visible-row scan (shared-map
        // fast path, no per-row materialization).
        return table.getLiveRows();
    }

    private List<Map<String, Object>> selectAvroOrLiveRows(AvroRowStorage avroStorage, Table table,
            Map<String, Class<?>> combinedColumnTypes) {
        // Use in-memory scan for small tables or tables with pending changes
        // to avoid flush overhead and ensure read-your-writes correctness
        int threshold = Integer.parseInt(System.getProperty("avro.pushdown.min.rows", "1000"));
        // persistSaving must be checked LAST: the writer sets it before
        // clearing persistDirty, so a reader that saw the cleared flag is
        // guaranteed to then observe isPersistSaving()==true (in-flight) or
        // false (rename already landed). During a save the on-disk file is
        // the previous version — scanning it returned COUNT(*)=999 once.
        if (table.getDeletedCount() > 0 || table.hasPendingPersist() || table.getLiveRowCount() < threshold
                || table.isPersistSaving()) {
            // Tombstoned rows or small/dirty tables: scan in memory
            // so deleted rows never leak back into results and RYW
            // is guaranteed (shared-map fast path).
            return table.getLiveRows();
        }
        // Clean, large table: use Avro pushdown for better performance
        return executeAvroPushdown(avroStorage, table, conditions, combinedColumnTypes);
    }

    private List<Map<String, Object>> applyMainScanHooks(Table table, List<Map<String, Object>> mainRows,
            boolean bitmapScan, boolean parallelAggregate) {
        // Prompt4 #136: the bitmap scan combines bitmap-indexed WHERE
        // predicates with bitwise operations. It takes precedence over the
        // parallel and vectorized main-row hooks when explicitly enabled.
        if (bitmapScan) {
            List<Map<String, Object>> bitmapRows = bitmapMainRows(table);
            if (bitmapRows != null) {
                return bitmapRows;
            }
        }
        if (parallelAggregate) {
            return mainRows;
        }
        // Prompt4 #127: opt-in batch path. Replaces only main-row production;
        // joins, WHERE, GROUP BY, ORDER BY and projection stay unchanged.
        // Prompt4 #132: the parallel main scan takes precedence over the
        // vectorized scan; the two main-row hooks are mutually exclusive.
        if (parallelScanEligible(table)) {
            return parallelMainRows(table);
        }
        if (vectorizedShapeEligible(table)) {
            List<Map<String, Object>> vectorizedRows = vectorizedMainRows(table);
            if (vectorizedRows != null) {
                return vectorizedRows;
            }
        }
        return mainRows;
    }

    private List<Map<String, Map<String, Object>>> wrapMainRows(List<Map<String, Object>> mainRows) {
        List<Map<String, Map<String, Object>>> joinedRows = new ArrayList<>();
        for (Map<String, Object> mainRow : mainRows) {
            checkResultRowLimit(joinedRows.size(), "main scan");
            Map<String, Map<String, Object>> wrapped = HashMap.newHashMap(2);
            wrapped.put(mainTableName, mainRow);
            joinedRows.add(wrapped);
        }
        return joinedRows;
    }

    private SpillState createSpillState(boolean useStreaming) {
        if (!useStreaming) {
            return new SpillState(null, null, new boolean[]{false});
        }
        List<Map<String, Object>> fallback = new ArrayList<>();
        try {
            StreamingResultIterator iterator = new StreamingResultIterator(maxInMemoryRows);
            return new SpillState(iterator, fallback, new boolean[]{true});
        } catch (IOException e) {
            return new SpillState(null, fallback, new boolean[]{false});
        }
    }

    private void recordJoinStatistics(Table table, Map<String, Table> tables,
            int joinedRowCount, long joinNanos) {
        if (RuntimeStatisticsCollector.isActive() && !joins.isEmpty()) {
            long joinEstimate = 0;
            for (QueryParser.JoinInfo join : joins) {
                Table joinTable = tables.get(join.tableName);
                if (joinTable != null) {
                    joinEstimate += RuntimeStatisticsCollector.estimatedRows(joinTable, RuntimeStats.JOIN);
                }
            }
            Table statsTable = tables.get(joins.get(0).tableName);
            RuntimeStatisticsCollector.record(statsTable != null ? statsTable : table,
                    RuntimeStats.JOIN, joinEstimate, joinedRowCount, joinNanos);
        }
    }

    private AggregationPhase aggregateResultRows(Table table, Map<String, Class<?>> combinedColumnTypes,
            boolean parallelAggregate, List<Map<String, Object>> filteredRows, Database database) {
        List<Map<String, Object>> parallelGroups = parallelAggregate
                ? parallelAggregateRows(table, combinedColumnTypes) : null;
        List<Map<String, Object>> vectorizedGroups = null;
        if (parallelGroups == null && vectorizedAggregateEligible(table)) {
            vectorizedGroups = vectorizedAggregateRows(table, filteredRows, combinedColumnTypes);
        }
        List<Map<String, Object>> finalRows = parallelGroups != null
                ? parallelGroups
                : vectorizedGroups != null ? vectorizedGroups
                : applyGroupBy(filteredRows, database, combinedColumnTypes);
        for (Map<String, Object> finalRow : finalRows) {
            attachSqlMarkers(finalRow, true, database);
        }
        return new AggregationPhase(finalRows, parallelGroups != null || vectorizedGroups != null);
    }

    private void recordQueryCompletion(Table table, Database database, String feedbackHash,
            boolean feedbackStarted, List<Map<String, Object>> result) {
        QUERY_MEMORY.get().sample(result.size());
        if (RuntimeStatisticsCollector.isActive()) {
            RuntimeStatisticsCollector.record(table, RuntimeStats.SELECT,
                    RuntimeStatisticsCollector.estimatedRows(table, RuntimeStats.SELECT), result.size(),
                    lastExecuteNanos);
        }
        if (feedbackStarted) {
            List<RuntimeStats> samples = RuntimeStatisticsCollector.endQuery();
            if (database != null && feedbackHash != null) {
                database.getPlanFeedbackStore().learn(database, feedbackHash, samples);
            }
        }
        // Prompt 82: record execution outcome for adaptive learning.
        if (adaptiveState != null) {
            OPTIMIZER.recordExecution(adaptiveState, result.size());
        }
    }

    private StreamingResultIterator createMainScanIterator(Table table, List<QueryParser.Condition> conditions, 
            Map<String, Class<?>> combinedColumnTypes) throws IOException {
        StreamingResultIterator iterator = new StreamingResultIterator(maxInMemoryRows);
        boolean success = false;
        try {
            if (table.getStorage() instanceof AvroRowStorage avroStorage) {
                // Use in-memory scan for small tables or tables with pending changes
                int threshold = Integer.parseInt(System.getProperty("avro.pushdown.min.rows", "1000"));
                if (table.getDeletedCount() > 0 || table.hasPendingPersist() || table.getLiveRowCount() < threshold
                        || table.isPersistSaving()) {
                    // Tombstoned rows or small/dirty tables: scan in memory
                    // (shared-map fast path, no per-row materialization).
                    addLiveRowsToIterator(table, iterator);
                } else {
                    // Clean, large table: use Avro pushdown for better performance
                    List<Map<String, Object>> pushdownRows = executeAvroPushdown(avroStorage, table, conditions, combinedColumnTypes);
                    addRowsToIterator(pushdownRows, iterator);
                }
            } else {
                // Non-Avro tables: scan in memory with tombstone and MVCC filtering
                // (shared-map fast path, no per-row materialization).
                addLiveRowsToIterator(table, iterator);
            }

            iterator.finishWriting();
            success = true;
            return iterator;
        } finally {
            if (!success) {
                iterator.close();
            }
        }
    }

    private void addLiveRowsToIterator(Table table, StreamingResultIterator iterator) throws IOException {
        addRowsToIterator(table.getLiveRows(), iterator);
    }

    private void addRowsToIterator(List<Map<String, Object>> rows, StreamingResultIterator iterator) throws IOException {
        for (Map<String, Object> row : rows) {
            iterator.add(row);
        }
    }

    private Iterator<Map<String, Object>> applyJoinsStreaming(Iterator<Map<String, Object>> mainScanIterator,
            Map<String, Table> tables, Map<String, Class<?>> combinedColumnTypes, List<ReentrantReadWriteLock> acquiredLocks,
            Database database) {
        // Convert main scan iterator to a list for join processing (joins need random access)
        // TODO: This could be optimized to work with iterators for large datasets
        List<Map<String, Object>> mainRows = new ArrayList<>();
        while (mainScanIterator.hasNext()) {
            mainRows.add(mainScanIterator.next());
        }
        
        List<Map<String, Map<String, Object>>> joinedRows = new ArrayList<>();
        for (Map<String, Object> mainRow : mainRows) {
            checkResultRowLimit(joinedRows.size(), "main scan");
            Map<String, Map<String, Object>> wrapped = HashMap.newHashMap(2);
            wrapped.put(mainTableName, mainRow);
            joinedRows.add(wrapped);
        }

        JoinContext joinCtx = new JoinContext(null, new boolean[]{false}, null, conditions,
            combinedColumnTypes, tables, acquiredLocks);
        List<Map<String, Map<String, Object>>> result = applyJoins(mainRows, joinedRows, false, joinCtx, database);
        
        // Convert nested structure to flat structure (similar to original pipeline)
        List<Map<String, Object>> flatResult = new ArrayList<>();
        for (Map<String, Map<String, Object>> nestedRow : result) {
            // Flatten the nested structure by taking the first table's data
            // This is a simplification - in reality, we need to handle multiple tables properly
            if (!nestedRow.isEmpty()) {
                Map<String, Object> firstTableData = nestedRow.values().iterator().next();
                flatResult.add(firstTableData);
            }
        }
        
        return flatResult.iterator();
    }

    private Iterator<Map<String, Object>> applyWhereFilterStreaming(Iterator<Map<String, Object>> joinedIterator,
            List<QueryParser.Condition> whereConditions, Map<String, Class<?>> combinedColumnTypes, Map<String, Table> tables) {
        // For streaming WHERE filter, we need to process one row at a time
        if (whereConditions.isEmpty()) {
            return joinedIterator;
        }
        
        return new Iterator<Map<String, Object>>() {
            private Map<String, Object> nextRow;
            
            @Override
            public boolean hasNext() {
                if (nextRow != null) {
                    return true;
                }
                while (joinedIterator.hasNext()) {
                    Map<String, Object> row = joinedIterator.next();
                    if (evaluateConditions(row, whereConditions, combinedColumnTypes, tables)) {
                        nextRow = row;
                        return true;
                    }
                }
                return false;
            }
            
            @Override
            public Map<String, Object> next() {
                if (nextRow == null && !hasNext()) {
                    throw new NoSuchElementException();
                }
                Map<String, Object> result = nextRow;
                nextRow = null;
                return result;
            }
        };
    }

    private Iterator<Map<String, Object>> applyGroupByStreaming(Iterator<Map<String, Object>> filteredIterator,
            Database database, Map<String, Class<?>> combinedColumnTypes) {
        // GROUP BY requires collecting all rows, so we can't truly stream this phase
        // TODO: This could be optimized to use external sorting for large datasets
        List<Map<String, Object>> filteredRows = new ArrayList<>();
        while (filteredIterator.hasNext()) {
            filteredRows.add(filteredIterator.next());
        }
        
        List<Map<String, Object>> groupedRows = applyGroupBy(filteredRows, database, combinedColumnTypes);
        return groupedRows.iterator();
    }

    private Iterator<Map<String, Object>> applyOrderByStreaming(Iterator<Map<String, Object>> groupedIterator,
            Map<String, Class<?>> combinedColumnTypes) {
        // ORDER BY requires collecting all rows for sorting
        // TODO: Implement external sorting for large datasets
        List<Map<String, Object>> finalRows = new ArrayList<>();
        while (groupedIterator.hasNext()) {
            finalRows.add(groupedIterator.next());
        }
        
        // Measure only actual sort time (fix for Prompt 89)
        long orderByStart = System.nanoTime();
        applyOrderBy(finalRows, false); // Use in-memory sorting for now
        long orderByEnd = System.nanoTime();
        lastSortNanos = orderByEnd - orderByStart;
        
        return finalRows.iterator();
    }

    private Iterator<Map<String, Object>> applyLimitOffsetStreaming(Iterator<Map<String, Object>> sortedIterator,
            Map<String, Class<?>> combinedColumnTypes) {
        if (offset == 0 && limit == -1) {
            return sortedIterator;
        }
        
        // Apply OFFSET
        int rowsToSkip = offset;
        while (rowsToSkip > 0 && sortedIterator.hasNext()) {
            sortedIterator.next();
            rowsToSkip--;
        }
        
        if (limit == -1) {
            return sortedIterator;
        }
        
        // Apply LIMIT
        return new Iterator<Map<String, Object>>() {
            private int remaining = limit;
            
            @Override
            public boolean hasNext() {
                return remaining > 0 && sortedIterator.hasNext();
            }
            
            @Override
            public Map<String, Object> next() {
                if (remaining <= 0 || !sortedIterator.hasNext()) {
                    throw new NoSuchElementException();
                }
                remaining--;
                return sortedIterator.next();
            }
        };
    }

    private record HashJoinSetup(Table buildTable, Table probeTable, String buildTableName,
            String probeTableName, String buildColumnKey, String probeColumnKey,
            List<Map<String, Object>> buildRows, boolean onlyEquality) {}

    private HashJoinSetup resolveHashJoinSideTables(QueryParser.JoinInfo join, Table joinTable,
            List<Map<String, Object>> mainRows, JoinContext ctx) {
        Table buildTable = joinTable.rowCount() <= mainRows.size() ? joinTable : ctx.tables.get(mainTableName);
        Table probeTable = buildTable == joinTable ? ctx.tables.get(mainTableName) : joinTable;
        String buildTableName = buildTable == joinTable ? join.tableName : mainTableName;
        String probeTableName = probeTable == joinTable ? join.tableName : mainTableName;

        QueryParser.Condition equalityCondition = join.onConditions.stream()
                .filter(c -> c.operator == QueryParser.Operator.EQUALS && c.isColumnComparison())
                .findFirst()
                .orElse(null);
        if (equalityCondition == null) {
            throw new IllegalStateException("No equality condition for hash join");
        }
        String buildColumn = resolveJoinColumn(equalityCondition, buildTableName);
        String probeColumn = resolveJoinColumn(equalityCondition, probeTableName);
        if (buildColumn == null || probeColumn == null) {
            throw new IllegalStateException("Hash join equality column does not reference tables " + buildTableName + " and " + probeTableName);
        }

        List<Map<String, Object>> buildRows = getIndexedRowsForJoin(buildTable, conditionsForJoin(join, buildTableName), buildTableName, ctx.combinedColumnTypes);
        if (buildRows == null) {
            buildRows = buildTable.getLiveRows();
        }
        String buildColumnKey = normalizeColumnKey(buildColumn, buildTableName);
        boolean onlyEquality = join.onConditions.size() == 1 && equalityCondition != null && !equalityCondition.not;

        return new HashJoinSetup(buildTable, probeTable, buildTableName, probeTableName,
                buildColumnKey, normalizeColumnKey(probeColumn, probeTableName), buildRows, onlyEquality);
    }

    private boolean shouldReplanToNestedLoop() {
        return adaptiveState != QueryOptimizer.QueryExecutionState.DISABLED
                && adaptiveState.stepIndex() > 0
                && adaptiveState.hasSignificantDeviation()
                && !adaptiveState.replanned;
    }

    private long countAdaptiveBuildSide(QueryParser.JoinInfo join, Table joinTable, JoinContext ctx) {
        Database db = joinTable.getDatabase();
        String hash = PlanFeedbackStore.currentHash();
        if (db != null && hash != null && db.getPlanFeedbackStore().enabled()) {
            long learned = db.getPlanFeedbackStore().correctedRows(hash, RuntimeStats.JOIN_BUILD,
                    joinTable.getName(), 0L);
            if (learned > 0) {
                return learned;
            }
        }
        long start = System.nanoTime();
        long count;
        List<Map<String, Object>> prefiltered = getIndexedRowsForJoin(
                joinTable, conditionsForJoin(join, join.tableName), join.tableName, ctx.combinedColumnTypes);
        if (prefiltered != null) {
            count = AdaptiveJoinExecutor.countRows(prefiltered.iterator());
        } else {
            count = AdaptiveJoinExecutor.countVisibleRows(joinTable);
        }
        if (RuntimeStatisticsCollector.isActive()) {
            RuntimeStatisticsCollector.record(joinTable, RuntimeStats.JOIN_BUILD,
                    RuntimeStatisticsCollector.rawEstimatedRows(joinTable), count,
                    System.nanoTime() - start);
        }
        return count;
    }

    private List<Map<String, Map<String, Object>>> executeHashJoin(QueryParser.JoinInfo join,
            Table joinTable, List<Map<String, Object>> mainRows,
            List<Map<String, Map<String, Object>>> joinedRows,
            boolean lastStream, JoinContext ctx) throws IOException {
        AdaptiveJoinExecutor.Decision decision = AdaptiveJoinExecutor.decide(
                countAdaptiveBuildSide(join, joinTable, ctx),
                ConfigLoader.getAdaptiveJoinHashThreshold());
        lastAdaptiveJoinDecision = decision;
        if (decision.switchedToNestedLoop()) {
            LOGGER.info("Adaptive join: switching to nested loop for join on {} (build rows={}, threshold={})",
                    join.tableName, decision.buildRows(), decision.threshold());
            ctx.forJoin(join, false, lastStream, null, null);
            return runBlockNestedLoopJoin(joinedRows, joinTable, ctx);
        }
        HashJoinSetup setup = resolveHashJoinSideTables(join, joinTable, mainRows, ctx);

        long estimatedRows = setup.buildRows().size();
        long estimatedBytes = estimateHashTableSizeBytes(setup.buildRows(), setup.buildTable());

        if (preferNestedLoopByStatistics(setup.buildTable(), setup.probeTable())) {
            LOGGER.debug("Statistics prefer nested loop over hash join for join on {} ({} x {} rows)",
                    join.tableName, setup.buildTable().getStatistics().getRowCount(), setup.probeTable().getStatistics().getRowCount());
            ctx.forJoin(join, setup.onlyEquality(), lastStream, setup.buildTableName(), setup.probeTableName());
            return runBlockNestedLoopJoin(joinedRows, joinTable, ctx);
        }
        if (estimatedRows > maxInMemoryRows || estimatedBytes > maxHashTableSizeBytes) {
            try {
                ctx.forJoin(join, setup.onlyEquality(), lastStream, setup.buildTableName(), setup.probeTableName());
                List<Map<String, Map<String, Object>>> result = runPartitionedHashJoin(setup.buildRows(), setup.buildTable(), setup.probeTable(),
                        setup.buildColumnKey(), setup.probeColumnKey(), ctx);
                LOGGER.debug("Partitioned hash join completed: {} rows produced for join on {}",
                        result.size(), join.tableName);
                return result;
            } catch (IOException e) {
                LOGGER.warn("Partitioned hash join failed, falling back to block nested loop join: " + e.getMessage());
                ctx.forJoin(join, setup.onlyEquality(), lastStream, setup.buildTableName(), setup.probeTableName());
                return runBlockNestedLoopJoin(joinedRows, joinTable, ctx);
            }
        }
        ctx.forJoin(join, setup.onlyEquality(), lastStream, setup.buildTableName(), setup.probeTableName());
        List<Map<String, Map<String, Object>>> result = runInMemoryHashJoin(setup.buildRows(), setup.buildTable(), setup.probeTable(),
                setup.buildColumnKey(), setup.probeColumnKey(), ctx);
        LOGGER.debug("Hash join completed: {} rows produced for join on {}",
                result.size(), join.tableName);
        return result;
    }

    private void recordJoinAdaptiveMetrics(QueryParser.JoinInfo join, Table joinTable,
            boolean useHashJoin, List<Map<String, Map<String, Object>>> newJoinedRows) {
        if (adaptiveState != QueryOptimizer.QueryExecutionState.DISABLED) {
            long estimatedRowsForJoin = joinTable.getStatistics().getRowCount();
            long actualRowsProduced = newJoinedRows.size();
            adaptiveState.reportStep(estimatedRowsForJoin, actualRowsProduced);
            adaptiveState.chooseAlgorithm(
                    useHashJoin ? "hash-" + join.tableName : "nl-" + join.tableName);
        }
    }

    private static boolean isOuterJoin(QueryParser.JoinType joinType) {
        return joinType == QueryParser.JoinType.LEFT_OUTER
                || joinType == QueryParser.JoinType.RIGHT_OUTER
                || joinType == QueryParser.JoinType.FULL_OUTER;
    }

    private static FullOuterJoinExecutor.OuterMode outerMode(QueryParser.JoinType joinType) {
        return switch (joinType) {
            case LEFT_OUTER -> FullOuterJoinExecutor.OuterMode.LEFT;
            case RIGHT_OUTER -> FullOuterJoinExecutor.OuterMode.RIGHT;
            case FULL_OUTER -> FullOuterJoinExecutor.OuterMode.FULL;
            default -> FullOuterJoinExecutor.OuterMode.NONE;
        };
    }

    private void emitOuterJoinUnmatched(String presentTableName, Map<String, Object> presentRow,
            String nullTableName, Table nullTable,
            List<Map<String, Map<String, Object>>> newJoinedRows, JoinContext ctx) {
        Map<String, Map<String, Object>> newRow = HashMap.newHashMap(2);
        newRow.put(presentTableName, presentRow);
        Map<String, Object> nullRow = HashMap.newHashMap(nullTable.getColumnTypes().size());
        for (String column : nullTable.getColumnTypes().keySet()) {
            nullRow.put(column, null);
        }
        newRow.put(nullTableName, nullRow);
        if (ctx.lastStream) {
            Map<String, Object> flat = flattenJoinedRow(newRow);
            spillFilteredRow(ctx.spill, ctx.spillActive, ctx.spillFallback, flat,
                    ctx.whereConditions, ctx.combinedColumnTypes, ctx.tables);
        } else {
            checkResultRowLimit(newJoinedRows.size(), ErrorMessages.STAGE_JOIN);
            newJoinedRows.add(newRow);
        }
    }

    private static final class OuterJoinKeys {
        final String buildColumnKey;
        final String probeColumnKey;
        final boolean onlyEquality;

        OuterJoinKeys(String buildColumnKey, String probeColumnKey, boolean onlyEquality) {
            this.buildColumnKey = buildColumnKey;
            this.probeColumnKey = probeColumnKey;
            this.onlyEquality = onlyEquality;
        }
    }

    private OuterJoinKeys resolveOuterJoinKeys(QueryParser.JoinInfo join,
            String buildTableName, String probeTableName) {
        QueryParser.Condition equalityCondition = join.onConditions.stream()
                .filter(c -> c.operator == QueryParser.Operator.EQUALS && c.isColumnComparison())
                .findFirst()
                .orElse(null);
        if (equalityCondition == null) {
            return new OuterJoinKeys(null, null, false);
        }
        String buildColumn = resolveJoinColumn(equalityCondition, buildTableName);
        String probeColumn = resolveJoinColumn(equalityCondition, probeTableName);
        if (buildColumn == null || probeColumn == null) {
            return new OuterJoinKeys(null, null, false);
        }
        String buildColumnKey = normalizeColumnKey(buildColumn, buildTableName);
        String probeColumnKey = normalizeColumnKey(probeColumn, probeTableName);
        boolean onlyEquality = join.onConditions.size() == 1 && !equalityCondition.not;
        return new OuterJoinKeys(buildColumnKey, probeColumnKey, onlyEquality);
    }

    private void lockJoinTableRows(JoinContext ctx, Table joinTable, int rowCount) {
        for (int j = 0; j < rowCount; j++) {
            ReentrantReadWriteLock joinLock = joinTable.getRowLock(j);
            joinLock.readLock().lock();
            ctx.acquiredLocks.add(joinLock);
        }
    }

    private void emitUnmatchedOuterRows(FullOuterJoinExecutor.OuterMode mode,
            List<Map<String, Object>> unmatchedMain, List<Map<String, Object>> unmatchedJoin,
            Table mainTable, QueryParser.JoinInfo join, Table joinTable,
            List<Map<String, Map<String, Object>>> newJoinedRows, JoinContext ctx) {
        if (mode == FullOuterJoinExecutor.OuterMode.LEFT || mode == FullOuterJoinExecutor.OuterMode.FULL) {
            for (Map<String, Object> row : unmatchedMain) {
                emitOuterJoinUnmatched(mainTableName, row, join.tableName, joinTable, newJoinedRows, ctx);
            }
        }
        if (mode == FullOuterJoinExecutor.OuterMode.RIGHT || mode == FullOuterJoinExecutor.OuterMode.FULL) {
            for (Map<String, Object> row : unmatchedJoin) {
                emitOuterJoinUnmatched(join.tableName, row, mainTableName, mainTable, newJoinedRows, ctx);
            }
        }
    }

    private List<Map<String, Map<String, Object>>> executeOuterJoin(QueryParser.JoinInfo join,
            Table joinTable, List<Map<String, Object>> mainRows, JoinContext ctx,
            FullOuterJoinExecutor.OuterMode mode) {
        Table mainTable = ctx.tables.get(mainTableName);
        Table buildTable = joinTable.rowCount() <= mainRows.size() ? joinTable : mainTable;
        Table probeTable = buildTable == joinTable ? mainTable : joinTable;
        String buildTableName = buildTable == joinTable ? join.tableName : mainTableName;
        String probeTableName = probeTable == joinTable ? join.tableName : mainTableName;

        OuterJoinKeys keys = resolveOuterJoinKeys(join, buildTableName, probeTableName);
        List<Map<String, Object>> joinRows = joinTable.getLiveRows();
        List<Map<String, Object>> buildRows = buildTable == joinTable ? joinRows : mainTable.getLiveRows();
        List<Map<String, Object>> probeRows = probeTable == joinTable ? joinRows : mainTable.getLiveRows();
        lockJoinTableRows(ctx, joinTable, joinRows.size());

        ctx.forJoin(join, keys.onlyEquality, false, buildTableName, probeTableName);
        boolean equalityOnly = keys.onlyEquality;
        BiPredicate<Map<String, Object>, Map<String, Object>> matches = (probeRow, buildRow) -> {
            if (equalityOnly) {
                return true;
            }
            Map<String, Object> flat = flattenJoinedPair(probeRow, probeTableName, buildRow, buildTableName);
            return evaluateConditions(flat, join.onConditions, ctx.combinedColumnTypes, ctx.tables);
        };
        FullOuterJoinExecutor.Result result = FullOuterJoinExecutor.execute(
                buildRows, keys.buildColumnKey, probeRows, keys.probeColumnKey, matches, mode);

        List<Map<String, Map<String, Object>>> newJoinedRows = new ArrayList<>();
        for (FullOuterJoinExecutor.MatchedPair pair : result.matched()) {
            emitHashJoinMatch(pair.probeRow(), pair.buildRow(), newJoinedRows, ctx);
        }
        boolean probeIsMain = probeTableName.equals(mainTableName);
        List<Map<String, Object>> unmatchedMain = probeIsMain ? result.unmatchedProbe() : result.unmatchedBuild();
        List<Map<String, Object>> unmatchedJoin = probeIsMain ? result.unmatchedBuild() : result.unmatchedProbe();
        emitUnmatchedOuterRows(mode, unmatchedMain, unmatchedJoin, mainTable, join, joinTable, newJoinedRows, ctx);
        LOGGER.debug("Outer join on {}: mode={}, matched={}, unmatchedMain={}, unmatchedJoin={}",
                join.tableName, mode, result.matched().size(), unmatchedMain.size(), unmatchedJoin.size());
        return newJoinedRows;
    }

    private boolean resolveUseHashJoin(QueryParser.JoinInfo join, Map<String, Table> tables) {
        boolean useHashJoin = canUseHashJoin(join, tables);
        if (hasOrInOnConditions(join)) {
            LOGGER.warn("WARNING: JOIN with OR condition may produce large result set");
            // Check if we can use a specialized hash join for OR conditions
            if (canUseSpecializedHashJoinForOrConditions(join)) {
                useHashJoin = true;
                LOGGER.info("Using specialized hash join for OR conditions on {}", join.tableName);
            }
        }
        if (shouldReplanToNestedLoop() && useHashJoin) {
            useHashJoin = false;
            adaptiveState.markReplanned();
            LOGGER.info("Adaptive replan: switching to nested loop for join on {} (previous deviation={})",
                    join.tableName, String.format("%.2f", adaptiveState.maxDeviation));
        }
        return useHashJoin;
    }

    private List<Map<String, Map<String, Object>>> executeHashOrNestedLoopJoin(
            QueryParser.JoinInfo join, Table joinTable, List<Map<String, Object>> mainRows,
            List<Map<String, Map<String, Object>>> joinedRows, boolean lastStream,
            boolean useHashJoin, JoinContext ctx) {
        if (useHashJoin) {
            try {
                return executeHashJoin(join, joinTable, mainRows, joinedRows, lastStream, ctx);
            } catch (IOException e) {
                throw new QuerySyntaxException("", e.getMessage());
            }
        }
        ctx.forJoin(join, false, lastStream, null, null);
        return runBlockNestedLoopJoin(joinedRows, joinTable, ctx);
    }

    // Prompt 29: applies every JOIN (hash / partitioned hash / block nested
    // loop / statistics-preferred nested loop) and returns the joined rows.
    private List<Map<String, Map<String, Object>>> applyJoins(
            List<Map<String, Object>> mainRows,
            List<Map<String, Map<String, Object>>> joinedRows,
            boolean useStreaming,
            JoinContext ctx,
            Database database) {
        pushedJoinConditions = collectPushedJoinConditions(ctx.tables);
        for (QueryParser.JoinInfo join : joins) {
            Table joinTable = ctx.tables.get(join.tableName);
            boolean lastStream = useStreaming && join == joins.get(joins.size() - 1);

            if (QueryParser.isCorrelatedSubqueryJoin(join.joinType)) {
                joinedRows = switch (join.joinType) {
                    case CROSS_APPLY -> executeCrossApplyJoin(join, joinedRows, database);
                    case OUTER_APPLY -> executeOuterApplyJoin(join, joinedRows, database, ctx);
                    default -> executeLateralJoin(join, joinedRows, database);
                };
                continue;
            }

            boolean useHashJoin = resolveUseHashJoin(join, ctx.tables);
            LOGGER.debug("Join on {}: useHashJoin={}, hasOrConditions={}",
                    join.tableName, useHashJoin, hasOrInOnConditions(join));
            ensureJoinColumnIndexes(ctx.tables, join);

            FullOuterJoinExecutor.OuterMode outerMode = outerMode(join.joinType);
            if (outerMode != FullOuterJoinExecutor.OuterMode.NONE) {
                List<Map<String, Map<String, Object>>> outerRows =
                        executeOuterJoin(join, joinTable, mainRows, ctx, outerMode);
                joinedRows = outerRows;
                recordJoinAdaptiveMetrics(join, joinTable, true, outerRows);
                continue;
            }

            List<Map<String, Map<String, Object>>> newJoinedRows = executeHashOrNestedLoopJoin(
                    join, joinTable, mainRows, joinedRows, lastStream, useHashJoin, ctx);
            joinedRows = newJoinedRows;
            recordJoinAdaptiveMetrics(join, joinTable, useHashJoin, newJoinedRows);
        }
        return joinedRows;
    }

    private List<Map<String, Map<String, Object>>> executeLateralJoin(QueryParser.JoinInfo join,
            List<Map<String, Map<String, Object>>> outerRows, Database database) {
        List<Map<String, Map<String, Object>>> result = LateralJoinExecutor.execute(outerRows, join.tableName,
                flatOuter -> resolveSubqueryRows(join, flatOuter, database));
        checkResultRowLimit(result.size(), ErrorMessages.STAGE_JOIN);
        return result;
    }

    private List<Map<String, Map<String, Object>>> executeCrossApplyJoin(QueryParser.JoinInfo join,
            List<Map<String, Map<String, Object>>> outerRows, Database database) {
        List<Map<String, Map<String, Object>>> result = CrossApplyExecutor.execute(outerRows, join.tableName,
                flatOuter -> resolveSubqueryRows(join, flatOuter, database));
        checkResultRowLimit(result.size(), ErrorMessages.STAGE_JOIN);
        return result;
    }

    private List<Map<String, Map<String, Object>>> executeOuterApplyJoin(QueryParser.JoinInfo join,
            List<Map<String, Map<String, Object>>> outerRows, Database database, JoinContext ctx) {
        List<String> declaredColumns = new ArrayList<>();
        String prefix = join.tableName + ".";
        for (String key : ctx.combinedColumnTypes.keySet()) {
            if (key.startsWith(prefix)) {
                declaredColumns.add(key.substring(prefix.length()));
            }
        }
        List<Map<String, Map<String, Object>>> result = OuterApplyExecutor.execute(outerRows, join.tableName,
                flatOuter -> resolveSubqueryRows(join, flatOuter, database), declaredColumns);
        checkResultRowLimit(result.size(), ErrorMessages.STAGE_JOIN);
        return result;
    }

    private List<Map<String, Object>> resolveSubqueryRows(QueryParser.JoinInfo join,
            Map<String, Object> flatOuter, Database database) {
        String resolvedSql = substituteLateralReferences(join.lateralSubQuery, flatOuter);
        Object rawRows = database.executeQuery(resolvedSql, transactionId);
        if (!(rawRows instanceof List<?> list)) {
            throw new IllegalArgumentException("Correlated subquery must return a row set: " + resolvedSql);
        }
        List<Map<String, Object>> innerRows = new ArrayList<>(list.size());
        for (Object raw : list) {
            if (!(raw instanceof Map<?, ?>)) {
                throw new IllegalArgumentException("Correlated subquery returned a non-row result: " + resolvedSql);
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> row = (Map<String, Object>) raw;
            innerRows.add(row);
        }
        return innerRows;
    }

    private Set<String> collectJoinTableNames() {
        Set<String> names = new HashSet<>();
        for (QueryParser.JoinInfo join : joins) {
            names.add(join.tableName);
            if (join.alias != null) {
                names.add(join.alias);
            }
        }
        return names;
    }

    private Map<String, List<QueryParser.Condition>> convertPushedFilters(
            Map<String, List<ColumnFilter>> pushed) {
        Map<String, List<QueryParser.Condition>> result = new HashMap<>();
        for (Map.Entry<String, List<ColumnFilter>> entry : pushed.entrySet()) {
            List<QueryParser.Condition> converted = new ArrayList<>();
            for (ColumnFilter filter : entry.getValue()) {
                QueryParser.Condition condition = toPushdownCondition(filter, entry.getKey());
                if (condition != null) {
                    converted.add(condition);
                }
            }
            if (!converted.isEmpty()) {
                result.put(entry.getKey(), converted);
            }
        }
        return result;
    }

    private Map<String, List<QueryParser.Condition>> collectPushedJoinConditions(Map<String, Table> tables) {
        if (!CboSettings.enabled()) {
            return Map.of();
        }
        if (joins.isEmpty() || conditions == null || conditions.isEmpty()) {
            return Map.of();
        }
        if (!hasCostStatistics(tables.get(mainTableName))
                || !joins.stream().allMatch(join -> hasCostStatistics(tables.get(join.tableName)))) {
            return Map.of();
        }
        Map<String, List<ColumnFilter>> pushed = PredicatePushDown.pushDown(
                costFilters(mainTableName), collectJoinTableNames());
        return convertPushedFilters(pushed);
    }

    private QueryParser.Condition toPushdownCondition(ColumnFilter filter, String tableName) {
        if (filter == null || filter.getOperator() == null) {
            return null;
        }
        String column = tableName + "." + PredicatePushDown.bareColumn(filter);
        if (filter.getOperator() == FilterOperator.IN) {
            return new QueryParser.Condition(column, filter.getInValues(), SqlKeywords.AND, filter.isNegated());
        }
        QueryParser.Operator operator = switch (filter.getOperator()) {
            case EQUALS -> QueryParser.Operator.EQUALS;
            case NOT_EQUALS -> QueryParser.Operator.NOT_EQUALS;
            case LESS_THAN -> QueryParser.Operator.LESS_THAN;
            case GREATER_THAN -> QueryParser.Operator.GREATER_THAN;
            case LESS_THAN_OR_EQUALS -> QueryParser.Operator.LESS_THAN_OR_EQUALS;
            case GREATER_THAN_OR_EQUALS -> QueryParser.Operator.GREATER_THAN_OR_EQUALS;
            case IS_NULL -> QueryParser.Operator.IS_NULL;
            case IS_NOT_NULL -> QueryParser.Operator.IS_NOT_NULL;
            default -> null;
        };
        if (operator == null) {
            return null;
        }
        if (filter.getOperator() == FilterOperator.IS_NULL || filter.getOperator() == FilterOperator.IS_NOT_NULL) {
            return new QueryParser.Condition(column, operator, SqlKeywords.AND, filter.isNegated());
        }
        return new QueryParser.Condition(column, filter.getValue(), operator, SqlKeywords.AND, filter.isNegated());
    }

    private List<QueryParser.Condition> conditionsForJoin(QueryParser.JoinInfo join, String tableName) {
        List<QueryParser.Condition> conditions = new ArrayList<>(join.onConditions);
        if (pushedJoinConditions != null) {
            List<QueryParser.Condition> pushed = pushedJoinConditions.get(tableName);
            if (pushed != null) {
                conditions.addAll(pushed);
            }
        }
        return conditions;
    }

    private List<Map<String, Object>> drainSpillRows(StreamingResultIterator spill,
            boolean[] spillActive, List<Map<String, Object>> spillFallback) {
        List<Map<String, Object>> filteredRows = new ArrayList<>();
        if (spillActive[0] && spill != null) {
            try {
                spill.finishWriting();
                while (spill.hasNext()) {
                    checkResultRowLimit(filteredRows.size(), "filter");
                    filteredRows.add(spill.next());
                }
            } catch (IOException e) {
                spillActive[0] = false;
            } finally {
                spill.close();
            }
        }
        if (!spillActive[0] && spillFallback != null) {
            return spillFallback;
        }
        return filteredRows;
    }

    private boolean matchesWhereAndActivePredicates(Map<String, Object> flattenedRow,
            Map<String, Class<?>> combinedColumnTypes, Map<String, Table> tables) {
        return (conditions.isEmpty() || evaluateConditions(flattenedRow, conditions, combinedColumnTypes, tables))
                && matchesActiveFts(flattenedRow) && matchesActiveJsonb(flattenedRow);
    }

    private void filterJoinedRows(List<Map<String, Map<String, Object>>> joinedRows,
            List<Map<String, Object>> filteredRows,
            Map<String, Class<?>> combinedColumnTypes, Map<String, Table> tables) {
        // Only join processing feeds the spill iterator (and streaming
        // joins leave joinedRows empty). A single-table query has no join
        // stage, so its rows are still sitting in joinedRows — filter them
        // here, otherwise a no-join query over a table larger than
        // max.inmemory.rows drains an empty spill and returns nothing.
        for (Map<String, Map<String, Object>> joinedRow : joinedRows) {
            Map<String, Object> flattenedRow = flattenJoinedRow(joinedRow);
            attachSqlMarkers(flattenedRow, false, currentDatabase);
            attachFunctionComputedValues(flattenedRow);
            if (matchesWhereAndActivePredicates(flattenedRow, combinedColumnTypes, tables)) {
                checkResultRowLimit(filteredRows.size(), "filter");
                attachFtsComputedValues(flattenedRow);
                attachJsonbComputedValues(flattenedRow);
                filteredRows.add(flattenedRow);
            }
        }
    }

    // Prompt 29: applies the WHERE filter (streaming drain or flatten +
    // evaluate per joined row) and returns the filtered rows.
    private List<Map<String, Object>> applyWhereFilter(
            List<Map<String, Map<String, Object>>> joinedRows,
            boolean useStreaming,
            StreamingResultIterator spill,
            boolean[] spillActive,
            List<Map<String, Object>> spillFallback,
            Map<String, Class<?>> combinedColumnTypes,
            Map<String, Table> tables) {
        List<Map<String, Object>> filteredRows = useStreaming
                ? drainSpillRows(spill, spillActive, spillFallback) : new ArrayList<>();
        filterJoinedRows(joinedRows, filteredRows, combinedColumnTypes, tables);
        return filteredRows;
    }

    // Prompt 29: groups the filtered rows (with per-group aggregates and
    // HAVING) and returns the final grouped rows.
    private List<Map<String, Object>> applyGroupBy(List<Map<String, Object>> filteredRows,
            Database database, Map<String, Class<?>> combinedColumnTypes) {
        if (groupBy.isEmpty()) {
            return filteredRows;
        }

        Map<List<Object>, List<Map<String, Object>>> groupedRows = groupRowsByColumns(filteredRows, database);
        initializeGroupAggregateKeys();

        List<Map<String, Object>> finalRows = new ArrayList<>();
        groupedRows.entrySet().stream()
                .map(entry -> buildGroupResultRow(entry.getKey(), entry.getValue(), combinedColumnTypes))
                .filter(resultRow -> havingConditions.isEmpty() || evaluateHavingConditions(resultRow, havingConditions))
                .forEach(resultRow -> {
                    checkResultRowLimit(finalRows.size(), "group by");
                    finalRows.add(resultRow);
                });

        LOGGER.debug("Applied GROUP BY with {} columns, produced {} groups",
                groupBy.size(), finalRows.size());
        return finalRows;
    }

private Map<List<Object>, List<Map<String, Object>>> groupRowsByColumns(List<Map<String, Object>> filteredRows,
                                                                             Database database) {
        return filteredRows.stream()
                .collect(Collectors.groupingBy(row -> groupBy.stream()
                        .map(col -> groupBySubQueries.containsKey(col)
                                ? groupBySubQueryCache.computeIfAbsent(
                                    substituteOuterReferences(groupBySubQueries.get(col), row),
                                    key -> evaluateGroupBySubQuery(key, Collections.emptyMap(), database))
                                : row.get(normalizeColumnName(col, mainTableName)))
                        .collect(Collectors.toList())));
    }

    private void initializeGroupAggregateKeys() {
        groupAggregateKeys.clear();
        for (QueryParser.AggregateFunction agg : aggregates) {
            String resultKey = agg.alias != null ? agg.alias : agg.toString();
            groupAggregateKeys.add(resultKey);
        }
    }

    private Map<String, Object> buildGroupResultRow(List<Object> groupKey, List<Map<String, Object>> group,
                                                    Map<String, Class<?>> combinedColumnTypes) {
        Map<String, Object> resultRow = new LinkedHashMap<>();

        populateGroupByColumns(groupKey, resultRow);
        computeGroupAggregates(group, resultRow, combinedColumnTypes);
        populateNonAggregateColumns(group, resultRow);

        return resultRow;
    }

    private void populateGroupByColumns(List<Object> groupKey, Map<String, Object> resultRow) {
        for (int i = 0; i < groupBy.size(); i++) {
            String column = groupBy.get(i);
            String normalizedColumn = normalizeColumnName(column, mainTableName);
            resultRow.put(normalizedColumn, groupKey.get(i));
        }
    }

    private void computeGroupAggregates(List<Map<String, Object>> group, Map<String, Object> resultRow,
                                        Map<String, Class<?>> combinedColumnTypes) {
        for (QueryParser.AggregateFunction agg : aggregates) {
            String resultKey = agg.alias != null ? agg.alias : agg.toString();
            resultRow.put(resultKey, computeAggregate(agg, group, combinedColumnTypes));
        }
        for (QueryParser.HavingCondition havingCondition : havingConditions) {
            addMissingHavingAggregates(havingCondition, resultRow, group, combinedColumnTypes);
        }
    }

    private void populateNonAggregateColumns(List<Map<String, Object>> group, Map<String, Object> resultRow) {
        for (String column : columns) {
            String normalizedColumn = normalizeColumnName(column, mainTableName);
            if (!resultRow.containsKey(normalizedColumn)) {
                Object value = group.get(0).get(normalizedColumn);
                resultRow.put(normalizedColumn, value);
            }
        }
    }

    // Prompt 29: sorts the final rows by the ORDER BY clauses.
    private void applyOrderBy(List<Map<String, Object>> finalRows, boolean useStreaming) {
        if (!orderBy.isEmpty()) {
            finalRows.sort((row1, row2) -> compareRows(row1, row2, orderBy));
            LOGGER.debug("Applied ORDER BY with {} clauses (streaming={})",
                    orderBy.size(), useStreaming && finalRows.size() > maxInMemoryRows);
        }
    }

    private Comparator<Map<String, Object>> windowRowComparator(List<String> orderColumns,
            List<Boolean> ascending) {
        return (left, right) -> {
            for (int i = 0; i < orderColumns.size(); i++) {
                int comparison = compareValues(left.get(orderColumns.get(i)), right.get(orderColumns.get(i)));
                if (comparison != 0) {
                    return ascending.get(i) ? comparison : -comparison;
                }
            }
            return 0;
        };
    }

    private WindowSpec buildWindowSpec(QueryParser.WindowFunctionCall call) {
        List<String> partitionColumns = new ArrayList<>(call.partitionColumns.size());
        for (String column : call.partitionColumns) {
            partitionColumns.add(normalizeColumnName(column, mainTableName));
        }
        List<String> orderColumns = new ArrayList<>(call.orderBy.size());
        List<Boolean> ascending = new ArrayList<>(call.orderBy.size());
        for (QueryParser.OrderByInfo info : call.orderBy) {
            orderColumns.add(normalizeColumnName(info.column, mainTableName));
            ascending.add(info.ascending);
        }
        Comparator<Map<String, Object>> comparator = windowRowComparator(orderColumns, ascending);
        String valueColumn = call.valueColumn == null ? null : normalizeColumnName(call.valueColumn, mainTableName);
        windowResultKeys.add(call.outputKey());
        return new WindowSpec(call.functionName, call.argument, valueColumn, call.offset,
                call.defaultValue, partitionColumns, orderColumns, ascending, comparator, call.frame,
                call.alias, call.canonicalKey);
    }

    private void applyWindowFunctions(List<Map<String, Object>> finalRows) {
        if (windowFunctions.isEmpty() || finalRows.isEmpty()) {
            return;
        }
        List<WindowSpec> specs = new ArrayList<>(windowFunctions.size());
        for (QueryParser.WindowFunctionCall call : windowFunctions) {
            specs.add(buildWindowSpec(call));
        }
        new WindowFunctionEvaluator(specs).apply(finalRows);
    }

    private Map<String, Object> buildSingleAggregateRow(List<Map<String, Object>> finalRows,
            Map<String, Class<?>> combinedColumnTypes, boolean aggregateComputed) {
        if (aggregateComputed) {
            return finalRows.isEmpty() ? new LinkedHashMap<>() : finalRows.get(0);
        }
        Map<String, Object> resultRow = new LinkedHashMap<>();
        for (QueryParser.AggregateFunction agg : aggregates) {
            String resultKey = agg.alias != null ? agg.alias : agg.toString();
            resultRow.put(resultKey, computeAggregate(agg, finalRows, combinedColumnTypes));
        }
        return resultRow;
    }

    private void addSingleAggregateResult(List<Map<String, Object>> result, Map<String, Object> resultRow) {
        int rowsSkipped = (offset != null) ? offset : 0;
        int maxRows = (limit != null) ? limit : Integer.MAX_VALUE;
        if (rowsSkipped == 0 && maxRows > 0) {
            checkResultRowLimit(result.size(), ErrorMessages.STAGE_RESULT);
            result.add(resultRow);
        }
    }

    private List<Map<String, Object>> selectOffsetLimitRows(List<Map<String, Object>> finalRows) {
        int rowsSkipped = (offset != null) ? offset : 0;
        int maxRows = (limit != null) ? limit : Integer.MAX_VALUE;
        return IntStream.range(0, finalRows.size())
                .skip(rowsSkipped)
                .limit(maxRows)
                .mapToObj(finalRows::get)
                .collect(Collectors.toList());
    }

    private Map<String, Object> projectComputedKeys(Map<String, Object> row, Map<String, Object> filteredRow) {
        for (String aggregateKey : groupAggregateKeys) {
            if (row.containsKey(aggregateKey)) {
                filteredRow.put(aggregateKey, row.get(aggregateKey));
            }
        }
        for (String windowKey : windowResultKeys) {
            if (row.containsKey(windowKey)) {
                filteredRow.put(windowKey, row.get(windowKey));
            }
        }
        return filteredRow;
    }

    private void projectSelectedRows(List<Map<String, Object>> selectedRows, List<Map<String, Object>> result) {
        boolean hasComputedKeys = !groupAggregateKeys.isEmpty() || !windowResultKeys.isEmpty();
        for (Map<String, Object> row : selectedRows) {
            Map<String, Object> filteredRow = hasComputedKeys
                    ? projectComputedKeys(row, filterColumns(row, columns)) : filterColumns(row, columns);
            checkResultRowLimit(result.size(), ErrorMessages.STAGE_RESULT);
            result.add(filteredRow);
        }
    }

    // Prompt 29: applies LIMIT/OFFSET (and the single-row aggregates-without-
    // GROUP BY case), projects the selected columns and returns the result.
    private List<Map<String, Object>> applyLimitOffset(List<Map<String, Object>> finalRows,
            Map<String, Class<?>> combinedColumnTypes, boolean aggregateComputed) {
        List<Map<String, Object>> result = new ArrayList<>();
        if (offset != null && limit == null) {
            LOGGER.warn("OFFSET without LIMIT may be inefficient");
        }

        if (!aggregates.isEmpty() && groupBy.isEmpty()) {
            // Aggregates without GROUP BY produce a single row. The aggregate
            // must be computed over ALL (filtered and sorted) rows; LIMIT/OFFSET
            // then applies to that single result row, so
            // SELECT COUNT(*) FROM t LIMIT 1 returns the full count and
            // SELECT COUNT(*) FROM t LIMIT 0 returns an empty result.
            Map<String, Object> resultRow = buildSingleAggregateRow(finalRows, combinedColumnTypes, aggregateComputed);
            addSingleAggregateResult(result, resultRow);
        } else {
            projectSelectedRows(selectOffsetLimitRows(finalRows), result);
        }
        return result;
    }

    private boolean shouldUseStreaming(Table table) {
        if (!windowFunctions.isEmpty() || !ftsPredicates.isEmpty() || !snippetFunctions.isEmpty()
                || !jsonbPredicates.isEmpty() || !jsonbProjections.isEmpty() || !functionCalls.isEmpty()
                || !sqlMarkers.isEmpty()) {
            return false;
        }
        if (joins.stream().anyMatch(join -> isOuterJoin(join.joinType)
                || QueryParser.isCorrelatedSubqueryJoin(join.joinType))) {
            return false;
        }
        // Prompt 2: Enable streaming when result size exceeds max.inmemory.rows
        // or when ORDER BY would require sorting large datasets in memory
        long estimatedRows = estimateResultSize(table);
        if (estimatedRows > maxInMemoryRows) {
            return true;
        }
        // For ORDER BY, use streaming when the dataset is large enough that
        // external sorting would be beneficial
        if (!orderBy.isEmpty() && estimatedRows > 1000) {
            return true;
        }
        return false;
    }

    private long estimateResultSize(Table table) {
        // Estimate result size based on main table and join conditions
        if (table != null) {
            return table.getLiveRowCount();
        }
        return 0;
    }

    private void spillFilteredRow(StreamingResultIterator spill, boolean[] spillActive,
                                  List<Map<String, Object>> fallback,
                                  Map<String, Object> flattenedRow,
                                  List<QueryParser.Condition> whereConditions,
                                   Map<String, Class<?>> combinedColumnTypes, Map<String, Table> tables) {
        attachFunctionComputedValues(flattenedRow);
        if (!whereConditions.isEmpty() && !evaluateConditions(flattenedRow, whereConditions, combinedColumnTypes, tables)) {
            return;
        }
        if (spillActive[0] && spill != null) {
            try {
                spill.add(flattenedRow);
                return;
            } catch (IOException e) {
                spillActive[0] = false;
                try {
                    spill.finishWriting();
                    while (spill.hasNext()) {
                        checkResultRowLimit(fallback.size(), "join spill fallback");
                        fallback.add(spill.next());
                    }
                } catch (IOException ignored) {
                    // Best-effort drain; row is added directly below on failure
                    LOGGER.debug("Best-effort spill drain failed: " + ignored.getMessage());
                } finally {
                    spill.close();
                }
            }
        }
        checkResultRowLimit(fallback.size(), "join spill fallback");
        fallback.add(flattenedRow);
    }

    /**
     * Runs a classic in-memory hash join: build a hash table over
     * {@code buildRows} keyed by the join column, then probe it with the rows
     * of {@code probeTable}. Records the hash table size and the build/probe
     * times as metrics.
     */
    private boolean shouldFallbackForOrConditions(List<Map<String, Object>> buildRows,
            Table buildTable, JoinContext ctx) {
        if (!hasOrInOnConditions(ctx.join)) {
            return false;
        }
        LOGGER.warn("Using in-memory hash join with OR conditions - monitoring memory usage");
        long estimatedMemoryUsage = estimateHashTableSizeBytes(buildRows.size(), buildTable);
        if (estimatedMemoryUsage > maxHashTableSizeBytes * 0.7) { // 70% of limit for OR conditions
            LOGGER.warn("Hash table memory usage high for OR conditions: " + estimatedMemoryUsage +
                    " bytes (limit: " + maxHashTableSizeBytes + ")");
            return true;
        }
        return false;
    }

    private Map<Object, List<Map<String, Object>>> buildHashTable(
            List<Map<String, Object>> buildRows, Table buildTable, String buildColumnKey, JoinContext ctx) {
        Map<Object, List<Map<String, Object>>> hashTable = new HashMap<>();
        for (int i = 0; i < buildRows.size(); i++) {
            Map<String, Object> row = buildRows.get(i);
            Object key = row.get(buildColumnKey);
            if (key != null) {
                hashTable.computeIfAbsent(key, k -> new ArrayList<>()).add(row);
                ReentrantReadWriteLock lock = buildTable.getRowLock(i);
                lock.readLock().lock();
                ctx.acquiredLocks.add(lock);
            }
        }
        return hashTable;
    }

    private List<Map<String, Map<String, Object>>> probeInMemoryHashTable(
            List<Map<String, Object>> probeRows, String probeColumnKey,
            Map<Object, List<Map<String, Object>>> hashTable, JoinContext ctx) {
        List<Map<String, Map<String, Object>>> newJoinedRows = new ArrayList<>();
        for (Map<String, Object> probeRow : probeRows) {
            Object probeKey = probeRow.get(probeColumnKey);
            if (probeKey != null) {
                List<Map<String, Object>> matches = hashTable.get(probeKey);
                if (matches != null) {
                    for (Map<String, Object> buildRow : matches) {
                        emitHashJoinMatch(probeRow, buildRow, newJoinedRows, ctx);
                    }
                }
            }
        }
        return newJoinedRows;
    }

    private List<Map<String, Map<String, Object>>> runInMemoryHashJoin(
            List<Map<String, Object>> buildRows, Table buildTable, Table probeTable,
            String buildColumnKey, String probeColumnKey, JoinContext ctx) {

        // Additional memory safety check for OR conditions
        if (shouldFallbackForOrConditions(buildRows, buildTable, ctx)) {
            // Fall back to nested loop join
            return runBlockNestedLoopJoin(null, probeTable, ctx);
        }

        long buildStart = System.nanoTime();
        Map<Object, List<Map<String, Object>>> hashTable = buildHashTable(buildRows, buildTable, buildColumnKey, ctx);
        long buildTimeMs = (System.nanoTime() - buildStart) / 1_000_000;

        long probeStart = System.nanoTime();
        List<Map<String, Object>> probeRows = getIndexedRowsForJoin(probeTable, conditionsForJoin(ctx.join, ctx.probeTableName), ctx.probeTableName, ctx.combinedColumnTypes);
        if (probeRows == null) {
            probeRows = probeTable.getLiveRows();
        }
        List<Map<String, Map<String, Object>>> newJoinedRows =
                probeInMemoryHashTable(probeRows, probeColumnKey, hashTable, ctx);
        long probeTimeMs = (System.nanoTime() - probeStart) / 1_000_000;

        lastHashJoinTableSize = hashTable.size();
        lastHashJoinBuildTimeMs = buildTimeMs;
        lastHashJoinProbeTimeMs = probeTimeMs;
        lastJoinUsedPartitioning = false;
        LOGGER.debug("Hash join metrics: hashTableSize={}, buildTime={} ms, probeTime={} ms",
                hashTable.size(), buildTimeMs, probeTimeMs);
        return newJoinedRows;
    }

    /**
     * Runs a partitioned (grace) hash join for build sides whose estimated hash
     * table exceeds {@code max.hash.table.size.mb}. The build and probe rows
     * are split by join-key hash into {@code partitionCount} partitions that
     * are spilled to temporary files, then joined one partition at a time, so
     * peak memory is bounded by a single partition instead of the whole table.
     *
     * @throws IOException if the temporary partition files cannot be written
     */
    private void spillBuildPartitions(List<Map<String, Object>> buildRows, Table buildTable,
            String buildColumnKey, int partitionCount, File tempDir, JoinContext ctx) throws IOException {
        DataOutputStream[] writers = new DataOutputStream[partitionCount];
        IntStream.range(0, buildRows.size())
                .filter(i -> buildRows.get(i).get(buildColumnKey) != null)
                .forEach(i -> {
                    Map<String, Object> row = buildRows.get(i);
                    Object key = row.get(buildColumnKey);
                    int p = (key.hashCode() & 0x7fffffff) % partitionCount;
                    if (writers[p] == null) {
                        try {
                            writers[p] = new DataOutputStream(new BufferedOutputStream(
                                    new FileOutputStream(new File(tempDir, "build-" + p + ErrorMessages.BIN_EXTENSION)), 1 << 20));
                        } catch (IOException e) {
                            throw new RuntimeException(e);
                        }
                    }
                    try {
                        writeBinaryRow(writers[p], row);
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                    ReentrantReadWriteLock lock = buildTable.getRowLock(i);
                    lock.readLock().lock();
                    ctx.acquiredLocks.add(lock);
                });
        closePartitionWriters(writers);
    }

    private void spillProbePartitions(List<Map<String, Object>> probeRows,
            String probeColumnKey, int partitionCount, File tempDir) throws IOException {
        DataOutputStream[] writers = new DataOutputStream[partitionCount];
        probeRows.stream()
                .filter(row -> row.get(probeColumnKey) != null)
                .forEach(row -> {
                    Object key = row.get(probeColumnKey);
                    int p = (key.hashCode() & 0x7fffffff) % partitionCount;
                    if (writers[p] == null) {
                        try {
                            writers[p] = new DataOutputStream(new BufferedOutputStream(
                                    new FileOutputStream(new File(tempDir, "probe-" + p + ErrorMessages.BIN_EXTENSION)), 1 << 20));
                        } catch (IOException e) {
                            throw new RuntimeException(e);
                        }
                    }
                    try {
                        writeBinaryRow(writers[p], row);
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                });
        closePartitionWriters(writers);
    }

    private static void closePartitionWriters(DataOutputStream[] writers) throws IOException {
        for (DataOutputStream writer : writers) {
            if (writer != null) {
                writer.flush();
                writer.close();
            }
        }
    }

    private Map<Object, List<Map<String, Object>>> loadBuildPartition(
            File buildFile, String buildColumnKey) throws IOException {
        Map<Object, List<Map<String, Object>>> partitionHash = new HashMap<>();
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(new FileInputStream(buildFile), 1 << 20))) {
            Map<String, Object> row;
            while ((row = readBinaryRow(in)) != null) {
                Object key = row.get(buildColumnKey);
                if (key != null) {
                    partitionHash.computeIfAbsent(key, k -> new ArrayList<>()).add(row);
                }
            }
        }
        return partitionHash;
    }

    private void probePartition(File probeFile, String probeColumnKey,
            Map<Object, List<Map<String, Object>>> partitionHash,
            List<Map<String, Map<String, Object>>> newJoinedRows, JoinContext ctx) throws IOException {
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(new FileInputStream(probeFile), 1 << 20))) {
            Map<String, Object> probeRow;
            while ((probeRow = readBinaryRow(in)) != null) {
                Object probeKey = probeRow.get(probeColumnKey);
                if (probeKey != null) {
                    List<Map<String, Object>> matches = partitionHash.get(probeKey);
                    if (matches != null) {
                        for (Map<String, Object> buildRow : matches) {
                            emitHashJoinMatch(probeRow, buildRow, newJoinedRows, ctx);
                        }
                    }
                }
            }
        }
    }

    private long joinPartitions(int partitionCount, File tempDir, String buildColumnKey,
            String probeColumnKey, List<Map<String, Map<String, Object>>> newJoinedRows, JoinContext ctx) throws IOException {
        long totalHashEntries = 0;
        for (int p = 0; p < partitionCount; p++) {
            File buildFile = new File(tempDir, "build-" + p + ErrorMessages.BIN_EXTENSION);
            File probeFile = new File(tempDir, "probe-" + p + ErrorMessages.BIN_EXTENSION);
            if (!buildFile.exists() || !probeFile.exists()) {
                continue;
            }

            Map<Object, List<Map<String, Object>>> partitionHash = loadBuildPartition(buildFile, buildColumnKey);
            totalHashEntries += partitionHash.size();
            probePartition(probeFile, probeColumnKey, partitionHash, newJoinedRows, ctx);
        }
        return totalHashEntries;
    }

    private static void cleanupPartitionFiles(File tempDir) {
        File[] tempFiles = tempDir.listFiles();
        if (tempFiles != null) {
            for (File tempFile : tempFiles) {
                try {
                    Files.deleteIfExists(tempFile.toPath());
                } catch (IOException ignored) {
                    LOGGER.debug("Temp spill file cleanup failed: " + ignored.getMessage());
                }
            }
        }
        try {
            Files.deleteIfExists(tempDir.toPath());
        } catch (IOException ignored) {
            LOGGER.debug("Temp spill dir cleanup failed: " + ignored.getMessage());
        }
    }

    private List<Map<String, Map<String, Object>>> runPartitionedHashJoin(
            List<Map<String, Object>> buildRows, Table buildTable, Table probeTable,
            String buildColumnKey, String probeColumnKey, JoinContext ctx) throws IOException {

        int partitionCount = choosePartitionCount(buildRows.size());
        File tempDir = Files.createTempDirectory("diesel-hj-" + System.nanoTime() + "-").toFile();

        long buildStart = System.nanoTime();
        spillBuildPartitions(buildRows, buildTable, buildColumnKey, partitionCount, tempDir, ctx);

        List<Map<String, Object>> probeRows = getIndexedRowsForJoin(probeTable, conditionsForJoin(ctx.join, ctx.probeTableName), ctx.probeTableName, ctx.combinedColumnTypes);
        if (probeRows == null) {
            probeRows = probeTable.getLiveRows();
        }
        spillProbePartitions(probeRows, probeColumnKey, partitionCount, tempDir);
        long buildTimeMs = (System.nanoTime() - buildStart) / 1_000_000;

        long probeStart = System.nanoTime();
        List<Map<String, Map<String, Object>>> newJoinedRows = new ArrayList<>();
        long totalHashEntries = joinPartitions(partitionCount, tempDir, buildColumnKey, probeColumnKey, newJoinedRows, ctx);
        long probeTimeMs = (System.nanoTime() - probeStart) / 1_000_000;

        cleanupPartitionFiles(tempDir);

        lastHashJoinTableSize = totalHashEntries;
        lastHashJoinBuildTimeMs = buildTimeMs;
        lastHashJoinProbeTimeMs = probeTimeMs;
        lastJoinUsedPartitioning = true;
        LOGGER.info("Partitioned hash join metrics: partitions={}, hashTableSize={}, buildTime={} ms, probeTime={} ms",
                partitionCount, totalHashEntries, buildTimeMs, probeTimeMs);
        return newJoinedRows;
    }

    /**
     * Emits one matching (probe, build) pair the same way for both the
     * in-memory and the partitioned hash join: either flattened straight into
     * the streaming spill, or wrapped as a joined row.
     */
    private void emitHashJoinMatch(Map<String, Object> probeRow, Map<String, Object> buildRow,
                               List<Map<String, Map<String, Object>>> newJoinedRows, JoinContext ctx) {
        if (ctx.onlyEquality) {
            if (ctx.lastStream) {
                Map<String, Object> flatRow = HashMap.newHashMap(probeRow.size() + buildRow.size());
                flattenInto(flatRow, probeRow, ctx.probeTableName);
                flattenInto(flatRow, buildRow, ctx.buildTableName);
                spillFilteredRow(ctx.spill, ctx.spillActive, ctx.spillFallback, flatRow,
                        ctx.whereConditions, ctx.combinedColumnTypes, ctx.tables);
            } else {
                Map<String, Map<String, Object>> newRow = HashMap.newHashMap(2);
                newRow.put(ctx.probeTableName, probeRow);
                newRow.put(ctx.buildTableName, buildRow);
                checkResultRowLimit(newJoinedRows.size(), ErrorMessages.STAGE_JOIN);
                newJoinedRows.add(newRow);
            }
        } else {
            Map<String, Object> flattenedRow = flattenJoinedPair(probeRow, ctx.probeTableName, buildRow, ctx.buildTableName);
            if (evaluateConditions(flattenedRow, ctx.join.onConditions, ctx.combinedColumnTypes, ctx.tables)) {
                if (ctx.lastStream) {
                    spillFilteredRow(ctx.spill, ctx.spillActive, ctx.spillFallback, flattenedRow,
                            ctx.whereConditions, ctx.combinedColumnTypes, ctx.tables);
                } else {
                    Map<String, Map<String, Object>> newRow = HashMap.newHashMap(2);
                    newRow.put(ctx.probeTableName, probeRow);
                    newRow.put(ctx.buildTableName, buildRow);
                    checkResultRowLimit(newJoinedRows.size(), ErrorMessages.STAGE_JOIN);
                    newJoinedRows.add(newRow);
                }
            }
        }
    }

    /**
     * Runs the nested-loop join (also used as the block nested loop fallback
     * when a hash join would exceed the in-memory row budget). Iterates every
     * (outer x inner) pair and applies CROSS / key-equality / ON-condition
     * matching, streaming flattened results when the last join is streaming.
     */
    private record JoinKeyMapping(boolean equalsJoin, String leftJoinKey, String rightJoinKey,
            List<String> rightSrcKeys, List<String> rightTargetKeys) {}

    private JoinKeyMapping resolveJoinKeyMapping(List<Map<String, Object>> joinRows, JoinContext ctx) {
        String rightPrefix = ctx.join.tableName + ".";
        List<String> rightSrcKeys;
        List<String> rightTargetKeys;
        if (!joinRows.isEmpty()) {
            rightSrcKeys = new ArrayList<>(joinRows.get(0).keySet());
            rightTargetKeys = new ArrayList<>(rightSrcKeys.size());
            for (String sk : rightSrcKeys) {
                rightTargetKeys.add(rightPrefix + sk);
            }
        } else {
            rightSrcKeys = Collections.emptyList();
            rightTargetKeys = Collections.emptyList();
        }

        boolean equalsJoin = ctx.join.onConditions.isEmpty() && ctx.join.leftColumn != null && ctx.join.rightColumn != null;
        String leftJoinKey = equalsJoin ? normalizeColumnKey(ctx.join.leftColumn, ctx.join.originalTable) : null;
        String rightJoinKey = equalsJoin ? normalizeColumnKey(ctx.join.rightColumn, ctx.join.tableName) : null;

        return new JoinKeyMapping(equalsJoin, leftJoinKey, rightJoinKey, rightSrcKeys, rightTargetKeys);
    }

    private void processStreamingNestedLoop(Map<String, Map<String, Object>> currentJoin,
            Map<String, Object> evalRow, List<Map<String, Object>> joinRows,
            JoinKeyMapping keyMapping, JoinContext ctx) {
        Map<String, Object> leftRow = keyMapping.equalsJoin() ? currentJoin.get(ctx.join.originalTable) : null;
        Object leftValue = keyMapping.equalsJoin() ? leftRow.get(keyMapping.leftJoinKey()) : null;
        for (int j = 0; j < joinRows.size(); j++) {
            Map<String, Object> rightRow = joinRows.get(j);
            Map<String, Object> flatRow = HashMap.newHashMap(evalRow.size() + keyMapping.rightSrcKeys().size() + 1);
            flatRow.putAll(evalRow);
            for (int k = 0; k < keyMapping.rightSrcKeys().size(); k++) {
                flatRow.put(keyMapping.rightTargetKeys().get(k), rightRow.get(keyMapping.rightSrcKeys().get(k)));
            }
            boolean matches;
            if (ctx.join.joinType == QueryParser.JoinType.CROSS) {
                matches = true;
            } else if (keyMapping.equalsJoin()) {
                matches = valuesEqual(leftValue, rightRow.get(keyMapping.rightJoinKey()));
            } else if (!ctx.join.onConditions.isEmpty()) {
                matches = evaluateConditions(flatRow, ctx.join.onConditions, ctx.combinedColumnTypes, ctx.tables);
            } else {
                throw new IllegalStateException("No valid ON condition specified for non-CROSS JOIN");
            }
            if (matches) {
                spillFilteredRow(ctx.spill, ctx.spillActive, ctx.spillFallback, flatRow,
                        ctx.whereConditions, ctx.combinedColumnTypes, ctx.tables);
            }
        }
    }

    private void processNonStreamingNestedLoop(Map<String, Map<String, Object>> currentJoin,
            Map<String, Object> evalRow, List<Map<String, Object>> joinRows,
            JoinKeyMapping keyMapping, List<Map<String, Map<String, Object>>> newJoinedRows, JoinContext ctx) {
        for (int j = 0; j < joinRows.size(); j++) {
            Map<String, Object> rightRow = joinRows.get(j);
            Map<String, Map<String, Object>> newRow = new HashMap<>(currentJoin);
            newRow.put(ctx.join.tableName, rightRow);

            if (ctx.join.joinType == QueryParser.JoinType.CROSS) {
                checkResultRowLimit(newJoinedRows.size(), ErrorMessages.STAGE_JOIN);
                newJoinedRows.add(newRow);
            } else if (keyMapping.equalsJoin()) {
                Map<String, Object> leftRow = currentJoin.get(ctx.join.originalTable);
                if (valuesEqual(leftRow.get(keyMapping.leftJoinKey()), rightRow.get(keyMapping.rightJoinKey()))) {
                    checkResultRowLimit(newJoinedRows.size(), ErrorMessages.STAGE_JOIN);
                    newJoinedRows.add(newRow);
                }
            } else if (!ctx.join.onConditions.isEmpty()) {
                for (int k = 0; k < keyMapping.rightSrcKeys().size(); k++) {
                    evalRow.put(keyMapping.rightTargetKeys().get(k), rightRow.get(keyMapping.rightSrcKeys().get(k)));
                }
                if (evaluateConditions(evalRow, ctx.join.onConditions, ctx.combinedColumnTypes, ctx.tables)) {
                    checkResultRowLimit(newJoinedRows.size(), ErrorMessages.STAGE_JOIN);
                    newJoinedRows.add(newRow);
                    LOGGER.debug("JOIN ON condition satisfied for {} with conditions: {}",
                            ctx.join.tableName, ctx.join.onConditions);
                }
            } else {
                throw new IllegalStateException("No valid ON condition specified for non-CROSS JOIN");
            }
        }
    }

    private List<Map<String, Map<String, Object>>> runBlockNestedLoopJoin(
            List<Map<String, Map<String, Object>>> joinedRows, Table joinTable, JoinContext ctx) {

        List<Map<String, Map<String, Object>>> newJoinedRows = new ArrayList<>();
        List<Map<String, Object>> joinRows = getIndexedRowsForJoin(joinTable, conditionsForJoin(ctx.join, ctx.join.tableName), ctx.join.tableName, ctx.combinedColumnTypes);
        if (joinRows == null) {
            joinRows = joinTable.getLiveRows();
        }

        JoinKeyMapping keyMapping = resolveJoinKeyMapping(joinRows, ctx);

        for (int j = 0; j < joinRows.size(); j++) {
            ReentrantReadWriteLock joinLock = joinTable.getRowLock(j);
            joinLock.readLock().lock();
            ctx.acquiredLocks.add(joinLock);
        }

        for (Map<String, Map<String, Object>> currentJoin : joinedRows) {
            Map<String, Object> evalRow = flattenJoinedRow(currentJoin);
            if (ctx.lastStream) {
                processStreamingNestedLoop(currentJoin, evalRow, joinRows, keyMapping, ctx);
            } else {
                processNonStreamingNestedLoop(currentJoin, evalRow, joinRows, keyMapping, newJoinedRows, ctx);
            }
        }
        return newJoinedRows;
    }

    /**
     * Rough estimate of the in-memory hash table size (in bytes) that would be
     * built from {@code buildRows}, based on the build table's column types
     * plus the per-entry {@link HashMap} overhead.
     */
    private static long estimateColumnBytes(Class<?> type) {
        if (type == Long.class || type == Double.class) {
            return 8;
        }
        if (type == Integer.class || type == Float.class) {
            return 4;
        }
        if (type == Boolean.class) {
            return 1;
        }
        if (type == BigDecimal.class) {
            return 16;
        }
        // String/Character/LocalDate/LocalDateTime/UUID/other objects
        return 32;
    }

    private long estimateHashTableSizeBytes(List<Map<String, Object>> buildRows, Table buildTable) {
        if (buildRows == null || buildRows.isEmpty()) {
            return 0;
        }
        long avgRowBytes = 0;
        Map<String, Class<?>> columnTypes = buildTable.getColumnTypes();
        if (columnTypes.isEmpty()) {
            avgRowBytes = 64;
        } else {
            for (Class<?> type : columnTypes.values()) {
                avgRowBytes += estimateColumnBytes(type);
            }
        }
        return buildRows.size() * (avgRowBytes + 48L);
    }

    /**
     * Chooses the number of partitions for the partitioned hash join so that
     * each partition holds at most roughly {@code max.inmemory.rows} rows,
     * bounded to [1, 256].
     */
    private int choosePartitionCount(long buildRowCount) {
        if (buildRowCount <= 0) {
            return 1;
        }
        long perPartition = Math.max(1, maxInMemoryRows);
        int byRows = (int) Math.max(1, Math.ceil((double) buildRowCount / perPartition));
        return Math.clamp(byRows, 1, 256);
    }

    private static final byte BIN_NULL = 0;
    private static final byte BIN_STRING = 1;
    private static final byte BIN_CHAR = 2;
    private static final byte BIN_INT = 3;
    private static final byte BIN_LONG = 4;
    private static final byte BIN_BOOL = 5;
    private static final byte BIN_BIGDEC = 6;
    private static final byte BIN_FLOAT = 7;
    private static final byte BIN_DOUBLE = 8;
    private static final byte BIN_DATE = 9;
    private static final byte BIN_DATETIME = 10;
    private static final byte BIN_UUID = 11;

    private static void writeBinaryRow(DataOutputStream out, Map<String, Object> row) throws IOException {
        out.writeInt(row.size());
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            out.writeUTF(entry.getKey());
            Object v = entry.getValue();
            if (v == null) {
                out.writeByte(BIN_NULL);
            } else if (v instanceof String s) {
                out.writeByte(BIN_STRING);
                writeBinaryUtf(out, s);
            } else if (v instanceof Character c) {
                out.writeByte(BIN_CHAR);
                out.writeChar(c);
            } else if (v instanceof Integer i) {
                out.writeByte(BIN_INT);
                out.writeInt(i);
            } else if (v instanceof Long l) {
                out.writeByte(BIN_LONG);
                out.writeLong(l);
            } else if (v instanceof Boolean b) {
                out.writeByte(BIN_BOOL);
                out.writeBoolean(b);
            } else if (v instanceof BigDecimal bd) {
                out.writeByte(BIN_BIGDEC);
                writeBinaryUtf(out, bd.toString());
            } else if (v instanceof Float f) {
                out.writeByte(BIN_FLOAT);
                out.writeFloat(f);
            } else if (v instanceof Double d) {
                out.writeByte(BIN_DOUBLE);
                out.writeDouble(d);
            } else if (v instanceof LocalDate ld) {
                out.writeByte(BIN_DATE);
                writeBinaryUtf(out, ld.toString());
            } else if (v instanceof LocalDateTime ldt) {
                out.writeByte(BIN_DATETIME);
                writeBinaryUtf(out, ldt.toString());
            } else if (v instanceof UUID u) {
                out.writeByte(BIN_UUID);
                writeBinaryUtf(out, u.toString());
            } else {
                out.writeByte(BIN_STRING);
                writeBinaryUtf(out, String.valueOf(v));
            }
        }
    }

    private static void writeBinaryUtf(DataOutputStream out, String s) throws IOException {
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        out.writeInt(b.length);
        out.write(b);
    }

    private static Map<String, Object> readBinaryRow(DataInputStream in) throws IOException {
        int n;
        try {
            n = in.readInt();
        } catch (EOFException eof) {
            return null;
        }
        Map<String, Object> row = HashMap.newHashMap(n);
        for (int k = 0; k < n; k++) {
            String key = in.readUTF();
            byte t = in.readByte();
            Object v;
            switch (t) {
                case BIN_NULL:
                    v = null;
                    break;
                case BIN_STRING:
                    v = readBinaryUtf(in);
                    break;
                case BIN_CHAR:
                    v = in.readChar();
                    break;
                case BIN_INT:
                    v = in.readInt();
                    break;
                case BIN_LONG:
                    v = in.readLong();
                    break;
                case BIN_BOOL:
                    v = in.readBoolean();
                    break;
                case BIN_BIGDEC:
                    v = new BigDecimal(readBinaryUtf(in));
                    break;
                case BIN_FLOAT:
                    v = in.readFloat();
                    break;
                case BIN_DOUBLE:
                    v = in.readDouble();
                    break;
                case BIN_DATE:
                    v = LocalDate.parse(readBinaryUtf(in));
                    break;
                case BIN_DATETIME:
                    v = LocalDateTime.parse(readBinaryUtf(in));
                    break;
                case BIN_UUID:
                    v = UUID.fromString(readBinaryUtf(in));
                    break;
                default:
                    v = readBinaryUtf(in);
            }
            row.put(key, v);
        }
        return row;
    }

    private static String readBinaryUtf(DataInputStream in) throws IOException {
        int len = in.readInt();
        byte[] b = new byte[len];
        in.readFully(b);
        return new String(b, StandardCharsets.UTF_8);
    }

    /**
     * One entry of the pre-resolved SELECT projection plan used by
     * {@link #filterColumns}. {@code normalized} is the row key read on the
     * fast path; when it is absent the alias fallback keys are tried.
     */
    private static final class ColumnProjection {
        final String normalized;
        final String alias;
        final List<String> fallbackKeys;

        ColumnProjection(String normalized, String alias, List<String> fallbackKeys) {
            this.normalized = normalized;
            this.alias = alias;
            this.fallbackKeys = fallbackKeys;
        }
    }

    private static final class StreamingResultIterator implements Iterator<Map<String, Object>>, AutoCloseable {
        private final long maxInMemoryRows;
        private final List<Map<String, Object>> inMemory = new ArrayList<>();
        private File spillFile;
        private DataOutputStream writer;
        private DataInputStream reader;
        private boolean spilled = false;
        private boolean writing = true;
        private int readIndex = 0;
        private Map<String, Object> peekedRow;
        private boolean peeked = false;

        StreamingResultIterator(long maxInMemoryRows) throws IOException {
            this.maxInMemoryRows = maxInMemoryRows;
        }

        void add(Map<String, Object> row) throws IOException {
            if (!writing) {
                throw new IllegalStateException("iterator is closed for writing");
            }
            if (!spilled) {
                if (inMemory.size() < maxInMemoryRows) {
                    inMemory.add(row);
                    return;
                }
                spillFile = Files.createTempFile("diesel-spill-", ".tmp").toFile();
                writer = new DataOutputStream(
                        new BufferedOutputStream(new FileOutputStream(spillFile), 1024 * 1024));
                for (Map<String, Object> r : inMemory) {
                    writeBinaryRow(writer, r);
                }
                inMemory.clear();
                spilled = true;
            }
            writeBinaryRow(writer, row);
        }

        void finishWriting() throws IOException {
            if (writer != null) {
                writer.flush();
                writer.close();
                writer = null;
            }
            if (spilled && reader == null && spillFile != null) {
                reader = new DataInputStream(
                        new BufferedInputStream(new FileInputStream(spillFile), 1024 * 1024));
            }
            writing = false;
        }

        @Override
        public boolean hasNext() {
            if (writing) {
                throw new IllegalStateException("iterator still writing");
            }
            if (!spilled) {
                return readIndex < inMemory.size();
            }
            if (!peeked) {
                try {
                    peekedRow = readBinaryRow(reader);
                } catch (IOException e) {
                    peekedRow = null;
                }
                peeked = true;
            }
            return peekedRow != null;
        }

        @Override
        public Map<String, Object> next() {
            if (writing) {
                throw new IllegalStateException("iterator still writing");
            }
            if (!spilled) {
                return inMemory.get(readIndex++);
            }
            if (!peeked) {
                hasNext();
            }
            Map<String, Object> row = peekedRow;
            peeked = false;
            peekedRow = null;
            return row;
        }

        @Override
        public void close() {
            try {
                if (writer != null) {
                    writer.close();
                }
            } catch (IOException ignored) {
                // Best-effort close; failure is non-critical
                LOGGER.debug("Best-effort writer close failed: " + ignored.getMessage());
            }
            try {
                if (reader != null) {
                    reader.close();
                }
            } catch (IOException ignored) {
                // Best-effort close; failure is non-critical
                LOGGER.debug("Best-effort reader close failed: " + ignored.getMessage());
            }
            if (spillFile != null) {
                try {
                    Files.deleteIfExists(spillFile.toPath());
                } catch (IOException ignored) {
                    // Best-effort temp file cleanup
                    LOGGER.debug("Best-effort spill file cleanup failed: " + ignored.getMessage());
                }
            }
        }
    }

    private boolean evaluateHavingConditions(Map<String, Object> row, List<QueryParser.HavingCondition> havingConditions) {
        if (havingConditions.isEmpty()) {
            return true;
        }
        boolean result = evaluateHavingCondition(row, havingConditions.get(0));
        for (int i = 1; i < havingConditions.size(); i++) {
            QueryParser.HavingCondition condition = havingConditions.get(i);
            boolean conditionResult = evaluateHavingCondition(row, condition);
            String conjunction = condition.conjunction;
            if (conjunction == null || conjunction.equals(SqlKeywords.AND)) {
                result = result && conditionResult;
            } else if (conjunction.equals(SqlKeywords.OR)) {
                result = result || conditionResult;
            }
        }
        return result;
    }

    private boolean evaluateHavingCondition(Map<String, Object> row, QueryParser.HavingCondition condition) {
        boolean conditionResult;
        if (condition.isGrouped()) {
            conditionResult = evaluateHavingConditions(row, condition.subConditions);
            conditionResult = condition.not ? !conditionResult : conditionResult;
        } else {
            String key = condition.aggregate.alias != null ? condition.aggregate.alias : condition.aggregate.toString();
            Object actualValue = row.get(key);
            if (actualValue == null) {
                conditionResult = condition.not;
            } else {
                int comparison = compareValues(actualValue, condition.value);
                conditionResult = switch (condition.operator) {
                    case EQUALS -> comparison == 0;
                    case NOT_EQUALS -> comparison != 0;
                    case LESS_THAN -> comparison < 0;
                    case GREATER_THAN -> comparison > 0;
                    case LESS_THAN_OR_EQUALS -> comparison <= 0;
                    case GREATER_THAN_OR_EQUALS -> comparison >= 0;
                    default -> throw new IllegalStateException("Unsupported operator in HAVING: " + condition.operator);
                };
                conditionResult = condition.not ? !conditionResult : conditionResult;
            }
        }
        return conditionResult;
    }

    private void addMissingHavingAggregates(QueryParser.HavingCondition condition, Map<String, Object> resultRow,
                                            List<Map<String, Object>> group, Map<String, Class<?>> combinedColumnTypes) {
        if (condition.isGrouped()) {
            for (QueryParser.HavingCondition subCondition : condition.subConditions) {
                addMissingHavingAggregates(subCondition, resultRow, group, combinedColumnTypes);
            }
            return;
        }
        String key = condition.aggregate.alias != null ? condition.aggregate.alias : condition.aggregate.toString();
        if (!resultRow.containsKey(key)) {
            resultRow.put(key, computeAggregate(condition.aggregate, group, combinedColumnTypes));
        }
    }

    private Object computeAggregate(QueryParser.AggregateFunction agg, List<Map<String, Object>> rows,
                                    Map<String, Class<?>> combinedColumnTypes) {
        return switch (agg.functionName) {
            case SqlKeywords.COUNT -> computeCount(agg, rows);
            case SqlKeywords.MIN -> computeMin(agg, rows);
            case SqlKeywords.MAX -> computeMax(agg, rows);
            case SqlKeywords.AVG -> computeAvg(agg, rows, combinedColumnTypes);
            case SqlKeywords.SUM -> computeSum(agg, rows, combinedColumnTypes);
            default -> throw new UnsupportedOperationException("Aggregate function not supported: " + agg.functionName);
        };
    }

    private long computeCount(QueryParser.AggregateFunction agg, List<Map<String, Object>> rows) {
        if (agg.column == null) {
            return AggregateFunctions.count(rows);
        }
        String columnKey = normalizeColumnName(agg.column, mainTableName);
        List<Object> values = rows.stream().map(row -> row.get(columnKey)).collect(Collectors.toList());
        if (agg.distinct) {
            return values.stream().filter(Objects::nonNull).collect(Collectors.toSet()).size();
        }
        return AggregateFunctions.count(values);
    }

    private Object computeMin(QueryParser.AggregateFunction agg, List<Map<String, Object>> rows) {
        if (agg.column == null) {
            throw new IllegalArgumentException("MIN requires a column argument");
        }
        String columnKey = normalizeColumnName(agg.column, mainTableName);
        List<Number> values = collectNumericValues(rows, columnKey);
        if (values.isEmpty()) {
            return null;
        }
        if (values.get(0) instanceof Integer) {
            return AggregateFunctions.minInt(values);
        }
        return rows.stream().map(row -> row.get(columnKey)).filter(Objects::nonNull)
                .min(this::compareValues).orElse(null);
    }

    private Object computeMax(QueryParser.AggregateFunction agg, List<Map<String, Object>> rows) {
        if (agg.column == null) {
            throw new IllegalArgumentException("MAX requires a column argument");
        }
        String columnKey = normalizeColumnName(agg.column, mainTableName);
        List<Number> values = collectNumericValues(rows, columnKey);
        if (values.isEmpty()) {
            return null;
        }
        if (values.get(0) instanceof Integer) {
            return AggregateFunctions.maxInt(values);
        }
        return rows.stream().map(row -> row.get(columnKey)).filter(Objects::nonNull)
                .max(this::compareValues).orElse(null);
    }

    private Object computeAvg(QueryParser.AggregateFunction agg, List<Map<String, Object>> rows,
                              Map<String, Class<?>> combinedColumnTypes) {
        if (agg.column == null) {
            throw new IllegalArgumentException("AVG requires a column argument");
        }
        String columnKey = normalizeColumnName(agg.column, mainTableName);
        List<Number> values = collectNumericValues(rows, columnKey);
        if (values.isEmpty()) {
            return null;
        }
        Double avg = AggregateFunctions.average(values);
        if (avg != null) {
            BigDecimal result = BigDecimal.valueOf(avg);
            Class<?> columnType = combinedColumnTypes.get(columnKey);
            if (isIntegralColumnType(columnType)) {
                return result.setScale(AVG_SCALE, RoundingMode.HALF_UP);
            }
            return coerceNumericResult(result, columnType);
        }
        return null;
    }

    private static boolean isIntegralColumnType(Class<?> columnType) {
        return columnType == Integer.class || columnType == Long.class
                || columnType == Short.class || columnType == Byte.class;
    }

    private Object computeSum(QueryParser.AggregateFunction agg, List<Map<String, Object>> rows,
                              Map<String, Class<?>> combinedColumnTypes) {
        if (agg.column == null) {
            throw new IllegalArgumentException("SUM requires a column argument");
        }
        String columnKey = normalizeColumnName(agg.column, mainTableName);
        List<Number> values = collectNumericValues(rows, columnKey);
        if (values.isEmpty()) {
            return null;
        }
        Object firstValue = values.get(0);
        if (firstValue instanceof Integer) {
            return coerceNumericResult(BigDecimal.valueOf(AggregateFunctions.sumInt(values)), combinedColumnTypes.get(columnKey));
        } else if (firstValue instanceof Long) {
            return coerceNumericResult(BigDecimal.valueOf(AggregateFunctions.sumLong(values)), combinedColumnTypes.get(columnKey));
        } else if (firstValue instanceof Float) {
            return coerceNumericResult(BigDecimal.valueOf(AggregateFunctions.sumFloat(values)), combinedColumnTypes.get(columnKey));
        } else if (firstValue instanceof Double) {
            return coerceNumericResult(BigDecimal.valueOf(AggregateFunctions.sumDouble(values)), combinedColumnTypes.get(columnKey));
        }
        BigDecimal sum = BigDecimal.ZERO;
        for (Number value : values) {
            sum = sum.add(new BigDecimal(value.toString()));
        }
        return coerceNumericResult(sum, combinedColumnTypes.get(columnKey));
    }

    private List<Number> collectNumericValues(List<Map<String, Object>> rows, String columnKey) {
        return rows.stream().map(row -> row.get(columnKey))
                .filter(Objects::nonNull)
                .filter(Number.class::isInstance)
                .map(Number.class::cast)
                .collect(Collectors.toList());
    }

     private int compareRows(Map<String, Object> row1, Map<String, Object> row2, List<QueryParser.OrderByInfo> orderBy) {
         return IntStream.range(0, orderBy.size())
                 .filter(i -> {
                     Object value1 = row1.get(orderByKeys.get(i));
                     Object value2 = row2.get(orderByKeys.get(i));
                     return !(value1 == null && value2 == null);
                 })
                 .map(i -> {
                     QueryParser.OrderByInfo order = orderBy.get(i);
                     Object value1 = row1.get(orderByKeys.get(i));
                     Object value2 = row2.get(orderByKeys.get(i));
                     if (value1 == null) return order.ascending ? -1 : 1;
                     if (value2 == null) return order.ascending ? 1 : -1;
                     int c = compareValues(value1, value2);
                     return applySortDirection(c, order.ascending);
                 })
                 .filter(c -> c != 0)
                 .findFirst()
                 .orElse(0);
     }

    /**
     * Resolves the flattened row key each ORDER BY clause reads, so the hot
     * comparator never re-does alias/select-column resolution per comparison.
     * Must be called after all table aliases have been registered.
     *
     * @return the resolved row keys, aligned with {@code orderBy}
     */
    private List<String> resolveOrderByKeys() {
        List<String> keys = new ArrayList<>(orderBy.size());
        for (QueryParser.OrderByInfo order : orderBy) {
            String column = order.column;
            String synthetic = syntheticKey(column);
            if (synthetic != null) {
                keys.add(synthetic);
                continue;
            }
            String normalizedColumn = resolveColumnFromSelect(column);
            if (normalizedColumn == null) {
                normalizedColumn = resolveColumnFromAlias(column);
            }
            if (normalizedColumn == null) {
                normalizedColumn = normalizeColumnName(column, mainTableName);
            }
            keys.add(normalizedColumn);
        }
        return keys;
    }

    private String resolveColumnFromSelect(String column) {
        String unqualifiedColumn = column.contains(".") ? column.split("\\.")[1].trim() : column;
        for (String selectColumn : columns) {
            String[] parts = selectColumn.trim().split("\\s+AS\\s+|\\s+", 2);
            String selectBase = parts[0].trim();
            String selectAlias = parts.length > 1 ? parts[1].trim() : null;
            String baseUnqualified = selectBase.contains(".") ? selectBase.split("\\.")[1].trim() : selectBase;
            if (unqualifiedColumn.equalsIgnoreCase(selectAlias == null ? baseUnqualified : selectAlias)) {
                return resolveSelectKey(selectBase);
            }
        }
        return null;
    }

    private static String syntheticKey(String raw) {
        if (raw == null) {
            return null;
        }
        String unqualified = raw.contains(".") ? raw.substring(raw.lastIndexOf('.') + 1).trim() : raw.trim();
        return unqualified.startsWith("__FTS_") || unqualified.startsWith(JSONB_PREFIX)
                || unqualified.startsWith(FUNCTION_PREFIX) ? unqualified : null;
    }

    private String resolveSelectKey(String selectBase) {
        String synthetic = syntheticKey(selectBase);
        if (synthetic != null) {
            return synthetic;
        }
        if (!selectBase.contains(".") && selectBase.trim().equalsIgnoreCase("relevance")) {
            return FTS_RELEVANCE_KEY;
        }
        return normalizeColumnName(selectBase, mainTableName);
    }

    private String resolveColumnFromAlias(String column) {
        String unqualifiedColumn = column.contains(".") ? column.split("\\.")[1].trim() : column;
        for (Map.Entry<String, String> aliasEntry : tableAliases.entrySet()) {
            if (column.equalsIgnoreCase(aliasEntry.getKey() + "." + unqualifiedColumn)) {
                return aliasEntry.getValue() + "." + unqualifiedColumn;
            }
        }
        return null;
    }

    /**
     * Checks if a join operation would exceed memory limits and cause potential OOM.
     * This method provides additional safety checks beyond the existing memory guards.
     *
     * @param join the join clause to check
     * @param buildTable the build table for hash join
     * @param probeTable the probe table for hash join
     * @return true if the join would likely cause OOM
     */
    private boolean wouldJoinExceedMemory(QueryParser.JoinInfo join, Table buildTable, Table probeTable) {
        if (buildTable == null || probeTable == null) {
            return false;
        }

        long buildRows = buildTable.rowCount();
        long probeRows = probeTable.rowCount();

        // Check for potential Cartesian product explosion
        if (hasOrInOnConditions(join)) {
            // For OR conditions, be more conservative about memory usage
            long estimatedMaxResultSize = buildRows * probeRows;
            if (estimatedMaxResultSize > maxResultRows * 10) { // Be 10x more conservative for OR conditions
                LOGGER.warn("JOIN with OR conditions may produce excessive result set: estimated " + 
                        estimatedMaxResultSize + " rows (limit: " + maxResultRows + ")");
                return true;
            }
        }

        // Check if hash table would exceed memory limits
        long estimatedHashTableSize = estimateHashTableSizeBytes(buildTable.getLiveRows(), buildTable);
        if (estimatedHashTableSize > maxHashTableSizeBytes * 0.8) { // Use 80% of limit for safety
            LOGGER.warn("Hash table size may exceed memory limits: estimated " + 
                    estimatedHashTableSize + " bytes (limit: " + maxHashTableSizeBytes + ")");
            return true;
        }

        return false;
    }

    /**
     * Estimates the memory usage of a hash table in bytes.
     * This provides a more accurate estimate than just counting rows.
     *
     * @param rowCount the number of rows to be stored
     * @param table the table containing the rows
     * @return estimated memory usage in bytes
     */
    private long estimateHashTableSizeBytes(long rowCount, Table table) {
        if (table == null || rowCount <= 0) {
            return 0;
        }

        // Base size: HashMap overhead + array for entries
        long baseSize = 16 + (long) (rowCount * 24); // HashMap + Entry array

        // Size of keys and values
        Table.TableStatistics stats = table.getStatistics();
        long avgRowSize = stats != null ? stats.getAvgRowSizeBytes() : 100; // Default 100 bytes per row
        
        // For hash table: each entry stores the key + reference to list + list overhead
        long dataSize = rowCount * (avgRowSize + 16 + 8); // row + list reference + list overhead

        return baseSize + dataSize;
    }

    /**
     * Decides between a hash join and a nested loop join using the stored table
     * statistics ({@link Table.TableStatistics}, refreshed by ANALYZE TABLE and
     * asynchronously after INSERT/DELETE). The nested-loop cost is the row-count
     * product (every outer row rescans the inner table), while the hash join
     * costs are linear in both sides plus a fixed overhead for allocating and
     * hashing the build table; larger average row sizes weigh the nested loop a
     * bit more, because each repeated inner-scan comparison walks bigger values.
     * Inputs below the crossover use the nested loop, above it the hash join
     * wins - the classic optimizer trade-off, now driven by statistics instead
     * of hardcoded table sizes.
     *
     * @param buildTable the smaller table, chosen as the hash-build side
     * @param probeTable the other table, used as the probe side
     * @return true when the statistics say a nested loop is cheaper
     */
    private boolean preferNestedLoopByStatistics(Table buildTable, Table probeTable) {
        Table.TableStatistics buildStats = buildTable.getStatistics();
        Table.TableStatistics probeStats = probeTable.getStatistics();
        long buildRows = Math.max(1, buildStats.getRowCount());
        long probeRows = Math.max(1, probeStats.getRowCount());

        if (CboSettings.enabled() && hasCostStatistics(buildTable) && hasCostStatistics(probeTable)) {
            return JOIN_COST_MODEL.chooseAlgorithm(buildRows, probeRows, false) == JoinAlgorithm.NESTED_LOOP;
        }

        // Prompt 52: when the smaller side is below 1 000 rows the hash-table
        // build is cheap and O(n + m) always beats O(n × m), so we force
        // the hash-join path regardless of the full cost model.
        long smallerRows = Math.min(buildRows, probeRows);
        if (smallerRows < hashJoinOverheadRows) {
            return false;
        }

        long avgSize = Math.max(1, (buildStats.getAvgRowSizeBytes() + probeStats.getAvgRowSizeBytes()) / 2);
        double sizeWeight = 1.0 + avgSize / 10000.0;
        double nestedLoopCost = buildRows * (double) probeRows * sizeWeight;
        double hashJoinCost = (buildRows + probeRows) * sizeWeight + hashJoinOverheadRows;
        return nestedLoopCost < hashJoinCost;
    }

    private boolean hasCostStatistics(Table table) {
        return JOIN_COST_MODEL.hasStatistics(table);
    }

    private boolean hasEqualityColumnComparison(QueryParser.JoinInfo join) {
        for (QueryParser.Condition condition : join.onConditions) {
            if (condition.operator == QueryParser.Operator.EQUALS && condition.isColumnComparison()) {
                return true;
            }
        }
        return false;
    }

    private boolean isHashJoinableType(QueryParser.JoinType joinType) {
        return joinType == QueryParser.JoinType.INNER
                || joinType == QueryParser.JoinType.LEFT_INNER
                || joinType == QueryParser.JoinType.RIGHT_INNER;
    }

    private boolean exceedsMemoryForOrJoin(QueryParser.JoinInfo join, Map<String, Table> tables) {
        if (!hasOrInOnConditions(join)) {
            return false;
        }
        Table buildTable = null;
        Table probeTable = null;
        for (QueryParser.Condition condition : join.onConditions) {
            if (condition.isColumnComparison()) {
                // Find the tables involved in the join
                String leftTable = normalizeColumnName(condition.column, mainTableName).split("\\.")[0];
                String rightTable = normalizeColumnName(condition.rightColumn, mainTableName).split("\\.")[0];

                // This is a simplified check - in a real implementation we'd need to properly
                // identify which table is the build side and which is the probe side
                if (buildTable == null) {
                    buildTable = tables.get(leftTable);
                    probeTable = tables.get(rightTable);
                }
                break;
            }
        }
        // Check if the join would exceed memory limits. Only OR joins are
        // disabled here: a plain equality join that exceeds the budget is
        // routed to the partitioned (spill-to-disk) hash join inside
        // executeHashJoin instead of being downgraded to a nested loop
        // (HashJoinMemoryTest: zero-byte budget must force partitioning).
        if (buildTable != null && probeTable != null && wouldJoinExceedMemory(join, buildTable, probeTable)) {
            LOGGER.warn("Hash join disabled due to memory constraints for join on " + join.tableName);
            return true;
        }
        return false;
    }

    private boolean canUseHashJoin(QueryParser.JoinInfo join, Map<String, Table> tables) {
        if (!isHashJoinableType(join.joinType) || !hasEqualityColumnComparison(join)) {
            return false;
        }
        // Additional memory safety check
        return !exceedsMemoryForOrJoin(join, tables);
    }

    /**
     * Planning version of canUseHashJoin that doesn't require tables parameter.
     * Used for explain plans and planning purposes.
     */
    private boolean canUseHashJoin(QueryParser.JoinInfo join) {
        return isHashJoinableType(join.joinType) && hasEqualityColumnComparison(join);
    }

    /**
     * Returns true when any ON condition of the join uses a logical OR
     * conjunction. Such joins fall back to the nested loop and may produce
     * a large (cross-product-like) result set.
     *
     * @param join the join clause to inspect
     * @return true if an OR conjunction is present in the ON conditions
     */
    private boolean hasOrInOnConditions(QueryParser.JoinInfo join) {
        if (join.onConditions == null) {
            return false;
        }
        return join.onConditions.stream()
                .anyMatch(c -> Objects.equals(c.conjunction, SqlKeywords.OR));
    }

    /**
     * Determines if we can use a specialized hash join for OR conditions.
     * This method checks if the OR conditions can be decomposed into individual
     * equality conditions that can be handled by a hash join.
     *
     * @param join the join clause to inspect
     * @return true if a specialized hash join can be used
     */
    private boolean canUseSpecializedHashJoinForOrConditions(QueryParser.JoinInfo join, Map<String, Table> tables) {
        if (join.onConditions == null || join.onConditions.isEmpty()) {
            return false;
        }

        // Check if we have at least one equality condition that can be used for hash join
        boolean hasEquality = false;
        for (QueryParser.Condition condition : join.onConditions) {
            if (condition.operator == QueryParser.Operator.EQUALS && condition.isColumnComparison()) {
                hasEquality = true;
                break;
            }
        }

        if (!hasEquality) {
            return false;
        }

        // Check if the OR conditions are structured in a way that allows decomposition
        // For example: "A.id = B.id OR A.name = B.name" can be handled by hash join
        // But: "A.id = B.id OR A.value > 100" might not benefit from hash join
        
        int orConditions = 0;
        int equalityConditions = 0;
        
        for (QueryParser.Condition condition : join.onConditions) {
            if (Objects.equals(condition.conjunction, SqlKeywords.OR)) {
                orConditions++;
                if (condition.operator == QueryParser.Operator.EQUALS && condition.isColumnComparison()) {
                    equalityConditions++;
                }
            }
        }

        // Allow hash join if we have equality conditions mixed with OR conditions
        // This covers cases like: "A.id = B.id OR A.name = B.name"
        return equalityConditions > 0;
    }

    /**
     * Planning version of canUseSpecializedHashJoinForOrConditions that doesn't require tables parameter.
     * Used for explain plans and planning purposes.
     */
    private boolean canUseSpecializedHashJoinForOrConditions(QueryParser.JoinInfo join) {
        if (join.onConditions == null || join.onConditions.isEmpty()) {
            return false;
        }

        // Check if we have at least one equality condition that can be used for hash join
        boolean hasEquality = false;
        for (QueryParser.Condition condition : join.onConditions) {
            if (condition.operator == QueryParser.Operator.EQUALS && condition.isColumnComparison()) {
                hasEquality = true;
                break;
            }
        }

        if (!hasEquality) {
            return false;
        }

        // Check if there are OR conditions present
        boolean hasOrConditions = false;
        for (QueryParser.Condition condition : join.onConditions) {
            if (Objects.equals(condition.conjunction, SqlKeywords.OR)) {
                hasOrConditions = true;
                break;
            }
        }

        return hasOrConditions;
    }

    /**
     * Reorders multi-join clauses so that smaller tables are joined first,
     * keeping intermediate nested-loop results small. Only applied when every
     * join is an inner-style join, where join order does not change the
     * result set.
     *
     * @param tables the resolved table map (table name to table)
     */
    private void reorderJoinsForNestedLoop(Map<String, Table> tables) {
        List<QueryParser.JoinInfo> ordered = planJoinOrder(tables);
        if (ordered.size() == joins.size()) {
            joins.clear();
            joins.addAll(ordered);
        }
    }

    private boolean canEnumerateJoinOrder(List<QueryParser.JoinInfo> ordered, Map<String, Table> tables) {
        Table mainTable = tables.get(mainTableName);
        return ordered.stream().allMatch(j -> isHashJoinableType(j.joinType))
                && mainTable != null && hasCostStatistics(mainTable)
                && ordered.stream().allMatch(j -> hasCostStatistics(tables.get(j.tableName)));
    }

    private List<JoinOrderEnumerator.JoinEdge> collectJoinOrderEdges(
            List<QueryParser.JoinInfo> ordered, Map<String, Table> tables,
            Map<String, Long> rowCounts, Map<String, Long> distinctCounts) {
        List<JoinOrderEnumerator.JoinEdge> edges = new ArrayList<>();
        rowCounts.put(mainTableName, (long) tables.get(mainTableName).getLiveRowCount());
        for (QueryParser.JoinInfo join : ordered) {
            Table table = tables.get(join.tableName);
            rowCounts.put(join.tableName, table == null ? 0L : (long) table.getLiveRowCount());
            for (QueryParser.Condition condition : join.onConditions) {
                if (condition.operator != QueryParser.Operator.EQUALS || !condition.isColumnComparison()) {
                    continue;
                }
                String left = normalizeColumnName(condition.column, mainTableName).split("\\.")[0];
                String right = normalizeColumnName(condition.rightColumn, mainTableName).split("\\.")[0];
                edges.add(new JoinOrderEnumerator.JoinEdge(left, right));
                distinctCounts.put(left, JOIN_COST_MODEL.distinctCount(tables.get(left), condition.column));
                distinctCounts.put(right, JOIN_COST_MODEL.distinctCount(tables.get(right), condition.rightColumn));
            }
        }
        return edges;
    }

    private List<QueryParser.JoinInfo> orderByEnumeratedNames(
            List<QueryParser.JoinInfo> ordered, List<String> best) {
        Map<String, QueryParser.JoinInfo> byName = new HashMap<>();
        for (QueryParser.JoinInfo join : ordered) {
            byName.put(join.tableName, join);
        }
        List<QueryParser.JoinInfo> result = new ArrayList<>(ordered.size());
        for (String name : best) {
            QueryParser.JoinInfo join = byName.get(name);
            if (join != null && !result.contains(join)) {
                result.add(join);
            }
        }
        for (QueryParser.JoinInfo join : ordered) {
            if (!result.contains(join)) {
                result.add(join);
            }
        }
        return result;
    }

    private List<QueryParser.JoinInfo> planJoinOrder(Map<String, Table> tables) {
        List<QueryParser.JoinInfo> ordered = new ArrayList<>(joins);
        if (ordered.size() <= 1 || !CboSettings.enabled()) {
            return ordered;
        }
        if (!canEnumerateJoinOrder(ordered, tables)) {
            ordered.sort(Comparator.comparingInt(j -> {
                Table table = tables.get(j.tableName);
                return table != null ? table.rowCount() : 0;
            }));
            return ordered;
        }

        Map<String, Long> rowCounts = new HashMap<>();
        Map<String, Long> distinctCounts = new HashMap<>();
        List<JoinOrderEnumerator.JoinEdge> edges =
                collectJoinOrderEdges(ordered, tables, rowCounts, distinctCounts);
        List<String> names = ordered.stream().map(join -> join.tableName).collect(Collectors.toList());
        List<String> best = JOIN_ORDER_ENUMERATOR.enumerate(mainTableName, names, rowCounts, distinctCounts, edges);
        return orderByEnumeratedNames(ordered, best);
    }

    private String resolveJoinColumn(QueryParser.Condition condition, String tableName) {
        String leftTable = normalizeColumnName(condition.column, mainTableName).split("\\.")[0];
        String rightTable = normalizeColumnName(condition.rightColumn, mainTableName).split("\\.")[0];
        if (leftTable.equals(tableName)) {
            return condition.column;
        }
        if (rightTable.equals(tableName)) {
            return condition.rightColumn;
        }
        return null;
    }

    /**
     * Prompt 15: ensures both sides of a JOIN equality condition carry an index.
     * Handles both the legacy {@code leftColumn/rightColumn} form and the
     * {@code onConditions} form with an EQUALS column comparison. The check is a
     * constant-time index-map lookup, and the auto-creation is a one-time
     * O(n log n) build per (table, column) that later joins reuse, so this never
     * re-runs for the same column. Best effort: unresolved sides (e.g. a
     * three-table chain where the condition references an intermediate table)
     * are simply skipped.
     */
    private void ensureJoinColumnIndexes(Map<String, Table> tables, QueryParser.JoinInfo join) {
        if (join.leftColumn != null && join.rightColumn != null) {
            ensureJoinColumnIndex(tables.get(join.originalTable), join.originalTable, join.leftColumn);
            ensureJoinColumnIndex(tables.get(join.tableName), join.tableName, join.rightColumn);
            return;
        }
        join.onConditions.stream()
                .filter(condition -> condition.operator == QueryParser.Operator.EQUALS && condition.isColumnComparison() && !condition.not)
                .forEach(condition -> {
                    ensureJoinColumnIndex(tables.get(mainTableName), mainTableName, resolveJoinColumn(condition, mainTableName));
                    ensureJoinColumnIndex(tables.get(join.tableName), join.tableName, resolveJoinColumn(condition, join.tableName));
                });
    }

    /**
     * Auto-creates an in-memory B-tree index over {@code column} on
     * {@code table} when no index covers it yet, logging the advisory warning
     * "Consider creating index on TABLE.COLUMN for faster JOIN". Clustered
     * (primary-key) columns are already indexed and are skipped. Never throws:
     * indexing failures only produce a FINE log record so the query always
     * proceeds.
     */
    private void ensureJoinColumnIndex(Table table, String tableName, String column) {
        if (table == null || column == null) {
            return;
        }
        String unqualified = normalizeColumnKey(column, tableName);
        if (table.getIndex(unqualified) != null) {
            return;
        }
        if (table.hasClusteredIndex() && unqualified.equals(table.getClusteredIndexColumn())) {
            return;
        }
        try {
            table.createBTreeIndex(unqualified);
            LOGGER.warn("Consider creating index on " + tableName + "." + unqualified + " for faster JOIN");
        } catch (RuntimeException e) {
            LOGGER.debug("Skipped auto-creating index on {}.{}: {}",
                    tableName, unqualified, e.getMessage());
        }
    }

    /**
     * Logs advisory warnings for WHERE-condition columns that lack an index.
     * Unlike {@link #ensureJoinColumnIndex}, this method never auto-creates an
     * index — WHERE patterns are more varied and auto-indexing could pollute
     * the index space.  It only emits an INFO-level warning.
     */
    private boolean isIndexableWhereCondition(QueryParser.Condition condition) {
        return !Objects.equals(condition.conjunction, SqlKeywords.OR) && !condition.not
                && condition.operator != QueryParser.Operator.NOT_EQUALS
                && !condition.isGrouped() && !condition.isColumnComparison()
                && condition.operator != QueryParser.Operator.LIKE
                && condition.operator != QueryParser.Operator.NOT_LIKE
                && condition.operator != QueryParser.Operator.IS_NULL
                && condition.operator != QueryParser.Operator.IS_NOT_NULL;
    }

    private boolean shouldAutoIndexWhereColumn(Table table, String unqualified,
            QueryParser.Condition condition, String tableName) {
        return table.getIndex(unqualified) == null
                && !(table.hasClusteredIndex() && unqualified.equals(table.getClusteredIndexColumn()))
                && (!CboSettings.enabled()
                        || COST_ESTIMATOR.shouldAutoIndex(table, unqualified, toCostFilter(condition, tableName)));
    }

    private void autoIndexWhereColumn(Table table, String columnName,
            QueryParser.Condition condition, String tableName) {
        if (columnName == null) {
            return;
        }
        String unqualified = normalizeColumnKey(columnName, tableName);
        if (!shouldAutoIndexWhereColumn(table, unqualified, condition, tableName)) {
            return;
        }
        try {
            table.createBTreeIndex(unqualified);
            LOGGER.warn("Auto-created index on " + tableName + "." + unqualified + " for WHERE filtering");
        } catch (RuntimeException e) {
            LOGGER.debug("Skipped auto-creating index on {}.{}: {}",
                    tableName, unqualified, e.getMessage());
        }
    }

    private void ensureWhereIndexes(Table table, List<QueryParser.Condition> conditions, String tableName) {
        if (conditions == null || conditions.isEmpty()) {
            return;
        }
        for (QueryParser.Condition condition : conditions) {
            if (!isIndexableWhereCondition(condition)) {
                continue;
            }
            autoIndexWhereColumn(table, normalizeColumnName(condition.column, tableName), condition, tableName);
        }
    }

    // ─── Prompt 91: Avro pushdown ──────────────────────────────────

    /**
     * Executes a SELECT via the {@link AvroQueryExecutor} when the table is
     * backed by Avro storage.  Column projection and predicate pushdown are
     * applied at the Avro binary level so non-matching rows never cross the
     * Avro→Map boundary.
     *
     * @param avroStorage         the Avro row storage instance
     * @param table               the Table (for schema access)
     * @param conditions          WHERE conditions (may be {@code null})
     * @param combinedColumnTypes column→type map
     * @return filtered and projected rows
     */
    /** True when an explicit (non-batch) MVCC transaction drives this statement. */
    private boolean inExplicitTransaction() {
        MvccReadContext.Context context = MvccReadContext.get();
        Transaction transaction = context == null ? null : context.getTransaction();
        return transaction != null && transaction.isActive()
                && !context.isBatch() && transaction.getTxid() > 0;
    }

    private boolean shouldBypassAvroPushdown(Table table, List<QueryParser.Condition> conditions) {
        // Prompt 4 #49: the binary pushdown predicate is case-sensitive
        // (it never sees the collation map), so a table that declares any
        // COLLATE CASE_INSENSITIVE column bypasses it when a WHERE filter
        // is present - the in-memory scan applies the collation-aware
        // condition evaluation instead.
        if (conditions != null && !conditions.isEmpty()
                && !table.getColumnCollations().isEmpty()) {
            return true;
        }
        // Prompt: when rows have been lazily deleted in memory, the on-disk
        // Avro file still contains those tombstoned rows and the pushdown
        // reader is not aware of them. Bypass pushdown and use the in-memory
        // scan (which filters via Table.isDeleted) so deleted rows never leak
        // back into results. MVCC pending changes and explicit transactions
        // bypass it too: the file cannot represent their shadow state (pre-
        // images, pending inserts) and holds rows committed after their
        // snapshot — the in-memory scan applies isRowVisibleToReader to all
        // of that. Auto-commit readers keep the binary pushdown.
        return table.getDeletedCount() > 0 || table.hasPendingPersist()
                || table.hasUncommittedMvccChanges() || inExplicitTransaction()
                || table.isMvccDirtySincePersist() || table.isPersistSaving();
    }

    private void collectAvroAggregateAndGroupColumns(Set<String> required) {
        // Aggregate argument columns (e.g. SUM(AGE)) live in the aggregates
        // list, not in the SELECT projection; they must survive the pushdown
        // projection or the GROUP BY/aggregate computation sees nulls.
        for (QueryParser.AggregateFunction agg : aggregates) {
            if (agg.column != null) {
                required.add(agg.column);
            }
        }
        // GROUP BY columns are not always part of the SELECT projection but
        // are needed to build the groups.
        for (String groupCol : groupBy) {
            if (groupCol != null && !groupCol.contains("(")) {
                required.add(groupCol);
            }
        }
    }

    private void collectAvroOrderByColumns(Set<String> required) {
        // ORDER BY columns are not part of the SELECT projection but are
        // needed for the post-pushdown sort; without them the comparator
        // sees nulls and returns the insertion order unchanged.
        if (orderBy == null) {
            return;
        }
        for (QueryParser.OrderByInfo order : orderBy) {
            String col = order.column;
            if (col == null || col.contains("(")) {
                continue;
            }
            // Avro record fields are unqualified; strip any TABLE. prefix.
            String unqualified = col.contains(".")
                    ? col.substring(col.lastIndexOf('.') + 1)
                    : col;
            required.add(unqualified);
        }
    }

    private void collectAvroRequiredColumns(Set<String> required) {
        collectAvroAggregateAndGroupColumns(required);
        collectAvroOrderByColumns(required);
    }

    private List<Map<String, Object>> executeAvroPushdown(AvroRowStorage avroStorage,
                                                           Table table,
                                                           List<QueryParser.Condition> conditions,
                                                           Map<String, Class<?>> combinedColumnTypes) {
        try {
            if (shouldBypassAvroPushdown(table, conditions)) {
                return table.getLiveRows();
            }

            AvroQueryExecutor executor = new AvroQueryExecutor();
            List<String> selectCols = columns;
            if (columns.size() == 1 && "*".equals(columns.get(0))) {
                selectCols = table.getColumns();
            }

            Set<String> required = buildAvroRequiredColumns(conditions, selectCols, table.getColumns());
            collectAvroRequiredColumns(required);
            java.util.function.Predicate<org.apache.avro.generic.GenericRecord> predicate =
                    buildAvroPredicate(conditions, combinedColumnTypes);

            AvroQueryExecutor.QueryResult result = executor.executeQuery(
                    avroStorage, predicate, required,
                    table.getColumns(), combinedColumnTypes, null);
            return result.rows();
        } catch (Exception e) {
            LOGGER.debug("Avro pushdown failed, falling back to full scan", e);
            return table.getLiveRows();
        }
    }

    /**
     * Builds the minimal column set required for an Avro query from the
     * SELECT columns and the columns referenced by WHERE conditions.
     */
    private static Set<String> buildAvroRequiredColumns(List<QueryParser.Condition> conditions,
                                                         List<String> selectColumns,
                                                         List<String> allColumns) {
        Set<String> required = new LinkedHashSet<>();
        if (selectColumns != null) {
            for (String col : selectColumns) {
                if ("*".equals(col)) {
                    return new LinkedHashSet<>(allColumns);
                }
                required.add(col);
            }
        }
        if (conditions != null) {
            collectConditionColumnsForAvro(conditions, required);
        }
        if (required.isEmpty()) {
            return new LinkedHashSet<>(allColumns);
        }
        return required;
    }

    private static void collectConditionColumnsForAvro(List<QueryParser.Condition> conditions,
                                                         Set<String> columns) {
        for (QueryParser.Condition c : conditions) {
            if (c.isGrouped() && c.subConditions != null) {
                collectConditionColumnsForAvro(c.subConditions, columns);
            } else if (c.column != null) {
                columns.add(c.column);
            }
        }
    }

    /**
     * Builds a {@link java.util.function.Predicate} that evaluates WHERE
     * conditions directly against a {@code GenericRecord}. Returns
     * {@code null} when conditions cannot be pushed down.
     */
    private java.util.function.Predicate<org.apache.avro.generic.GenericRecord> buildAvroPredicate(
            List<QueryParser.Condition> conditions,
            Map<String, Class<?>> columnTypes) {
        if (conditions == null || conditions.isEmpty()) {
            return null;
        }
        // The pushdown predicate is a pre-filter evaluated at the byte level.
        // It must never drop a row the WHERE clause would accept. And-combining
        // every condition would break OR conjunctions, and negated / grouped
        // conditions (NOT IN, parens) have 3VL semantics that the byte-level
        // predicate cannot fully mirror. For those cases disable pushdown and
        // let the full scan + WHERE filter (which re-evaluates everything) do
        // the accurate filtering.
        for (QueryParser.Condition c : conditions) {
            if (c.isGrouped() || c.not || Objects.equals(c.conjunction, SqlKeywords.OR)) {
                return null;
            }
        }
        List<java.util.function.Predicate<org.apache.avro.generic.GenericRecord>> predicates =
                new ArrayList<>();
        for (QueryParser.Condition c : conditions) {
            java.util.function.Predicate<org.apache.avro.generic.GenericRecord> p =
                    buildAvroSinglePredicate(c, columnTypes);
            if (p == null) {
                return null;
            }
            predicates.add(p);
        }
        java.util.function.Predicate<org.apache.avro.generic.GenericRecord> combined = predicates.get(0);
        for (int i = 1; i < predicates.size(); i++) {
            combined = combined.and(predicates.get(i));
        }
        return combined;
    }

    private static java.util.function.Predicate<org.apache.avro.generic.GenericRecord> avroEqualsPredicate(
            String colName, Class<?> targetType, Object value) {
        if (value == null) {
            return rec -> rec.get(colName) == null;
        }
        Object converted = convertAvroValue(value, targetType);
        return rec -> {
            Object val = convertAvroRecordValue(rec, colName, targetType);
            return val != null && avroValuesEqual(val, converted);
        };
    }

    private static java.util.function.Predicate<org.apache.avro.generic.GenericRecord> avroNotEqualsPredicate(
            String colName, Class<?> targetType, Object value) {
        if (value == null) {
            return rec -> rec.get(colName) != null;
        }
        Object converted = convertAvroValue(value, targetType);
        return rec -> {
            Object val = convertAvroRecordValue(rec, colName, targetType);
            return val == null || !avroValuesEqual(val, converted);
        };
    }

    private static java.util.function.Predicate<org.apache.avro.generic.GenericRecord> avroRangePredicate(
            String colName, Class<?> targetType, Object value, java.util.function.IntPredicate comparison) {
        Object converted = convertAvroValue(value, targetType);
        return rec -> {
            Object val = convertAvroRecordValue(rec, colName, targetType);
            return val != null && comparison.test(avroCompareValues(val, converted));
        };
    }

    private static java.util.function.Predicate<org.apache.avro.generic.GenericRecord> avroInPredicate(
            String colName, Class<?> targetType, Set<Object> inValues) {
        if (inValues == null || inValues.isEmpty()) {
            return rec -> false;
        }
        Set<Object> convertedSet = new HashSet<>();
        for (Object v : inValues) {
            convertedSet.add(convertAvroValue(v, targetType));
        }
        return rec -> {
            Object val = convertAvroRecordValue(rec, colName, targetType);
            if (val == null) return false;
            return convertedSet.stream().anyMatch(e -> avroValuesEqual(val, e));
        };
    }

    private java.util.function.Predicate<org.apache.avro.generic.GenericRecord> buildAvroSinglePredicate(
            QueryParser.Condition c,
            Map<String, Class<?>> columnTypes) {
        if (c.isGrouped()) {
            return buildAvroGroupedPredicate(c, columnTypes);
        }
        if (c.column == null || c.operator == null) return null;
        if (c.rightColumn != null || c.subQuery != null) return null;

        String colName = c.column;
        Class<?> targetType = resolveAvroColumnType(colName, columnTypes);

        return switch (c.operator) {
            case EQUALS -> avroEqualsPredicate(colName, targetType, c.value);
            case NOT_EQUALS -> avroNotEqualsPredicate(colName, targetType, c.value);
            case LESS_THAN -> avroRangePredicate(colName, targetType, c.value, cmp -> cmp < 0);
            case GREATER_THAN -> avroRangePredicate(colName, targetType, c.value, cmp -> cmp > 0);
            case LESS_THAN_OR_EQUALS -> avroRangePredicate(colName, targetType, c.value, cmp -> cmp <= 0);
            case GREATER_THAN_OR_EQUALS -> avroRangePredicate(colName, targetType, c.value, cmp -> cmp >= 0);
            case IN -> avroInPredicate(colName, targetType, c.inValueSet);
            case IS_NULL -> rec -> rec.get(colName) == null;
            case IS_NOT_NULL -> rec -> rec.get(colName) != null;
            default -> null;
        };
    }

    private static int resolveAvroDecimalScale(org.apache.avro.generic.GenericRecord rec, String colName) {
        int scale = 18; // default
        org.apache.avro.Schema.Field field = rec.getSchema().getField(colName);
        if (field != null) {
            org.apache.avro.Schema base = field.schema();
            if (base.getType() == org.apache.avro.Schema.Type.UNION) {
                for (org.apache.avro.Schema branch : base.getTypes()) {
                    if (branch.getType() == org.apache.avro.Schema.Type.BYTES
                            && branch.getLogicalType() != null) {
                        base = branch;
                        break;
                    }
                }
            }
            if (base.getLogicalType() instanceof org.apache.avro.LogicalTypes.Decimal d) {
                scale = d.getScale();
            }
        }
        return scale;
    }

    /**
     * Converts a raw Avro record value to the column's Java target type.
     * Decimal (BigDecimal) columns arrive as {@code ByteBuffer} on the wire;
     * without this conversion a comparison would pit {@code [B} against
     * {@code BigDecimal}. Mirror of {@link AvroRowStorage#fromAvroValue}.
     */
    private static Object convertAvroRecordValue(org.apache.avro.generic.GenericRecord rec,
                                                 String colName, Class<?> targetType) {
        Object val = rec.get(colName);
        if (val == null || targetType == null) return val;
        if (val instanceof org.apache.avro.util.Utf8 utf8) {
            return targetType == String.class ? utf8.toString() : val;
        }
        if (val instanceof java.nio.ByteBuffer bb && targetType == BigDecimal.class) {
            int scale = resolveAvroDecimalScale(rec, colName);
            return new BigDecimal(new java.math.BigInteger(bb.array()), scale).stripTrailingZeros();
        }
        if (targetType == String.class && val instanceof java.nio.ByteBuffer) {
            return val.toString();
        }
        return val;
    }

    private java.util.function.Predicate<org.apache.avro.generic.GenericRecord> buildAvroGroupedPredicate(
            QueryParser.Condition c,
            Map<String, Class<?>> columnTypes) {
        if (c.subConditions == null || c.subConditions.isEmpty()) return null;
        for (QueryParser.Condition child : c.subConditions) {
            // Same guard as buildAvroPredicate: do not push down grouped
            // conditions containing OR / nested groups / negation — the
            // byte-level pre-filter cannot mirror 3VL semantics and must not
            // drop rows the WHERE clause would accept.
            if (child.isGrouped() || child.not
                    || Objects.equals(child.conjunction, SqlKeywords.OR)) {
                return null;
            }
        }
        List<java.util.function.Predicate<org.apache.avro.generic.GenericRecord>> childPredicates =
                new ArrayList<>();
        for (QueryParser.Condition child : c.subConditions) {
            java.util.function.Predicate<org.apache.avro.generic.GenericRecord> cp =
                    buildAvroSinglePredicate(child, columnTypes);
            if (cp == null) return null;
            childPredicates.add(cp);
        }
        java.util.function.Predicate<org.apache.avro.generic.GenericRecord> combined = childPredicates.get(0);
        for (int i = 1; i < childPredicates.size(); i++) {
            combined = combined.and(childPredicates.get(i));
        }
        // Apply the group's own negation, then its conjunction is handled by
        // the caller's AND-combining (negated groups were already excluded).
        return c.not ? combined.negate() : combined;
    }

    @SuppressWarnings("unchecked")
    private static int avroCompareValues(Object a, Object b) {
        if (a == null || b == null) return 0;
        if (a instanceof Number an && b instanceof Number bn) {
            return java.math.BigDecimal.valueOf(an.doubleValue())
                    .compareTo(java.math.BigDecimal.valueOf(bn.doubleValue()));
        }
        if (a instanceof Comparable && b instanceof Comparable) {
            try {
                @SuppressWarnings("unchecked")
                Comparable<Object> ca = (Comparable<Object>) a;
                return ca.compareTo(b);
            } catch (ClassCastException e) {
                return a.toString().compareTo(b.toString());
            }
        }
        return a.toString().compareTo(b.toString());
    }

    private static boolean avroValuesEqual(Object a, Object b) {
        if (a == null && b == null) return true;
        if (a == null || b == null) return false;
        if (a instanceof Number an && b instanceof Number bn) {
            return java.math.BigDecimal.valueOf(an.doubleValue())
                    .compareTo(java.math.BigDecimal.valueOf(bn.doubleValue())) == 0;
        }
        if (a.getClass().equals(b.getClass())) return a.equals(b);
        return a.toString().equals(b.toString());
    }

    private static Object convertAvroNumericValue(Object value, String simpleName) {
        return switch (simpleName) {
            case "Long" -> value instanceof Number n ? n.longValue() : Long.parseLong(value.toString());
            case "Integer" -> value instanceof Number n ? n.intValue() : Integer.parseInt(value.toString());
            case "Double" -> value instanceof Number n ? n.doubleValue() : Double.parseDouble(value.toString());
            case "Float" -> value instanceof Number n ? n.floatValue() : Float.parseFloat(value.toString());
            case "BigDecimal" -> value instanceof BigDecimal bd ? bd : new BigDecimal(value.toString());
            default -> value;
        };
    }

    private static Object convertAvroStringOrBooleanValue(Object value, String simpleName) {
        return switch (simpleName) {
            case "String" -> value.toString();
            case "Boolean" -> value instanceof Boolean b ? b : SqlParsingUtils.parseBooleanLiteral(value.toString());
            default -> value;
        };
    }

    private static boolean isAvroNumericType(String simpleName) {
        return "Long".equals(simpleName) || "Integer".equals(simpleName)
                || "Double".equals(simpleName) || "Float".equals(simpleName)
                || "BigDecimal".equals(simpleName);
    }

    private static Object convertAvroValue(Object value, Class<?> targetType) {
        if (value == null || targetType == null) return value;
        try {
            String simpleName = targetType.getSimpleName();
            return isAvroNumericType(simpleName)
                    ? convertAvroNumericValue(value, simpleName)
                    : convertAvroStringOrBooleanValue(value, simpleName);
        } catch (Exception e) {
            return value;
        }
    }

    private static Class<?> resolveAvroColumnType(String columnName, Map<String, Class<?>> columnTypes) {
        if (columnTypes == null || columnName == null) return null;
        Class<?> t = columnTypes.get(columnName);
        if (t != null) return t;
        // Strip table qualifier: "DIAG.BALANCE" -> "BALANCE"
        String unqualified = columnName;
        int dot = columnName.lastIndexOf('.');
        if (dot >= 0) {
            unqualified = columnName.substring(dot + 1);
            t = columnTypes.get(unqualified);
            if (t != null) return t;
        }
        for (Map.Entry<String, Class<?>> e : columnTypes.entrySet()) {
            String key = e.getKey();
            if (key.equalsIgnoreCase(columnName) || key.equalsIgnoreCase(unqualified)) {
                return e.getValue();
            }
            // Also match qualified keys: "DIAG.BALANCE" vs "BALANCE"
            int keyDot = key.lastIndexOf('.');
            if (keyDot >= 0 && key.substring(keyDot + 1).equalsIgnoreCase(unqualified)) {
                return e.getValue();
            }
        }
        return null;
    }

    private List<CompiledFts> compileFtsPredicates(Table table, String mainTableName) {
        List<CompiledFts> compiled = new ArrayList<>(ftsPredicates.size());
        for (FtsPredicate predicate : ftsPredicates) {
            String columnKey = normalizeColumnKey(predicate.column(), mainTableName);
            String lookupKey = normalizeColumnName(predicate.column(), mainTableName);
            Index index = table.getIndex(columnKey);
            FtsIndexAdapter adapter = index instanceof FtsIndexAdapter found ? found : null;
            FullTextIndex matcher = adapter != null ? adapter.fullText() : new FullTextIndex(columnKey, Language.EN);
            compiled.add(new CompiledFts(lookupKey, columnKey, predicate.compile(matcher.language()), matcher, adapter));
        }
        return compiled;
    }

    private boolean predicatesTargetMainTable(List<String> columns, String mainTableName) {
        for (String column : columns) {
            if (!column.contains(".")) {
                continue;
            }
            String prefix = column.split("\\.", 2)[0];
            String resolved = resolveTableOrAlias(prefix);
            if (resolved == null || !resolved.equalsIgnoreCase(mainTableName)) {
                return false;
            }
        }
        return true;
    }

    private Set<Integer> resolveFtsHits() {
        FullTextIndex shared = null;
        Set<Integer> result = null;
        for (CompiledFts candidate : activeFts) {
            if (candidate.adapter == null) {
                return null;
            }
            FullTextIndex fts = candidate.adapter.fullText();
            if (shared != null && shared != fts) {
                return null;
            }
            shared = fts;
            Set<Integer> hits = new HashSet<>(fts.search(candidate.query));
            if (result == null) {
                result = hits;
            } else {
                result.retainAll(hits);
            }
            if (result.isEmpty()) {
                return Set.of();
            }
        }
        return result;
    }

    private List<Map<String, Object>> prepareFtsAndTryPushdown(Table table, String mainTableName) {
        ftsPushedDown = false;
        activeJsonb = List.copyOf(jsonbPredicates);
        if (ftsPredicates.isEmpty()) {
            activeFts = List.of();
            prepareFtsComputedValues(table);
            return prepareJsonbAndTryPushdown(table, mainTableName);
        }
        activeFts = List.copyOf(compileFtsPredicates(table, mainTableName));
        prepareFtsComputedValues(table);
        if (!predicatesTargetMainTable(
                ftsPredicates.stream().map(FtsPredicate::column).collect(Collectors.toList()), mainTableName)) {
            return null;
        }
        Set<Integer> hits = resolveFtsHits();
        if (hits == null) {
            return null;
        }
        ftsPushedDown = true;
        if (hits.isEmpty()) {
            return List.of();
        }
        List<Integer> sorted = new ArrayList<>(hits);
        Collections.sort(sorted);
        return collectRowsFromIndices(table, sorted);
    }

    private Set<Integer> resolveJsonbHits(Table table, String mainTableName) {
        Set<Integer> result = null;
        for (JsonbPredicate predicate : jsonbPredicates) {
            String columnKey = normalizeColumnKey(predicate.column(), mainTableName);
            Index index = table.getIndex(columnKey);
            if (!(index instanceof GinIndexAdapter gin)) {
                return null;
            }
            Object probe = predicate.ginProbe();
            if (probe == null) {
                return null;
            }
            Set<Integer> hits = new HashSet<>(gin.search(probe));
            if (result == null) {
                result = hits;
            } else {
                result.retainAll(hits);
            }
            if (result.isEmpty()) {
                return Set.of();
            }
        }
        return result;
    }

    private List<Map<String, Object>> prepareJsonbAndTryPushdown(Table table, String mainTableName) {
        jsonbPushedDown = false;
        if (jsonbPredicates.isEmpty()) {
            return null;
        }
        if (!predicatesTargetMainTable(
                jsonbPredicates.stream().map(JsonbPredicate::column).collect(Collectors.toList()), mainTableName)) {
            return null;
        }
        Set<Integer> result = resolveJsonbHits(table, mainTableName);
        if (result == null) {
            return null;
        }
        jsonbPushedDown = true;
        if (result.isEmpty()) {
            return List.of();
        }
        List<Integer> sorted = new ArrayList<>(result);
        Collections.sort(sorted);
        return collectRowsFromIndices(table, sorted);
    }

    private boolean matchesActiveJsonb(Map<String, Object> row) {
        if (jsonbPushedDown || activeJsonb.isEmpty()) {
            return true;
        }
        for (JsonbPredicate predicate : activeJsonb) {
            Object value = jsonbRowValue(row, predicate.column());
            if (!predicate.matches(value)) {
                return false;
            }
        }
        return true;
    }

    private String unqualifiedJsonbColumn(String column) {
        return column.contains(".") ? column.substring(column.lastIndexOf('.') + 1) : column;
    }

    private Object jsonbRowValue(Map<String, Object> row, String column) {
        Object value = row.get(normalizeColumnName(column, mainTableName));
        if (value == null) {
            value = row.get(normalizeColumnKey(column, mainTableName));
        }
        if (value == null) {
            value = row.get(unqualifiedJsonbColumn(column));
        }
        return value;
    }

    private void attachSqlMarkers(Map<String, Object> row, boolean afterAggregation, Database database) {
        if (sqlMarkers.isEmpty() || row == null) {
            return;
        }
        SqlEvalContext ctx = new SqlEvalContext(database, transactionId, tableAliases);
        for (SqlMarker sqlMarker : sqlMarkers) {
            if (sqlMarker.afterAggregation() != afterAggregation || row.containsKey(sqlMarker.key())) {
                continue;
            }
            try {
                Object value = SqlExpression.parse(sqlMarker.expressionText()).evaluate(row, ctx);
                row.put(sqlMarker.key(), value);
                row.put(mainTableName + "." + sqlMarker.key(), value);
            } catch (RuntimeException e) {
                LOGGER.debug("Could not evaluate SQL marker {}: {}", sqlMarker.key(), e.getMessage());
            }
        }
    }

    private void attachFunctionComputedValues(Map<String, Object> row) {
        if (functionCalls.isEmpty()) {
            return;
        }
        for (FunctionCall call : functionCalls) {
            Map<String, Object> bindings = new LinkedHashMap<>();
            List<String> names = new ArrayList<>(call.function().getParameters().keySet());
            for (int i = 0; i < names.size(); i++) {
                FunctionCall.Argument argument = call.arguments().get(i);
                Object value = argument.isColumn()
                        ? resolveFunctionColumnValue(row, argument.column()) : argument.literal();
                bindings.put(names.get(i), value);
            }
            Object result = FunctionBodyEvaluator.evaluate(call.function(), bindings,
                    QueryParser::parseDefaultLiteral);
            row.put(mainTableName + "." + call.resultKey(), result);
            row.put(call.resultKey(), result);
        }
    }

    private Object resolveFunctionColumnValue(Map<String, Object> row, String column) {
        if (row.containsKey(column)) {
            return row.get(column);
        }
        String qualified = mainTableName + "." + column;
        if (row.containsKey(qualified)) {
            return row.get(qualified);
        }
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(column) || entry.getKey().toLowerCase(Locale.ROOT)
                    .endsWith("." + column.toLowerCase(Locale.ROOT))) {
                return entry.getValue();
            }
        }
        return null;
    }

    private void applyJsonbExtractProjection(JsonbProjection projection,
            Map<String, Object> row, JsonbValue document) {
        switch (projection.kind()) {
            case EXTRACT -> row.put(projection.resultKey(),
                    document == null ? null : document.extract(projection.path()));
            case EXTRACT_TEXT -> row.put(projection.resultKey(),
                    document == null ? null : document.extractText(projection.path()));
            case HAS_KEY -> row.put(projection.resultKey(),
                    document != null && document.hasKey(projection.path()));
            default -> throw new IllegalStateException("Unreachable JSONB projection kind");
        }
    }

    private void applyJsonbTransformProjection(JsonbProjection projection,
            Map<String, Object> row, Object value, String jsonText) {
        switch (projection.kind()) {
            case JSONB_SET -> row.put(projection.resultKey(),
                    JsonbType.set(jsonText, projection.path(), projection.valueLiteral()));
            case ARRAY_CONCAT -> row.put(projection.resultKey(),
                    diesel.types.ArrayType.concat(value, diesel.types.ArrayType.coerceLike(
                            value, diesel.types.ArrayType.parse(projection.valueLiteral()))));
            case INET_SUBNET -> row.put(projection.resultKey(), diesel.types.InetType.contains(
                    diesel.types.TypeOperatorSql.unescape(projection.valueLiteral()), jsonText));
            case INET_SUPERNET -> row.put(projection.resultKey(), diesel.types.InetType.contains(
                    jsonText, diesel.types.TypeOperatorSql.unescape(projection.valueLiteral())));
            case INET_OVERLAP -> row.put(projection.resultKey(), diesel.types.InetType.overlaps(
                    jsonText, diesel.types.TypeOperatorSql.unescape(projection.valueLiteral())));
            case BIT_AND -> row.put(projection.resultKey(), diesel.types.BitType.and(
                    jsonText, diesel.types.TypeOperatorSql.bitValue(projection.valueLiteral())));
            case BIT_OR -> row.put(projection.resultKey(), diesel.types.BitType.or(
                    jsonText, diesel.types.TypeOperatorSql.bitValue(projection.valueLiteral())));
            case BIT_XOR -> row.put(projection.resultKey(), diesel.types.BitType.xor(
                    jsonText, diesel.types.TypeOperatorSql.bitValue(projection.valueLiteral())));
            case BIT_NOT -> row.put(projection.resultKey(), diesel.types.BitType.not(jsonText));
            default -> throw new IllegalStateException("Unreachable JSONB projection kind");
        }
    }

    private void attachJsonbComputedValues(Map<String, Object> row) {
        if (jsonbProjections.isEmpty()) {
            return;
        }
        JsonbValue document = null;
        boolean parsed = false;
        for (JsonbProjection projection : jsonbProjections) {
            if (projection.kind() == JsonbProjection.Kind.UUID_V4) {
                row.put(projection.resultKey(), UuidType.randomV4());
                continue;
            }
            if (projection.kind() == JsonbProjection.Kind.UUID_V7) {
                row.put(projection.resultKey(), UuidType.timeOrderedV7());
                continue;
            }
            Object value = jsonbRowValue(row, projection.column());
            if (value == null) {
                row.put(projection.resultKey(), null);
                continue;
            }
            String jsonText = value.toString();
            switch (projection.kind()) {
                case EXTRACT, EXTRACT_TEXT, HAS_KEY -> {
                    if (!parsed) {
                        document = parseJsonbDocument(jsonText);
                        parsed = true;
                    }
                    applyJsonbExtractProjection(projection, row, document);
                }
                default -> applyJsonbTransformProjection(projection, row, value, jsonText);
            }
        }
    }

    private static JsonbValue parseJsonbDocument(String text) {
        try {
            return JsonbValue.parse(text);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private boolean matchesActiveFts(Map<String, Object> row) {
        if (ftsPushedDown || activeFts.isEmpty()) {
            return true;
        }
        for (CompiledFts candidate : activeFts) {
            Object value = row.get(candidate.lookupKey);
            if (!(value instanceof CharSequence text) || !candidate.matcher.matches(text.toString(), candidate.query)) {
                return false;
            }
        }
        return true;
    }

    private void prepareFtsComputedValues(Table table) {
        ftsLanguage = activeFts.isEmpty() ? Language.EN : activeFts.get(0).matcher.language();
        List<RelevanceScorer> scorers = new ArrayList<>(activeFts.size());
        for (CompiledFts candidate : activeFts) {
            InvertedIndex stats = candidate.adapter != null
                    ? candidate.adapter.fullText().inverted()
                    : temporaryFtsIndex(table, candidate.lookupKey, candidate.matcher.language());
            scorers.add(new RelevanceScorer(stats, candidate.matcher.language()));
        }
        ftsScorers = List.copyOf(scorers);
        List<java.util.Set<String>> terms = new ArrayList<>(snippetFunctions.size());
        for (QueryParser.SnippetFunction function : snippetFunctions) {
            terms.add(RelevanceScorer.positiveTerms(TsQueryParser.parse(function.terms(), ftsLanguage, true)));
        }
        snippetTerms = List.copyOf(terms);
    }

    private InvertedIndex temporaryFtsIndex(Table table, String lookupKey, Language language) {
        InvertedIndex index = new InvertedIndex(language);
        if (table == null) {
            return index;
        }
        String unqualified = lookupKey.contains(".")
                ? lookupKey.substring(lookupKey.lastIndexOf('.') + 1) : lookupKey;
        List<Map<String, Object>> rows = table.getLiveRows();
        for (int i = 0; i < rows.size(); i++) {
            Object value = rows.get(i).get(lookupKey);
            if (value == null) {
                value = rows.get(i).get(unqualified);
            }
            if (value instanceof CharSequence text) {
                index.add(text.toString(), i);
            }
        }
        return index;
    }

    private void attachFtsComputedValues(Map<String, Object> row) {
        if (activeFts.isEmpty() && snippetFunctions.isEmpty()) {
            return;
        }
        if (!activeFts.isEmpty()) {
            double score = 0.0;
            for (int i = 0; i < activeFts.size(); i++) {
                CompiledFts candidate = activeFts.get(i);
                Object value = row.get(candidate.lookupKey);
                if (value instanceof CharSequence text) {
                    score += ftsScorers.get(i).score(text.toString(), candidate.query);
                }
            }
            row.put(FTS_RELEVANCE_KEY, score);
        }
        for (int i = 0; i < snippetFunctions.size(); i++) {
            QueryParser.SnippetFunction function = snippetFunctions.get(i);
            String lookupKey = resolveSnippetLookupKey(function.column());
            Object value = row.get(lookupKey);
            if (value == null && function.column().contains(".")) {
                value = row.get(function.column().split("\\.", 2)[1]);
            }
            String text = value instanceof CharSequence sequence ? sequence.toString() : "";
            row.put(function.resultKey(),
                    new Highlighter().highlight(text, snippetTerms.get(i), ftsLanguage, function.maxLength()));
        }
    }

    private String resolveSnippetLookupKey(String column) {
        if (column.contains(".")) {
            String[] parts = column.split("\\.", 2);
            String resolved = resolveTableOrAlias(parts[0]);
            if (resolved != null) {
                return resolved + "." + parts[1];
            }
        }
        return normalizeColumnName(column, mainTableName);
    }

    private List<Map<String, Object>> getIndexedRows(Table table, List<QueryParser.Condition> conditions, String tableName, Map<String, Class<?>> combinedColumnTypes) {
        return getIndexedRows(table, conditions, tableName, combinedColumnTypes, true);
    }

    private List<Map<String, Object>> getIndexedRowsForJoin(Table table, List<QueryParser.Condition> conditions, String tableName, Map<String, Class<?>> combinedColumnTypes) {
        boolean hasPushed = pushedJoinConditions != null && pushedJoinConditions.containsKey(tableName);
        return getIndexedRows(table, conditions, tableName, combinedColumnTypes, !hasPushed);
    }

    private List<Map<String, Object>> getIndexedRows(Table table, List<QueryParser.Condition> conditions, String tableName, Map<String, Class<?>> combinedColumnTypes, boolean allowIndexOnly) {
        if (conditions == null || conditions.isEmpty()) {
            return null;
        }
        if (hasOrConditions(conditions)) {
            return null;
        }

        List<Set<Integer>> indexedSets = collectIndexRowSets(conditions, table, tableName);
        List<Integer> compositeRows = lookupCompositeIndex(table, conditions, tableName);

        if (indexedSets.isEmpty() && (compositeRows == null || compositeRows.isEmpty())) {
            return null;
        }

        Set<Integer> result = intersectIndexedResults(indexedSets, compositeRows);
        if (result.isEmpty()) {
            return Collections.emptyList();
        }

        List<Integer> sortedResult = new ArrayList<>(result);
        Collections.sort(sortedResult);

        List<Map<String, Object>> coveredRows = allowIndexOnly
                ? tryCoveringIndex(table, new LinkedHashSet<>(sortedResult), conditions, tableName) : null;
        if (coveredRows != null) {
            return coveredRows;
        }

        return collectRowsFromIndices(table, sortedResult);
    }

    private boolean hasOrConditions(List<QueryParser.Condition> conditions) {
        for (QueryParser.Condition condition : conditions) {
            if (Objects.equals(condition.conjunction, SqlKeywords.OR)) {
                return true;
            }
        }
        return false;
    }

    private record ExpressionIndexMatch(String canonicalKey, String hiddenKey, Index index) {
    }

    private ExpressionIndexMatch expressionIndexFor(Table table, String rawColumn) {
        String unqualified = rawColumn.contains(".")
                ? rawColumn.substring(rawColumn.lastIndexOf('.') + 1) : rawColumn;
        if (!unqualified.startsWith(FUNCTION_PREFIX)) {
            return null;
        }
        for (FunctionCall call : functionCalls) {
            if (!call.resultKey().equals(unqualified) || call.arguments().size() != 1
                    || !call.arguments().get(0).isColumn()
                    || !FunctionInliningRewriter.isInlinable(call.function())) {
                continue;
            }
            String canonicalKey = FunctionInliningRewriter.expressionKey(
                    call.function().getName(), call.arguments().get(0).column());
            Index index = table.getExpressionIndex(canonicalKey);
            if (index == null) {
                return null;
            }
            return new ExpressionIndexMatch(canonicalKey, table.getExpressionIndexColumn(canonicalKey), index);
        }
        return null;
    }

    private static final class IndexLookupTarget {
        final Index index;
        final String column;

        IndexLookupTarget(Index index, String column) {
            this.index = index;
            this.column = column;
        }
    }

    private IndexLookupTarget resolveIndexTarget(Table table, String unqualifiedColumn) {
        Index index = table.getIndex(unqualifiedColumn);
        ExpressionIndexMatch expressionMatch = expressionIndexFor(table, unqualifiedColumn);
        if (expressionMatch != null) {
            index = expressionMatch.index();
            unqualifiedColumn = expressionMatch.hiddenKey();
        }
        if (index == null && expressionMatch == null && table.hasClusteredIndex()
                && unqualifiedColumn.equals(table.getClusteredIndexColumn())) {
            index = table.getClusteredIndex();
        }
        return index == null ? null : new IndexLookupTarget(index, unqualifiedColumn);
    }

    private List<Set<Integer>> collectIndexRowSets(List<QueryParser.Condition> conditions, Table table, String tableName) {
        List<Set<Integer>> indexedSets = new ArrayList<>();
        for (QueryParser.Condition condition : conditions) {
            if (!isCoverableCondition(condition)) {
                continue;
            }
            String columnName = normalizeColumnName(condition.column, tableName);
            IndexLookupTarget target = resolveIndexTarget(table, normalizeColumnKey(columnName, tableName));
            if (target == null) {
                continue;
            }
            List<Integer> rowIndices = lookupIndex(target.index, condition, tableName, target.column, table);
            if (rowIndices != null && !rowIndices.isEmpty()) {
                indexedSets.add(new LinkedHashSet<>(rowIndices));
                lastIndexLookupCount++;
            }
        }
        return indexedSets;
    }

    private Set<Integer> intersectIndexedResults(List<Set<Integer>> indexedSets, List<Integer> compositeRows) {
        Set<Integer> result;
        if (!indexedSets.isEmpty()) {
            indexedSets.sort(Comparator.comparingInt(Set::size));
            result = new LinkedHashSet<>(indexedSets.get(0));
            for (int i = 1; i < indexedSets.size(); i++) {
                result.retainAll(indexedSets.get(i));
            }
            if (result.isEmpty()) {
                return result;
            }
            if (compositeRows != null && !compositeRows.isEmpty()) {
                result.retainAll(new LinkedHashSet<>(compositeRows));
            }
        } else {
            result = new LinkedHashSet<>(compositeRows);
        }
        return result;
    }

    private List<Map<String, Object>> collectRowsFromIndices(Table table, List<Integer> sortedResult) {
        List<Map<String, Object>> indexedRows = new ArrayList<>(sortedResult.size());
        int tableSize = table.getRawRowCount();
        // Per-index O(1) mirror reads instead of materializing the whole table
        // via getRows(): index lookups (e.g. scalar-subquery fan-out) resolve
        // one row per execution and pay an O(table) scan for it otherwise.
        for (int idx : sortedResult) {
            if (idx >= 0 && idx < tableSize && table.isRowVisibleToReader(idx)) {
                Map<String, Object> physicalRow = table.readPhysicalRow(idx);
                lastHeapRowReads++;
                if (physicalRow != null) {
                    indexedRows.add(table.getVisibleRowForReader(idx, physicalRow));
                }
            }
        }
        return indexedRows;
    }

    /**
     * Attempts to use a composite index for multi-column WHERE conditions.
     * Returns the matching row indices, or null if no composite index applies.
     */
    private Map<String, Object> collectCompositeEqualityColumns(
            Table table, List<QueryParser.Condition> conditions, String tableName) {
        // Collect AND-connected equality conditions
        Map<String, Object> equalityColumns = new LinkedHashMap<>();
        ConditionEvaluator evaluator = new ConditionEvaluator();
        for (QueryParser.Condition condition : conditions) {
            if (!isCoverableCondition(condition) || condition.operator != QueryParser.Operator.EQUALS
                    || condition.value == null) {
                continue;
            }
            String columnName = normalizeColumnName(condition.column, tableName);
            if (columnName == null) {
                continue;
            }
            String unqualified = normalizeColumnKey(columnName, tableName);
            // Convert condition value to the column's actual type so it matches
            // the typed keys stored in the composite index (e.g. Integer→Long).
            Class<?> colType = table.getColumnTypes().get(unqualified);
            Object converted = colType != null
                    ? evaluator.convertConditionValue(condition.value, unqualified, colType)
                    : condition.value;
            equalityColumns.put(unqualified, converted);
        }
        return equalityColumns;
    }

    private List<Object> buildCompositeKey(CompositeBTreeIndex compIndex, Map<String, Object> equalityColumns) {
        List<String> compCols = compIndex.getColumns();
        if (compCols.size() > equalityColumns.size()) {
            return null;
        }
        // Check if all composite columns are in the equality conditions
        List<Object> compositeKey = new ArrayList<>(compCols.size());
        for (String col : compCols) {
            if (!equalityColumns.containsKey(col)) {
                return null;
            }
            compositeKey.add(equalityColumns.get(col));
        }
        return compositeKey;
    }

    private List<Integer> lookupCompositeIndex(Table table, List<QueryParser.Condition> conditions, String tableName) {
        Map<String, Object> equalityColumns = collectCompositeEqualityColumns(table, conditions, tableName);
        if (equalityColumns.size() < 2) return null;

        // Find best matching composite index
        for (Map.Entry<String, Index> entry : table.getIndexes().entrySet()) {
            if (entry.getValue() instanceof CompositeBTreeIndex compIndex) {
                List<Object> compositeKey = buildCompositeKey(compIndex, equalityColumns);
                if (compositeKey != null) {
                    return compIndex.search(compositeKey);
                }
            }
        }
        return null;
    }

    /**
     * Attempts to use a covering index to avoid table row lookups.
     * Returns covered rows, or null if covering index cannot be used.
     */
    private Set<String> collectRequiredSelectColumns() {
        Set<String> requiredColumns = new HashSet<>();
        if (columns != null) {
            for (String col : columns) {
                if (!col.contains("(") && !col.equals("*")) {
                    requiredColumns.add(col);
                }
            }
        }
        return requiredColumns;
    }

    private Set<String> collectUpperSelectColumns(Set<String> requiredColumns) {
        Set<String> upperColumns = new HashSet<>();
        for (String column : requiredColumns) {
            String simple = column.contains(".") ? column.substring(column.lastIndexOf('.') + 1) : column;
            upperColumns.add(simple.trim().toUpperCase(Locale.ROOT));
        }
        return upperColumns;
    }

    private List<Map<String, Object>> tryCoveringIndexScan(Table table, Set<Integer> rowIndices,
            Index index, Set<String> requiredColumns, Set<String> upperColumns) {
        if (index instanceof CoveringIndex coveringIndex
                && (coveringIndex.coversColumns(requiredColumns) || coveringIndex.coversColumns(upperColumns))) {
            List<Map<String, Object>> coveredRows = IndexOnlyScanExecutor.scan(table, coveringIndex, rowIndices);
            lastIndexOnlyScanCount++;
            return coveredRows;
        }
        return null;
    }

    private List<Map<String, Object>> tryUniqueIndexProjection(Table table, Set<Integer> rowIndices,
            Index index, QueryParser.Condition condition, String unqualified, Set<String> upperColumns) {
        boolean uniqueKey = index instanceof UniqueIndex || index == table.getClusteredIndex();
        boolean singleProjectedKey = upperColumns.size() == 1
                && upperColumns.contains(unqualified.toUpperCase(Locale.ROOT));
        if (!uniqueKey || !singleProjectedKey || condition.operator != QueryParser.Operator.EQUALS
                || condition.value == null) {
            return null;
        }
        Class<?> columnType = table.getColumnTypes().get(unqualified);
        Object key = new ConditionEvaluator().convertConditionValue(condition.value, unqualified, columnType);
        List<Map<String, Object>> coveredRows = new ArrayList<>(rowIndices.size());
        int tableSize = table.getRawRowCount();
        for (int idx : rowIndices) {
            if (idx >= 0 && idx < tableSize && table.isRowVisibleToReader(idx)) {
                Map<String, Object> covered = new HashMap<>();
                covered.put(unqualified.toUpperCase(Locale.ROOT), key);
                coveredRows.add(table.getVisibleRowForReader(idx, covered));
            }
        }
        lastIndexOnlyScanCount++;
        return coveredRows;
    }

    private List<Map<String, Object>> tryCoveringForCondition(Table table, Set<Integer> rowIndices,
            QueryParser.Condition condition, String tableName,
            Set<String> requiredColumns, Set<String> upperColumns) {
        String columnName = normalizeColumnName(condition.column, tableName);
        if (columnName == null) {
            return null;
        }
        String unqualified = normalizeColumnKey(columnName, tableName);
        Index index = table.getIndex(unqualified);
        if (index == null && table.hasClusteredIndex()
                && unqualified.equalsIgnoreCase(table.getClusteredIndexColumn())) {
            index = table.getClusteredIndex();
        }
        List<Map<String, Object>> coveredRows =
                tryCoveringIndexScan(table, rowIndices, index, requiredColumns, upperColumns);
        if (coveredRows != null) {
            return coveredRows;
        }
        return tryUniqueIndexProjection(table, rowIndices, index, condition, unqualified, upperColumns);
    }

    private List<Map<String, Object>> tryCoveringIndex(Table table, Set<Integer> rowIndices,
                                                          List<QueryParser.Condition> conditions, String tableName) {
        Set<String> requiredColumns = collectRequiredSelectColumns();
        if (requiredColumns.isEmpty()) {
            return null;
        }
        Set<String> upperColumns = collectUpperSelectColumns(requiredColumns);
        for (QueryParser.Condition condition : conditions) {
            if (!isCoverableCondition(condition)) {
                continue;
            }
            List<Map<String, Object>> coveredRows = tryCoveringForCondition(
                    table, rowIndices, condition, tableName, requiredColumns, upperColumns);
            if (coveredRows != null) {
                return coveredRows;
            }
        }
        return null;
    }

    private boolean isCoverableCondition(QueryParser.Condition condition) {
        return !condition.isGrouped() && !condition.isColumnComparison() && !condition.not;
    }

    /**
     * Performs an index lookup for a single WHERE condition.  Returns the
     * matching row indices, or {@code null} if the condition cannot use an
     * index.
     */
    private List<Integer> lookupIndexInValues(Index index, QueryParser.Condition condition,
            String tableName, String unqualifiedColumn, Class<?> colType, ConditionEvaluator evaluator) {
        List<Integer> rowIndices = new ArrayList<>();
        for (Object inValue : condition.inValues) {
            Object val = colType != null ? evaluator.convertConditionValue(inValue, unqualifiedColumn, colType) : inValue;
            rowIndices.addAll(index.search(val));
        }
        LOGGER.debug("Used index on {}.{} for IN condition, found {} rows",
                tableName, unqualifiedColumn, rowIndices.size());
        return rowIndices;
    }

    private List<Integer> lookupBTreeRangeForCondition(BTreeIndex bTreeIndex, QueryParser.Condition condition,
            String tableName, String unqualifiedColumn, Class<?> colType, ConditionEvaluator evaluator) {
        // Convert condition value for range searches too.
        if (colType != null && condition.value != null) {
            Object converted = evaluator.convertConditionValue(condition.value, unqualifiedColumn, colType);
            QueryParser.Condition adjusted = new QueryParser.Condition(condition.column, converted, condition.operator, condition.conjunction, condition.not);
            return lookupBTreeRange(bTreeIndex, adjusted, tableName, unqualifiedColumn);
        }
        return lookupBTreeRange(bTreeIndex, condition, tableName, unqualifiedColumn);
    }

    private List<Integer> lookupIndex(Index index, QueryParser.Condition condition, String tableName, String unqualifiedColumn, Table table) {
        // Convert condition value to the column's actual type so it matches
        // the typed keys stored in the index (e.g. parsed Integer → stored Long).
        Class<?> colType = table.getColumnTypes().get(unqualifiedColumn);
        ConditionEvaluator evaluator = new ConditionEvaluator();
        if (condition.operator == QueryParser.Operator.IS_NULL && index instanceof BitmapIndexAdapter bitmap) {
            List<Integer> nullRows = bitmap.search(null);
            LOGGER.debug("Used bitmap NULL bitmap on {}.{}, found {} rows",
                    tableName, unqualifiedColumn, nullRows.size());
            return nullRows;
        }
        if (condition.operator == QueryParser.Operator.EQUALS && condition.value != null) {
            Object val = colType != null ? evaluator.convertConditionValue(condition.value, unqualifiedColumn, colType) : condition.value;
            List<Integer> rowIndices = index.search(val);
            LOGGER.debug("Used index on {}.{} for EQUALS condition, found {} rows",
                    tableName, unqualifiedColumn, rowIndices.size());
            return rowIndices;
        }
        if (condition.isInOperator() && condition.inValues != null) {
            return lookupIndexInValues(index, condition, tableName, unqualifiedColumn, colType, evaluator);
        }
        if (index instanceof BTreeIndex bTreeIndex) {
            return lookupBTreeRangeForCondition(bTreeIndex, condition, tableName, unqualifiedColumn, colType, evaluator);
        }
        return null;
    }

    /**
     * Handles range lookups ({@code <}, {@code >}, {@code <=}, {@code >=})
     * on a BTree index.
     */
    private List<Integer> lookupBTreeRange(BTreeIndex bTreeIndex, QueryParser.Condition condition, String tableName, String unqualifiedColumn) {
        return switch (condition.operator) {
            case LESS_THAN -> {
                List<Integer> r = bTreeIndex.rangeSearchHighParallel(condition.value);
                LOGGER.debug("Used BTree index on {}.{} for < {}, found {} rows",
                        tableName, unqualifiedColumn, condition.value, r.size());
                yield r;
            }
            case LESS_THAN_OR_EQUALS -> {
                List<Integer> r = bTreeIndex.rangeSearchHighParallel(condition.value);
                LOGGER.debug("Used BTree index on {}.{} for <= {}, found {} rows",
                        tableName, unqualifiedColumn, condition.value, r.size());
                yield r;
            }
            case GREATER_THAN -> {
                List<Integer> r = bTreeIndex.rangeSearchLowParallel(condition.value);
                LOGGER.debug("Used BTree index on {}.{} for > {}, found {} rows",
                        tableName, unqualifiedColumn, condition.value, r.size());
                yield r;
            }
            case GREATER_THAN_OR_EQUALS -> {
                List<Integer> r = bTreeIndex.rangeSearchLowParallel(condition.value);
                LOGGER.debug("Used BTree index on {}.{} for >= {}, found {} rows",
                        tableName, unqualifiedColumn, condition.value, r.size());
                yield r;
            }
            default -> null;
        };
    }

    private boolean valuesEqual(Object left, Object right) {
        return valuesEqual(left, right, false);
    }

    /**
     * Equality check honoring a CASE_INSENSITIVE collation (prompt4 #49): when
     * {@code caseInsensitive} is true and both operands are Strings the
     * comparison uses {@link String#equalsIgnoreCase}; every other type keeps
     * the exact-equality semantics of the two-argument overload.
     */
    private boolean valuesEqual(Object left, Object right, boolean caseInsensitive) {
        if (left == null || right == null) {
            return false;
        }
        if (left instanceof Float lf && right instanceof Float rf) {
            return Math.abs(lf - rf) < 1e-7;
        } else if (left instanceof Double ld && right instanceof Double rd) {
            return Math.abs(ld - rd) < 1e-7;
        } else if (left instanceof BigDecimal lbd && right instanceof BigDecimal rbd) {
            return lbd.compareTo(rbd) == 0;
        } else if (caseInsensitive && left instanceof String ls && right instanceof String rs) {
            return ls.equalsIgnoreCase(rs);
        } else if (left.getClass() == right.getClass()) {
            return left.equals(right);
        }
        return String.valueOf(left).equals(String.valueOf(right));
    }

    /**
     * Whether the (already table-normalized, {@code TABLE.COLUMN}) column
     * carries the CASE_INSENSITIVE collation (prompt4 #49).
     */
    private static boolean isCaseInsensitiveColumn(String normalizedColumn, Map<String, Table> tables) {
        int dot = normalizedColumn.indexOf('.');
        if (dot < 0 || dot + 1 >= normalizedColumn.length()) {
            return false;
        }
        Table t = tables.get(normalizedColumn.substring(0, dot));
        return t != null && t.isCaseInsensitiveColumn(normalizedColumn.substring(dot + 1));
    }

    private Map<String, Object> flattenJoinedRow(Map<String, Map<String, Object>> joinedRow) {
        int capacity = 1;
        for (Map<String, Object> row : joinedRow.values()) {
            capacity += row.size();
        }
        Map<String, Object> flattened = HashMap.newHashMap(capacity);
        for (Map.Entry<String, Map<String, Object>> tableEntry : joinedRow.entrySet()) {
            String tableName = tableEntry.getKey();
            flattenInto(flattened, tableEntry.getValue(), tableName);
        }
        return flattened;
    }

    /**
     * Flattens two plain table rows under their table prefixes into a single
     * row map in one allocation. Used by the hash-join probe loop, which only
     * ever deals with a (probe, build) pair.
     */
    private Map<String, Object> flattenJoinedPair(Map<String, Object> leftRow, String leftTable,
                                                  Map<String, Object> rightRow, String rightTable) {
        Map<String, Object> flat = HashMap.newHashMap(leftRow.size() + rightRow.size());
        flattenInto(flat, leftRow, leftTable);
        flattenInto(flat, rightRow, rightTable);
        return flat;
    }

    private void flattenInto(Map<String, Object> target, Map<String, Object> row, String tableName) {
        for (Map.Entry<String, Object> columnEntry : row.entrySet()) {
            target.put(tableName + "." + columnEntry.getKey(), columnEntry.getValue());
        }
    }

    /**
     * Prompt4 #133: fused parallel scan+aggregation is opt-in and deliberately
     * narrow — aggregates are computed over the raw visible rows of each range,
     * so a WHERE filter cannot be applied before aggregation. Everything else
     * keeps the proven sequential or vectorized aggregate path.
     */
    private boolean hasUnsupportedFastPathFeatures(Table table) {
        return !joins.isEmpty() || derivedMainTable != null
                || !windowFunctions.isEmpty() || !havingConditions.isEmpty()
                || !ftsPredicates.isEmpty() || !snippetFunctions.isEmpty()
                || !jsonbPredicates.isEmpty() || !jsonbProjections.isEmpty()
                || !functionCalls.isEmpty() || table.getColumns().isEmpty()
                || table.getStorage() instanceof AvroRowStorage;
    }

    private boolean areParallelAggregatesSupported() {
        for (QueryParser.AggregateFunction agg : aggregates) {
            if (agg.subQuery != null || !vectorizedAggregateFunction(agg.functionName)) {
                return false;
            }
            if (agg.column == null) {
                if (!SqlKeywords.COUNT.equalsIgnoreCase(agg.functionName)) {
                    return false;
                }
            } else if (normalizeColumnName(agg.column, mainTableName) == null) {
                return false;
            }
        }
        return true;
    }

    private boolean areGroupByColumnsResolvable() {
        for (String column : groupBy) {
            if (normalizeColumnName(column, mainTableName) == null) {
                return false;
            }
        }
        return true;
    }

    private boolean parallelAggregateEligible(Table table) {
        Database database = table.getDatabase();
        if (!sqlMarkers.isEmpty() || !ConfigLoader.getParallelAggregationEnabled() || database == null
                || database.getMaxParallelWorkers() <= 1
                || aggregates.isEmpty() || !conditions.isEmpty()
                || !groupBySubQueries.isEmpty() || hasUnsupportedFastPathFeatures(table)) {
            return false;
        }
        if (!areParallelAggregatesSupported() || !areGroupByColumnsResolvable()) {
            return false;
        }
        AccessPath path = chooseAccessPath(table, mainTableName);
        if (path != null && path.getType() != AccessPath.Type.SEQ_SCAN) {
            return false;
        }
        return parallelDecision(table, path).parallel();
    }

    private List<Map<String, Object>> parallelAggregateRows(Table table,
            Map<String, Class<?>> combinedColumnTypes) {
        List<PartialAggregate.Spec> specs = new ArrayList<>(aggregates.size());
        for (QueryParser.AggregateFunction agg : aggregates) {
            String rawColumn = agg.column == null ? null : rawColumnName(agg.column);
            String normalized = agg.column == null ? null : normalizeColumnName(agg.column, mainTableName);
            specs.add(new PartialAggregate.Spec(agg.functionName, rawColumn,
                    agg.alias != null ? agg.alias : agg.toString(),
                    normalized == null ? null : combinedColumnTypes.get(normalized)));
        }
        List<String> groupColumns = new ArrayList<>(groupBy.size());
        List<String> groupOutputs = new ArrayList<>(groupBy.size());
        for (String column : groupBy) {
            groupColumns.add(rawColumnName(column));
            groupOutputs.add(normalizeColumnName(column, mainTableName));
        }
        List<String> selectedColumns = new ArrayList<>(columns.size());
        for (String column : columns) {
            selectedColumns.add(normalizeColumnName(column, mainTableName));
        }
        int workers = Math.max(1, table.getDatabase().getMaxParallelWorkers());
        List<PartialAggregate> parts = ParallelAggregationExecutor.aggregate(table, workers,
                () -> new PartialAggregate(specs, groupColumns, groupOutputs));
        List<Map<String, Object>> rows = GatherNode.mergeAggregates(parts, specs, groupOutputs, selectedColumns);
        if (!groupBy.isEmpty()) {
            initializeGroupAggregateKeys();
        }
        return rows;
    }

    private static String rawColumnName(String column) {
        int dot = column.lastIndexOf('.');
        String raw = dot < 0 ? column : column.substring(dot + 1);
        return raw.trim();
    }

    /**
     * Prompt4 #136: the bitmap scan is opt-in and deliberately narrow — one
     * ordinary table whose WHERE conditions are all simple predicates on
     * bitmap-indexed columns. Joins, derived tables, grouped predicates,
     * subqueries, column comparisons, functions, Avro pushdown and other
     * executors keep the proven row-at-a-time path.
     */
    private boolean bitmapScanEligible(Table table) {
        if (!ConfigLoader.getBitmapScanEnabled() || table == null
                || hasUnsupportedFastPathFeatures(table) || conditions.isEmpty()) {
            return false;
        }
        for (QueryParser.Condition condition : conditions) {
            if (bitmapConditionBitmap(table, condition) == null) {
                return false;
            }
        }
        return true;
    }

    private boolean isBitmapSupportedCondition(QueryParser.Condition condition) {
        if (condition == null || condition.isGrouped() || condition.isColumnComparison()
                || condition.isSubQueryCondition() || condition.operator == null) {
            return false;
        }
        QueryParser.Operator operator = condition.operator;
        if (operator != QueryParser.Operator.EQUALS && operator != QueryParser.Operator.NOT_EQUALS
                && operator != QueryParser.Operator.IN && operator != QueryParser.Operator.IS_NULL
                && operator != QueryParser.Operator.IS_NOT_NULL) {
            return false;
        }
        if ((operator == QueryParser.Operator.EQUALS || operator == QueryParser.Operator.NOT_EQUALS)
                && condition.value == null) {
            return false;
        }
        return operator != QueryParser.Operator.IN || condition.inValues != null;
    }

    private BitSet computeBitmapBits(QueryParser.Condition condition, BitmapIndexAdapter bitmapAdapter,
            int rowCount, String unqualified, Class<?> colType) {
        QueryParser.Operator operator = condition.operator;
        ConditionEvaluator evaluator = new ConditionEvaluator();
        if (operator == QueryParser.Operator.IS_NULL) {
            return BitmapOperations.valueBits(bitmapAdapter.bitmap(), null);
        }
        if (operator == QueryParser.Operator.IS_NOT_NULL) {
            return BitmapOperations.notBits(BitmapOperations.valueBits(bitmapAdapter.bitmap(), null), rowCount);
        }
        BitSet result;
        if (operator == QueryParser.Operator.IN) {
            result = new BitSet(rowCount);
            for (Object inValue : condition.inValues) {
                Object converted = colType != null
                        ? evaluator.convertConditionValue(inValue, unqualified, colType) : inValue;
                result = BitmapOperations.orBits(result,
                        BitmapOperations.valueBits(bitmapAdapter.bitmap(), converted));
            }
        } else {
            Object converted = colType != null
                    ? evaluator.convertConditionValue(condition.value, unqualified, colType) : condition.value;
            result = BitmapOperations.valueBits(bitmapAdapter.bitmap(), converted);
            if (operator == QueryParser.Operator.NOT_EQUALS) {
                result = BitmapOperations.notBits(result, rowCount);
            }
        }
        return result;
    }

    /**
     * Builds a length-normalised bitmap for one WHERE predicate. Returns null
     * when the predicate cannot be served by a bitmap index.
     */
    private BitSet bitmapConditionBitmap(Table table, QueryParser.Condition condition) {
        if (!isBitmapSupportedCondition(condition)) {
            return null;
        }
        String columnName = normalizeColumnName(condition.column, mainTableName);
        String unqualified = normalizeColumnKey(columnName, mainTableName);
        Index index = table.getIndex(unqualified);
        if (!(index instanceof BitmapIndexAdapter bitmapAdapter)) {
            return null;
        }
        int rowCount = Math.max(0, table.getRawRowCount());
        BitSet result = computeBitmapBits(condition, bitmapAdapter, rowCount, unqualified,
                table.getColumnTypes().get(unqualified));
        if (condition.not) {
            result = BitmapOperations.notBits(result, rowCount);
        }
        return result;
    }

    /**
     * Prompt4 #136: combines the bitmap predicates with SQL precedence
     * (AND inside a segment, OR between segments) and fetches the matching
     * rows. A null result means the predicate shape was not eligible.
     */
    private List<Map<String, Object>> bitmapMainRows(Table table) {
        BitSet segment = null;
        BitSet result = null;
        for (QueryParser.Condition condition : conditions) {
            BitSet bitmap = bitmapConditionBitmap(table, condition);
            if (bitmap == null) {
                return null;
            }
            if (segment == null) {
                segment = bitmap;
            } else if (SqlKeywords.OR.equals(condition.conjunction)) {
                result = result == null ? segment : BitmapOperations.orBits(result, segment);
                segment = bitmap;
            } else {
                segment = BitmapOperations.andBits(segment, bitmap);
            }
        }
        if (segment != null) {
            result = result == null ? segment : BitmapOperations.orBits(result, segment);
        }
        if (result == null) {
            return null;
        }
        List<Integer> rowIds = BitmapScanExecutor.rowIdList(result);
        return collectRowsFromIndices(table, rowIds);
    }

    /**
     * Prompt4 #132: the parallel scan is opt-in and deliberately narrow — one
     * ordinary table, no join/derived table/window/HAVING/FTS/JSONB/function
     * calls, no Avro pushdown and no index/bitmap access path. Everything else
     * keeps the proven sequential main-row production.
     */
    private boolean parallelScanEligible(Table table) {
        Database database = table.getDatabase();
        if (!ConfigLoader.getParallelScanEnabled() || database == null
                || database.getMaxParallelWorkers() <= 1
                || hasUnsupportedFastPathFeatures(table)) {
            return false;
        }
        AccessPath path = chooseAccessPath(table, mainTableName);
        if (path != null && path.getType() != AccessPath.Type.SEQ_SCAN) {
            return false;
        }
        return parallelDecision(table, path).parallel();
    }

    private List<Map<String, Object>> parallelMainRows(Table table) {
        int workers = Math.max(1, table.getDatabase().getMaxParallelWorkers());
        List<List<Map<String, Object>>> parts = PartitionAwareParallelScan.partitionCount(table) > 0
                ? PartitionAwareParallelScan.scan(table, workers)
                : ParallelScanExecutor.scan(table, workers);
        return GatherNode.gather(parts);
    }

    private ParallelCostModel.Decision parallelDecision(Table table, AccessPath path) {
        Database database = table.getDatabase();
        int workers = database == null ? 1 : Math.max(1, database.getMaxParallelWorkers());
        ParallelCostModel.Decision decision =
                ParallelCostModel.fromConfig().choose(table, COST_ESTIMATOR, path, workers);
        lastParallelDecision = decision;
        return decision;
    }

    private static int parallelRangeCount(Table table, int workers) {
        int partitions = PartitionAwareParallelScan.partitionCount(table);
        return partitions > 0 ? partitions : RangeSplitter.split(table.getRawRowCount(), workers).size();
    }

    /**
     * Prompt4 #127: the columnar path is opt-in and deliberately narrow — a
     * single ordinary table with only simple scalar comparisons in WHERE.
     * Everything else keeps the proven row-at-a-time execution path.
     */
    private boolean vectorizedShapeEligible(Table table) {
        if (!vectorizedExecutionEnabled() || hasUnsupportedFastPathFeatures(table)) {
            return false;
        }
        for (Class<?> type : table.getColumnTypes().values()) {
            if (!vectorizedTypeSupported(type)) {
                return false;
            }
        }
        return true;
    }

    private static boolean vectorizedTypeSupported(Class<?> type) {
        return type == null || type == String.class || type == CharSequence.class
                || type == int.class || type == Integer.class
                || type == short.class || type == Short.class || type == byte.class || type == Byte.class
                || type == long.class || type == Long.class
                || type == double.class || type == Double.class
                || type == float.class || type == Float.class;
    }

    private VectorizedExpression combineVectorizedOrSegment(
            VectorizedExpression orPart, VectorizedExpression andPart) {
        if (andPart == null) {
            return null;
        }
        return orPart == null ? andPart : VectorizedExpression.or(orPart, andPart);
    }

    private VectorizedExpression compileVectorizedConditions(List<QueryParser.Condition> list, Table table) {
        VectorizedExpression orPart = null;
        VectorizedExpression andPart = null;
        for (int i = 0; i < list.size(); i++) {
            QueryParser.Condition condition = list.get(i);
            if (i > 0 && Objects.equals(condition.conjunction, SqlKeywords.OR)) {
                orPart = combineVectorizedOrSegment(orPart, andPart);
                if (orPart == null) {
                    return null;
                }
                andPart = null;
            }
            VectorizedExpression term = compileVectorizedCondition(condition, table);
            if (term == null) {
                return null;
            }
            andPart = andPart == null ? term : VectorizedExpression.and(andPart, term);
        }
        return combineVectorizedOrSegment(orPart, andPart);
    }

    private VectorizedExpression compileVectorizedCondition(QueryParser.Condition condition, Table table) {
        if (condition.not || condition.isGrouped()) {
            return condition.isGrouped() && !condition.not
                    ? compileVectorizedConditions(condition.subConditions, table) : null;
        }
        if (condition.value == null || condition.rightColumn != null || condition.subQuery != null
                || condition.inValues != null) {
            return null;
        }
        String column = vectorizedColumnName(condition.column, table);
        if (column == null || table.isCaseInsensitiveColumn(column)) {
            return null;
        }
        VectorizedExpression left = VectorizedExpression.column(column);
        return switch (condition.operator) {
            case EQUALS -> VectorizedExpression.equalTo(left, condition.value);
            case LESS_THAN -> VectorizedExpression.lessThan(left, condition.value);
            case GREATER_THAN -> VectorizedExpression.greaterThan(left, condition.value);
            default -> null;
        };
    }

    private String vectorizedColumnName(String raw, Table table) {
        if (raw == null) {
            return null;
        }
        String name = raw;
        int dot = raw.lastIndexOf('.');
        if (dot >= 0) {
            String qualifier = raw.substring(0, dot);
            if (!qualifier.equalsIgnoreCase(mainTableName)
                    && !qualifier.equalsIgnoreCase(table.getName())) {
                return null;
            }
            name = raw.substring(dot + 1);
        }
        for (String column : table.getColumns()) {
            if (column.equalsIgnoreCase(name)) {
                return column;
            }
        }
        return null;
    }

    private boolean vectorizedExecutionEnabled() {
        return "vectorized".equals(ConfigLoader.getExecutorMode());
    }

    /**
     * Prompt4 #128: the aggregate path stays as narrow as the #127 scan path —
     * a single ordinary table, supported scalar WHERE comparisons, no HAVING /
     * joins / subqueries / window functions / Avro, and only SUM/AVG/COUNT/
     * MIN/MAX over supported column types. Everything else keeps the original
     * row-at-a-time GROUP BY and aggregate pipeline.
     */
    private boolean areVectorizedAggregatesSupported(Table table) {
        for (QueryParser.AggregateFunction agg : aggregates) {
            if (agg.subQuery != null || !vectorizedAggregateFunction(agg.functionName)) {
                return false;
            }
            if (agg.column == null) {
                if (!SqlKeywords.COUNT.equalsIgnoreCase(agg.functionName)) {
                    return false;
                }
            } else {
                String column = vectorizedColumnName(agg.column, table);
                if (column == null || !vectorizedTypeSupported(table.getColumnTypes().get(column))) {
                    return false;
                }
            }
        }
        return true;
    }

    private boolean areVectorizedGroupByColumnsSupported(Table table) {
        for (String column : groupBy) {
            String name = vectorizedColumnName(column, table);
            if (name == null || !vectorizedTypeSupported(table.getColumnTypes().get(name))) {
                return false;
            }
        }
        return true;
    }

    private boolean vectorizedAggregateEligible(Table table) {
        if (!sqlMarkers.isEmpty() || !vectorizedExecutionEnabled() || aggregates.isEmpty()
                || !groupBySubQueries.isEmpty() || hasUnsupportedFastPathFeatures(table)) {
            return false;
        }
        if (!areVectorizedAggregatesSupported(table) || !areVectorizedGroupByColumnsSupported(table)) {
            return false;
        }
        return conditions.isEmpty() || compileVectorizedConditions(conditions, table) != null;
    }

    private static boolean vectorizedAggregateFunction(String function) {
        return SqlKeywords.SUM.equalsIgnoreCase(function) || SqlKeywords.AVG.equalsIgnoreCase(function)
                || SqlKeywords.COUNT.equalsIgnoreCase(function) || SqlKeywords.MIN.equalsIgnoreCase(function)
                || SqlKeywords.MAX.equalsIgnoreCase(function);
    }

    /** Streams row-shaped filtered rows back into columnar batches through the adapter. */
    private Iterator<Batch> vectorizedRowBatches(Table table, List<Map<String, Object>> filteredRows) {
        List<String> names = table.getColumns();
        Map<String, Class<?>> types = table.getColumnTypes();
        int batchSize = ConfigLoader.getExecutorBatchSize();
        return new Iterator<>() {
            private int cursor;

            @Override
            public boolean hasNext() {
                return cursor < filteredRows.size();
            }

            @Override
            public Batch next() {
                int end = Math.min(cursor + batchSize, filteredRows.size());
                List<Map<String, Object>> plain = new ArrayList<>(end - cursor);
                for (int i = cursor; i < end; i++) {
                    Map<String, Object> source = filteredRows.get(i);
                    Map<String, Object> row = new LinkedHashMap<>(names.size());
                    for (String name : names) {
                        Object value = source.get(name);
                        if (value == null) {
                            value = source.get(mainTableName + "." + name);
                        }
                        row.put(name, value);
                    }
                    plain.add(row);
                }
                cursor = end;
                return RowBatchAdapter.toBatch(plain, names, types, batchSize);
            }
        };
    }

    private List<VectorizedAggregate.Spec> buildVectorizedSpecs(Table table) {
        List<VectorizedAggregate.Spec> specs = new ArrayList<>(aggregates.size());
        for (QueryParser.AggregateFunction agg : aggregates) {
            String column = agg.column == null ? null : vectorizedColumnName(agg.column, table);
            specs.add(new VectorizedAggregate.Spec(agg.functionName, column,
                    agg.alias != null ? agg.alias : agg.toString()));
        }
        return specs;
    }

    private Batch applyVectorizedAggregation(Table table,
            List<VectorizedAggregate.Spec> specs, Iterator<Batch> batches) {
        if (groupBy.isEmpty()) {
            return new VectorizedAggregate(specs).apply(batches);
        }
        List<String> groupColumns = new ArrayList<>(groupBy.size());
        for (String column : groupBy) {
            groupColumns.add(vectorizedColumnName(column, table));
        }
        return new VectorizedGroupBy(groupColumns, specs).apply(batches);
    }

    private void coerceVectorizedAggregateRow(QueryParser.AggregateFunction agg,
            String alias, Class<?> type, Map<String, Object> row) {
        Object value = row.get(alias);
        if (!(value instanceof Number number)) {
            return;
        }
        BigDecimal decimal = number instanceof Long exact
                ? BigDecimal.valueOf(exact) : BigDecimal.valueOf(number.doubleValue());
        if (SqlKeywords.AVG.equals(agg.functionName) && isIntegralColumnType(type)) {
            row.put(alias, decimal.setScale(AVG_SCALE, RoundingMode.HALF_UP));
        } else {
            row.put(alias, coerceNumericResult(decimal, type));
        }
    }

    private void coerceVectorizedAggregateResults(List<VectorizedAggregate.Spec> specs,
            List<Map<String, Object>> rows, Map<String, Class<?>> combinedColumnTypes) {
        for (int i = 0; i < aggregates.size(); i++) {
            QueryParser.AggregateFunction agg = aggregates.get(i);
            if (agg.column == null) {
                continue;
            }
            String alias = specs.get(i).alias;
            Class<?> type = combinedColumnTypes.get(normalizeColumnName(agg.column, mainTableName));
            for (Map<String, Object> row : rows) {
                coerceVectorizedAggregateRow(agg, alias, type, row);
            }
        }
    }

    private void qualifyVectorizedGroupRow(Map<String, Object> row, Table table,
            Set<String> aliases, List<Map<String, Object>> filteredRows) {
        Map<String, Object> qualified = new LinkedHashMap<>();
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            String key = entry.getKey();
            String column = aliases.contains(key.toLowerCase(Locale.ROOT)) ? null
                    : vectorizedColumnName(key, table);
            qualified.put(column == null ? key : normalizeColumnName(column, mainTableName),
                    entry.getValue());
        }
        row.clear();
        row.putAll(qualified);
        if (filteredRows.isEmpty()) {
            return;
        }
        Map<String, Object> first = filteredRows.get(0);
        for (String column : columns) {
            String key = normalizeColumnName(column, mainTableName);
            if (!row.containsKey(key)) {
                row.put(key, first.get(key));
            }
        }
    }

    private void qualifyVectorizedGroupRows(List<Map<String, Object>> rows, Table table,
            List<Map<String, Object>> filteredRows, List<VectorizedAggregate.Spec> specs) {
        initializeGroupAggregateKeys();
        Set<String> aliases = new HashSet<>();
        for (VectorizedAggregate.Spec spec : specs) {
            aliases.add(spec.alias.toLowerCase(Locale.ROOT));
        }
        for (Map<String, Object> row : rows) {
            qualifyVectorizedGroupRow(row, table, aliases, filteredRows);
        }
    }

    private List<Map<String, Object>> vectorizedAggregateRows(Table table, List<Map<String, Object>> filteredRows,
            Map<String, Class<?>> combinedColumnTypes) {
        List<VectorizedAggregate.Spec> specs = buildVectorizedSpecs(table);
        Iterator<Batch> batches = vectorizedRowBatches(table, filteredRows);
        Batch result = applyVectorizedAggregation(table, specs, batches);
        List<Map<String, Object>> rows = RowBatchAdapter.toRows(result);
        coerceVectorizedAggregateResults(specs, rows, combinedColumnTypes);
        if (!groupBy.isEmpty()) {
            qualifyVectorizedGroupRows(rows, table, filteredRows, specs);
        }
        return rows;
    }

    private List<Map<String, Object>> vectorizedMainRows(Table table) {
        VectorizedExpression predicate = conditions.isEmpty() ? null
                : compileVectorizedConditions(conditions, table);
        if (!conditions.isEmpty() && predicate == null) {
            return null;
        }
        List<String> names = table.getColumns();
        VectorizedScan scan = new VectorizedScan(table, names, ConfigLoader.getExecutorBatchSize());
        VectorizedFilter filter = predicate == null ? null : new VectorizedFilter(predicate);
        VectorizedProject project = new VectorizedProject(names);
        List<Map<String, Object>> rows = new ArrayList<>();
        while (scan.hasNext()) {
            Batch batch = scan.nextBatch();
            if (batch.isEmpty()) {
                continue;
            }
            Batch filtered = filter == null ? batch : filter.apply(batch);
            if (filtered.isEmpty()) {
                continue;
            }
            rows.addAll(project.apply(filtered).toRows());
            checkResultRowLimit(rows.size(), "vectorized scan");
        }
        return rows;
    }

    private boolean evaluateConditions(Map<String, Object> row, List<QueryParser.Condition> conditions, Map<String, Class<?>> combinedColumnTypes, Map<String, Table> tables) {
        return evaluateConditions3vl(row, conditions, combinedColumnTypes, tables).isTrue();
    }

    /**
     * Вычисляет список условий по правилам трёхзначной логики SQL
     * (см. {@link ThreeValuedLogic}). Правый операнд не вычисляется, если левый
     * уже определяет результат: {@code TRUE OR X = TRUE}, {@code FALSE AND X = FALSE}.
     */
    private int skipDeterminedAndSegment(List<QueryParser.Condition> conditions, int index) {
        int i = index;
        while (i + 1 < conditions.size()) {
            if (Objects.equals(conditions.get(i + 1).conjunction, SqlKeywords.OR)) {
                break;
            }
            i++;
        }
        return i;
    }

    private ThreeValuedLogic mergeOrResult(ThreeValuedLogic orResult,
            boolean orInitialized, ThreeValuedLogic andResult) {
        return orInitialized ? orResult.or(andResult) : andResult;
    }

    private ThreeValuedLogic evaluateConditions3vl(Map<String, Object> row, List<QueryParser.Condition> conditions,
                                           Map<String, Class<?>> combinedColumnTypes, Map<String, Table> tables) {
        if (conditions.isEmpty()) {
            return TRUE;
        }
        logConditionEvaluation(conditions);

        // SQL precedence: AND binds tighter than OR, so the flat condition list
        // is evaluated as a disjunction of AND-segments. Each segment short-
        // circuits: FALSE AND anything = FALSE (skip the rest of the segment)
        // and TRUE OR anything = TRUE (skip the remaining segments). UNKNOWN
        // result must not be conflated with an uninitialized accumulator, hence
        // the explicit initialized flags.
        ThreeValuedLogic orResult = UNKNOWN;
        boolean orInitialized = false;
        ThreeValuedLogic andResult = UNKNOWN;
        boolean andInitialized = false;

        for (int i = 0; i < conditions.size(); i++) {
            QueryParser.Condition condition = conditions.get(i);
            boolean orBoundary = i > 0 && Objects.equals(condition.conjunction, SqlKeywords.OR);

            if (orBoundary) {
                orResult = mergeOrResult(orResult, orInitialized, andResult);
                orInitialized = true;
                if (orResult.orIsDetermined()) {
                    return orResult;
                }
                andResult = UNKNOWN;
                andInitialized = false;
            }

            if (!andInitialized) {
                andResult = evaluateCondition3vl(row, condition, combinedColumnTypes, tables);
                andInitialized = true;
            } else if (andResult.andIsDetermined()) {
                i = skipDeterminedAndSegment(conditions, i);
            } else {
                ThreeValuedLogic value = evaluateCondition3vl(row, condition, combinedColumnTypes, tables);
                andResult = andResult.and(value);
            }
        }

        return mergeOrResult(orResult, orInitialized, andResult);
    }

    private void logConditionEvaluation(List<QueryParser.Condition> conditions) {
        if (!LOGGER.isDebugEnabled()) {
            return;
        }
        StringBuilder sb = new StringBuilder("Evaluating WHERE: ");
        for (int i = 0; i < conditions.size(); i++) {
            if (i > 0) {
                String conjunction = conditions.get(i).conjunction;
                sb.append(' ').append(conjunction != null ? conjunction : SqlKeywords.AND).append(' ');
            }
            sb.append(conditions.get(i));
        }
        LOGGER.debug(sb.toString());
    }

    private ThreeValuedLogic evaluateCondition3vl(Map<String, Object> row, QueryParser.Condition condition,
                                         Map<String, Class<?>> combinedColumnTypes, Map<String, Table> tables) {
        if (condition.isGrouped()) {
            return evaluateGroupedCondition(row, condition, combinedColumnTypes, tables);
        }
        if (condition.isNullOperator()) {
            return evaluateIsNullCondition(row, condition);
        }
        if (condition.isInOperator()) {
            return evaluateInCondition(row, condition, tables);
        }
        if (condition.isColumnComparison()) {
            return evaluateColumnComparison(row, condition);
        }
        return evaluateScalarCondition(row, condition, tables);
    }

    private ThreeValuedLogic evaluateGroupedCondition(Map<String, Object> row, QueryParser.Condition condition,
                                                      Map<String, Class<?>> combinedColumnTypes, Map<String, Table> tables) {
        ThreeValuedLogic subResult = evaluateConditions3vl(row, condition.subConditions, combinedColumnTypes, tables);
        return condition.not ? subResult.not() : subResult;
    }

    private ThreeValuedLogic evaluateIsNullCondition(Map<String, Object> row, QueryParser.Condition condition) {
        String column = normalizeColumnName(condition.column, mainTableName);
        Object value = resolveRowValue(row, column);
        boolean isNull = value == null;
        boolean result = condition.operator == QueryParser.Operator.IS_NULL ? isNull : !isNull;
        return evaluateNestedCondition(condition.not, result);
    }

    private ThreeValuedLogic evaluateInCondition(Map<String, Object> row, QueryParser.Condition condition,
                                                 Map<String, Table> tables) {
        String column = normalizeColumnName(condition.column, mainTableName);
        Object value = resolveRowValue(row, column);
        if (value == null) {
            return UNKNOWN;
        }

        List<Object> inValues = resolveInValues(condition, row, tables);
        if (inValues == null) {
            throw new IllegalStateException("IN condition has no values or subquery results");
        }

        // Prompt 4 #49: a CASE_INSENSITIVE column bypasses the exact-match
        // inValueSet fast path (its keys are case-sensitive) and compares
        // every candidate with the collation-aware valuesEqual.
        boolean caseInsensitive = isCaseInsensitiveColumn(column, tables);
        boolean inResult;
        if (caseInsensitive) {
            inResult = inValues.stream().anyMatch(v -> valuesEqual(v, value, true));
        } else {
            inResult = condition.inValueSet != null && condition.inValueSet.contains(value)
                    || inValues.stream().anyMatch(v -> valuesEqual(v, value));
        }
        boolean result = condition.not ? !inResult : inResult;
        return result ? TRUE : FALSE;
    }

    private List<Object> tryResolveUnnestedInValues(String subQueryString,
            Map<String, Object> row, Database database) {
        if (!CboSettings.enabled()) {
            return null;
        }
        SubqueryUnnester.Correlation correlation = SubqueryUnnester.detect(subQueryString);
        if (correlation == null) {
            return null;
        }
        try {
            Map<Object, List<Object>> grouped = unnestedInCache.computeIfAbsent(
                    subQueryString, key -> executeUnnestedIn(key, correlation, database));
            Object outerValue = resolveRowValue(row,
                    normalizeColumnName(correlation.outerReference(), mainTableName));
            List<Object> values = grouped.get(outerValue);
            markUnnested();
            return values == null ? List.of() : values;
        } catch (RuntimeException e) {
            LOGGER.debug("Unnesting failed, falling back to correlated execution: {}", e.getMessage());
            unnestedInCache.remove(subQueryString);
            return null;
        }
    }

    private List<Object> resolveInValues(QueryParser.Condition condition, Map<String, Object> row, Map<String, Table> tables) {
        if (condition.subQuery != null) {
            Database database = Objects.requireNonNull(tables.get(mainTableName).getDatabase(),
                    ErrorMessages.TABLE_PREFIX + mainTableName + ErrorMessages.NOT_ATTACHED_TO_DB);
            String subQueryString = condition.subQuery.toString().trim();
            if (subQueryString.startsWith("(") && subQueryString.endsWith(")")) {
                subQueryString = subQueryString.substring(1, subQueryString.length() - 1).trim();
            }
            List<Object> unnested = tryResolveUnnestedInValues(subQueryString, row, database);
            if (unnested != null) {
                return unnested;
            }
            String resolvedSubQuery = substituteOuterReferences(subQueryString, row);
            return inSubQueryCache.computeIfAbsent(resolvedSubQuery, key -> executeSubQueryForIn(key, database));
        }
        return condition.inValues;
    }

    private void groupUnnestedInRow(Object item, Map<Object, List<Object>> grouped) {
        if (!(item instanceof Map<?, ?> subRow) || subRow.isEmpty()) {
            return;
        }
        Iterator<?> values = subRow.values().iterator();
        Object value = values.next();
        Object joinKey = values.hasNext() ? values.next() : value;
        if (joinKey != null) {
            grouped.computeIfAbsent(joinKey, ignored -> new ArrayList<>()).add(value);
        }
    }

    private Map<Object, List<Object>> executeUnnestedIn(String key, SubqueryUnnester.Correlation correlation,
                                                        Database database) {
        LOGGER.debug("Executing unnested IN subquery: {}", key);
        Object result = database.executeQuery(correlation.decorrelatedSql(), transactionId);
        if (!(result instanceof List<?> rows)) {
            throw new IllegalStateException("Subquery must return a list of rows");
        }
        Map<Object, List<Object>> grouped = new HashMap<>();
        for (Object item : rows) {
            groupUnnestedInRow(item, grouped);
        }
        return grouped;
    }

    private List<Object> executeSubQueryForIn(String key, Database database) {
        LOGGER.debug("Executing subquery: {}", key);
        Object subQueryResult = database.executeQuery(key, transactionId);
        if (!(subQueryResult instanceof List<?> subList)) {
            throw new IllegalStateException("Subquery must return a list of rows");
        }
        List<Object> values = new ArrayList<>();
        for (Map<String, Object> subRow : (List<Map<String, Object>>) subList) {
            if (!subRow.isEmpty()) {
                values.add(subRow.values().iterator().next());
            }
        }
        return values;
    }

    private ThreeValuedLogic evaluateColumnComparison(Map<String, Object> row, QueryParser.Condition condition) {
        String leftColumn = normalizeColumnName(condition.column, mainTableName);
        String rightColumn = normalizeColumnName(condition.rightColumn, mainTableName);
        Object leftValue = resolveRowValue(row, leftColumn);
        Object rightValue = resolveRowValue(row, rightColumn);
        // Prompt 4 #49: column-to-column comparisons use the natural (case-
        // sensitive) order - collation applies to literal equality only.
        return compareConditionOperand(leftValue, rightValue, condition, false);
    }

    private ThreeValuedLogic evaluateScalarCondition(Map<String, Object> row, QueryParser.Condition condition,
                                                     Map<String, Table> tables) {
        String column = normalizeColumnName(condition.column, mainTableName);
        Object rowValue = resolveRowValue(row, column);
        if (condition.subQuery != null) {
            Database database = Objects.requireNonNull(tables.get(mainTableName).getDatabase(),
                    ErrorMessages.TABLE_PREFIX + mainTableName + ErrorMessages.NOT_ATTACHED_TO_DB);
            String subQueryString = condition.subQuery.toString();
            String resolvedKey = substituteOuterReferences(subQueryString, row);
            Object subQueryValue = scalarSubQueryCache.computeIfAbsent(resolvedKey,
                    key -> evaluateGroupBySubQuery(key, Collections.emptyMap(), database));
            return compareConditionOperand(rowValue, subQueryValue, condition, isCaseInsensitiveColumn(column, tables));
        }
        Object conditionValue = condition.value;
        return compareConditionOperand(rowValue, conditionValue, condition, isCaseInsensitiveColumn(column, tables));
    }

    private ThreeValuedLogic compareConditionOperand(Object leftValue, Object rightValue, QueryParser.Condition condition) {
        return compareConditionOperand(leftValue, rightValue, condition, false);
    }

    /**
     * Compares two operands honoring a CASE_INSENSITIVE collation on the
     * left column (prompt4 #49): {@code =}/{@code !=} compare strings with
     * {@link String#equalsIgnoreCase}; ordering ({@code <}, {@code >},
     * {@code <=}, {@code >=}) and LIKE keep the case-sensitive semantics
     * (documented in KNOWN_LIMITATIONS 20).
     */
    private ThreeValuedLogic compareConditionOperand(Object leftValue, Object rightValue,
                                                     QueryParser.Condition condition, boolean caseInsensitive) {
        if (leftValue == null || rightValue == null) {
            return UNKNOWN;
        }
        boolean comparisonResult;
        switch (condition.operator) {
            case EQUALS:
                comparisonResult = valuesEqual(leftValue, rightValue, caseInsensitive);
                break;
            case NOT_EQUALS:
                comparisonResult = !valuesEqual(leftValue, rightValue, caseInsensitive);
                break;
            case LESS_THAN:
                comparisonResult = compareValues(leftValue, rightValue) < 0;
                break;
            case GREATER_THAN:
                comparisonResult = compareValues(leftValue, rightValue) > 0;
                break;
            case LESS_THAN_OR_EQUALS:
                comparisonResult = compareValues(leftValue, rightValue) <= 0;
                break;
            case GREATER_THAN_OR_EQUALS:
                comparisonResult = compareValues(leftValue, rightValue) >= 0;
                break;
            case LIKE:
                comparisonResult = likeComparison(leftValue, rightValue);
                break;
            case NOT_LIKE:
                comparisonResult = !likeComparison(leftValue, rightValue);
                break;
            default:
                throw new IllegalStateException(ErrorMessages.UNSUPPORTED_OPERATOR_PREFIX + condition.operator);
        }
        return evaluateNestedCondition(condition.not, comparisonResult);
    }

    private int compareSameTypeValues(Object left, Object right) {
        if (left instanceof LocalDate ld1 && right instanceof LocalDate ld2) {
            return ld1.compareTo(ld2);
        }
        if (left instanceof LocalDateTime ldt1 && right instanceof LocalDateTime ldt2) {
            return ldt1.compareTo(ldt2);
        }
        if (left instanceof Boolean b1 && right instanceof Boolean b2) {
            return b1.compareTo(b2);
        }
        if (left instanceof UUID u1 && right instanceof UUID u2) {
            return u1.compareTo(u2);
        }
        if (left instanceof String s1 && right instanceof String s2) {
            return s1.compareTo(s2);
        }
        if (left instanceof Character c1 && right instanceof Character rc) {
            return c1.compareTo(rc);
        }
        throw new IllegalArgumentException("Incompatible types for comparison: " + left.getClass() + " and " + right.getClass());
    }

    private int compareValues(Object left, Object right) {
        if (left == null || right == null) {
            return evaluateNestedCondition(left == right, 0, left == null, -1, 1);
        }
        if (left instanceof BigDecimal lbd && right instanceof BigDecimal rbd) {
            return lbd.compareTo(rbd);
        }
        if (left instanceof Number lNum && right instanceof Number rNum) {
            if (isIntegral(left) && isIntegral(right)) {
                return Long.compare(lNum.longValue(), rNum.longValue());
            }
            return new BigDecimal(lNum.toString()).compareTo(new BigDecimal(rNum.toString()));
        }
        return compareSameTypeValues(left, right);
    }

    private int applySortDirection(int c, boolean ascending) {
        return c != 0 ? (ascending ? c : -c) : 0;
    }

    private ThreeValuedLogic evaluateNestedCondition(boolean notFlag, boolean value) {
        return (notFlag ? !value : value) ? TRUE : FALSE;
    }

    private int evaluateNestedCondition(boolean isEqual, int equalValue, boolean isNull, int nullValue, int nonNullValue) {
        return isEqual ? equalValue : (isNull ? nullValue : nonNullValue);
    }

    private static boolean isIntegral(Object value) {
        return value instanceof Integer || value instanceof Long
                || value instanceof Short || value instanceof Byte;
    }

    /**
     * Coerces a {@link BigDecimal} aggregate result to the column's declared
     * Java type so the returned value matches what the table stores.
     */
    private static Object coerceNumericResult(BigDecimal value, Class<?> columnType) {
        if (columnType == null) return value;
        if (columnType == Float.class) return value.floatValue();
        if (columnType == Double.class) return value.doubleValue();
        if (columnType == Integer.class) return value.intValue();
        if (columnType == Long.class) return value.longValue();
        if (columnType == Short.class) return value.shortValue();
        if (columnType == Byte.class) return value.byteValue();
        return value;
    }

    private boolean likeComparison(Object value, Object pattern) {
        if (value == null || pattern == null) {
            return false;
        }
        String valueStr = value.toString();
        String patternStr = pattern.toString();
        Pattern compiled = likePatternCache.get(patternStr);
        if (compiled == null) {
            compiled = Pattern.compile(patternStr.replaceAll("%+", "%").replace("%", ".*").replace("_", "."));
            likePatternCache.put(patternStr, compiled);
        }
        return compiled.matcher(valueStr).matches();
    }

    private ColumnProjection buildSingleColumnProjection(String column) {
        String[] parts = column.trim().split("\\s+AS\\s+|\\s+", 2);
        String selectKey = parts[0].trim();
        String normalizedColumn = resolveSelectKey(selectKey);
        String columnAlias = normalizeColumnKey(column, mainTableName);
        if (parts.length > 1) {
            columnAlias = parts[1].trim();
            if (!CharOps.isAsciiIdentifier(columnAlias)) {
                columnAlias = normalizeColumnKey(column, mainTableName);
            }
        }
        List<String> fallbackKeys = new ArrayList<>();
        if (!selectKey.contains(".")) {
            for (Map.Entry<String, String> aliasEntry : tableAliases.entrySet()) {
                fallbackKeys.add(aliasEntry.getValue() + "." + selectKey);
            }
        }
        return new ColumnProjection(normalizedColumn, columnAlias, fallbackKeys);
    }

    private List<ColumnProjection> buildProjectionPlan() {
        List<ColumnProjection> plan = new ArrayList<>(columns.size());
        for (String column : columns) {
            if (column.trim().equals("*")) {
                plan.add(new ColumnProjection(null, null, Collections.emptyList()));
            } else {
                plan.add(buildSingleColumnProjection(column));
            }
        }
        return plan;
    }

    private void applyColumnProjection(ColumnProjection proj, Map<String, Object> row,
            Map<String, Object> filtered) {
        if (proj.normalized != null && row.containsKey(proj.normalized)
                && !isHiddenDroppedColumn(proj.normalized)) {
            filtered.put(proj.alias, row.get(proj.normalized));
        } else if (proj.normalized == null) {
            extractAllColumns(row, filtered);
        } else {
            // Hidden dropped keys fall through here (prompt4 #39): the
            // projection resolves exactly as it would once the background
            // strip removed the key - typically to nothing.
            Object value = findFallbackValue(row, proj.fallbackKeys);
            if (value == null && proj.normalized.contains(".") && !isHiddenDroppedColumn(proj.normalized)) {
                value = resolveRowValue(row, proj.normalized);
            }
            if (value != null) {
                filtered.put(proj.alias, value);
            }
        }
    }

    private Map<String, Object> filterColumns(Map<String, Object> row, List<String> columns) {
        List<ColumnProjection> plan = projectionPlan;
        if (plan == null) {
            plan = buildProjectionPlan();
        }
        // Prompt55: LinkedHashMap keeps the SELECT-list projection order, so
        // wire protocols (libpq RowDescription / native column list) can map
        // result columns positionally the way JDBC clients expect.
        Map<String, Object> filtered = new LinkedHashMap<>();
        for (int ci = 0; ci < columns.size(); ci++) {
            applyColumnProjection(plan.get(ci), row, filtered);
        }
        return filtered;
    }

    private void extractAllColumns(Map<String, Object> row, Map<String, Object> filtered) {
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            String key = entry.getKey();
            String unqualifiedKey = key.contains(".") ? key.split("\\.", 2)[1].trim() : key.trim();
            if (syntheticKey(unqualifiedKey) != null || isHiddenDroppedColumn(key, unqualifiedKey)) {
                // Prompt4 #39: column dropped by INPLACE ALTER - the key is
                // still in the row map until physical strip, but the schema no
                // longer has it, so SELECT * must not expose it.
                continue;
            }
            filtered.put(unqualifiedKey, entry.getValue());
        }
    }

    /** Unqualifies the key first, then applies {@link #isHiddenDroppedColumn(String, String)}. */
    private boolean isHiddenDroppedColumn(String rawKey) {
        String unqualified = rawKey.contains(".") ? rawKey.split("\\.", 2)[1].trim() : rawKey.trim();
        return isHiddenDroppedColumn(rawKey, unqualified);
    }

    /**
     * True when the row key belongs to a column hidden by an INPLACE
     * DROP COLUMN (prompt4 #39). Unqualified keys are main-table content;
     * qualified keys are matched only when the qualifier resolves to the main
     * table (so a join table's same-named column stays visible).
     */
    private boolean isHiddenDroppedColumn(String rawKey, String unqualifiedKey) {
        java.util.Set<String> dropped = droppedColumnFilter;
        if (dropped == null || dropped.isEmpty()) {
            return false;
        }
        if (!dropped.contains(unqualifiedKey)) {
            return false;
        }
        int dot = rawKey.indexOf('.');
        if (dot < 0) {
            return true;
        }
        String qualifier = rawKey.substring(0, dot).trim();
        if (mainTableName.equalsIgnoreCase(qualifier)) {
            return true;
        }
        String resolved = tableAliases.getOrDefault(qualifier, qualifier);
        return mainTableName.equalsIgnoreCase(resolved);
    }

    private Object findFallbackValue(Map<String, Object> row, List<String> fallbackKeys) {
        for (String candidate : fallbackKeys) {
            if (isHiddenDroppedColumn(candidate)) {
                // Prompt4 #39: same-named key of a just-dropped main column
                continue;
            }
            if (row.containsKey(candidate)) {
                return row.get(candidate);
            }
        }
        return null;
    }

    private String normalizeColumnName(String column, String defaultTable) {
        String cacheKey = defaultTable + "|" + column;
        String cached = normalizeCache.get(cacheKey);
        if (cached != null) {
            return cached;
        }
        String result = computeNormalizeColumnName(column, defaultTable);
        normalizeCache.put(cacheKey, result);
        return result;
    }

    private String computeNormalizeColumnName(String column, String defaultTable) {
        if (column.contains(".")) {
            String[] parts = column.split("\\.", 2);
            String prefix = parts[0].trim();
            String tail = parts[1].trim();
            String resolvedTable = resolveTableOrAlias(prefix);
            if (resolvedTable != null) {
                return resolvedTable + "." + tail;
            }
            // Not a table/alias prefix: this is a nested JSON leaf or a JSON
            // Path on a whole-value column, so the full dotted path survives.
            return defaultTable + "." + column.trim();
        }
        return defaultTable + "." + column.trim();
    }

    /**
     * Resolves a qualified-column prefix to the real table name, treating
     * alias/table keys and values case-insensitively. The parser uppercases
     * the FROM/JOIN aliases while SELECT columns keep their original case
     * ({@code USERS u} aliases are stored as {@code U}, columns arrive as
     * {@code u.NAME}), so a plain case-sensitive map lookup would miss them.
     * Returns {@code null} when the prefix is not a known table or alias.
     */
    private String resolveTableOrAlias(String prefix) {
        for (Map.Entry<String, String> entry : tableAliases.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(prefix)) {
                return entry.getValue();
            }
            if (entry.getValue().equalsIgnoreCase(prefix)) {
                return entry.getValue();
            }
        }
        return null;
    }

    /**
     * Prompt 45: reads a row value for a normalized column key. Plain columns
     * hit the row map directly; dotted JSON Path keys that have no literal
     * column (json_column nested mode) resolve to the longest matching column
     * prefix and extract the leaf from its compact JSON text.
     */
    private JsonPathResolver.ResolvedPath resolveBaseColumnJsonPath(String key,
            List<String> columns, TreeMap<String, Integer> indexByName) {
        String baseColumn = key.split("\\.")[0];
        // Try to find the base column in the available columns
        for (String col : columns) {
            if (col.equals(baseColumn) || col.endsWith("." + baseColumn)) {
                // Create a resolved path for the base column with the remaining parts as JSON segments
                String jsonPath = key.substring(key.indexOf(".") + 1);
                List<String> segments = Arrays.asList(jsonPath.split("\\."));
                return new JsonPathResolver.ResolvedPath(indexByName.get(col), col, segments);
            }
        }
        return JsonPathResolver.UNRESOLVED;
    }

    private JsonPathResolver.ResolvedPath resolveFlattenExactPath(String actualColumnKey,
            List<String> columns, TreeMap<String, Integer> indexByName) {
        // Look for an exact match of the actualColumnKey in the columns
        for (String col : columns) {
            if (col.equals(actualColumnKey)) {
                return new JsonPathResolver.ResolvedPath(indexByName.get(col), col, Collections.emptyList());
            }
        }
        return JsonPathResolver.UNRESOLVED;
    }

    private JsonPathResolver.ResolvedPath resolveJsonPath(Map<String, Object> row, String actualColumnKey) {
        List<String> columns = new ArrayList<>(row.keySet());
        TreeMap<String, Integer> indexByName = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (int i = 0; i < columns.size(); i++) {
            indexByName.put(columns.get(i), i);
        }
        JsonPathResolver.SchemaIndex schemaIndex = new JsonPathResolver.SchemaIndex(columns, indexByName);
        JsonPathResolver.ResolvedPath resolvedPath = schemaIndex.resolve(actualColumnKey);

        // If the direct resolution fails, try to find a base column that matches the first part of the key
        if (resolvedPath.columnIndex() < 0 && actualColumnKey.contains(".")) {
            resolvedPath = resolveBaseColumnJsonPath(actualColumnKey, columns, indexByName);
        }
        // If we still haven't resolved it and we're in FLATTEN mode, check if there's an exact match for the full key
        if (resolvedPath.columnIndex() < 0 && jsonConfig != null
                && jsonConfig.nestedMode() == JsonParserConfig.NestedMode.FLATTEN) {
            resolvedPath = resolveFlattenExactPath(actualColumnKey, columns, indexByName);
        }
        return resolvedPath.columnIndex() < 0 ? JsonPathResolver.UNRESOLVED : resolvedPath;
    }

    private Object resolveRowValue(Map<String, Object> row, String columnKey) {
        // Strip table prefix if present (e.g., "JPF.PROFL.user.address.city" -> "PROFL.user.address.city")
        String actualColumnKey = columnKey.contains(".") ? columnKey.split("\\.", 2)[1] : columnKey;

        // First try to find the column without table prefix
        Object direct = row.get(actualColumnKey);
        if (direct != null) {
            return direct;
        }

        // If not found, try to find the column with table prefix
        direct = row.get(columnKey);
        if (direct != null) {
            return direct;
        }
        JsonPathResolver.ResolvedPath resolved =
                pathResolutionCache.computeIfAbsent(actualColumnKey, key -> resolveJsonPath(row, actualColumnKey));
        if (resolved.columnIndex() < 0 || resolved.segments().isEmpty()) {
            return null;
        }
        Object baseValue = row.get(resolved.column());
        if (baseValue instanceof String jsonText) {
            return JsonPathResolver.extract(jsonText, resolved.segments(), jsonConfig);
        }
        return null;
    }

    private String normalizeColumnKey(String column, String defaultTable) {
        String normalized = normalizeColumnName(column, defaultTable);
        return normalized.contains(".") ? normalized.split("\\.")[1].trim() : normalized.trim();
    }

    private ExpressionIndexMatch findExpressionIndexMatch(List<QueryParser.Condition> conditions,
                                                          Table table, String tableName) {
        for (QueryParser.Condition condition : conditions) {
            if (condition.isGrouped()) {
                ExpressionIndexMatch nested = findExpressionIndexMatch(
                        condition.subConditions, table, tableName);
                if (nested != null) {
                    return nested;
                }
                continue;
            }
            if (condition.column == null) {
                continue;
            }
            String column = normalizeColumnKey(
                    normalizeColumnName(condition.column, tableName), tableName);
            ExpressionIndexMatch expressionMatch = expressionIndexFor(table, column);
            if (expressionMatch != null) {
                return expressionMatch;
            }
        }
        return null;
    }

    private long feedbackMatchingRows(Table table) {
        Database db = table == null ? null : table.getDatabase();
        if (db == null) {
            return 0L;
        }
        PlanFeedbackStore store = db.getPlanFeedbackStore();
        String hash = PlanFeedbackStore.currentHash();
        if (!store.enabled() || hash == null) {
            return 0L;
        }
        return store.correctedRows(hash, RuntimeStats.SCAN, table.getName(), 0L);
    }

    private AccessPath chooseAccessPath(Table table, String tableName) {
        if (table.getStorage() instanceof AvroRowStorage || !CboSettings.enabled()) {
            return null;
        }
        long feedbackRows = feedbackMatchingRows(table);
        if (feedbackRows == 0L && planDecision != null && planDecision.getAccessPath() != null
                && Objects.equals(tableName, planDecision.getTableName())) {
            return planDecision.getAccessPath();
        }
        if (conditions != null) {
            ExpressionIndexMatch expressionMatch = findExpressionIndexMatch(conditions, table, tableName);
            if (expressionMatch != null) {
                return new IndexScanPath(tableName, expressionMatch.canonicalKey(), false,
                        Math.max(1, table.rowCount() / 100), 1, 4, 1, 0.01);
            }
        }
        AccessPath path = COST_ESTIMATOR.choosePath(table, costFilters(tableName),
                collectRequiredSelectColumns(), feedbackRows);
        if (planDecision == null && planCacheKey != null) {
            planDecision = new PlanDecision(tableName, path, false, planCacheKey.getStatsVersion(),
                    describeCostBreakdown(path));
        }
        return path;
    }

    private String describeCostBreakdown(AccessPath path) {
        if (path == null) {
            return "cost: n/a (no access path)";
        }
        return String.format(Locale.ROOT, "io=%.4f, cpu=%.4f, total=%.4f, rows=%d",
                path.getIoCost(), path.getCpuCost(), path.getTotalCost(), path.getEstimatedRows());
    }

    private List<ColumnFilter> costFilters(String tableName) {
        if (conditions == null || conditions.isEmpty()) {
            return List.of();
        }
        List<ColumnFilter> filters = new ArrayList<>(conditions.size());
        for (QueryParser.Condition condition : conditions) {
            ColumnFilter filter = toCostFilter(condition, tableName);
            if (filter == null) {
                return List.of();
            }
            filters.add(filter);
        }
        return filters;
    }

    private ColumnFilter toCostFilter(QueryParser.Condition condition, String tableName) {
        if (condition == null || condition.column == null || condition.operator == null
                || condition.isGrouped() || condition.isSubQueryCondition() || condition.isColumnComparison()
                || Objects.equals(condition.conjunction, SqlKeywords.OR)) {
            return null;
        }
        String normalized = normalizeColumnName(condition.column, tableName);
        if (normalized == null) {
            return null;
        }
        String column = normalized.toUpperCase(Locale.ROOT);
        FilterOperator operator = switch (condition.operator) {
            case EQUALS -> FilterOperator.EQUALS;
            case NOT_EQUALS -> FilterOperator.NOT_EQUALS;
            case LESS_THAN -> FilterOperator.LESS_THAN;
            case GREATER_THAN -> FilterOperator.GREATER_THAN;
            case LESS_THAN_OR_EQUALS -> FilterOperator.LESS_THAN_OR_EQUALS;
            case GREATER_THAN_OR_EQUALS -> FilterOperator.GREATER_THAN_OR_EQUALS;
            case IN -> FilterOperator.IN;
            case LIKE -> FilterOperator.LIKE;
            case NOT_LIKE -> FilterOperator.NOT_LIKE;
            case IS_NULL -> FilterOperator.IS_NULL;
            case IS_NOT_NULL -> FilterOperator.IS_NOT_NULL;
        };
        return new ColumnFilter(column, operator, condition.value, condition.inValues,
                condition.not, false, false);
    }

    private BitSet rowsToBitSet(Collection<Integer> rowIds, int tableSize) {
        BitSet current = new BitSet(tableSize);
        for (Integer row : rowIds) {
            if (row != null && row >= 0) {
                current.set(row);
            }
        }
        return current;
    }

    private List<Integer> bitSetToOrderedRows(BitSet bitmap) {
        List<Integer> orderedRows = new ArrayList<>();
        for (int row = bitmap.nextSetBit(0); row >= 0; row = bitmap.nextSetBit(row + 1)) {
            orderedRows.add(row);
        }
        return orderedRows;
    }

    private List<Map<String, Object>> getBitmapRows(Table table, List<QueryParser.Condition> conditions,
                                                    String tableName) {
        List<Set<Integer>> indexedSets = collectIndexRowSets(conditions, table, tableName);
        List<Integer> compositeRows = lookupCompositeIndex(table, conditions, tableName);
        if (indexedSets.isEmpty() && (compositeRows == null || compositeRows.isEmpty())) {
            return null;
        }
        int tableSize = Math.max(0, table.getRawRowCount());
        BitSet bitmap = new BitSet(tableSize);
        boolean initialized = false;
        for (Set<Integer> rowSet : indexedSets) {
            BitSet current = rowsToBitSet(rowSet, tableSize);
            if (!initialized) {
                bitmap.or(current);
                initialized = true;
            } else {
                bitmap.and(current);
            }
        }
        if (compositeRows != null && !compositeRows.isEmpty()) {
            BitSet current = rowsToBitSet(compositeRows, tableSize);
            if (!initialized) {
                bitmap.or(current);
            } else {
                bitmap.and(current);
            }
        }
        return collectRowsFromIndices(table, bitSetToOrderedRows(bitmap));
    }

    private Object evaluateGroupBySubQuery(String subQueryString, Map<String, Object> outerRow, Database database) {
        // Prompt 22 (java:S2259): the database argument must be non-null.
        Objects.requireNonNull(database, "Subquery needs a database");
        String s = subQueryString.trim();
        if (s.startsWith("(") && s.endsWith(")")) {
            s = s.substring(1, s.length() - 1).trim();
        }
        s = substituteOuterReferences(s, outerRow);
        Object result = database.executeQuery(s, transactionId);
        if (!(result instanceof List<?> rows)) {
            throw new IllegalStateException("GROUP BY subquery must return a list of rows");
        }
        if (rows.isEmpty()) {
            return null;
        }
        Object firstRow = rows.get(0);
        if (!(firstRow instanceof Map<?, ?> map) || map.isEmpty()) {
            return null;
        }
        return map.values().iterator().next();
    }

    private String substituteOuterReferences(String query, Map<String, Object> outerRow) {
        Matcher matcher = Pattern.compile("(?i)\\b([A-Za-z_]\\w*)\\.([A-Za-z_]\\w*)\\b").matcher(query);
        StringBuilder result = new StringBuilder();
        while (matcher.find()) {
            String prefix = matcher.group(1);
            String column = matcher.group(2);
            String replacement = null;
            String table = tableAliases.get(prefix);
            if (table != null && outerRow.containsKey(table + "." + column)) {
                replacement = formatLiteralValue(outerRow.get(table + "." + column));
            } else {
                for (Map.Entry<String, Object> entry : outerRow.entrySet()) {
                    if (entry.getKey().endsWith("." + column)) {
                        replacement = formatLiteralValue(entry.getValue());
                        break;
                    }
                }
            }
            if (replacement != null) {
                matcher.appendReplacement(result, Matcher.quoteReplacement(replacement));
            } else {
                matcher.appendReplacement(result, Matcher.quoteReplacement(matcher.group(0)));
            }
        }
        matcher.appendTail(result);
        return result.toString();
    }

    private String substituteLateralReferences(String query, Map<String, Object> outerRow) {
        Matcher matcher = Pattern.compile("(?i)\\b([A-Za-z_]\\w*)\\.([A-Za-z_]\\w*)\\b").matcher(query);
        Map<String, Object> byLowerCaseKey = new HashMap<>();
        for (Map.Entry<String, Object> entry : outerRow.entrySet()) {
            byLowerCaseKey.put(entry.getKey().toLowerCase(Locale.ROOT), entry.getValue());
        }
        StringBuilder result = new StringBuilder();
        while (matcher.find()) {
            String prefix = matcher.group(1);
            String column = matcher.group(2);
            String table = tableAliases.get(prefix);
            String key = (table != null ? table : prefix) + "." + column;
            Object value = byLowerCaseKey.get(key.toLowerCase(Locale.ROOT));
            if (byLowerCaseKey.containsKey(key.toLowerCase(Locale.ROOT))) {
                matcher.appendReplacement(result, Matcher.quoteReplacement(formatLiteralValue(value)));
            } else {
                matcher.appendReplacement(result, Matcher.quoteReplacement(matcher.group(0)));
            }
        }
        matcher.appendTail(result);
        return result.toString();
    }

    private String formatLiteralValue(Object value) {
        if (value == null) {
            return SqlKeywords.NULL;
        }
        if (value instanceof String s) {
            return "'" + s.replace("'", "''") + "'";
        }
        if (value instanceof LocalDate || value instanceof LocalDateTime) {
            return "'" + value + "'";
        }
        if (value instanceof Boolean) {
            return value.toString().toUpperCase();
        }
        return value.toString();
    }

    /**
     * Returns the selected plain columns.
     *
     * @return the unmodifiable column list
     */
    public List<String> getColumns() {
        return Collections.unmodifiableList(columns);
    }

    /**
     * Returns the selected aggregate functions.
     *
     * @return the unmodifiable aggregate list
     */
    public List<QueryParser.AggregateFunction> getAggregates() {
        return Collections.unmodifiableList(aggregates);
    }

    /**
     * Returns the WHERE conditions.
     *
     * @return the unmodifiable condition list
     */
    public List<QueryParser.Condition> getConditions() {
        return Collections.unmodifiableList(conditions);
    }

    /**
     * Returns the join clauses.
     *
     * @return the unmodifiable join list
     */
    public List<QueryParser.JoinInfo> getJoins() {
        return Collections.unmodifiableList(joins);
    }

    /**
     * Returns the main table name.
     *
     * @return the main table name
     */
    public String getTableName() {
        return mainTableName;
    }

    /**
     * Returns the LIMIT, or null when not set.
     *
     * @return the limit
     */
    public Integer getLimit() {
        return limit;
    }

    /**
     * Returns the OFFSET, or null when not set.
     *
     * @return the offset
     */
    public Integer getOffset() {
        return offset;
    }

    /**
     * Returns the ORDER BY clauses.
     *
     * @return the unmodifiable order-by list
     */
    public List<QueryParser.OrderByInfo> getOrderBy() {
        return Collections.unmodifiableList(orderBy);
    }

    /**
     * Returns the GROUP BY columns.
     *
     * @return the unmodifiable group-by list
     */
    public List<String> getGroupBy() {
        return Collections.unmodifiableList(groupBy);
    }

    /**
     * Returns the HAVING conditions.
     *
     * @return the unmodifiable having list
     */
    public List<QueryParser.HavingCondition> getHavingConditions() {
        return Collections.unmodifiableList(havingConditions);
    }

    /**
     * Returns the alias to table name mapping.
     *
     * @return the unmodifiable alias map
     */
    public Map<String, String> getTableAliases() {
        return Collections.unmodifiableMap(tableAliases);
    }

    /**
     * Builds a textual execution-plan tree for EXPLAIN. Analysis-only: never
     * executes the query, so no table rows are read or mutated. It reports the
     * table scans, the join algorithm actually chosen at runtime (In-Memory
     * Hash Join / Partitioned Hash Join / Nested Loop), the estimated rows,
     * the indexes the WHERE/ON conditions would use, and the remaining clauses
     * (filter, group by, having, order by, limit/offset).
     *
     * @param mainTable the resolved main table (real or derived)
     * @return the multi-line plan text
     */
    private List<QueryParser.JoinInfo> orderPlanJoins(Database database) {
        Map<String, Table> tables = new HashMap<>();
        Table mainTable = database.findTable(mainTableName);
        if (mainTable != null) {
            tables.put(mainTableName, mainTable);
        }
        for (QueryParser.JoinInfo join : joins) {
            Table joinTable = database.findTable(join.tableName);
            if (joinTable != null) {
                tables.put(join.tableName, joinTable);
                if (join.alias != null) {
                    tables.put(join.alias, joinTable);
                }
            }
        }
        return planJoinOrder(tables);
    }

    private void appendPlanJoin(StringBuilder sb, QueryParser.JoinInfo join, Table joinTable,
            String scanName, Table mainTable) {
        sb.append("  Join ").append(join.joinType).append('\n');
        sb.append("    tables: ").append(scanName);
        if (join.alias != null) {
            sb.append(MessageConstants.SQL_AS_SPACED).append(join.alias);
        }
        sb.append(" <-> ").append(join.tableName).append('\n');
        sb.append("    estimated rows: ").append(joinTable != null ? joinTable.rowCount() : 0).append('\n');
        sb.append("    algorithm: ").append(describeJoinAlgorithm(join, joinTable, mainTable)).append('\n');
        QueryParser.Condition equality = findHashEquality(join);
        if (equality != null) {
            sb.append("    keys: ").append(normalizeColumnName(equality.column, mainTableName))
                    .append(" = ").append(normalizeColumnName(equality.rightColumn, mainTableName)).append('\n');
        }
        if (join.onConditions != null && !join.onConditions.isEmpty()) {
            sb.append("    on: ").append(join.onConditions.stream()
                    .map(QueryParser.Condition::toString)
                    .collect(Collectors.joining(" "))).append('\n');
        }
        if (join.lateralSubQuery != null) {
            String label = join.joinType == QueryParser.JoinType.LATERAL ? "lateral" : "apply";
            sb.append("    ").append(label).append(" subquery: ").append(join.lateralSubQuery).append('\n');
        }
        if (pushedJoinConditions != null) {
            List<QueryParser.Condition> pushed = pushedJoinConditions.get(join.tableName);
            if (pushed != null && !pushed.isEmpty()) {
                sb.append("    pushed filters: ").append(pushed.stream()
                        .map(QueryParser.Condition::toString)
                        .collect(Collectors.joining(" "))).append('\n');
            }
        }
    }

    private void appendPlanJoins(StringBuilder sb, List<QueryParser.JoinInfo> joinsForDisplay,
            String scanName, Table mainTable) {
        if (joinsForDisplay.isEmpty()) {
            return;
        }
        for (QueryParser.JoinInfo join : joinsForDisplay) {
            Database owningDatabase = Objects.requireNonNull(mainTable.getDatabase(),
                    ErrorMessages.TABLE_PREFIX + mainTableName + ErrorMessages.NOT_ATTACHED_TO_DB);
            Table joinTable = QueryParser.isCorrelatedSubqueryJoin(join.joinType)
                    ? owningDatabase.findTable(join.tableName)
                    : owningDatabase.getTable(join.tableName);
            appendPlanJoin(sb, join, joinTable, scanName, mainTable);
        }
    }

    private void appendPlanFtsAndJsonbClauses(StringBuilder sb) {
        if (!ftsPredicates.isEmpty()) {
            sb.append("  Full-text filter: ").append(ftsPredicates.stream()
                    .map(FtsPredicate::toString)
                    .collect(Collectors.joining(" "))).append('\n');
            sb.append("  Relevance scoring: Okapi BM25\n");
        }
        if (!snippetFunctions.isEmpty()) {
            sb.append("  Highlight: ").append(snippetFunctions.size()).append(" snippet column(s)\n");
        }
        if (!jsonbPredicates.isEmpty()) {
            sb.append("  JSONB filter").append(jsonbPushedDown ? " (GIN)" : "")
                    .append(": ").append(jsonbPredicates.stream()
                            .map(JsonbPredicate::describe)
                            .collect(Collectors.joining(" "))).append('\n');
        }
        if (!jsonbProjections.isEmpty()) {
            sb.append("  JSONB expressions: ").append(jsonbProjections.size()).append('\n');
        }
    }

    private void appendPlanWhereAndGroupClauses(StringBuilder sb) {
        if (!conditions.isEmpty()) {
            sb.append("  Filter (WHERE): ").append(conditions.stream()
                    .map(QueryParser.Condition::toString)
                    .collect(Collectors.joining(" "))).append('\n');
        }
        if (!groupBy.isEmpty()) {
            sb.append("  Group By: ").append(String.join(", ", groupBy)).append('\n');
        }
        if (!havingConditions.isEmpty()) {
            sb.append("  Having: ").append(havingConditions.stream()
                    .map(QueryParser.HavingCondition::toString)
                    .collect(Collectors.joining(" "))).append('\n');
        }
        if (!orderBy.isEmpty()) {
            sb.append("  Order By: ").append(orderBy.stream()
                    .map(QueryParser.OrderByInfo::toString)
                    .collect(Collectors.joining(", "))).append('\n');
        }
        if (limit != null || offset != null) {
            sb.append("  Limit: ").append(limit == null ? "none" : limit)
                    .append(", Offset: ").append(offset == null ? "none" : offset).append('\n');
        }
    }

    private void appendPlanClauses(StringBuilder sb) {
        appendPlanFtsAndJsonbClauses(sb);
        appendPlanWhereAndGroupClauses(sb);
    }

    String describePlan(Table mainTable) {
        return describePlan(mainTable, false);
    }

    private void registerPlanTableAliases() {
        for (QueryParser.JoinInfo join : joins) {
            tableAliases.putIfAbsent(join.tableName, join.tableName);
            if (join.alias != null) {
                tableAliases.put(join.alias, join.tableName);
            }
        }
    }

    private void appendPlanParallelismDetails(StringBuilder sb, Table mainTable) {
        if (!ConfigLoader.getParallelScanEnabled() && !ConfigLoader.getParallelAggregationEnabled()) {
            return;
        }
        ParallelCostModel.Decision decision = lastParallelDecision != null ? lastParallelDecision
                : parallelDecision(mainTable, chooseAccessPath(mainTable, mainTableName));
        sb.append("  Parallelism: rows=").append(decision.rows())
                .append(", threshold=").append(decision.threshold())
                .append(", workers=").append(decision.workers())
                .append(", sequential cost=")
                .append(String.format(java.util.Locale.ROOT, "%.3f", decision.sequentialCost()))
                .append(", parallel cost=")
                .append(String.format(java.util.Locale.ROOT, "%.3f", decision.parallelCost()))
                .append(", decision=").append(decision.parallel() ? "parallel" : "sequential")
                .append('\n');
    }

    private void appendPlanScanStrategies(StringBuilder sb, Table mainTable, String scanName) {
        if (bitmapScanEligible(mainTable)) {
            sb.append("  Bitmap Scan ").append(scanName).append('\n');
        }
        if (parallelScanEligible(mainTable)) {
            int workers = mainTable.getDatabase().getMaxParallelWorkers();
            sb.append("  Parallel Scan ").append(scanName)
                    .append(" (workers=").append(workers)
                    .append(", ranges=").append(parallelRangeCount(mainTable, workers))
                    .append(")\n");
        }
        if (parallelAggregateEligible(mainTable)) {
            int workers = mainTable.getDatabase().getMaxParallelWorkers();
            sb.append("  Parallel Aggregate ").append(scanName)
                    .append(" (workers=").append(workers)
                    .append(", ranges=").append(parallelRangeCount(mainTable, workers))
                    .append(")\n");
        }
        appendPlanParallelismDetails(sb, mainTable);
        AccessPath accessPath = chooseAccessPath(mainTable, mainTableName);
        if (accessPath != null) {
            sb.append("  Access path: ").append(accessPath.describe()).append('\n');
        }
        sb.append(MessageConstants.SQL_INDEX_PREFIX).append(describeScanIndex(mainTable, mainTableName, conditions)).append('\n');
        if (vectorizedShapeEligible(mainTable)
                && (conditions.isEmpty() || compileVectorizedConditions(conditions, mainTable) != null)) {
            sb.append("  Vectorized: enabled (batch=")
                    .append(ConfigLoader.getExecutorBatchSize()).append(")\n");
        }
        if (vectorizedAggregateEligible(mainTable)) {
            sb.append("  Vectorized aggregate: enabled (batch=")
                    .append(ConfigLoader.getExecutorBatchSize()).append(")\n");
        }
    }

    private Map<String, Table> collectPlanTables(Database database, Table mainTable) {
        Map<String, Table> planTables = new HashMap<>();
        planTables.put(mainTableName, mainTable);
        for (QueryParser.JoinInfo join : joins) {
            Table joinTable = database.findTable(join.tableName);
            if (joinTable != null) {
                planTables.put(join.tableName, joinTable);
                if (join.alias != null) {
                    planTables.put(join.alias, joinTable);
                }
            }
        }
        return planTables;
    }

    String describePlan(Table mainTable, boolean verbose) {
        // Prompt 22 (java:S2259): the owning database is documented-nullable
        // and is dereferenced for every join table below.
        Objects.requireNonNull(mainTable, MAIN_TABLE_REQUIRED);
        Database database = Objects.requireNonNull(mainTable.getDatabase(),
                ErrorMessages.TABLE_PREFIX + mainTableName + ErrorMessages.NOT_ATTACHED_TO_DB);
        registerPlanTableAliases();

        String scanName = derivedMainTable != null ? mainTable.getName() : mainTableName;
        StringBuilder sb = new StringBuilder("Execution Plan\n");
        sb.append("  Operation: ").append(SqlKeywords.SELECT).append('\n');
        sb.append("  Scan ").append(scanName).append(" (estimated rows: ").append(mainTable.rowCount()).append(")\n");
        appendPlanScanStrategies(sb, mainTable, scanName);

        pushedJoinConditions = collectPushedJoinConditions(collectPlanTables(database, mainTable));
        appendPlanJoins(sb, orderPlanJoins(database), scanName, mainTable);
        appendPlanClauses(sb);
        if (verbose) {
            appendVerbosePlanDetails(sb, database);
        }
        return sb.toString();
    }

    private void appendVerbosePlanDetails(StringBuilder sb, Database database) {
        sb.append("  CBO: ").append(CboSettings.enabled() ? "enabled" : "disabled (rule-based fallback)").append('\n');
        if (planDecision != null) {
            sb.append("  Cost breakdown: ").append(planDecision.getCostBreakdown()).append('\n');
            sb.append("  Statistics version: ").append(planDecision.getStatsVersion()).append('\n');
        } else {
            sb.append("  Cost breakdown: n/a (no cost decision cached)\n");
        }
        sb.append("  Plan cache: hits=").append(database.getPlanCache().getHitCount())
                .append(", misses=").append(database.getPlanCache().getMissCount()).append('\n');
        if (planDecision != null && planDecision.isUnnested()) {
            sb.append("  Unnested semi-join: active\n");
        }
        if (conditions != null) {
            for (QueryParser.Condition condition : conditions) {
                if (condition.subQuery == null) {
                    continue;
                }
                SubqueryUnnester.Correlation correlation = SubqueryUnnester.detect(condition.subQuery.toString());
                if (correlation != null) {
                    sb.append("  ").append(SubqueryUnnester.describe(correlation)).append('\n');
                }
            }
        }
    }

    /**
     * Returns the single equality condition a hash join would key on, or null
     * when the join cannot use a hash join.
     */
    private QueryParser.Condition findHashEquality(QueryParser.JoinInfo join) {
        if (!canUseHashJoin(join)) {
            return null;
        }
        return join.onConditions.stream()
                .filter(c -> c.operator == QueryParser.Operator.EQUALS && c.isColumnComparison())
                .findFirst()
                .orElse(null);
    }

    /**
     * Reports which join algorithm the engine would pick at runtime for this
     * join, mirroring the strategy branch of {@link #execute}: a hash join is
     * only possible for inner-style joins with a plain equality key and no OR
     * in the ON clause, and when the estimated hash table would exceed the
     * memory budget the plan shows the spill-to-disk partitioned variant.
     */
    private String describeJoinTypeStrategy(QueryParser.JoinType joinType) {
        return switch (joinType) {
            case FULL_OUTER -> "Hash Join (full outer)";
            case LEFT_OUTER -> "Hash Join (left outer)";
            case RIGHT_OUTER -> "Hash Join (right outer)";
            case CROSS -> "Nested Loop (cross join)";
            case LATERAL -> "Nested Loop (lateral, per outer row)";
            case CROSS_APPLY -> "Nested Loop (cross apply, per outer row)";
            case OUTER_APPLY -> "Nested Loop (outer apply, per outer row)";
            default -> null;
        };
    }

    private String describeCostBasedJoinAlgorithm(Table buildTable, Table probeTable) {
        if (CboSettings.enabled() && hasCostStatistics(buildTable) && hasCostStatistics(probeTable)) {
            JoinAlgorithm chosen = JOIN_COST_MODEL.chooseAlgorithm(
                    Math.max(1, buildTable.getStatistics().getRowCount()),
                    Math.max(1, probeTable.getStatistics().getRowCount()), false);
            if (chosen == JoinAlgorithm.NESTED_LOOP) {
                return "Nested Loop (chosen by statistics)";
            }
            if (chosen == JoinAlgorithm.MERGE) {
                return "Merge Join";
            }
        }
        if (probeTable != null && preferNestedLoopByStatistics(buildTable, probeTable)) {
            return "Nested Loop (chosen by statistics)";
        }
        return null;
    }

    private String describeJoinAlgorithm(QueryParser.JoinInfo join, Table joinTable, Table mainTable) {
        String fixedStrategy = describeJoinTypeStrategy(join.joinType);
        if (fixedStrategy != null) {
            return fixedStrategy;
        }
        if (!canUseHashJoin(join)) {
            if (hasOrInOnConditions(join)) {
                return "Nested Loop (OR condition may produce a large result set)";
            }
            return "Nested Loop";
        }
        Table buildTable = joinTable != null && joinTable.rowCount() <= mainTable.rowCount() ? joinTable : mainTable;
        // Prompt 37 (java:S2259): buildTable could be null when both joinTable
        // and mainTable are null; dereferencing it below would NPE.
        if (buildTable == null) {
            throw new QueryParseException("Cannot determine build table for join strategy");
        }
        Table probeTable = buildTable == joinTable ? mainTable : joinTable;
        String costBased = describeCostBasedJoinAlgorithm(buildTable, probeTable);
        if (costBased != null) {
            return costBased;
        }
        long estimatedRows = buildTable.rowCount();
        long estimatedBytes = estimateHashTableSizeBytes(buildTable.getLiveRows(), buildTable);
        String hashPlan = estimatedRows > maxInMemoryRows || estimatedBytes > maxHashTableSizeBytes
                ? "Partitioned Hash Join (spill to disk)" : "In-Memory Hash Join";
        return hashPlan + " (adaptive threshold=" + ConfigLoader.getAdaptiveJoinHashThreshold() + ")";
    }

    /**
     * Reports which index (if any) the engine would use to pre-filter the main
     * table scan for the given WHERE conditions, mirroring {@link #getIndexedRows}.
     * When multiple AND-conditions have applicable indexes, all of them are
     * reported as intersected.
     */
    private String describeScanIndex(Table table, String tableName, List<QueryParser.Condition> conditions) {
        if (conditions == null || conditions.isEmpty()) {
            return ErrorMessages.NONE_FULL_SCAN;
        }
        for (QueryParser.Condition condition : conditions) {
            if (Objects.equals(condition.conjunction, SqlKeywords.OR)) {
                return "none (OR conditions disable the index pre-filter)";
            }
        }
        List<String> hints = new ArrayList<>();
        for (QueryParser.Condition condition : conditions) {
            String hint = tryResolveIndexHint(condition, tableName, table);
            if (hint != null) {
                hints.add(hint);
            }
        }
        if (hints.isEmpty()) {
            return ErrorMessages.NONE_FULL_SCAN;
        }
        if (hints.size() == 1) {
            return hints.get(0);
        }
        return hints.get(0) + " (intersected with " + String.join(", ", hints.subList(1, hints.size())) + ")";
    }

    /**
     * Returns an EXPLAIN-friendly index hint string for the given condition,
     * or {@code null} when the condition should be skipped (grouped, column
     * comparison, negated, or no matching index).
     */
    private Index resolvePlanIndex(Table table, String unqualifiedColumn,
            ExpressionIndexMatch expressionMatch) {
        Index index = expressionMatch != null ? expressionMatch.index() : table.getIndex(unqualifiedColumn);
        if (index == null && expressionMatch == null && table.hasClusteredIndex()
                && unqualifiedColumn.equals(table.getClusteredIndexColumn())) {
            index = table.getClusteredIndex();
        }
        return index;
    }

    private String formatIndexHint(QueryParser.Condition condition, Index index,
            String tableName, String displayColumn) {
        String hint;
        if (condition.operator == QueryParser.Operator.EQUALS || condition.isInOperator()) {
            hint = indexTypeName(index) + MessageConstants.SQL_INDEX_ON + tableName + "." + displayColumn;
        } else if (index instanceof BTreeIndex) {
            hint = switch (condition.operator) {
                case LESS_THAN, LESS_THAN_OR_EQUALS, GREATER_THAN, GREATER_THAN_OR_EQUALS ->
                    indexTypeName(index) + MessageConstants.SQL_INDEX_ON + tableName + "." + displayColumn + " (range)";
                default -> null;
            };
        } else {
            return null;
        }
        // Add covering info if applicable
        if (hint != null && index instanceof CoveringBTreeIndex coverIndex) {
            hint += " (covers " + String.join(", ", coverIndex.getCoverColumns()) + ")";
        }
        return hint;
    }

    private String tryResolveIndexHint(QueryParser.Condition condition, String tableName, Table table) {
        if (condition.isGrouped() || condition.isColumnComparison() || condition.not) {
            return null;
        }
        String unqualifiedColumn = normalizeColumnKey(normalizeColumnName(condition.column, tableName), tableName);
        ExpressionIndexMatch expressionMatch = expressionIndexFor(table, unqualifiedColumn);
        Index index = resolvePlanIndex(table, unqualifiedColumn, expressionMatch);
        if (index == null) {
            return null;
        }
        String displayColumn = expressionMatch == null ? unqualifiedColumn : expressionMatch.canonicalKey();
        return formatIndexHint(condition, index, tableName, displayColumn);
    }

    /**
     * Human-readable name of an index implementation for EXPLAIN output.
     */
    static String indexTypeName(Index index) {
        if (index instanceof CompositeBTreeIndex) {
            return "Composite B-tree";
        }
        if (index instanceof CoveringBTreeIndex) {
            return "Covering B-tree";
        }
        if (index instanceof HashIndex) {
            return "Hash";
        }
        if (index instanceof BTreeIndex) {
            return "B-tree";
        }
        if (index instanceof UniqueIndex) {
            return "Unique";
        }
        if (index instanceof BTreeClusteredIndex) {
            return "Clustered";
        }
        return index.getClass().getSimpleName().replace("Index", "");
    }

    /**
     * Renders the query back to its SQL form.
     *
     * @return the SQL representation
     */
    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder(SqlKeywords.SELECT + " ");
        List<String> selectItems = new ArrayList<>();
        selectItems.addAll(columns);
        selectItems.addAll(aggregates.stream().map(QueryParser.AggregateFunction::toString).toList());
        sb.append(String.join(", ", selectItems));
        sb.append(MessageConstants.SQL_FROM_SPACED).append(mainTableName);
        String mainTableAlias = tableAliases.entrySet().stream()
                .filter(e -> e.getValue().equals(mainTableName) && !e.getKey().equals(mainTableName))
                .map(Map.Entry::getKey)
                .findFirst()
                .orElse(null);
        if (mainTableAlias != null) {
            sb.append(" ").append(mainTableAlias);
        }

        for (QueryParser.JoinInfo join : joins) {
            sb.append(" ").append(join.joinType.toString().replace("_", " ")).append(" ");
            sb.append(join.tableName);
            if (join.alias != null) {
                sb.append(" ").append(join.alias);
            }
            if (!join.onConditions.isEmpty()) {
                sb.append(MessageConstants.SQL_ON_SPACED);
                sb.append(join.onConditions.stream()
                        .map(QueryParser.Condition::toString)
                        .collect(Collectors.joining(" ")));
            }
        }

        if (!conditions.isEmpty()) {
            sb.append(MessageConstants.SQL_WHERE_SPACED);
            sb.append(conditions.stream()
                    .map(QueryParser.Condition::toString)
                    .collect(Collectors.joining(" ")));
        }

        if (!groupBy.isEmpty()) {
            sb.append(MessageConstants.SQL_GROUP_BY_SPACED);
            sb.append(String.join(", ", groupBy));
        }

        if (!havingConditions.isEmpty()) {
            sb.append(MessageConstants.SQL_HAVING_SPACED);
            sb.append(havingConditions.stream()
                    .map(QueryParser.HavingCondition::toString)
                    .collect(Collectors.joining(" ")));
        }

        if (!orderBy.isEmpty()) {
            sb.append(MessageConstants.SQL_ORDER_BY_SPACED);
            sb.append(orderBy.stream()
                    .map(QueryParser.OrderByInfo::toString)
                    .collect(Collectors.joining(", ")));
        }

        if (limit != null) {
            sb.append(MessageConstants.SQL_LIMIT_SPACED).append(limit);
        }

        if (offset != null) {
            sb.append(MessageConstants.SQL_OFFSET_SPACED).append(offset);
        }

        return sb.toString();
    }
}
