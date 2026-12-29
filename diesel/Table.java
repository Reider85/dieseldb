package diesel;

import diesel.concurrency.PreventionPolicyFactory;
import diesel.constraint.CheckConstraint;
import diesel.fts.Language;
import diesel.constraint.ConstraintNames;
import diesel.constraint.DefaultExpression;
import diesel.constraint.ForeignKeyConstraint;
import diesel.constraint.NotNullConstraint;
import diesel.expression.EvaluationContext;
import diesel.expression.Expression;
import diesel.expression.ExpressionParser;
import diesel.function.FunctionInliningRewriter;
import diesel.function.FunctionTypes;
import diesel.function.SqlFunction;
import diesel.mvcc.VisibilityMap;
import diesel.optimizer.ColumnStatistics;
import java.io.BufferedWriter;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import javax.annotation.Nullable;
import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinWorkerThread;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;
    import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
    import java.util.zip.CRC32;
    import java.util.stream.IntStream;
    import java.nio.file.Files;
    import java.nio.file.Path;
    import diesel.schema.SchemaVersionRegistry;
    import diesel.schema.SchemaVersionTimeoutException;
import diesel.storage.RowStorage;
import diesel.storage.InMemoryRowStorage;
import diesel.storage.AbstractRowStorage;
import diesel.storage.AtomicFileWriter;
import diesel.storage.StorageFactory;
import diesel.storage.StorageType;
import diesel.partition.PartitionManager;

/**
 * Contract implemented by every index (secondary and clustered) that maps
 * column keys to row indexes.
 */
interface Index extends Serializable {
    /**
     * Associates {@code key} with {@code rowIndex}.
     *
     * @param key      the index key, must not be null
     * @param rowIndex the row index to associate with the key
     */
    void insert(Object key, int rowIndex);

    /**
     * Removes the association between {@code key} and {@code rowIndex}.
     *
     * @param key      the index key
     * @param rowIndex the row index to remove
     */
    void remove(Object key, int rowIndex);

    /**
     * Returns every row index that holds the given key.
     *
     * @param key the index key
     * @return the list of matching row indexes, possibly empty
     */
    List<Integer> search(Object key);

    /**
     * Returns the Java type of the indexed keys.
     *
     * @return the key type of the indexed column
     */
    Class<?> getKeyType();

    /**
     * Returns the columns this index covers beyond the indexed column,
     * or an empty list when no extra columns are stored.
     */
    default List<String> getCoversColumns() {
        return Collections.emptyList();
    }

    /**
     * Returns {@code true} when this index stores all of the given columns
     * and can serve as a covering index for them.
     */
    @SuppressWarnings("unused")
    default boolean coversColumns(Set<String> columns) {
        return false;
    }

    /**
     * Returns the covered column values for the given row index, or
     * {@code null} when the index does not store row data.
     */
    @SuppressWarnings("unused")
    @Nullable
    default Map<String, Object> getCoveredValues(int rowIndex) {
        return null;
    }
}

/**
 * An in-memory table: schema (columns, types, primary key), the row storage,
 * secondary indexes, an optional clustered index and the sequences used to
 * auto-generate values. Rows are protected by per-row read/write locks.
 *
 * <p>Tables are serializable: the full state (schema, rows, index definitions
 * and sequences) is persisted to a {@code .table} file and rebuilt on load.
 * A primary key column automatically becomes a unique clustered index.
 *
 * <p>Example:
 * <pre>{@code
 * Table table = new Table(database, "USERS", columns, columnTypes, "ID", sequences);
 * table.addRow(row);
 * table.saveToFile("USERS");
 * }</pre>
 *
 * @see Database
 * @see BTreeIndex
 * @see HashIndex
 * @see UniqueIndex
 * @see BTreeClusteredIndex
 */
public class Table implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final int CURRENT_FORMAT_VERSION = 11;
    private static final Logger LOGGER = LoggerFactory.getLogger(Table.class);
    /** Prompt 4 #109: declared BIT(n)/BIT VARYING(n) lengths, registered at DDL parse time. */
    private static final Map<String, BitWidth> BIT_WIDTHS = new ConcurrentHashMap<>();

    private static final Map<Class<?>, Class<?>> COLUMN_VALUE_TYPES = buildColumnValueTypes();

    private static final String BTREE_EXPR_PREFIX = "BTREE_EXPR:";
    private static final String DIESEL_STORAGE_TYPE_KEY = "diesel.storage.type";
    private static final String STORAGE_TYPE_KEY = "storage.type";
    private static final String IN_MEMORY_STORAGE = "in_memory";
    private static final String SCHEMA_OLD_VERSION_TIMEOUT_MIN = "schema.old.version.timeout.min";
    private static final String ROW_INDEX_PREFIX = "Row index ";
    private static final String OUT_OF_BOUNDS_FOR_TABLE = " out of bounds for table ";
    private static final String ROW_SEPARATOR = ", row ";

    private static Map<Class<?>, Class<?>> buildColumnValueTypes() {
        Map<Class<?>, Class<?>> types = new HashMap<>();
        types.put(Integer.class, Integer.class);
        types.put(Long.class, Long.class);
        types.put(Short.class, Short.class);
        types.put(Byte.class, Byte.class);
        types.put(BigDecimal.class, BigDecimal.class);
        types.put(Float.class, Float.class);
        types.put(Double.class, Double.class);
        types.put(Character.class, Character.class);
        types.put(UUID.class, UUID.class);
        types.put(String.class, String.class);
        types.put(diesel.types.JsonbType.class, String.class);
        types.put(diesel.types.ArrayType.class, java.util.List.class);
        types.put(diesel.types.EnumType.class, String.class);
        types.put(diesel.types.IntervalType.class, String.class);
        types.put(diesel.types.InetType.class, String.class);
        types.put(diesel.types.CidrType.class, String.class);
        types.put(diesel.types.BitType.class, String.class);
        types.put(diesel.types.BitVaryingType.class, String.class);
        types.put(Boolean.class, Boolean.class);
        types.put(LocalDate.class, LocalDate.class);
        types.put(LocalDateTime.class, LocalDateTime.class);
        return Collections.unmodifiableMap(types);
    }


    public record BitWidth(int width, boolean varying) {
    }

    public static void registerBitWidth(String table, String column, int width, boolean varying) {
        BIT_WIDTHS.put(table.toUpperCase(Locale.ROOT) + "." + column.toUpperCase(Locale.ROOT),
                new BitWidth(width, varying));
    }

    public static BitWidth bitWidth(String table, String column) {
        return BIT_WIDTHS.get(table.toUpperCase(Locale.ROOT) + "." + column.toUpperCase(Locale.ROOT));
    }

    private final String name;
    private transient List<String> columns;
    private transient Map<String, Class<?>> columnTypes;
    /**
     * Per-column collation (prompt4 #49): maps a column name to its collation
     * name - currently only {@code CASE_INSENSITIVE}. Columns absent from the
     * map use the default case-sensitive comparison. Case-insensitive columns
     * cannot be indexed (index keys are compared with the natural
     * case-sensitive order); CREATE INDEX on such a column is rejected.
     */
    private transient volatile Map<String, String> columnCollations = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    private transient volatile SchemaVersionRegistry schemaVersions;
    /**
     * Write journal attached while an online ALTER TABLE ... ALGORITHM=COPY
     * runs (prompt4 #38). Null outside a copy - the hot path is one volatile read.
     */
    private transient volatile DualWriteCoordinator dualWrite;
    /**
     * Columns added by ALTER TABLE ... ADD COLUMN. An INSERT may omit them
     * (they default to null); null after deserialization means "unknown" and
     * the strict missing-value rule applies (documented in KNOWN_LIMITATIONS 18).
     */
    private transient volatile java.util.Set<String> alterAddedColumns;
    /**
     * Marks the table persist-dirty after an online ALTER schema swap
     * (prompt4 #39): the data file header/schema is stale until the flusher
     * rewrites it. Mirrors the tail of {@link #compact()}.
     */
    void markAlterPersistDirty() {
        if (isPersistFileBacked()) {
            persistDirty = true;
            registerPendingPersist(this);
        }
    }

    /**
     * Marks a column dropped by ALTER TABLE ... DROP COLUMN (prompt4 #39, INPLACE
     * tombstone). The key is still present in row maps until compact()/saveToFile
     * physically strips it; SELECT * filters these keys via this set (the
     * authoritative schema list {@link #columns} no longer contains them).
     * Empty when nothing was dropped - the hot path is one volatile read.
     */
    private transient volatile java.util.Set<String> droppedColumns;
    /**
     * LOCK=SHARED/EXCLUSIVE gates (prompt4 #39): counts of active ALTER lock
     * acquisitions. Writers wait while {@link #alterWriterGates} &gt; 0, readers
     * while {@link #alterReaderGates} &gt; 0. Zero outside an ALTER - the hot
     * path is one volatile read of a zero counter. Re-created in readObject
     * like {@link #version} (transient non-final pattern).
     */
    private transient java.util.concurrent.atomic.AtomicInteger alterWriterGates =
            new java.util.concurrent.atomic.AtomicInteger();
    private transient java.util.concurrent.atomic.AtomicInteger alterReaderGates =
            new java.util.concurrent.atomic.AtomicInteger();
    private final String primaryKeyColumn;
    private transient List<Map<String, Object>> rows;
    private transient RowStorage storage;
    private transient ConcurrentHashMap<Integer, ReentrantReadWriteLock> rowLocks;
    private transient Map<String, Index> indexes;
    private transient Map<String, Sequence> sequences;
    private transient Map<String, String> indexDefinitions = new ConcurrentHashMap<>();
    private transient Map<String, ExpressionIndexDef> expressionIndexes = new ConcurrentHashMap<>();
    private transient Map<String, Expression> expressionIndexExpressions = new ConcurrentHashMap<>();
    private transient Map<String, String> namedUniqueConstraints = new ConcurrentHashMap<>();
    private transient List<ForeignKeyConstraint> foreignKeys = new ArrayList<>();
    private transient List<CheckConstraint> checkConstraints = new ArrayList<>();
    private transient volatile Set<String> notNullColumns =
            new java.util.TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    private transient volatile Map<String, String> columnDefaults =
            new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    /** Constraint names keyed by column (prompt4 #93, format v10). */
    private transient volatile Map<String, String> notNullConstraintNames =
            new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    private transient volatile Map<String, String> defaultConstraintNames =
            new TreeMap<>(String.CASE_INSENSITIVE_ORDER);

    /**
     * Returns the index definitions for this table. Package-private for
     * backup/restore access.
     *
     * @return map of index name to index type (INDEX_BTREE, INDEX_COVERING_BTREE, etc.)
     */
    Map<String, String> getIndexDefinitions() {
        return indexDefinitions;
    }
    private transient Map<String, List<String>> coverColumnDefinitions = new ConcurrentHashMap<>();

    static final class ExpressionIndexDef implements Serializable {
        private static final long serialVersionUID = 1L;
        final SqlFunction function;
        final String sourceColumn;
        final String hiddenKey;
        final String canonicalKey;

        ExpressionIndexDef(SqlFunction function, String sourceColumn, String hiddenKey, String canonicalKey) {
            this.function = function;
            this.sourceColumn = sourceColumn;
            this.hiddenKey = hiddenKey;
            this.canonicalKey = canonicalKey;
        }
    }

    void createExpressionIndex(SqlFunction function, String sourceColumn) {
        String canonicalKey = FunctionInliningRewriter.expressionKey(function.getName(), sourceColumn);
        if (expressionIndexes.containsKey(canonicalKey)) {
            throw new IllegalStateException("Expression index already exists on " + canonicalKey);
        }
        String hiddenKey = "__EXPR_" + expressionIndexes.size();
        ExpressionIndexDef def = new ExpressionIndexDef(function, sourceColumn, hiddenKey, canonicalKey);
        Map<String, Class<?>> mutableTypes = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        mutableTypes.putAll(columnTypes);
        mutableTypes.put(hiddenKey, function.getReturnType());
        this.columnTypes = mutableTypes;
        expressionIndexes.put(canonicalKey, def);
        expressionIndexExpressions.clear();

        Index index = new BTreeIndex(function.getReturnType());
        for (int i = 0; i < rows.size(); i++) {
            Map<String, Object> row = withExpressionIndexes(rows.get(i));
            rows.set(i, row);
            // Prompt 50 (java:S2259): withExpressionIndexes preserves a null input row.
            if (row == null) {
                continue;
            }
            Object key = row.get(hiddenKey);
            if (key != null) {
                index.insert(key, i);
            }
        }
        indexes.put(hiddenKey, index);
        indexDefinitions.put(hiddenKey, BTREE_EXPR_PREFIX + canonicalKey);
        markStatsDirty();
    }

    Index getExpressionIndex(String canonicalKey) {
        ExpressionIndexDef def = expressionIndexes.get(canonicalKey);
        return def == null ? null : indexes.get(def.hiddenKey);
    }

    String getExpressionIndexColumn(String canonicalKey) {
        ExpressionIndexDef def = expressionIndexes.get(canonicalKey);
        return def == null ? null : def.hiddenKey;
    }

    private void applyExpressionIndexes(Map<String, Object> row) {
        Map<String, Object> computed = withExpressionIndexes(row);
        if (computed != row) {
            row.putAll(computed);
        }
    }

    private Map<String, Object> withExpressionIndexes(Map<String, Object> row) {
        if (row == null || expressionIndexes.isEmpty()) {
            return row;
        }
        Map<String, Object> result = null;
        for (ExpressionIndexDef def : expressionIndexes.values()) {
            Object source = row.get(def.sourceColumn);
            Map<String, Object> bindings = new LinkedHashMap<>();
            bindings.put(def.function.getParameters().keySet().iterator().next(), source);
            Object value = compiledExpression(def).evaluate(bindings, null, EvaluationContext.EMPTY);
            if (result == null) {
                result = new HashMap<>(row);
            }
            result.put(def.hiddenKey, value);
        }
        return result == null ? row : result;
    }

    private Expression compiledExpression(ExpressionIndexDef def) {
        return expressionIndexExpressions.computeIfAbsent(def.canonicalKey, ignored ->
                new ExpressionParser(def.function.getParameters(), QueryParser::parseDefaultLiteral, true)
                        .parse(def.function.getBodyExpression(), def.function.getReturnType()));
    }

    private Map.Entry<String, Index> buildExpressionBTreeIndex(String column, String definition, int n) {
        String canonicalKey = definition.substring(BTREE_EXPR_PREFIX.length());
        ExpressionIndexDef def = expressionIndexes.get(canonicalKey);
        Class<?> keyType = columnTypes.get(column);
        if (keyType == null && def != null) {
            keyType = FunctionTypes.javaType(def.function.getReturnTypeName());
        }
        BTreeIndex index = new BTreeIndex(keyType);
        for (int i = 0; i < n; i++) {
            Object key = rows.get(i).get(column);
            if (key != null) {
                index.insert(key, i);
            }
        }
        return Map.entry(column, index);
    }

    private boolean isFileInitialized;
    private boolean hasClusteredIndex;
    private String clusteredIndexColumn;
    private transient BTreeClusteredIndex clusteredIndex;
    private transient Database database;
    private transient ReentrantReadWriteLock tableLock;
    private String tablespaceName;
    private int formatVersion = CURRENT_FORMAT_VERSION;

    /**
     * Table statistics used by the optimizer (see {@link #getStatistics()} and
     * {@link #analyze()}). {@code rowCount} is kept exactly in sync with the
     * row list (O(1) maintenance on INSERT/DELETE); {@code avgRowSizeBytes}
     * starts as a schema-only estimate and is refined by the full O(rows)
     * pass that runs asynchronously after mutations and synchronously on
     * {@code ANALYZE TABLE}, together with {@code lastAnalyzedMillis}.
     */
    private long rowCount;
    private long avgRowSizeBytes;
    private long lastAnalyzedMillis;
    private volatile Map<String, ColumnStatistics> columnStatistics = new HashMap<>();
    private final AtomicLong rowsChangedSinceAnalyze = new AtomicLong();
    /**
     * Monotonically increasing version counter, incremented on every DML
     * mutation. Used for optimistic concurrency control at COMMIT time.
     */
    private transient AtomicLong version = new AtomicLong(0);
    private transient Object statsLock = new Object();
    private transient volatile boolean statsDirty;
    private transient volatile boolean statsRefreshScheduled;

    /** When true, index insert/update operations are skipped (bulk-load mode). */
    private transient volatile boolean indicesDisabled;

    /** Partitioning fields */
    private boolean partitioned;
    private String partitionType;
    private String partitionColumn;
    private transient PartitionManager partitionManager;

    /**
     * Table-level read/write lock. Writers (INSERT, DELETE, CREATE INDEX swap
     * phase) hold the write lock; readers (SELECT) hold the read lock. During
     * clustered index creation, the expensive sort + bulk-load phases run
     * without holding any lock; only the final atomic swap acquires the write
     * lock, minimising read disruption.
     */
    // tableLock is initialized in constructor

    /** Queued index operations when deferred mode is active; null when not deferring. */
    private transient List<Runnable> deferredIndexOps;

    /**
     * True when an auto-commit mutation has been persisted only in memory and the
     * data file is still stale (Prompt: coalesced persistence).
     */
    private transient volatile boolean persistDirty;

    /**
     * Returns the table's read-write lock for synchronization.
     */
    public ReentrantReadWriteLock getTableLock() {
        return tableLock;
    }

    /** Number of auto-commit mutations folded into the pending write. */
    private transient volatile int pendingPersistCount;
    
    /**
     * True if this table has ever had uncommitted MVCC changes since the last
     * clean persist (or since load). Used to disable Avro pushdown when the
     * on-disk file may not match the current MVCC state.
     */
    private transient volatile boolean mvccDirtySincePersist;

    /**
     * True while {@link #saveToFile} is rewriting the data file: the dirty
     * flags were already cleared but the temp+rename has not landed yet, so
     * the on-disk file is still the previous version. Avro pushdown readers
     * must scan in memory while this is set (fix for COUNT(*)=999 stale read).
     */
    private transient volatile boolean persistSaving;

    

    /** Tracks positions of tombstoned (logically deleted) rows. Physical removal happens only during {@link #compact()}. */
    private transient BitSet deletedRows;

    /** Number of indexes restored from serialized data during load. */
    private transient int indexesRestoredOnLoad;

    /** Number of indexes rebuilt from rows during load. */
    private transient int indexesRebuiltOnLoad;

    /** True when clustered index was restored from serialized data during load. */
    private transient boolean clusteredRestoredOnLoad;

    /**
     * MVCC metadata per row: maps row index to version information.
     * Null/empty means no MVCC versioning (bootstrap or auto-commit path).
     */
    private transient ConcurrentHashMap<Integer, RowVersionMeta> rowVersions;

    /**
     * Row indexes with a pending (uncommitted) MVCC change. Idempotent
     * add/remove set (a row can accrue several undo records and be rolled back
     * more than once); guards the Avro storage pushdown, which reads only the
     * physical rows and would otherwise miss shadow pre-images.
     */
    private transient java.util.Set<Integer> uncommittedMvccRows = ConcurrentHashMap.newKeySet();

    /**
     * Prompt4 #138: logical visibility map (rows-per-page blocks). Derived MVCC
     * state — never serialized; rebuilt as "all committed" on load.
     */
    private transient volatile VisibilityMap visibilityMap;

    /**
     * Daemon scheduler for the asynchronous statistics refresh. Daemon threads
     * never keep the JVM alive, so the refresh never blocks Maven/JUnit exit.
     * Mutations coalesce into a single refresh because {@code markStatsDirty}
     * only schedules while no refresh is already pending.
     */
    private static final ScheduledExecutorService STATS_SCHEDULER =
            Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "table-stats-refresh");
                thread.setDaemon(true);
                return thread;
            });

    /** Delay before a dirty statistics refresh runs, coalescing insert bursts. */
    private static final long STATS_REFRESH_DELAY_MILLIS = 150;

    /**
     * Shared ForkJoinPool for parallel index-build phases (sorting, bulk-load).
     * Uses {@link Runtime#availableProcessors()} parallelism. Daemon threads
     * so it does not block JVM exit.
     */
    private static final ForkJoinPool INDEX_BUILD_POOL = new ForkJoinPool(
            Runtime.getRuntime().availableProcessors(),
            pool -> {
                ForkJoinWorkerThread t = ForkJoinPool.defaultForkJoinWorkerThreadFactory.newThread(pool);
                t.setDaemon(true);
                t.setName("diesel-index-build-" + t.getPoolIndex());
                return t;
            },
            null, true);

    /** Row count threshold above which parallel sort is used during index creation. */
    private static final int PARALLEL_SORT_THRESHOLD = 10_000;

    private static final DateTimeFormatter STATS_TIMESTAMP_FORMAT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    /**
     * Creates a table with the given schema. When {@code primaryKeyColumn} is
     * not null it must be part of the schema, and a unique clustered index is
     * built over it.
     *
     * @param database         the owning database (for data-dir resolution)
     * @param name             the table name
     * @param columns          the ordered list of column names
     * @param columnTypes      the column name to type mapping
     * @param primaryKeyColumn the primary key column, or null for none
     * @param sequences        the sequences usable by this table, or null
     * @throws IllegalArgumentException if the schema is invalid or the primary
     *                                  key column is missing
     */
    public Table(Database database, String name, List<String> columns, Map<String, Class<?>> columnTypes, String primaryKeyColumn, Map<String, Sequence> sequences) {
        this.database = database;
        this.name = name;
        this.columns = new ArrayList<>(columns);
        this.columnTypes = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        this.columnTypes.putAll(columnTypes);
        this.primaryKeyColumn = primaryKeyColumn;
        this.rows = new ArrayList<>();
        this.storage = StorageFactory.create(
                System.getProperty(DIESEL_STORAGE_TYPE_KEY,
                        getConfigProperty(STORAGE_TYPE_KEY, IN_MEMORY_STORAGE)),
                name, columns, columnTypes);
        // Use enhanced RowStorage interface to reduce instanceof duplication
        RowStorage.callWith(storage,s -> {
            if (s instanceof AbstractRowStorage ars) {
                String dir = database != null && database.getDataDir() != null ? database.getDataDir() : ".";
                ars.setDataDir(dir);
                if (primaryKeyColumn != null) {
                    ars.setPrimaryKeyColumn(primaryKeyColumn);
                }
            }
        });
        this.rowLocks = new ConcurrentHashMap<>();
        this.indexes = new ConcurrentHashMap<>();
        this.sequences = sequences != null ? new ConcurrentHashMap<>(sequences) : new ConcurrentHashMap<>();
        this.tableLock = new ReentrantReadWriteLock();
        this.isFileInitialized = false;
        this.hasClusteredIndex = false;
        this.clusteredIndexColumn = null;
        this.clusteredIndex = null;
        this.deletedRows = new BitSet();
        this.visibilityMap = new VisibilityMap(name,
                VisibilityMap.DEFAULT_ROWS_PER_PAGE, ConfigLoader.getVisibilityMapEnabled());
        this.tableLock = new ReentrantReadWriteLock();
        this.rowCount = 0;
        this.avgRowSizeBytes = estimateAverageRowSizeBytes();
        this.lastAnalyzedMillis = 0;
        
        // Partitioning fields
        this.partitioned = false;
        this.partitionType = null;
        this.partitionColumn = null;
        this.partitionManager = null;

        validateSchema(columns, columnTypes);

        // Initialize schema versions
        long timeoutMinutes = Long.parseLong(
            System.getProperty(SCHEMA_OLD_VERSION_TIMEOUT_MIN, "10"));
        this.schemaVersions = new SchemaVersionRegistry(
            new ArrayList<>(this.columns),
            new TreeMap<>(String.CASE_INSENSITIVE_ORDER) {{ putAll(columnTypes); }},
            "CREATE TABLE " + name,
            timeoutMinutes
        );

        if (primaryKeyColumn != null) {
            if (!this.columnTypes.containsKey(primaryKeyColumn)) {
                throw new IllegalArgumentException("Primary key column " + primaryKeyColumn + ErrorMessages.DOES_NOT_EXIST);
            }
            createUniqueClusteredIndex(primaryKeyColumn);
        }

        LOGGER.info("Created table: {} with columns {}, types {}, primary key: {}, sequences: {}",
                name, columns, columnTypes, primaryKeyColumn, this.sequences.keySet());
    }

    /**
     * Returns the owning database, or null when the table was deserialized
     * without one.
     *
     * @return the owning database, possibly null
     */
    public Database getDatabase() {
        return database;
    }

    /**
     * Attaches a database to this table, used to restore the transient
     * reference after deserialization.
     *
     * @param database the database to attach
     */
    public void attachDatabase(Database database) {
        this.database = database;
    }

    /**
     * Private constructor for {@link #copyForTransaction()} — skips schema
     * validation and clustered index creation (indexes are rebuilt at the end).
     */
    private Table(Database database, String name, List<String> columns,
                  Map<String, Class<?>> columnTypes, String primaryKeyColumn) {
        this.database = database;
        this.name = name;
        this.columns = columns;
        this.columnTypes = columnTypes;
        this.primaryKeyColumn = primaryKeyColumn;
        this.rows = new ArrayList<>();
        this.storage = new InMemoryRowStorage(name, columns, columnTypes);
        this.rowLocks = new ConcurrentHashMap<>();
        this.indexes = new ConcurrentHashMap<>();
        this.sequences = new ConcurrentHashMap<>();
        this.deletedRows = new BitSet();
        this.rowVersions = new ConcurrentHashMap<>();
        this.visibilityMap = new VisibilityMap(name,
                VisibilityMap.DEFAULT_ROWS_PER_PAGE, ConfigLoader.getVisibilityMapEnabled());
        this.tableLock = new ReentrantReadWriteLock();
        this.statsLock = new Object();
        this.statsDirty = false;
        this.statsRefreshScheduled = false;
        this.indicesDisabled = false;
        this.deferredIndexOps = null;
        
        // Schema versions are initialized in the calling copyForTransaction() method
        // to ensure transaction-local isolation
        this.persistDirty = false;
        this.pendingPersistCount = 0;
        this.formatVersion = CURRENT_FORMAT_VERSION;
        this.version = new AtomicLong(0);
    }

    /**
     * Creates an independent copy of this table for use inside a transaction.
     * Copies rows and metadata directly, avoiding ObjectOutputStream/ObjectInputStream
     * overhead. Indexes are rebuilt from scratch (same cost as deserialization).
     *
     * <p>Row values are shallow-copied ({@code new HashMap<>(row)}) because
     * DieselDB stores only immutable types (Integer, Long, String, BigDecimal,
     * LocalDate, LocalDateTime, UUID, Boolean).
     */
    public Table copyForTransaction() {
        Table copy = new Table(this.database, this.name,
                new ArrayList<>(this.columns),
                new TreeMap<>(String.CASE_INSENSITIVE_ORDER) {{ putAll(columnTypes); }},
                this.primaryKeyColumn);
        
        // Create fresh schema registry with current schema as version 1
        // Transaction-local copies don't inherit version history
        long timeoutMinutes = Long.parseLong(
            System.getProperty(SCHEMA_OLD_VERSION_TIMEOUT_MIN, "10"));
        copy.schemaVersions = new SchemaVersionRegistry(
            new ArrayList<>(copy.columns),
            new TreeMap<>(String.CASE_INSENSITIVE_ORDER) {{ putAll(copy.columnTypes); }},
            "Transaction copy of schema " + getSchemaVersions().currentVersion(),
            timeoutMinutes
        );

        // Deep-copy rows: new list, each row Map shallow-copied.
        for (Map<String, Object> row : this.rows) {
            copy.rows.add(new HashMap<>(row));
        }
        // Mirror the copied rows into the copy's (fresh) storage with a single
        // wholesale replacement instead of per-row insertAt mirroring, so the
        // copy cost stays O(n) and the storage mirror aligns with copy.rows.
        // The copy's storage is a plain in-memory backend without a
        // DelimitedIndexManager, so the bulk window is a no-op there; the
        // engine-level indexes are rebuilt once below via rebuildAllIndexes().
        copy.storage.beginBulkUpdate();
        try {
            copy.storage.setRows(copy.rows);
        } finally {
            copy.storage.endBulkUpdate();
        }

        // Deep-copy deletedRows BitSet.
        copy.deletedRows = this.deletedRows != null ? (BitSet) this.deletedRows.clone() : new BitSet();
        copy.visibilityMap = this.visibilityMap == null
                ? new VisibilityMap(name, VisibilityMap.DEFAULT_ROWS_PER_PAGE,
                    ConfigLoader.getVisibilityMapEnabled())
                : this.visibilityMap.copy();

        // Share sequences — Sequence.nextValue() is synchronized.
        copy.sequences = new ConcurrentHashMap<>(this.sequences);

        // Copy index metadata.
        copy.indexDefinitions.putAll(this.indexDefinitions);
        copy.expressionIndexes.putAll(this.expressionIndexes);
        copy.namedUniqueConstraints.putAll(this.namedUniqueConstraints);
        copy.coverColumnDefinitions.putAll(this.coverColumnDefinitions);
        copy.addForeignKeys(getForeignKeys());
        copy.addCheckConstraints(getCheckConstraints());
        copy.setNotNullColumns(getNotNullColumns());
        copy.setColumnDefaults(getColumnDefaults());
        copy.setNotNullConstraintNames(getNotNullConstraintNames());
        copy.setDefaultConstraintNames(getDefaultConstraintNames());

        // Copy per-column collations (prompt4 #49).
        copy.setColumnCollations(this.getColumnCollations());

        // Copy clustered index metadata.
        copy.hasClusteredIndex = this.hasClusteredIndex;
        copy.clusteredIndexColumn = this.clusteredIndexColumn;

        // Copy stats.
        copy.rowCount = this.rowCount;
        copy.avgRowSizeBytes = this.avgRowSizeBytes;
        copy.lastAnalyzedMillis = this.lastAnalyzedMillis;

        copy.isFileInitialized = this.isFileInitialized;
        copy.formatVersion = this.formatVersion;

        // Snapshot the source version at copy time.
        copy.version = new AtomicLong(this.version.get());

        // Rebuild all indexes from the copied rows.
        copy.rebuildAllIndexes();

        return copy;
    }

    private void validateSchema(List<String> columns, Map<String, Class<?>> columnTypes) {
        for (String column : columns) {
            if (!columnTypes.containsKey(column)) {
                LOGGER.error("Schema validation failed: Column {} missing in columnTypes {}",
                        column, columnTypes.keySet());
                throw new IllegalArgumentException(ErrorMessages.COLUMN_PREFIX + column + " missing in columnTypes");
            }
        }
        for (String column : columnTypes.keySet()) {
            if (!columns.contains(column)) {
                LOGGER.warn("Column {} in columnTypes but not in columns list {}", column, columns);
            }
        }
    }

    /**
     * Returns the table name.
     *
     * @return the table name
     */
    public String getName() {
        return name;
    }

    /**
     * Returns the secondary indexes keyed by column name.
     *
     * @return the secondary index map
     */
    public Map<String, Index> getIndexes() {
        return indexes;
    }

    /**
     * Returns true if this table is partitioned.
     *
     * @return true if the table is partitioned
     */
    public boolean isPartitioned() {
        return partitioned;
    }

    /**
     * Sets whether this table is partitioned.
     *
     * @param partitioned true if the table is partitioned
     */
    public void setPartitioned(boolean partitioned) {
        this.partitioned = partitioned;
    }

    /**
     * Returns the partition type.
     *
     * @return the partition type
     */
    public String getPartitionType() {
        return partitionType;
    }

    /**
     * Sets the partition type.
     *
     * @param partitionType the partition type
     */
    public void setPartitionType(String partitionType) {
        this.partitionType = partitionType;
    }

    /**
     * Returns the partition column name.
     *
     * @return the partition column name
     */
    public String getPartitionColumn() {
        return partitionColumn;
    }

    /**
     * Sets the partition column name.
     *
     * @param partitionColumn the partition column name
     */
    public void setPartitionColumn(String partitionColumn) {
        this.partitionColumn = partitionColumn;
    }

    /**
     * Returns the partition manager for this table.
     *
     * @return the partition manager
     */
    public PartitionManager getPartitionManager() {
        return partitionManager;
    }

    /**
     * Sets the partition manager for this table.
     *
     * @param partitionManager the partition manager
     */
    public void setPartitionManager(PartitionManager partitionManager) {
        this.partitionManager = partitionManager;
    }

    /**
     * True when any index (single-column, composite member, or covering index
     * storing the column) is keyed on the given column (prompt4 #39: an
     * indexed column cannot be dropped INPLACE - it needs the COPY fallback).
     */
    boolean hasIndexOnColumn(String column) {
        if (column == null) {
            return false;
        }
        for (String key : indexes.keySet()) {
            if (indexKeyTouchesColumn(key, column)) {
                return true;
            }
        }
        for (Map.Entry<String, List<String>> entry : coverColumnDefinitions.entrySet()) {
            if (entry.getValue() != null) {
                for (String cover : entry.getValue()) {
                    if (cover.equalsIgnoreCase(column)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    /**
     * Removes every index keyed on (or covering) the given column and returns
     * the removed index keys (prompt4 #39: DROP COLUMN). Caller must hold the
     * table write lock. The keys are also cleared from the definition maps, so
     * persistence and rebuilds skip them.
     */
    List<String> dropIndexesForColumn(String column) {
        List<String> removed = new ArrayList<>();
        java.util.Iterator<String> it = indexes.keySet().iterator();
        while (it.hasNext()) {
            String key = it.next();
            if (indexKeyTouchesColumn(key, column) || indexCoversColumn(key, column)) {
                it.remove();
                indexDefinitions.remove(key);
                coverColumnDefinitions.remove(key);
                removed.add(key);
            }
        }
        // Defensive: definitions without a live index entry must not resurrect.
        indexDefinitions.keySet().removeIf(key ->
                indexKeyTouchesColumn(key, column) || indexCoversColumn(key, column));
        expressionIndexes.values().removeIf(def ->
                removed.contains(def.hiddenKey) || def.sourceColumn.equalsIgnoreCase(column));
        if (!removed.isEmpty()) {
            LOGGER.info("Dropped index(es) {} on column {} of table {} (DROP COLUMN)",
                    removed, column, name);
        }
        return removed;
    }

    /**
     * Serializable snapshot of every index-related map, captured immediately
     * before a DROP INDEX so that ROLLBACK can restore the exact pre-drop
     * state (prompt4 #150). Shallow copies: the Index objects themselves are
     * already Serializable (they are written to the .table file).
     */
    static final class IndexStateSnapshot implements Serializable {
        private static final long serialVersionUID = 1L;
        private final Map<String, Index> indexes;
        private final Map<String, String> definitions;
        private final Map<String, List<String>> coverColumns;
        private final Map<String, ExpressionIndexDef> expressionIndexes;
        private final Map<String, String> namedUniqueConstraints;

        IndexStateSnapshot(Map<String, Index> indexes, Map<String, String> definitions,
                           Map<String, List<String>> coverColumns,
                           Map<String, ExpressionIndexDef> expressionIndexes,
                           Map<String, String> namedUniqueConstraints) {
            this.indexes = new HashMap<>(indexes);
            this.definitions = new HashMap<>(definitions);
            this.coverColumns = new HashMap<>(coverColumns);
            this.expressionIndexes = new HashMap<>(expressionIndexes);
            this.namedUniqueConstraints = new HashMap<>(namedUniqueConstraints);
        }
    }

    /** Captures all index metadata for rollback (prompt4 #150). Caller holds the write lock. */
    IndexStateSnapshot captureIndexState() {
        return new IndexStateSnapshot(indexes, indexDefinitions, coverColumnDefinitions,
                expressionIndexes, namedUniqueConstraints);
    }

    /**
     * Restores a snapshot captured by {@link #captureIndexState()} during
     * ROLLBACK (prompt4 #150). All restored maps are replaced wholesale so
     * stale entries left by intervening DML are removed as well.
     */
    void restoreIndexState(IndexStateSnapshot snapshot) {
        indexes.clear();
        indexDefinitions.clear();
        coverColumnDefinitions.clear();
        expressionIndexes.clear();
        expressionIndexExpressions.clear();
        namedUniqueConstraints.clear();
        indexes.putAll(snapshot.indexes);
        indexDefinitions.putAll(snapshot.definitions);
        coverColumnDefinitions.putAll(snapshot.coverColumns);
        expressionIndexes.putAll(snapshot.expressionIndexes);
        namedUniqueConstraints.putAll(snapshot.namedUniqueConstraints);
        markStatsDirty();
    }

    static final class TruncateSnapshot implements Serializable {
        private static final long serialVersionUID = 1L;
        private final List<Map<String, Serializable>> rows;
        private final BitSet deletedRows;
        private final Map<Integer, RowVersionMeta> rowVersions;
        private final Set<Integer> uncommittedMvccRows;
        private final Map<String, Long> sequenceValues;

        TruncateSnapshot(List<Map<String, Object>> rows, BitSet deletedRows,
                         Map<Integer, RowVersionMeta> rowVersions,
                         Set<Integer> uncommittedMvccRows, Map<String, Long> sequenceValues) {
            this.rows = new ArrayList<>();
            for (Map<String, Object> row : rows) {
                this.rows.add(row == null ? null : serializableRow(row));
            }
            this.deletedRows = deletedRows == null ? new BitSet() : (BitSet) deletedRows.clone();
            this.rowVersions = rowVersions == null ? new HashMap<>()
                    : new HashMap<>(rowVersions);
            this.uncommittedMvccRows = uncommittedMvccRows == null ? new HashSet<>()
                    : new HashSet<>(uncommittedMvccRows);
            this.sequenceValues = sequenceValues == null ? new HashMap<>()
                    : new HashMap<>(sequenceValues);
        }

        @SuppressWarnings("unchecked")
        private static Map<String, Serializable> serializableRow(Map<String, Object> row) {
            return (Map<String, Serializable>) (Map<?, ?>) new LinkedHashMap<>(row);
        }

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> getRows() {
            return (List<Map<String, Object>>) (List<?>) rows;
        }

        Map<String, Long> getSequenceValues() {
            return sequenceValues;
        }
    }

    private TruncateSnapshot captureTruncateSnapshotUnsafe() {
        Map<String, Long> sequenceValues = new HashMap<>();
        if (sequences != null) {
            for (Map.Entry<String, Sequence> entry : sequences.entrySet()) {
                sequenceValues.put(entry.getKey(), entry.getValue().getCurrentValue());
            }
        }
        return new TruncateSnapshot(rows, deletedRows, rowVersions, uncommittedMvccRows,
                sequenceValues);
    }

    TruncateSnapshot fastTruncate() {
        return fastTruncate(true);
    }

    TruncateSnapshot fastTruncate(boolean withSnapshot) {
        tableLock.writeLock().lock();
        try {
            if (dualWrite != null) {
                throw new IllegalStateException(
                        "TRUNCATE TABLE not allowed during ALTER TABLE ... ALGORITHM=COPY on " + name);
            }
            TruncateSnapshot snapshot = withSnapshot ? captureTruncateSnapshotUnsafe() : null;
            rows.clear();
            if (storage != null) {
                storage.beginBulkUpdate();
                try {
                    storage.setRows(Collections.emptyList());
                } finally {
                    storage.endBulkUpdate();
                }
            }
            deletedRows = new BitSet();
            rowVersions = new ConcurrentHashMap<>();
            uncommittedMvccRows = ConcurrentHashMap.newKeySet();
            rowLocks = new ConcurrentHashMap<>();
            if (visibilityMap != null) {
                visibilityMap.reset();
            }
            rowCount = 0;
            version.incrementAndGet();
            rebuildAllIndexes();
            if (sequences != null) {
                for (Sequence sequence : sequences.values()) {
                    sequence.reset();
                }
            }
            markStatsDirty();
            mvccDirtySincePersist = true;
            markAlterPersistDirty();
            return snapshot;
        } finally {
            tableLock.writeLock().unlock();
        }
    }

    void restoreTruncateSnapshot(TruncateSnapshot snapshot) {
        tableLock.writeLock().lock();
        try {
            replaceRowsFromSnapshot(snapshot.getRows());
            deletedRows = (BitSet) snapshot.deletedRows.clone();
            rowVersions = new ConcurrentHashMap<>(snapshot.rowVersions);
            uncommittedMvccRows = new HashSet<>(snapshot.uncommittedMvccRows);
            rowLocks = new ConcurrentHashMap<>();
            if (visibilityMap != null) {
                visibilityMap.reset();
            }
            if (sequences != null) {
                for (Map.Entry<String, Long> entry : snapshot.getSequenceValues().entrySet()) {
                    Sequence sequence = sequences.get(entry.getKey());
                    if (sequence != null) {
                        sequence.resetTo(entry.getValue());
                    }
                }
            }
            rebuildAllIndexes();
            rowCount = getLiveRowCount();
            markStatsDirty();
            mvccDirtySincePersist = true;
            markAlterPersistDirty();
        } finally {
            tableLock.writeLock().unlock();
        }
    }

    void restoreRowsFromRecovery(List<Map<String, Object>> recoveredRows,
                                 Map<String, Long> sequenceValues) {
        tableLock.writeLock().lock();
        try {
            replaceRowsFromSnapshot(recoveredRows);
            deletedRows = new BitSet();
            rowVersions = new ConcurrentHashMap<>();
            uncommittedMvccRows = ConcurrentHashMap.newKeySet();
            rowLocks = new ConcurrentHashMap<>();
            if (visibilityMap != null) {
                visibilityMap.reset();
            }
            if (sequences != null) {
                for (Map.Entry<String, Long> entry : sequenceValues.entrySet()) {
                    Sequence sequence = sequences.get(entry.getKey());
                    if (sequence != null) {
                        sequence.resetTo(entry.getValue());
                    }
                }
            }
            rebuildAllIndexes();
            rowCount = getLiveRowCount();
            markStatsDirty();
            mvccDirtySincePersist = true;
            markAlterPersistDirty();
        } finally {
            tableLock.writeLock().unlock();
        }
    }

    private void replaceRowsFromSnapshot(List<Map<String, Object>> source) {
        List<Map<String, Object>> replacement = new ArrayList<>();
        for (Map<String, Object> row : source) {
            replacement.add(row == null ? null : new LinkedHashMap<>(row));
        }
        rows.clear();
        rows.addAll(replacement);
        if (storage != null) {
            storage.beginBulkUpdate();
            try {
                storage.setRows(replacement);
            } finally {
                storage.endBulkUpdate();
            }
        }
    }

    /**
     * Resolves a user-visible index name to the internal key used by
     * {@code indexes}/{@code indexDefinitions}. Covers single-column keys,
     * composite "A+B" keys, expression keys, bitmap names embedded in the
     * definition ("BITMAP:NAME") and named UNIQUE constraints.
     */
    String resolveIndexName(String indexName) {
        if (indexName == null || indexName.isEmpty()) {
            return null;
        }
        String mapped = namedUniqueConstraints.get(indexName.toUpperCase(Locale.ROOT));
        if (mapped != null && indexDefinitions.containsKey(mapped)) {
            return mapped;
        }
        for (String key : indexDefinitions.keySet()) {
            if (key.equalsIgnoreCase(indexName)) {
                return key;
            }
        }
        for (Map.Entry<String, String> entry : indexDefinitions.entrySet()) {
            String definition = entry.getValue();
            if (definition.equalsIgnoreCase(indexName)) {
                return entry.getKey();
            }
            int colon = definition.indexOf(':');
            if (colon > 0 && definition.substring(colon + 1).equalsIgnoreCase(indexName)) {
                return entry.getKey();
            }
        }
        return null;
    }

    /** True when an index with this user-visible name exists on this table. */
    boolean hasIndexNamed(String indexName) {
        return resolveIndexName(indexName) != null;
    }

    /**
     * Drops a single index by its user-visible name and returns the removed
     * internal key, or {@code null} when no such index exists. Caller holds
     * the table write lock.
     */
    String dropIndexByName(String indexName) {
        String key = resolveIndexName(indexName);
        if (key == null) {
            return null;
        }
        indexes.remove(key);
        indexDefinitions.remove(key);
        coverColumnDefinitions.remove(key);
        expressionIndexes.values().removeIf(def ->
                key.equalsIgnoreCase(def.hiddenKey) || key.equalsIgnoreCase(def.canonicalKey));
        expressionIndexExpressions.clear();
        namedUniqueConstraints.values().removeIf(key::equalsIgnoreCase);
        markStatsDirty();
        LOGGER.info("Dropped index {} of table {}", key, name);
        return key;
    }

    /** True when the index key names the column outright or as a composite member. */
    private static boolean indexKeyTouchesColumn(String indexKey, String column) {
        if (indexKey.equalsIgnoreCase(column)) {
            return true;
        }
        if (indexKey.indexOf('+') >= 0) {
            for (String part : indexKey.split("\\+")) {
                if (part.trim().equalsIgnoreCase(column)) {
                    return true;
                }
            }
        }
        return false;
    }

    /** True when a covering index stores the column's values. */
    private boolean indexCoversColumn(String indexKey, String column) {
        List<String> covers = coverColumnDefinitions.get(indexKey);
        if (covers == null) {
            return false;
        }
        for (String cover : covers) {
            if (cover.equalsIgnoreCase(column)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns whether the table has been written to disk at least once.
     *
     * @return the file-initialized flag
     */
    public boolean isFileInitialized() {
        return isFileInitialized;
    }

    /**
     * Sets the file-initialized flag.
     *
     * @param fileInitialized the new flag value
     */
    public void setFileInitialized(boolean fileInitialized) {
        isFileInitialized = fileInitialized;
    }

    /**
     * Returns the read/write lock guarding the given row, creating it on
     * demand.
     *
     * @param rowIndex the row index
     * @return the row's lock
     */
    public ReentrantReadWriteLock getRowLock(int rowIndex) {
        return rowLocks.computeIfAbsent(rowIndex, k -> new ReentrantReadWriteLock());
    }

    /**
     * Returns the sequences registered for this table.
     *
     * @return the sequence map
     */
    public Map<String, Sequence> getSequences() {
        return sequences;
    }
    
    /**
     * Returns the set of deleted row indexes for this table.
     *
     * @return the deleted rows bitset
     */
    public BitSet getDeletedRows() {
        return deletedRows;
    }
    
    /**
     * Returns the cover column definitions for indexes in this table.
     *
     * @return the cover column definitions map
     */
    public Map<String, List<String>> getCoverColumnDefinitions() {
        return coverColumnDefinitions;
    }
    
    /**
     * Returns the exact number of rows in the table.
     * This method traverses all rows to count them, unlike the statistics-based estimate.
     *
     * @return the exact row count
     */
    public int getRowCount() {
        return rows.size();
    }

    /**
     * Builds a B-tree secondary index over the column, failing when the
     * column does not exist.
     *
     * @param columnName the column to index
     * @throws IllegalArgumentException if the column does not exist
     */
    public void createBTreeIndex(String columnName) {
        createSecondaryIndex(columnName, ErrorMessages.INDEX_BTREE, BTreeIndex::new, false);
        LOGGER.info("Created B-tree index on column {} for table {}", columnName, name);
    }

    /**
     * Builds a hash secondary index over the column, failing when the column
     * does not exist.
     *
     * @param columnName the column to index
     * @throws IllegalArgumentException if the column does not exist
     */
    public void createHashIndex(String columnName) {
        createSecondaryIndex(columnName, ErrorMessages.INDEX_HASH, HashIndex::new, false);
        LOGGER.info("Created hash index on column {} for table {}", columnName, name);
    }

    /**
     * Builds a bitmap index over a low-cardinality column (Prompt4 #135).
     * Unlike the other secondary indexes, NULL values are indexed in a
     * dedicated bitmap so they can be searched explicitly.
     *
     * @param columnName the column to index
     * @throws IllegalArgumentException if the column does not exist
     */
    public void createBitmapIndex(String columnName) {
        createBitmapIndex(columnName, null);
    }

    /**
     * Builds a named bitmap index over a low-cardinality column.
     *
     * @param columnName the column to index
     * @param indexName  optional DDL name, kept in the definition for SHOW CREATE INDEXES
     */
    public void createBitmapIndex(String columnName, String indexName) {
        if (!columnTypes.containsKey(columnName)) {
            throw new ColumnNotFoundException(ErrorMessages.COLUMN_PREFIX + columnName + ErrorMessages.DOES_NOT_EXIST);
        }
        rejectCaseInsensitiveIndex(columnName);
        BitmapIndexAdapter index = new BitmapIndexAdapter(columnName, columnTypes.get(columnName));
        for (int i = 0; i < rows.size(); i++) {
            index.insert(rows.get(i).get(columnName), i);
        }
        indexes.put(columnName, index);
        String indexLabel = indexName == null || indexName.isBlank()
                ? columnName : indexName.toUpperCase(Locale.ROOT);
        indexDefinitions.put(columnName, ErrorMessages.INDEX_BITMAP + ":" + indexLabel);
        LOGGER.info("Created bitmap index {} on column {} for table {}", indexLabel, columnName, this.name);
    }

    /**
     * Builds an inverted full-text index over an already-populated text column.
     */
    public void createFullTextIndex(String columnName, Language language) {
        if (!columnTypes.containsKey(columnName)) {
            throw new ColumnNotFoundException(ErrorMessages.COLUMN_PREFIX + columnName + ErrorMessages.DOES_NOT_EXIST);
        }
        rejectCaseInsensitiveIndex(columnName);
        FtsIndexAdapter index = new FtsIndexAdapter(columnName, language);
        for (int i = 0; i < rows.size(); i++) {
            index.insert(rows.get(i).get(columnName), i);
        }
        indexes.put(columnName, index);
        indexDefinitions.put(columnName, ErrorMessages.INDEX_FULL_TEXT + ":" + language.code());
        LOGGER.info("Created full-text index on column {} for table {}", columnName, name);
    }

    public void createFullTextIndex(String columnName) {
        createFullTextIndex(columnName, Language.EN);
    }

    /**
     * Builds a GIN inverted index over an already-populated JSONB column.
     */
    public void createGinIndex(String columnName) {
        if (!columnTypes.containsKey(columnName)) {
            throw new ColumnNotFoundException(ErrorMessages.COLUMN_PREFIX + columnName + ErrorMessages.DOES_NOT_EXIST);
        }
        rejectCaseInsensitiveIndex(columnName);
        GinIndexAdapter index = new GinIndexAdapter(columnName, columnTypes.get(columnName));
        for (int i = 0; i < rows.size(); i++) {
            index.insert(rows.get(i).get(columnName), i);
        }
        indexes.put(columnName, index);
        indexDefinitions.put(columnName, ErrorMessages.INDEX_GIN);
        LOGGER.info("Created GIN index on column {} for table {}", columnName, name);
    }

    /**
     * Builds a unique secondary index over the column, failing on duplicate
     * keys and unknown columns.
     *
     * @param columnName the column to index
     * @throws IllegalArgumentException if the column does not exist
     * @throws IllegalStateException    if the column already holds duplicate keys
     */
    public void createUniqueIndex(String columnName) {
        createUniqueIndex(columnName, null);
    }

    public void createUniqueIndex(String columnName, String constraintName) {
        createSecondaryIndex(columnName, ErrorMessages.INDEX_UNIQUE, UniqueIndex::new, true);
        if (constraintName != null && !constraintName.isBlank()) {
            String key = constraintName.toUpperCase(Locale.ROOT);
            String existing = namedUniqueConstraints.putIfAbsent(key, columnName);
            if (existing != null && !existing.equalsIgnoreCase(columnName)) {
                throw new IllegalArgumentException(
                        "Constraint name already used for another column: " + constraintName);
            }
        }
        LOGGER.info("Created unique index on column {} for table {}", columnName, name);
    }

    public String resolveConflictColumn(String constraintName) {
        if (constraintName == null) {
            return null;
        }
        String mapped = namedUniqueConstraints.get(constraintName.toUpperCase(Locale.ROOT));
        for (String column : columnTypes.keySet()) {
            if (column.equalsIgnoreCase(mapped == null ? constraintName : mapped)) {
                if (!isUniqueIndexOn(column)) {
                    throw new IllegalArgumentException(
                            "ON CONFLICT constraint is not backed by a unique index: " + constraintName);
                }
                return column;
            }
        }
        throw new IllegalArgumentException("Unknown ON CONFLICT constraint: " + constraintName);
    }

    /**
     * Builds a composite B-tree index over multiple columns. The composite
     * key is the ordered list of column values.
     *
     * @param columnNames the columns to index (order matters)
     * @throws IllegalArgumentException if any column does not exist
     */
    public void createCompositeBTreeIndex(List<String> columnNames) {
        if (columnNames == null || columnNames.isEmpty()) {
            throw new IllegalArgumentException("Composite index requires at least one column");
        }
        for (String col : columnNames) {
            if (!columnTypes.containsKey(col)) {
                throw new ColumnNotFoundException(ErrorMessages.COLUMN_PREFIX + col + ErrorMessages.DOES_NOT_EXIST);
            }
            // Prompt 4 #49: any case-insensitive column in the composite key rejects the index.
            rejectCaseInsensitiveIndex(col);
        }
        CompositeBTreeIndex index = new CompositeBTreeIndex(columnNames);
        int n = rows.size();
        List<List<Object>> keys = new ArrayList<>(n);
        List<Integer> indices = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            List<Object> compositeKey = new ArrayList<>(columnNames.size());
            boolean skip = false;
            for (String col : columnNames) {
                Object val = rows.get(i).get(col);
                if (val == null) {
                    skip = true;
                    break;
                }
                compositeKey.add(val);
            }
            if (!skip) {
                keys.add(compositeKey);
                indices.add(i);
            }
        }
        // Sort by composite key
        List<int[]> pairs = new ArrayList<>(keys.size());
        for (int i = 0; i < keys.size(); i++) {
            pairs.add(new int[]{i});
        }
        pairs.sort((a, b) -> {
            CompositeBTreeIndex.CompositeKey k1 = new CompositeBTreeIndex.CompositeKey(keys.get(a[0]));
            CompositeBTreeIndex.CompositeKey k2 = new CompositeBTreeIndex.CompositeKey(keys.get(b[0]));
            return k1.compareTo(k2);
        });
        List<List<Object>> sortedKeys = new ArrayList<>(keys.size());
        List<Integer> sortedIdx = new ArrayList<>(keys.size());
        for (int[] pair : pairs) {
            sortedKeys.add(keys.get(pair[0]));
            sortedIdx.add(indices.get(pair[0]));
        }
        index.bulkLoad(sortedKeys, sortedIdx);
        String compositeKey = String.join("+", columnNames);
        indexes.put(compositeKey, index);
        indexDefinitions.put(compositeKey, ErrorMessages.INDEX_COMPOSITE_BTREE);
        LOGGER.info("Created composite B-tree index on {} for table {}",
                compositeKey, name);
    }

    /**
     * Returns the composite index for the given column list, or null.
     *
     * @param columnNames the column names in order
     * @return the index, or null
     */
    public Index getCompositeIndex(List<String> columnNames) {
        return indexes.get(String.join("+", columnNames));
    }

    /**
     * Returns the cover column names for a covering index, or an empty list.
     */
    List<String> getCoverColumnNames(String indexColumn) {
        return coverColumnDefinitions.getOrDefault(indexColumn, Collections.emptyList());
    }

    /**
     * Stores the cover column names for a covering index.
     */
    void setCoverColumnNames(String indexColumn, List<String> coverColumns) {
        coverColumnDefinitions.put(indexColumn, coverColumns);
    }

    /**
     * Builds a covering B-tree index that stores extra column values for
     * each row, enabling index-only scans when all SELECT columns are covered.
     *
     * @param indexColumn  the column to index
     * @param coverColumns additional columns to store in the index
     * @throws IllegalArgumentException if any column does not exist
     */
    public void createCoveringBTreeIndex(String indexColumn, List<String> coverColumns) {
        if (!columnTypes.containsKey(indexColumn)) {
            throw new ColumnNotFoundException(ErrorMessages.COLUMN_PREFIX + indexColumn + ErrorMessages.DOES_NOT_EXIST);
        }
        for (String col : coverColumns) {
            if (!columnTypes.containsKey(col)) {
                throw new ColumnNotFoundException(ErrorMessages.COLUMN_PREFIX + col + ErrorMessages.DOES_NOT_EXIST);
            }
        }
        CoveringBTreeIndex index = new CoveringBTreeIndex(
                columnTypes.get(indexColumn), indexColumn, coverColumns);
        int n = rows.size();
        List<Object> keys = new ArrayList<>(n);
        List<Integer> indices = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            Object key = rows.get(i).get(indexColumn);
            if (key != null) {
                keys.add(key);
                indices.add(i);
            }
        }
        List<int[]> pairs = new ArrayList<>(keys.size());
        for (int i = 0; i < keys.size(); i++) {
            pairs.add(new int[]{i});
        }
        pairs.sort((a, b) -> {
            @SuppressWarnings("unchecked")
            Comparable<Object> c1 = (Comparable<Object>) keys.get(a[0]);
            return c1.compareTo(keys.get(b[0]));
        });
        List<Object> sortedKeys = new ArrayList<>(keys.size());
        List<Integer> sortedIdx = new ArrayList<>(keys.size());
        for (int[] pair : pairs) {
            sortedKeys.add(keys.get(pair[0]));
            sortedIdx.add(indices.get(pair[0]));
        }
        index.bulkLoadWithCover(sortedKeys, sortedIdx, rows);
        indexes.put(indexColumn, index);
        indexDefinitions.put(indexColumn, ErrorMessages.INDEX_COVERING_BTREE);
        setCoverColumnNames(indexColumn, coverColumns);
        LOGGER.info("Created covering B-tree index on {} (covers {}) for table {}",
                indexColumn, coverColumns, name);
    }

    /**
     * Builds a secondary index over the already-present rows and registers it
     * under {@code columnName}. When {@code unique} is set, duplicate keys abort
     * the creation.
     */
    private void createSecondaryIndex(String columnName, String definition, Function<Class<?>, Index> indexFactory, boolean unique) {
        if (!columnTypes.containsKey(columnName)) {
            throw new ColumnNotFoundException(ErrorMessages.COLUMN_PREFIX + columnName + ErrorMessages.DOES_NOT_EXIST);
        }
        // Prompt 4 #49: a case-insensitive column cannot back a case-sensitive index.
        rejectCaseInsensitiveIndex(columnName);
        Index index = indexFactory.apply(columnTypes.get(columnName));
        if (index instanceof BTreeIndex btree) {
            bulkLoadBTreeIndex(btree, columnName, unique);
        } else {
            populateIndexOneByOne(index, columnName, unique);
        }
        indexes.put(columnName, index);
        indexDefinitions.put(columnName, definition);
    }

    private void bulkLoadBTreeIndex(BTreeIndex btree, String columnName, boolean unique) {
        // Bulk-load: collect all key/rowIndex pairs, sort, then build in O(N).
        int n = rows.size();
        List<Object> keys = new ArrayList<>(n);
        List<Integer> indices = new ArrayList<>(n);
        Set<Object> seenKeys = unique ? new HashSet<>() : null;
        for (int i = 0; i < n; i++) {
            Object key = rows.get(i).get(columnName);
            if (key != null) {
                checkUniqueIndexKey(key, columnName, unique, seenKeys);
                keys.add(key);
                indices.add(i);
            }
        }
        // Sort by key using the same comparator BTreeIndex uses.
        List<int[]> pairs = new ArrayList<>(keys.size());
        for (int i = 0; i < keys.size(); i++) {
            pairs.add(new int[]{i});
        }
        pairs.sort((a, b) -> {
            @SuppressWarnings("unchecked")
            Comparable<Object> c1 = (Comparable<Object>) keys.get(a[0]);
            return c1.compareTo(keys.get(b[0]));
        });
        List<Object> sortedKeys = new ArrayList<>(keys.size());
        List<Integer> sortedIdx = new ArrayList<>(keys.size());
        for (int[] pair : pairs) {
            sortedKeys.add(keys.get(pair[0]));
            sortedIdx.add(indices.get(pair[0]));
        }
        btree.bulkLoad(sortedKeys, sortedIdx);
    }

    private void populateIndexOneByOne(Index index, String columnName, boolean unique) {
        // One-by-one insert for Hash/Unique indexes.
        Set<Object> seenKeys = unique ? new HashSet<>() : null;
        for (int i = 0; i < rows.size(); i++) {
            Object key = rows.get(i).get(columnName);
            if (key != null) {
                checkUniqueIndexKey(key, columnName, unique, seenKeys);
                index.insert(key, i);
            }
        }
    }

    private void checkUniqueIndexKey(Object key, String columnName, boolean unique, Set<Object> seenKeys) {
        if (unique && !seenKeys.add(key)) {
            throw new IllegalStateException(ErrorMessages.DUPLICATE_KEY_QUOTED + key + ErrorMessages.FOUND_IN_COLUMN
                    + columnName + " while creating unique index");
        }
    }

    /**
     * Builds a unique clustered B-tree index over the column: the rows are
     * sorted by the key and every secondary index is rebuilt on the new row
     * order. Null and duplicate keys abort the creation.
     *
     * @param columnName the column to index
     * @throws IllegalArgumentException if the column does not exist
     * @throws IllegalStateException    if the table already has a clustered
     *                                  index or the column holds null/duplicate keys
     */
    public void createUniqueClusteredIndex(String columnName) {
        if (!columnTypes.containsKey(columnName)) {
            throw new ColumnNotFoundException(ErrorMessages.COLUMN_PREFIX + columnName + ErrorMessages.DOES_NOT_EXIST);
        }
        if (hasClusteredIndex) {
            throw new IllegalStateException("Table already has a clustered index on " + clusteredIndexColumn);
        }

        // Phase 1: Snapshot rows under read lock (readers still see old data).
        List<Map<String, Object>> snapshot;
        tableLock.readLock().lock();
        try {
            snapshot = new ArrayList<>(rows);
        } finally {
            tableLock.readLock().unlock();
        }

        int n = snapshot.size();

        // Phase 2: Extract keys + indices, sort (parallel for large tables).
        Object[] keys = new Object[n];
        Integer[] sortedOrder = new Integer[n];
        for (int i = 0; i < n; i++) {
            Object key = snapshot.get(i).get(columnName);
            if (key == null) {
                throw new IllegalStateException("Null key in column " + columnName + " not allowed for unique clustered index");
            }
            keys[i] = key;
            sortedOrder[i] = i;
        }

        if (n >= PARALLEL_SORT_THRESHOLD) {
            INDEX_BUILD_POOL.submit(() -> Arrays.parallelSort(sortedOrder, (a, b) -> compareKeys(keys[a], keys[b]))).join();
        } else {
            Arrays.sort(sortedOrder, (a, b) -> compareKeys(keys[a], keys[b]));
        }

        // Phase 3: Uniqueness check — O(N) linear scan of sorted data.
        for (int i = 1; i < n; i++) {
            if (compareKeys(keys[sortedOrder[i - 1]], keys[sortedOrder[i]]) == 0) {
                throw new IllegalStateException(ErrorMessages.DUPLICATE_KEY_QUOTED + keys[sortedOrder[i]] + ErrorMessages.FOUND_IN_COLUMN + columnName + " while creating unique clustered index");
            }
        }

        // Phase 4: Build sorted row list and key/index lists for bulk-load (no lock held).
        List<Map<String, Object>> sortedRows = new ArrayList<>(n);
        List<Object> sortedKeys = new ArrayList<>(n);
        List<Integer> sortedIndices = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            sortedRows.add(snapshot.get(sortedOrder[i]));
            sortedKeys.add(keys[sortedOrder[i]]);
            sortedIndices.add(i);
        }

        BTreeClusteredIndex newIndex = new BTreeClusteredIndex(columnTypes.get(columnName));
        newIndex.bulkLoad(sortedKeys, sortedIndices);

        // Phase 5: Atomic swap under write lock (brief window).
        tableLock.writeLock().lock();
        try {
            rows.clear();
            rows.addAll(sortedRows);
            clusteredIndex = newIndex;
            hasClusteredIndex = true;
            clusteredIndexColumn = columnName;
            // Rebuild secondary indexes on the new row order.
            rebuildSecondaryIndexes();
        } finally {
            tableLock.writeLock().unlock();
        }

        LOGGER.info("Created unique clustered B-tree index on column {} for table {}", columnName, name);
    }

    private int compareKeys(Object k1, Object k2) {
        if (k1 instanceof Comparable ck1 && k2 instanceof Comparable) {
            @SuppressWarnings("unchecked")
            Comparable<Object> c1 = (Comparable<Object>) ck1;
            return c1.compareTo(k2);
        }
        return String.valueOf(k1).compareTo(String.valueOf(k2));
    }

    /**
     * Returns the secondary index built on the column, or null when there is
     * none.
     *
     * @param columnName the column name
     * @return the index, or null
     */
    public Index getIndex(String columnName) {
        return indexes.get(columnName);
    }

    public boolean hasIndexOn(String columnName) {
        return findIndex(columnName) != null;
    }

    /**
     * Prompt4 #137: whether the column is served by a bitmap index. Exposed
     * publicly so the optimizer package can identify bitmap candidates without
     * depending on the package-private {@link Index} implementations.
     */
    public boolean isBitmapIndexOn(String columnName) {
        return findIndex(columnName) instanceof BitmapIndexAdapter;
    }

    /**
     * Prompt4 #137: distinct-value count of the bitmap index on the column,
     * or -1 when the column has no bitmap index.
     */
    public int bitmapDistinctValueCount(String columnName) {
        Index index = findIndex(columnName);
        return index instanceof BitmapIndexAdapter adapter ? adapter.bitmap().distinctValueCount() : -1;
    }

    /**
     * Prompt4 #137: number of compressed WAH words that must be decoded to
     * resolve the value against the bitmap index, or -1 when the column has no
     * bitmap index. A null value resolves against the dedicated NULL bitmap.
     */
    public int bitmapWordCount(String columnName, Object value) {
        Index index = findIndex(columnName);
        if (!(index instanceof BitmapIndexAdapter adapter)) {
            return -1;
        }
        Object converted = value == null ? null
                : new ConditionEvaluator().convertConditionValue(value, columnName, columnTypes.get(columnName));
        return adapter.bitmap().compressed(converted).wordCount();
    }

    public boolean isUniqueIndexOn(String columnName) {
        Index index = findIndex(columnName);
        return index instanceof UniqueIndex
                || (hasClusteredIndex() && columnName != null
                && columnName.equalsIgnoreCase(clusteredIndexColumn));
    }

    public boolean isCoveringIndexOn(String columnName, Set<String> requiredColumns) {
        Index index = findIndex(columnName);
        return index instanceof CoveringBTreeIndex covering && covering.coversColumns(requiredColumns);
    }

    private Index findIndex(String columnName) {
        if (columnName == null) {
            return null;
        }
        Index direct = indexes.get(columnName);
        if (direct != null) {
            return direct;
        }
        String upper = columnName.toUpperCase(Locale.ROOT);
        Index upperIndex = indexes.get(upper);
        if (upperIndex != null) {
            return upperIndex;
        }
        for (Map.Entry<String, Index> entry : indexes.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(columnName)) {
                return entry.getValue();
            }
        }
        if (hasClusteredIndex() && columnName.equalsIgnoreCase(clusteredIndexColumn)) {
            return clusteredIndex;
        }
        return null;
    }

    /**
     * Returns whether the table has a clustered index.
     *
     * @return true when a clustered index exists
     */
    public boolean hasClusteredIndex() {
        return hasClusteredIndex;
    }

    /**
     * Returns the column the clustered index is built on, or null.
     *
     * @return the clustered index column, or null
     */
    public String getClusteredIndexColumn() {
        return clusteredIndexColumn;
    }

    /**
     * Returns the clustered index, or null when the table has none.
     *
     * @return the clustered index, or null
     */
    public BTreeClusteredIndex getClusteredIndex() {
        return clusteredIndex;
    }

    /**
     * Returns a copy of the ordered column names.
     *
     * @return the column list
     */
    public List<String> getColumns() {
        return new ArrayList<>(columns);
    }

    /**
     * Returns a copy of the case-insensitive column-to-type mapping.
     *
     * @return the column type map
     */
    public Map<String, Class<?>> getColumnTypes() {
        Map<String, Class<?>> copy = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        copy.putAll(columnTypes);
        return copy;
    }

    /**
     * Returns the per-column collation map (prompt4 #49). Columns without an
     * entry use the default case-sensitive comparison. The returned map is a
     * case-insensitive copy.
     *
     * @return column name to collation name (currently only CASE_INSENSITIVE)
     */
    public Map<String, String> getColumnCollations() {
        Map<String, String> collations = columnCollations;
        Map<String, String> copy = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        if (collations != null) {
            copy.putAll(collations);
        }
        return copy;
    }

    public List<ForeignKeyConstraint> getForeignKeys() {
        List<ForeignKeyConstraint> keys = foreignKeys;
        return keys == null ? List.of() : List.copyOf(keys);
    }

    public void addForeignKey(ForeignKeyConstraint constraint) {
        if (foreignKeys == null) {
            foreignKeys = new ArrayList<>();
        }
        if (constraint == null) {
            return;
        }
        for (int i = 0; i < foreignKeys.size(); i++) {
            ForeignKeyConstraint existing = foreignKeys.get(i);
            if (existing.describe().equals(constraint.describe())) {
                if (existing.isValidated() != constraint.isValidated()) {
                    foreignKeys.set(i, constraint);
                }
                return;
            }
        }
        foreignKeys.add(constraint);
    }

    public void addForeignKeys(List<ForeignKeyConstraint> constraints) {
        if (constraints == null) {
            return;
        }
        for (ForeignKeyConstraint constraint : constraints) {
            addForeignKey(constraint);
        }
    }

    public boolean replaceForeignKey(String name, ForeignKeyConstraint constraint) {
        if (name == null || constraint == null || foreignKeys == null) {
            return false;
        }
        for (int i = 0; i < foreignKeys.size(); i++) {
            ForeignKeyConstraint existing = foreignKeys.get(i);
            if (name.equalsIgnoreCase(existing.getName())) {
                foreignKeys.set(i, constraint);
                return true;
            }
        }
        return false;
    }

    public boolean removeForeignKey(String name) {
        if (name == null || foreignKeys == null) {
            return false;
        }
        for (int i = 0; i < foreignKeys.size(); i++) {
            ForeignKeyConstraint existing = foreignKeys.get(i);
            if (name.equalsIgnoreCase(existing.getName())) {
                foreignKeys.remove(i);
                return true;
            }
        }
        return false;
    }

    public List<CheckConstraint> getCheckConstraints() {
        List<CheckConstraint> checks = checkConstraints;
        return checks == null ? List.of() : List.copyOf(checks);
    }

    void setNotNullColumns(Set<String> columns) {
        Set<String> target = new java.util.TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        if (columns != null) {
            target.addAll(columns);
        }
        this.notNullColumns = target;
    }

    Set<String> getNotNullColumns() {
        Set<String> notNullSnapshot = notNullColumns;
        return notNullSnapshot == null ? Set.of() : Collections.unmodifiableSet(notNullSnapshot);
    }

    void setColumnDefaults(Map<String, String> defaults) {
        Map<String, String> target = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        if (defaults != null) {
            target.putAll(defaults);
        }
        this.columnDefaults = target;
    }

    /**
     * Adds (or removes) a single column DEFAULT without touching the others
     * (prompt4 #148): ALTER TABLE ... ADD COLUMN ... DEFAULT registers the
     * expression here so INSERT, catalog publication and table serialization
     * all see it.
     */
    void setColumnDefault(String column, String expression) {
        Map<String, String> updated = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        updated.putAll(getColumnDefaults());
        if (expression == null) {
            updated.remove(column);
        } else {
            updated.put(column, expression.trim());
        }
        this.columnDefaults = updated;
    }

    Map<String, String> getColumnDefaults() {
        Map<String, String> defaults = columnDefaults;
        return defaults == null ? Map.of() : Collections.unmodifiableMap(defaults);
    }

    String getDefaultExpression(String column) {
        Map<String, String> defaults = columnDefaults;
        return defaults == null ? null : defaults.get(column);
    }

    void setNotNullConstraintNames(Map<String, String> names) {
        Map<String, String> target = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        if (names != null) {
            target.putAll(names);
        }
        this.notNullConstraintNames = target;
    }

    public Map<String, String> getNotNullConstraintNames() {
        Map<String, String> names = notNullConstraintNames;
        return names == null ? Map.of() : Collections.unmodifiableMap(names);
    }

    void setDefaultConstraintNames(Map<String, String> names) {
        Map<String, String> target = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        if (names != null) {
            target.putAll(names);
        }
        this.defaultConstraintNames = target;
    }

    public Map<String, String> getDefaultConstraintNames() {
        Map<String, String> names = defaultConstraintNames;
        return names == null ? Map.of() : Collections.unmodifiableMap(names);
    }

    /** Named NOT NULL constraints derived from the column flag map (prompt4 #93). */
    public List<NotNullConstraint> getNotNullConstraints() {
        List<NotNullConstraint> result = new ArrayList<>();
        Set<String> notNullSnapshot = getNotNullColumns();
        Map<String, String> names = getNotNullConstraintNames();
        for (String column : notNullSnapshot) {
            String constraintName = names.get(column);
            result.add(new NotNullConstraint(
                    constraintName == null ? ConstraintNames.implicitNotNull(getName(), column) : constraintName,
                    getName(), column));
        }
        return result;
    }

    /** Named DEFAULT constraints derived from the column expression map (prompt4 #93). */
    public List<DefaultExpression> getDefaultConstraints() {
        List<DefaultExpression> result = new ArrayList<>();
        Map<String, String> defaults = getColumnDefaults();
        Map<String, String> names = getDefaultConstraintNames();
        for (Map.Entry<String, String> entry : defaults.entrySet()) {
            String constraintName = names.get(entry.getKey());
            result.add(new DefaultExpression(
                    constraintName == null ? ConstraintNames.implicitDefault(getName(), entry.getKey()) : constraintName,
                    entry.getKey(), entry.getValue()));
        }
        return result;
    }

    public boolean removeNotNullConstraint(String name) {
        String normalized = ConstraintNames.normalize(name);
        if (normalized == null) {
            return false;
        }
        for (NotNullConstraint constraint : getNotNullConstraints()) {
            if (normalized.equalsIgnoreCase(constraint.getName())) {
                notNullConstraintNames.remove(constraint.getColumn());
                notNullColumns.remove(constraint.getColumn());
                return true;
            }
        }
        return false;
    }

    public boolean removeDefaultConstraint(String name) {
        String normalized = ConstraintNames.normalize(name);
        if (normalized == null) {
            return false;
        }
        for (DefaultExpression constraint : getDefaultConstraints()) {
            if (normalized.equalsIgnoreCase(constraint.getName())) {
                defaultConstraintNames.remove(constraint.getColumn());
                columnDefaults.remove(constraint.getColumn());
                return true;
            }
        }
        return false;
    }

    /** Named unique constraints (created via CREATE UNIQUE INDEX name), prompt4 #93. */
    public Map<String, String> getNamedUniqueConstraints() {
        return Map.copyOf(namedUniqueConstraints);
    }

    /** Removes a named unique index and its metadata (prompt4 #93 DROP CONSTRAINT CASCADE). */
    public boolean removeUniqueConstraint(String name) {
        if (name == null) {
            return false;
        }
        String normalized = ConstraintNames.normalize(name);
        String column = namedUniqueConstraints.get(normalized);
        if (column == null) {
            return false;
        }
        namedUniqueConstraints.remove(normalized);
        indexes.keySet().removeIf(key -> key.equalsIgnoreCase(column));
        indexDefinitions.keySet().removeIf(key -> key.equalsIgnoreCase(column));
        coverColumnDefinitions.keySet().removeIf(key -> key.equalsIgnoreCase(column));
        LOGGER.info("Dropped named unique constraint {} on column {} of table {}", normalized, column, getName());
        return true;
    }

    public void addCheckConstraint(CheckConstraint constraint) {
        if (constraint == null) {
            return;
        }
        if (checkConstraints == null) {
            checkConstraints = new ArrayList<>();
        }
        for (CheckConstraint existing : checkConstraints) {
            if (existing.describe().equals(constraint.describe())) {
                return;
            }
        }
        checkConstraints.add(constraint);
    }

    public void addCheckConstraints(List<CheckConstraint> constraints) {
        if (constraints == null) {
            return;
        }
        for (CheckConstraint constraint : constraints) {
            addCheckConstraint(constraint);
        }
    }

    public boolean removeCheckConstraint(String name) {
        if (name == null || checkConstraints == null) {
            return false;
        }
        for (int i = 0; i < checkConstraints.size(); i++) {
            CheckConstraint existing = checkConstraints.get(i);
            if (name.equalsIgnoreCase(existing.getName())) {
                checkConstraints.remove(i);
                return true;
            }
        }
        return false;
    }

    public List<Integer> findRowsByValue(String column, Object value) {
        List<Integer> result = new ArrayList<>();
        if (column == null) {
            return result;
        }
        Object converted;
        try {
            converted = new ConditionEvaluator().convertConditionValue(value, column, columnTypes.get(column));
        } catch (RuntimeException e) {
            converted = value;
        }
        Index index = findIndex(column);
        if (index != null) {
            List<Integer> indexedRows = collectIndexVisibleRows(index, converted);
            if (!indexedRows.isEmpty()) {
                return indexedRows;
            }
        }
        return collectScanVisibleRows(column, converted);
    }

    private List<Integer> collectIndexVisibleRows(Index index, Object converted) {
        List<Integer> result = new ArrayList<>();
        try {
            for (int rowIndex : index.search(converted)) {
                if (rowIndex >= 0 && rowIndex < rows.size() && isRowVisibleToReader(rowIndex)) {
                    result.add(rowIndex);
                }
            }
        } catch (RuntimeException e) {
            result.clear();
        }
        return result;
    }

    private List<Integer> collectScanVisibleRows(String column, Object converted) {
        List<Integer> result = new ArrayList<>();
        for (int rowIndex = 0; rowIndex < rows.size(); rowIndex++) {
            Map<String, Object> row = rows.get(rowIndex);
            Object rowValue = row.get(column);
            if (rowValue == null && !row.containsKey(column)) {
                rowValue = findCaseInsensitiveRowValue(row, column);
            }
            if (sameLookupValue(rowValue, converted) && isRowVisibleToReader(rowIndex)) {
                result.add(rowIndex);
            }
        }
        return result;
    }

    private static Object findCaseInsensitiveRowValue(Map<String, Object> row, String column) {
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(column)) {
                return entry.getValue();
            }
        }
        return null;
    }

    private static boolean sameLookupValue(Object left, Object right) {
        if (left == null || right == null) {
            return left == right;
        }
        if (left instanceof Number && right instanceof Number) {
            try {
                return new BigDecimal(left.toString()).compareTo(new BigDecimal(right.toString())) == 0;
            } catch (NumberFormatException e) {
                return Objects.equals(left, right);
            }
        }
        return Objects.equals(left, right);
    }

    /**
     * Sets the per-column collation map (prompt4 #49). Used by
     * {@link Database#createTable} after construction and by deserialization.
     *
     * @param collations the column name to collation mapping; null clears it
     */
    public void setColumnCollations(Map<String, String> collations) {
        Map<String, String> copy = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        if (collations != null) {
            copy.putAll(collations);
        }
        this.columnCollations = copy;
    }

    /**
     * Returns whether the given column carries the CASE_INSENSITIVE collation
     * (prompt4 #49). Case-insensitive columns compare with
     * {@link String#equalsIgnoreCase} but cannot be indexed.
     *
     * @param column the column name (case-insensitive)
     * @return true when the column is declared COLLATE CASE_INSENSITIVE
     */
    public boolean isCaseInsensitiveColumn(String column) {
        Map<String, String> collations = columnCollations;
        return collations != null
                && "CASE_INSENSITIVE".equals(collations.get(column));
    }

    /**
     * Rejects an index on a CASE_INSENSITIVE column (prompt4 #49): index keys
     * are ordered with the case-sensitive natural comparator, so a
     * case-insensitive equality scan over the index would silently miss rows.
     *
     * @param columnName the column about to be indexed
     * @throws IllegalArgumentException when the column is CASE_INSENSITIVE
     */
    private void rejectCaseInsensitiveIndex(String columnName) {
        if (isCaseInsensitiveColumn(columnName)) {
            throw new IllegalArgumentException(
                    "Cannot create index on column " + columnName
                    + " with COLLATE CASE_INSENSITIVE (index keys are case-sensitive)");
        }
    }

    /**
     * Returns the schema version registry for this table.
     * Lazily initializes with the current schema as version 1.
     *
     * @return schema version registry
     */
    public SchemaVersionRegistry getSchemaVersions() {
        if (schemaVersions == null) {
            synchronized (this) {
                if (schemaVersions == null) {
                    // Load timeout from config with fallback to default
                    long timeoutMinutes = Long.parseLong(
                        System.getProperty(SCHEMA_OLD_VERSION_TIMEOUT_MIN, "10"));
                    
                    schemaVersions = new SchemaVersionRegistry(
                        new ArrayList<>(columns),
                        new TreeMap<>(String.CASE_INSENSITIVE_ORDER) {{ putAll(columnTypes); }},
                        "Initial schema",
                        timeoutMinutes
                    );
                }
            }
        }
        return schemaVersions;
    }

/**
     * Applies a schema change to this table: ADD COLUMN (steps 1-2) or
     * DROP COLUMN (step 3, prompt4 #39). The direction is inferred from the
     * column-count delta (+1 add, -1 drop). Must be called under
     * tableLock.writeLock().
     * 
     * @param newColumns Updated column list (current + exactly one column, or current - one)
     * @param newTypes Updated type mapping (must cover every column in newColumns)
     * @param description Description of the change
     * @throws IllegalArgumentException if validation fails
     */
    public void applySchemaChange(List<String> newColumns, Map<String, Class<?>> newTypes, 
                                 String description) {
        boolean isDrop = newColumns.size() < columns.size();
        // Validation: ADD = current + exactly one new column; DROP = current - exactly one
        // (shared with ALGORITHM=COPY pre-check and finalize).
        String changedColumn = validateSchemaChange(columns, primaryKeyColumn, newColumns, newTypes);
        
        // Replace columns and columnTypes with new immutable references
        this.columns = Collections.unmodifiableList(new ArrayList<>(newColumns));
        Map<String, Class<?>> newTypeMap = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        newTypeMap.putAll(newTypes);
        this.columnTypes = Collections.unmodifiableMap(newTypeMap);
        
        if (isDrop) {
            // Row maps keep the key until compact()/saveToFile strips it; the
            // hidden set keeps SELECT * from exposing it (prompt4 #39).
            markDroppedColumn(changedColumn);
            setColumnDefault(changedColumn, null);
        } else {
            // INSERT statements may omit the added column (fills null)
            markAlterAddedColumn(changedColumn);
        }
        
        // Create new schema version
        getSchemaVersions().createNewVersion(newColumns, newTypes, description);
    }
    
    /**
     * Validates an ALTER TABLE schema change: ADD COLUMN (current + exactly one
     * new column) or DROP COLUMN (current - exactly one column, prompt4 #39).
     * Type mapping must cover every remaining/added column and the primary key
     * must be preserved. Shared by the metadata-only paths, the
     * ALGORITHM=COPY pre-check and the COPY finalize.
     *
     * @return the name of the added (add path) or dropped (drop path) column
     * @throws IllegalArgumentException if validation fails
     */
    static String validateSchemaChange(List<String> currentColumns, String primaryKeyColumn,
                                       List<String> newColumns, Map<String, Class<?>> newTypes) {
        if (newColumns.size() == currentColumns.size() + 1) {
            return validateAddColumnChange(currentColumns, primaryKeyColumn, newColumns, newTypes);
        }
        if (newColumns.size() == currentColumns.size() - 1) {
            return validateDropColumnChange(currentColumns, primaryKeyColumn, newColumns, newTypes);
        }
        throw new IllegalArgumentException(
                "Schema change must add or drop exactly one column: current="
                + currentColumns.size() + " new=" + newColumns.size());
    }

    private static String validateAddColumnChange(List<String> currentColumns, String primaryKeyColumn,
                                                  List<String> newColumns, Map<String, Class<?>> newTypes) {
        // Validate new column is not a duplicate
        String newColumn = null;
        for (String col : newColumns) {
            if (!currentColumns.contains(col)) {
                newColumn = col;
                break;
            }
        }
        if (newColumn == null) {
            throw new IllegalArgumentException("New column list must contain exactly one additional column");
        }
        
        // Validate new column type exists
        if (!newTypes.containsKey(newColumn)) {
            throw new IllegalArgumentException("New column type mapping missing for: " + newColumn);
        }
        
        // Validate primary key is not changed
        if (primaryKeyColumn != null && !primaryKeyColumn.equals(newColumn)) {
            if (!newColumns.contains(primaryKeyColumn)) {
                throw new IllegalArgumentException("Primary key column cannot be removed: " + primaryKeyColumn);
            }
        }
        return newColumn;
    }

    private static String validateDropColumnChange(List<String> currentColumns, String primaryKeyColumn,
                                                   List<String> newColumns, Map<String, Class<?>> newTypes) {
        // Exactly one column must be missing from the new list.
        String dropped = null;
        for (String col : currentColumns) {
            if (!newColumns.contains(col)) {
                if (dropped != null) {
                    throw new IllegalArgumentException(
                            "DROP COLUMN must remove exactly one column: " + dropped + ", " + col);
                }
                dropped = col;
            }
        }
        if (dropped == null) {
            throw new IllegalArgumentException(
                    "New column list must be missing exactly one column of the current schema");
        }
        if (dropped.equalsIgnoreCase(primaryKeyColumn)) {
            throw new IllegalArgumentException("Primary key column cannot be removed: " + dropped);
        }
        // Every remaining column must keep its type mapping.
        for (String col : newColumns) {
            if (!newTypes.containsKey(col)) {
                throw new IllegalArgumentException("Column type mapping missing for: " + col);
            }
        }
        return dropped;
    }

    // ─── Online ALTER COPY support (prompt4 #38) ───────────────────────

    /**
     * Registers a column added by ALTER TABLE so INSERT may omit it.
     * Lazy init: null after deserialization (strict mode), re-armed on the
     * next ALTER.
     */
    void markAlterAddedColumn(String column) {
        if (alterAddedColumns == null) {
            synchronized (this) {
                if (alterAddedColumns == null) {
                    alterAddedColumns = ConcurrentHashMap.newKeySet();
                }
            }
        }
        alterAddedColumns.add(column);
        // Re-adding a previously dropped column unhides it immediately
        // (prompt4 #39): the name may now appear in row maps again.
        clearDroppedColumn(column);
    }

    /** True when the column was added by ALTER TABLE (nullable, may be omitted on INSERT). */
    boolean isAlterAddedColumn(String column) {
        java.util.Set<String> added = alterAddedColumns;
        return added != null && added.contains(column);
    }

    /**
     * Registers a column dropped by ALTER TABLE ... DROP COLUMN (prompt4 #39):
     * the key stays in row maps until physical strip, but is hidden from
     * SELECT * via {@link #isDroppedColumn}. Lazy init like
     * {@link #markAlterAddedColumn} (null = nothing dropped).
     */
    void markDroppedColumn(String column) {
        if (droppedColumns == null) {
            synchronized (this) {
                if (droppedColumns == null) {
                    droppedColumns = ConcurrentHashMap.newKeySet();
                }
            }
        }
        droppedColumns.add(column);
    }

    /** True when the column key is still present in row maps but hidden from SELECT *. */
    boolean isDroppedColumn(String column) {
        java.util.Set<String> dropped = droppedColumns;
        return dropped != null && dropped.contains(column);
    }

    /** The hidden-but-still-materialized column keys, or null when none (SELECT * fast path). */
    java.util.Set<String> getDroppedColumns() {
        return droppedColumns;
    }

    /** Removes a column from the hidden set after its keys were physically stripped. */
    void clearDroppedColumn(String column) {
        java.util.Set<String> dropped = droppedColumns;
        if (dropped != null) {
            dropped.remove(column);
        }
    }

    // ─── ALTER LOCK gates (prompt4 #39) ────────────────────────────────

    /**
     * Arms the LOCK gates for an online ALTER on this table: SHARED blocks
     * writers, EXCLUSIVE blocks writers and readers while the ALTER holds the
     * gates. NONE is a no-op (the swap's intrinsic write lock is enough).
     * The window is typically microseconds (metadata-only operations).
     */
    void beginAlterGate(diesel.schema.AlterLockMode mode) {
        if (mode == null || mode == diesel.schema.AlterLockMode.NONE) {
            return;
        }
        alterWriterGates.incrementAndGet();
        if (mode == diesel.schema.AlterLockMode.EXCLUSIVE) {
            alterReaderGates.incrementAndGet();
        }
    }

    /** Releases the gates armed by {@link #beginAlterGate}. */
    void endAlterGate(diesel.schema.AlterLockMode mode) {
        if (mode == null || mode == diesel.schema.AlterLockMode.NONE) {
            return;
        }
        if (mode == diesel.schema.AlterLockMode.EXCLUSIVE) {
            alterReaderGates.decrementAndGet();
        }
        alterWriterGates.decrementAndGet();
    }

    /** True while any LOCK gate is armed (test observability, prompt4 #39). */
    boolean isAlterGateArmed() {
        return alterWriterGates.get() > 0 || alterReaderGates.get() > 0;
    }

    /**
     * Waits while an active LOCK=SHARED/EXCLUSIVE ALTER holds the writer gate
     * (called at DML entry points). Fast path: one volatile read when no gate
     * is armed. Times out after alter.copy.gate.timeout.ms (default 10s) so a
     * wedged ALTER can never hang writers forever.
     *
     * @throws DieselException on timeout
     */
    void awaitAlterWritersUnblocked() {
        if (alterWriterGates.get() == 0) {
            return;
        }
        long deadline = System.nanoTime() + alterGateTimeoutNanos();
        while (alterWriterGates.get() > 0) {
            if (System.nanoTime() - deadline > 0) {
                throw new DieselException(
                        "Timed out waiting for ALTER LOCK=SHARED/EXCLUSIVE to release on table " + name);
            }
            java.util.concurrent.locks.LockSupport.parkNanos(50_000L);
        }
    }

    /**
     * Waits while an active LOCK=EXCLUSIVE ALTER holds the reader gate (called
     * at SELECT entry). Same fast path and timeout as
     * {@link #awaitAlterWritersUnblocked}.
     *
     * @throws DieselException on timeout
     */
    void awaitAlterReadersUnblocked() {
        if (alterReaderGates.get() == 0) {
            return;
        }
        long deadline = System.nanoTime() + alterGateTimeoutNanos();
        while (alterReaderGates.get() > 0) {
            if (System.nanoTime() - deadline > 0) {
                throw new DieselException(
                        "Timed out waiting for ALTER LOCK=EXCLUSIVE to release on table " + name);
            }
            java.util.concurrent.locks.LockSupport.parkNanos(50_000L);
        }
    }

    private static long alterGateTimeoutNanos() {
        return Long.getLong("alter.copy.gate.timeout.ms", 10_000L) * 1_000_000L;
    }

    /** True while an ALGORITHM=COPY journal is attached to this table. */
    boolean dualWriteActive() {
        return dualWrite != null;
    }

    void attachDualWrite(DualWriteCoordinator coordinator) {
        this.dualWrite = coordinator;
    }

    void detachDualWrite() {
        this.dualWrite = null;
    }

    /**
     * Creates the in-memory shadow table for an ALGORITHM=COPY rewrite: new
     * schema, no storage backend (the shadow never reads or persists through
     * storage - its structures are installed into the live table at finalize).
     */
    static Table forAlterShadow(Database database, String name, List<String> columns,
                                Map<String, Class<?>> columnTypes, String primaryKeyColumn) {
        Table shadow = new Table(database, name, new ArrayList<>(columns),
                new TreeMap<>(String.CASE_INSENSITIVE_ORDER) {{ putAll(columnTypes); }},
                primaryKeyColumn);
        shadow.storage = null;
        return shadow;
    }

    /**
     * Variant for an ALGORITHM=COPY DROP COLUMN (prompt4 #39): the shadow also
     * remembers which keys to strip from baseline copies and replayed journal
     * rows, so the installed state carries no dropped-column keys.
     */
    static Table forAlterShadow(Database database, String name, List<String> columns,
                                Map<String, Class<?>> columnTypes, String primaryKeyColumn,
                                java.util.Set<String> stripColumns) {
        Table shadow = forAlterShadow(database, name, columns, columnTypes, primaryKeyColumn);
        shadow.alterStripColumns = stripColumns;
        return shadow;
    }

    /**
     * Keys stripped from row maps copied/replayed into this shadow during an
     * ALGORITHM=COPY DROP COLUMN; null on every other table (hot path).
     */
    private transient java.util.Set<String> alterStripColumns;

    /** Strips a copy of the given row from this shadow's dropped-column keys. */
    private Map<String, Object> alterStripRow(Map<String, Object> row) {
        Map<String, Object> copy = new HashMap<>(row);
        java.util.Set<String> strip = alterStripColumns;
        if (strip != null) {
            for (String c : strip) {
                copy.remove(c);
            }
        }
        return copy;
    }

    /**
     * Captures the baseline for an ALTER COPY (caller holds the table write
     * lock with writers quiesced): shallow row references plus copies of the
     * MVCC/tombstone structures. Row maps are deep-copied by the background
     * thread afterwards.
     */
    void adoptBaselineFrom(Table source) {
        this.rows = new ArrayList<>(source.rows);
        this.rowVersions = source.rowVersions == null
                ? null : new ConcurrentHashMap<>(source.rowVersions);
        this.deletedRows = source.deletedRows == null
                ? new BitSet() : (BitSet) source.deletedRows.clone();
        this.uncommittedMvccRows = new HashSet<>(source.uncommittedMvccRows);
        this.visibilityMap = source.visibilityMap == null ? null : source.visibilityMap.copy();
        this.rowCount = source.rowCount;
    }

    /** Baseline row count of the shadow (progress denominator). */
    int alterBaselineSize() {
        return rows.size();
    }

    /**
     * Deep-copies one baseline row into its own map (background copy loop),
     * stripping dropped-column keys when the shadow was built for a DROP.
     */
    void alterDeepCopyRowAt(int index) {
        rows.set(index, alterStripRow(rows.get(index)));
    }

    /** Appends a journaled INSERT position into the shadow row list. */
    void alterInsertRaw(int index, Map<String, Object> row) {
        rows.add(index, row);
        rowCount++;
    }

    /**
     * Replays one journal event onto the shadow table. The shadow has no
     * coordinator attached, so every called mutation runs its ungated path.
     * Rows carried by events are copied before use: the event references the
     * live table's maps, which must stay untouched until the swap.
     */
    void applyAlterEvent(DualWriteCoordinator.Event event) {
        if (event instanceof DualWriteCoordinator.InsertEvent e) {
            applyAlterInsertEvent(e);
        } else if (event instanceof DualWriteCoordinator.UpdateEvent e) {
            rows.set(e.index(), alterStripRow(e.row()));
        } else if (event instanceof DualWriteCoordinator.DeleteEvent e) {
            // Pre-images are deliberately NOT stripped: RowVersionMeta objects
            // are shared with the live table (shallow rowVersions copy), so a
            // stripped image would corrupt the old schema if the copy rolls
            // back. The dropped-column hidden set keeps such images invisible
            // to SELECT * after the swap instead (prompt4 #39).
            markDelete(e.index(), e.txid(), e.preImage());
        } else if (event instanceof DualWriteCoordinator.TombstoneEvent e) {
            markDeleted(e.index());
        } else if (event instanceof DualWriteCoordinator.MetaPutEvent e) {
            setRowVersionMeta(e.index(), e.meta());
        } else if (event instanceof DualWriteCoordinator.MetaRemoveEvent e) {
            removeRowVersionMeta(e.index());
        } else if (event instanceof DualWriteCoordinator.UncommittedStateEvent e) {
            applyAlterUncommittedStateEvent(e);
        } else if (event instanceof DualWriteCoordinator.RemoveEvent e) {
            removeRow(e.index());
        }
    }

    private void applyAlterInsertEvent(DualWriteCoordinator.InsertEvent event) {
        alterInsertRaw(event.index(), alterStripRow(event.row()));
        if (event.meta() != null) {
            setRowVersionMeta(event.index(), event.meta());
            if (event.meta().hasUncommittedChanges()) {
                uncommittedMvccRows.add(event.index());
            }
        }
    }

    private void applyAlterUncommittedStateEvent(DualWriteCoordinator.UncommittedStateEvent event) {
        if (event.present()) {
            uncommittedMvccRows.add(event.index());
        } else {
            uncommittedMvccRows.remove(event.index());
        }
    }

    /** Builds a fully indexed shadow for a concurrent materialized view refresh. */
    Table createMvShadow(List<Map<String, Object>> rows) {
        Map<String, Class<?>> types = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        types.putAll(columnTypes);
        Table shadow = new Table(database, name, new ArrayList<>(columns), types, primaryKeyColumn);
        shadow.indexDefinitions.putAll(indexDefinitions);
        shadow.namedUniqueConstraints.putAll(namedUniqueConstraints);
        shadow.coverColumnDefinitions.putAll(coverColumnDefinitions);
        shadow.hasClusteredIndex = hasClusteredIndex;
        shadow.clusteredIndexColumn = clusteredIndexColumn;
        shadow.replaceRowsAtomically(rows);
        return shadow;
    }

    /** Publishes a pre-built shadow under the write lock without an alter gate. */
    void adoptMvShadow(Table shadow) {
        tableLock.writeLock().lock();
        try {
            this.rows = shadow.rows;
            RowStorage.callWith(storage, s -> s.setRows(shadow.rows));
            this.deletedRows = shadow.deletedRows == null ? new BitSet() : (BitSet) shadow.deletedRows.clone();
            this.rowVersions = shadow.rowVersions == null
                    ? new ConcurrentHashMap<>() : new ConcurrentHashMap<>(shadow.rowVersions);
            this.uncommittedMvccRows = shadow.uncommittedMvccRows == null
                    ? ConcurrentHashMap.newKeySet() : new HashSet<>(shadow.uncommittedMvccRows);
            this.visibilityMap = shadow.visibilityMap == null
                    ? new VisibilityMap(name, VisibilityMap.DEFAULT_ROWS_PER_PAGE,
                        ConfigLoader.getVisibilityMapEnabled())
                    : shadow.visibilityMap.copy();
            this.rowCount = shadow.rowCount;
            this.indexes = shadow.indexes;
            this.clusteredIndex = shadow.clusteredIndex;
            version.incrementAndGet();
            markStatsDirty();
            markAlterPersistDirty();
        } finally {
            tableLock.writeLock().unlock();
        }
    }

    /**
     * Installs the shadow's row/MVCC structures into the live table (caller
     * holds the table write lock). The live table keeps its own schema
     * registry (bumped by {@link #applySchemaChange} right after), sequences,
     * row locks and storage backend - the storage file is rewritten by
     * {@code saveToFile} immediately afterwards.
     */
    void adoptAlterState(Table shadow) {
        this.rows = shadow.rows;
        this.rowVersions = shadow.rowVersions;
        this.deletedRows = shadow.deletedRows != null ? shadow.deletedRows : new BitSet();
        this.uncommittedMvccRows = shadow.uncommittedMvccRows != null
                ? shadow.uncommittedMvccRows : ConcurrentHashMap.newKeySet();
        this.visibilityMap = shadow.visibilityMap != null ? shadow.visibilityMap.copy() : this.visibilityMap;
        this.rowCount = shadow.rowCount;
        this.persistDirty = true;
        version.incrementAndGet();
        markStatsDirty();
    }
    
    /**
     * Returns the primary key column name, or null when the table has none.
     *
     * @return the primary key column, or null
     */
    public String getPrimaryKeyColumn() {
        return primaryKeyColumn;
    }

    /**
     * Returns the current number of rows without copying the row list.
     *
     * @return the row count
     */
    public int rowCount() {
        return getLiveRowCount();
    }

    /**
     * Immutable snapshot of the table statistics used by the optimizer: the
     * exact row count, the average row size in bytes (measured, or a schema
     * estimate before the first analysis) and the timestamp of the last
     * analysis ({@code 0} when never analyzed). See {@link Table#analyze()}.
     */
    public static final class TableStatistics {
        private final long rowCount;
        private final long avgRowSizeBytes;
        private final long lastAnalyzedMillis;

        TableStatistics(long rowCount, long avgRowSizeBytes, long lastAnalyzedMillis) {
            this.rowCount = rowCount;
            this.avgRowSizeBytes = avgRowSizeBytes;
            this.lastAnalyzedMillis = lastAnalyzedMillis;
        }

        /**
         * Returns the exact number of rows in the table.
         *
         * @return the row count
         */
        public long getRowCount() {
            return rowCount;
        }

        /**
         * Returns the average row size in bytes, or a schema-based estimate
         * when the table has never been analyzed.
         *
         * @return the average row size in bytes
         */
        public long getAvgRowSizeBytes() {
            return avgRowSizeBytes;
        }

        /**
         * Returns the epoch-millis timestamp of the last analysis, or {@code 0}
         * when the table has never been analyzed.
         *
         * @return the last-analyzed timestamp in epoch millis
         */
        public long getLastAnalyzedMillis() {
            return lastAnalyzedMillis;
        }
    }

    /**
     * Returns an immutable snapshot of the table statistics: the exact row
     * count, the average row size in bytes and the last-analyzed timestamp.
     * Reads never mutate the table: when the average row size has not been
     * measured yet it is reported as the cheap schema-based estimate.
     *
     * @return the statistics snapshot
     */
    public TableStatistics getStatistics() {
        synchronized (statsLock) {
            long avg = avgRowSizeBytes;
            if (avg <= 0) {
                avg = estimateAverageRowSizeBytes();
            }
            return new TableStatistics(Math.max(0, getLiveRowCount()), avg, lastAnalyzedMillis);
        }
    }

    public Map<String, ColumnStatistics> getColumnStatistics() {
        return columnStatistics;
    }

    public void setColumnStatistics(Map<String, ColumnStatistics> statistics) {
        this.columnStatistics = Map.copyOf(statistics);
    }

    public long getRowsChangedSinceAnalyze() {
        return rowsChangedSinceAnalyze.get();
    }

    public void noteRowsChanged(long rows) {
        if (rows > 0) {
            rowsChangedSinceAnalyze.addAndGet(rows);
        }
    }

    public long resetRowsChangedSinceAnalyze() {
        return rowsChangedSinceAnalyze.getAndSet(0);
    }

    /** Returns the current version of this table (incremented on every DML mutation). */
    public long getVersion() {
        return version.get();
    }

    /** Increments the version counter. Called after in-place DML (e.g. UPDATE) that bypasses addRow/removeRow. */
    public void bumpVersion() {
        version.incrementAndGet();
    }

    /**
     * Writes a modified row back to the underlying storage so that
     * CSV/TSV backends (which store rows as compact Object[] arrays)
     * persist the changes. For in-memory storage this replaces the
     * internal Map reference.
     *
     * @param rowIndex the zero-based position of the row
     * @param row      the column-to-value map (caller must have already
     *                 applied the mutations)
     */
    public void updateRowInPlace(int rowIndex, Map<String, Object> row) {
        awaitAlterWritersUnblocked();
        DualWriteCoordinator coordinator = dualWrite;
        DualWriteCoordinator.Token token = coordinator != null ? coordinator.beginMutation(false) : null;
        DualWriteCoordinator.Event event = null;
        try {
            tableLock.writeLock().lock();
            try {
                // Use enhanced RowStorage interface to reduce null check duplication
                RowStorage.callWith(storage,s -> s.update(rowIndex, row));
                // The internal mirror must stay in sync so that reads keep using
                // the shared-map fast path (getLiveRows iterates {@code rows})
                // instead of re-materializing every row from the storage backend.
                rows.set(rowIndex, row);
            } finally {
                tableLock.writeLock().unlock();
            }
            if (token != null && token.tracking) {
                event = new DualWriteCoordinator.UpdateEvent(rowIndex, row);
            }
        } finally {
            if (token != null) {
                coordinator.endMutation(token, event);
            }
        }
    }

    /**
     * Applies a diff-based materialized view refresh (prompt4 #95) without
     * rewriting the whole row file. Row indices are resolved by the caller
     * against a single key snapshot, so all work is proportional to the change.
     */
    void applyMvDelta(List<Integer> deleteIndexes, Map<Integer, Map<String, Object>> updates,
                      List<Map<String, Object>> inserts) {
        tableLock.writeLock().lock();
        boolean bulk = !inserts.isEmpty();
        if (bulk) {
            beginBulkUpdate();
        }
        try {
            applyMvDeletes(deleteIndexes);
            applyMvUpdates(updates);
            for (Map<String, Object> row : inserts) {
                addRowWithIndex(row);
            }
            markStatsDirty();
            markAlterPersistDirty();
        } finally {
            if (bulk) {
                endBulkUpdate();
            }
            tableLock.writeLock().unlock();
        }
    }

    private void applyMvDeletes(List<Integer> deleteIndexes) {
        for (Integer rowIndex : deleteIndexes) {
            if (rowIndex == null || rowIndex < 0 || rowIndex >= rows.size()) {
                continue;
            }
            Map<String, Object> old = rows.get(rowIndex);
            removeMvIndexEntries(rowIndex, old);
            markDeleted(rowIndex);
        }
    }

    private void applyMvUpdates(Map<Integer, Map<String, Object>> updates) {
        for (Map.Entry<Integer, Map<String, Object>> entry : updates.entrySet()) {
            int rowIndex = entry.getKey();
            if (rowIndex < 0 || rowIndex >= rows.size()) {
                continue;
            }
            Map<String, Object> old = rows.get(rowIndex);
            Map<String, Object> updated = withExpressionIndexes(entry.getValue());
            if (indexes != null && old != null) {
                updateMvIndexForChangedColumns(rowIndex, old, updated);
            }
            updateRowInPlace(rowIndex, updated);
        }
    }

    private void updateMvIndexForChangedColumns(int rowIndex, Map<String, Object> old,
                                                Map<String, Object> updated) {
        Set<String> changedColumns = new HashSet<>(old.keySet());
        changedColumns.addAll(updated.keySet());
        for (String column : changedColumns) {
            Object oldValue = old.get(column);
            Object newValue = updated.get(column);
            if (Objects.equals(oldValue, newValue)) {
                continue;
            }
            Index index = indexes.get(column);
            if (index == null) {
                continue;
            }
            if (index instanceof BitmapIndexAdapter bitmap) {
                bitmap.remove(oldValue, rowIndex);
                bitmap.insert(newValue, rowIndex);
                continue;
            }
            updateMvNonBitmapIndex(rowIndex, column, index, oldValue, newValue);
        }
    }

    private void updateMvNonBitmapIndex(int rowIndex, String column, Index index,
                                        Object oldValue, Object newValue) {
        if (oldValue != null) {
            index.remove(oldValue, rowIndex);
        }
        if (newValue != null) {
            evictDeadUniqueEntries(column, newValue);
            index.insert(newValue, rowIndex);
        }
    }

    private void removeMvIndexEntries(int rowIndex, Map<String, Object> row) {
        if (indexes == null || row == null) {
            return;
        }
        for (Map.Entry<String, Index> entry : indexes.entrySet()) {
            Object value = row.get(entry.getKey());
            if (value != null) {
                entry.getValue().remove(value, rowIndex);
            }
        }
    }

    /**
     * Synchronously recomputes the statistics (exact row count, measured
     * average row size and the last-analyzed timestamp) and returns them. This
     * is the forced recalculation behind the {@code ANALYZE TABLE} command and
     * the deterministic counterpart of the asynchronous INSERT/DELETE refresh.
     *
     * @return the freshly computed statistics snapshot
     */
    public TableStatistics analyze() {
        synchronized (statsLock) {
            rowCount = getLiveRowCount();
            avgRowSizeBytes = measureAverageRowSizeBytes();
            lastAnalyzedMillis = System.currentTimeMillis();
            statsDirty = false;
        }
        LOGGER.info("Table {} analyzed: {} rows, avg row size {} bytes",
                name, rowCount, avgRowSizeBytes);
        return getStatistics();
    }

    /** Marks the statistics dirty and schedules the asynchronous refresh. */
    void markStatsDirty() {
        statsDirty = true;
        if (!statsRefreshScheduled) {
            statsRefreshScheduled = true;
            try {
                STATS_SCHEDULER.schedule(this::refreshStats, STATS_REFRESH_DELAY_MILLIS, TimeUnit.MILLISECONDS);
            } catch (RejectedExecutionException e) {
                // Scheduler shut down (JVM exit): the statistics stay approximate.
                statsRefreshScheduled = false;
            }
        }
    }

    /**
     * Background statistics refresh: recomputes the average row size and the
     * last-analyzed timestamp after a mutation, coalescing the burst into a
     * single pass. When the row list was mutated while measuring, the refresh
     * is rescheduled so the numbers never claim precision they lack.
     */
    private void refreshStats() {
        boolean reschedule;
        synchronized (statsLock) {
            statsRefreshScheduled = false;
            if (!statsDirty) {
                return;
            }
            int rowsAtStart = rows.size();
            long measured = measureAverageRowSizeBytes();
            reschedule = rowsAtStart != rows.size();
            if (!reschedule) {
                rowCount = getLiveRowCount();
                avgRowSizeBytes = measured;
                lastAnalyzedMillis = System.currentTimeMillis();
                statsDirty = false;
            }
        }
        if (reschedule) {
            markStatsDirty();
        }
    }

    /**
     * Measures the actual average row size by summing the estimated byte size
     * of every stored value. O(rows), so it only runs asynchronously after
     * mutations or synchronously on ANALYZE TABLE. Concurrent mutations during
     * the pass are tolerated: on a {@link ConcurrentModificationException} the
     * measurement is retried and finally falls back to the schema estimate.
     */
    private long measureAverageRowSizeBytes() {
        int n = rows.size();
        if (n == 0) {
            return estimateAverageRowSizeBytes();
        }
        for (int attempt = 0; attempt < 3; attempt++) {
            try {
                long total = 0;
                for (int i = 0; i < n && i < rows.size(); i++) {
                    Map<String, Object> row = rows.get(i);
                    long rowBytes = 0;
                    for (String column : columns) {
                        rowBytes += estimatedValueBytes(row.get(column), columnTypes.get(column));
                    }
                    total += rowBytes;
                }
                return Math.max(1, total / Math.min(n, rows.size()));
            } catch (ConcurrentModificationException ignored) {
                // Rows changed while measuring; retry.
                LOGGER.debug("Concurrent modification during row size estimation, retrying");
            }
        }
        return estimateAverageRowSizeBytes();
    }

    /**
     * Schema-only estimate of the average row size, used before the first
     * analysis. Cost: O(columns), never touches the rows.
     */
    private long estimateAverageRowSizeBytes() {
        long perRow = 0;
        for (String column : columns) {
            Class<?> type = columnTypes.get(column);
            if (type != null) {
                perRow += estimatedColumnBaseSize(type);
            }
        }
        return Math.max(1, perRow);
    }

    /** Approximate in-memory byte size of a stored value, used for statistics. */
    private static long estimatedValueBytes(Object value, Class<?> type) {
        if (value == null) {
            return 0;
        }
        if (type == Integer.class || type == Float.class) {
            return 4;
        }
        if (type == Long.class || type == Double.class) {
            return 8;
        }
        if (type == Short.class) {
            return 2;
        }
        if (type == Byte.class) {
            return 1;
        }
        if (type == Character.class) {
            return 2;
        }
        if (type == Boolean.class) {
            return 1;
        }
        if (type == BigDecimal.class) {
            return 48;
        }
        if (type == LocalDate.class) {
            return 16;
        }
        if (type == LocalDateTime.class) {
            return 24;
        }
        if (type == UUID.class) {
            return 16;
        }
        if (type == String.class) {
            String text = value.toString();
            return 40 + 2L * text.length();
        }
        return 32;
    }

    /** Approximate byte size of a column value with the given type, value-free. */
    private static long estimatedColumnBaseSize(Class<?> type) {
        if (type == Integer.class || type == Float.class) {
            return 4;
        }
        if (type == Long.class || type == Double.class) {
            return 8;
        }
        if (type == Short.class) {
            return 2;
        }
        if (type == Byte.class) {
            return 1;
        }
        if (type == Character.class) {
            return 2;
        }
        if (type == Boolean.class) {
            return 1;
        }
        if (type == BigDecimal.class) {
            return 48;
        }
        if (type == LocalDate.class) {
            return 16;
        }
        if (type == LocalDateTime.class) {
            return 24;
        }
        if (type == UUID.class) {
            return 16;
        }
        if (type == String.class) {
            return 64;
        }
        return 32;
    }

    /**
     * Formats an epoch-millis timestamp for the ANALYZE TABLE status message.
     *
     * @param epochMillis the timestamp, or {@code 0} for "never analyzed"
     * @return the formatted local timestamp text
     */
    static String formatTimestamp(long epochMillis) {
        if (epochMillis <= 0) {
            return "never";
        }
        return LocalDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.systemDefault())
                .format(STATS_TIMESTAMP_FORMAT);
    }

    /**
     * Returns a copy of the table rows.
     *
     * @return the row list
     */
    /** In-memory row mirror without a storage scan, for O(changed) MV deltas. */
    List<Map<String, Object>> rowMirror() {
        tableLock.readLock().lock();
        try {
            return rows;
        } finally {
            tableLock.readLock().unlock();
        }
    }

    public List<Map<String, Object>> getRows() {
        tableLock.readLock().lock();
        try {
            if (storage != null) {
                return storage.scan();
            }
            return new ArrayList<>(rows);
        } finally {
            tableLock.readLock().unlock();
        }
    }

    /**
     * Returns a copy of the table rows with rows hidden from the current reader
     * filtered out: tombstoned rows, rows created by transactions the reader may
     * not see, and rows deleted within the reader's snapshot. Values come from
     * the shared in-memory mirror ({@link #updateRowInPlace} keeps it in sync
     * with the storage backend), so no per-row copies are materialized.
     */
    public List<Map<String, Object>> getLiveRows() {
        tableLock.readLock().lock();
        try {
            List<Map<String, Object>> result = new ArrayList<>();
            for (int i = 0; i < rows.size(); i++) {
                if (isRowVisibleToReader(i)) {
                    result.add(getVisibleRowForReader(i));
                }
            }
            return result;
        } finally {
            tableLock.readLock().unlock();
        }
    }

    /**
     * Replaces the complete row set in one atomic step. Used by
     * {@code ALTER TABLE ... EXCHANGE PARTITION ... WITH TABLE ...} (prompt4 #65)
     * where two tables swap their data containers without recreating either
     * table. The caller must hold this table's write lock when several tables
     * are exchanged together.
     *
     * @param newRows the replacement rows (copied defensively)
     */
    public void replaceRowsAtomically(List<Map<String, Object>> newRows) {
        List<Map<String, Object>> replacement = new ArrayList<>(newRows);
        tableLock.writeLock().lock();
        try {
            rows.clear();
            rows.addAll(replacement);
            if (storage != null) {
                storage.setRows(replacement);
            }
            deletedRows = new BitSet();
            rowVersions = new ConcurrentHashMap<>();
            rowCount = replacement.size();
            rebuildAllIndexes();
            markStatsDirty();
        } finally {
            tableLock.writeLock().unlock();
        }
    }

    /**
     * Returns true if the row at {@code rowIndex} must be returned to the reader
     * identified by the {@link MvccReadContext} of the current thread.
     *
     * <p>Combines the tombstone check with MVCC visibility: a row is hidden when
     * it was created by a transaction that is aborted, or by an active
     * transaction whose writes this reader may not observe (no dirty reads), or
     * committed after the reader's snapshot; and when it was deleted by a
     * transaction visible to this reader's snapshot. Without a reader context
     * (query executed outside {@code Database.dispatch}) only the tombstone
     * check and the legacy {@link RowVersionMeta#isAlive()} rule apply.
     *
     * @param rowIndex the raw row index
     * @return true if the row is visible to the current reader
     */
    public boolean isRowVisibleToReader(int rowIndex) {
        // Track read for SERIALIZABLE transactions
        MvccReadContext.Context context = MvccReadContext.get();
        noteSerializableRead(context, rowIndex);
        if (isDeleted(rowIndex)) {
            return isDeletedRowVisibleToReader(rowIndex);
        }
        if (rowVersions == null || rowVersions.isEmpty()) {
            return true;
        }
        RowVersionMeta meta = rowVersions.get(rowIndex);
        if (meta == null) {
            return true;
        }
        if (isRowVisibleViaVisibilityMap(context, meta, rowIndex)) {
            return true;
        }
        return MvccReadContext.isRowVisible(database, meta, MvccReadContext.get());
    }

    private void noteSerializableRead(MvccReadContext.Context context, int rowIndex) {
        if (context != null && context.getTransaction() != null
                && context.getTransaction().getIsolationLevel() == IsolationLevel.SERIALIZABLE) {
            long txid = context.getTransaction().getTxid();
            if (txid > 0) {
                database.getConflictDetector().noteRead(txid, name, rowIndex);
            }
        }
    }

    private boolean isDeletedRowVisibleToReader(int rowIndex) {
        // COMMIT-time tombstones for MVCC deletes keep their xmax: a reader
        // whose snapshot predates the delete still has to see the row
        // (only vacuum removes it unconditionally, horizon-aware). Legacy
        // tombstones (no MVCC xmax) stay hidden from everyone.
        RowVersionMeta tombstoneMeta = rowVersions == null ? null : rowVersions.get(rowIndex);
        if (tombstoneMeta == null || tombstoneMeta.getXmax() == 0) {
            return false;
        }
        return MvccReadContext.isRowVisible(database, tombstoneMeta, MvccReadContext.get());
    }

    private boolean isRowVisibleViaVisibilityMap(MvccReadContext.Context context,
                                                 RowVersionMeta meta, int rowIndex) {
        // Prompt4 #138: the visibility map is conservative — it only answers
        // true for a page without pending changes whose newest commit is not
        // newer than this reader's snapshot. The row itself must also carry a
        // real commit CSN: recovery re-stamps ABORTED creators with CSN 0, and
        // those rows must still go through the full TxStatusTracker check.
        return context != null && visibilityMap != null && meta.getLastCommittedCsn() > 0
                && visibilityMap.isVisibleToReader(rowIndex, context.snapshotCsn);
    }

    /**
     * Returns the row values the current reader must see at {@code rowIndex}:
     * the live row normally, or a copy of the committed values while an
     * uncommitted change from another transaction must stay hidden.
     *
     * @param rowIndex the raw row index
     * @return the reader-visible row values
     */
    public Map<String, Object> getVisibleRowForReader(int rowIndex) {
        return getVisibleRowForReader(rowIndex, rows.get(rowIndex));
    }

    /**
     * Same as {@link #getVisibleRowForReader(int)} but with the current row
     * values supplied by the caller. Callers that already hold the current
     * physical values (e.g. an AS-OF snapshot built from
     * {@code storage.scan()}) pass them here to avoid a mirror re-read; the
     * mirror is kept in sync by {@link #updateRowInPlace}, so the two always
     * agree.
     *
     * <p>Shadow-model rules (prompt4.md #4): the physical row always holds the
     * latest values of its owner; readers see the retained pre-image
     * ({@link RowVersionMeta#getCommittedValues()}) when the physical values
     * are not theirs to see — a pending change by another transaction, or a
     * commit that landed after their snapshot.
     *
     * @param rowIndex   the raw row index
     * @param currentRow the reader's current row values (used when no
     *                   committed pre-image must be returned)
     * @return the reader-visible row values
     */
    public Map<String, Object> getVisibleRowForReader(int rowIndex, Map<String, Object> currentRow) {
        if (rowVersions == null || rowVersions.isEmpty()) {
            return currentRow;
        }
        RowVersionMeta meta = rowVersions.get(rowIndex);
        if (meta == null || meta.getCommittedValues() == null) {
            return currentRow;
        }
        MvccReadContext.Context ctx = MvccReadContext.get();
        if (ctx == null) {
            // No reader context (query outside Database.dispatch): legacy rule —
            // return the retained pre-image whenever one exists.
            return new HashMap<>(meta.getCommittedValues());
        }
        // Prompt4 #138: all-committed, snapshot-old pages need no pre-image.
        // A row with CSN 0 is a bootstrap/aborted-creator row and keeps the
        // original pre-image logic (notably across MVCC recovery).
        if (visibilityMap != null && meta.getLastCommittedCsn() > 0
                && visibilityMap.isVisibleToReader(rowIndex, ctx.snapshotCsn)) {
            return currentRow;
        }
        if (meta.getOwnerTxid() != 0 && meta.getOwnerTxid() == ctx.readTxid) {
            return currentRow; // own write: the physical row is authoritative
        }
        if (meta.hasUncommittedChanges()) {
            if (ctx.allowsDirtyReads()) {
                return currentRow; // dirty readers observe the pending change
            }
            return new HashMap<>(meta.getCommittedValues());
        }
        if (meta.getLastCommittedCsn() > ctx.snapshotCsn) {
            return new HashMap<>(meta.getCommittedValues()); // commit after snapshot
        }
        return currentRow;
    }

    /**
     * Executes the given action while holding the table read lock.
     * Use this in query execution paths that access rows or indexes.
     */
    public void withReadLock(Runnable action) {
        tableLock.readLock().lock();
        try {
            action.run();
        } finally {
            tableLock.readLock().unlock();
        }
    }

    /**
     * Executes the given callable while holding the table read lock.
     */
    public <T> T withReadLock(Callable<T> action) throws Exception {
        tableLock.readLock().lock();
        try {
            return action.call();
        } finally {
            tableLock.readLock().unlock();
        }
    }

    /**
     * Executes the given action while holding the table write lock.
     * The lock is reentrant, so nested compaction inside the action is allowed.
     */
    public void withWriteLock(Runnable action) {
        tableLock.writeLock().lock();
        try {
            action.run();
        } finally {
            tableLock.writeLock().unlock();
        }
    }

    /**
     * Executes the given callable while holding the table write lock.
     * The lock is reentrant, so nested compaction inside the callable is allowed.
     */
    public <T> T withWriteLock(Callable<T> action) throws Exception {
        tableLock.writeLock().lock();
        try {
            return action.call();
        } finally {
            tableLock.writeLock().unlock();
        }
    }

    /**
     * Enters a deferred bulk-update window on this table's storage (prompt 35).
     * Index-aware backends skip per-operation index rebuilds and position
     * shifting until {@link #endBulkUpdate()} runs the single rebuild. A
     * no-op for in-memory or otherwise non-indexed storages. Intended for
     * mass-change paths such as DELETE WHERE; not thread-safe.
     */
    public void beginBulkUpdate() {
        if (storage != null) {
            storage.beginBulkUpdate();
        }
    }

    /**
     * Leaves a deferred bulk-update window on this table's storage, performing
     * the single index rebuild accumulated while dirty. Must be paired with
     * {@link #beginBulkUpdate()}, even on exceptional paths.
     */
    public void endBulkUpdate() {
        if (storage != null) {
            storage.endBulkUpdate();
        }
    }

    /**
     * Removes the row at the given index and invalidates the locks of this
     * and all following rows, whose indexes shift down by one.
     *
     * @param rowIndex the row index to remove
     * @throws IndexOutOfBoundsException if the index is out of range
     */
    public void removeRow(int rowIndex) {
        if (rowIndex < 0 || rowIndex >= rows.size()) {
            throw new IndexOutOfBoundsException(ROW_INDEX_PREFIX + rowIndex + OUT_OF_BOUNDS_FOR_TABLE + name);
        }
        awaitAlterWritersUnblocked();
        DualWriteCoordinator coordinator = dualWrite;
        DualWriteCoordinator.Token token = coordinator != null ? coordinator.beginMutation(true) : null;
        DualWriteCoordinator.Event event = null;
        try {
            // Use enhanced RowStorage interface to reduce null check duplication
            RowStorage.callWith(storage,s -> s.delete(rowIndex));
            rows.remove(rowIndex);
            // Row indexes shift down by one, so the locks of this and all following rows are stale.
            for (int i = rowIndex; i <= rows.size(); i++) {
                rowLocks.remove(i);
            }
            rowCount--;
            version.incrementAndGet();
            markStatsDirty();
            if (token != null && token.tracking) {
                event = new DualWriteCoordinator.RemoveEvent(rowIndex);
            }
        } finally {
            if (token != null) {
                coordinator.endMutation(token, event);
            }
        }
    }

    // ─── Tombstone / lazy-deletion support ────────────────────────────

    /**
     * Logically marks the row at {@code rowIndex} as deleted (tombstone).
     * The row stays in the ArrayList but is invisible to all query paths.
     * Does NOT remove index entries — the caller must do that separately.
     */
    public void markDeleted(int rowIndex) {
        if (rowIndex < 0 || rowIndex >= rows.size()) {
            throw new IndexOutOfBoundsException(ROW_INDEX_PREFIX + rowIndex + OUT_OF_BOUNDS_FOR_TABLE + name);
        }
        awaitAlterWritersUnblocked();
        DualWriteCoordinator coordinator = dualWrite;
        DualWriteCoordinator.Token token = coordinator != null ? coordinator.beginMutation(false) : null;
        DualWriteCoordinator.Event event = null;
        try {
            deletedRows.set(rowIndex);
            version.incrementAndGet();
            markStatsDirty();
            if (token != null && token.tracking) {
                event = new DualWriteCoordinator.TombstoneEvent(rowIndex);
            }
        } finally {
            if (token != null) {
                coordinator.endMutation(token, event);
            }
        }
    }

    /** Returns whether the row at the given raw position is tombstoned. */
    public boolean isDeleted(int rowIndex) {
        return deletedRows != null && deletedRows.get(rowIndex);
    }

    /** Returns the number of tombstoned rows. */
    public int getDeletedCount() {
        return deletedRows == null ? 0 : deletedRows.cardinality();
    }

    /** Returns the number of live (non-tombstoned) rows. */
    public int getLiveRowCount() {
        return rows.size() - getDeletedCount();
    }

    /** Returns the raw size of the internal row list, including tombstones. */
    public int getRawRowCount() {
        return rows.size();
    }

    /**
     * Re-synchronises the in-memory row mirror and every engine-level index
     * from the storage backend, treating storage as the source of truth.
     * Required after a storage-level bulk load such as
     * {@link RowStorage#loadFromFile(String)}, which fills only the storage's
     * private row list and bypasses the mirror that {@link #getLiveRows()}
     * scans. Tombstone marks and MVCC version metadata index into the old
     * mirror and are reset along with it. Refuses to run while rows carry
     * uncommitted MVCC changes, since undo records hold raw row indexes.
     */
    public void reloadFromStorage() {
        if (storage == null) {
            return;
        }
        if (hasUncommittedMvccChanges()) {
            LOGGER.debug(
                    "Skipping reloadFromStorage for table {}: rows carry pending MVCC changes", name);
            return;
        }
        List<Map<String, Object>> loaded = new ArrayList<>(storage.scan());
        tableLock.writeLock().lock();
        try {
            if (dualWrite != null) {
                // Wholesale mirror replacement would desynchronize the ALTER
                // COPY journal (prompt4 #38); the bulk load is deferred.
                LOGGER.debug(
                        "Skipping reloadFromStorage for table {}: ALTER COPY in progress", name);
                return;
            }
            rows.clear();
            rows.addAll(loaded);
            deletedRows = new BitSet();
            rowVersions = new ConcurrentHashMap<>();
            uncommittedMvccRows = ConcurrentHashMap.newKeySet();
            rowLocks = new ConcurrentHashMap<>();
            rebuildAllIndexes();
            rowCount = getLiveRowCount();
            markStatsDirty();
        } finally {
            tableLock.writeLock().unlock();
        }
        LOGGER.info("Table {}: reloaded mirror from storage ({} rows)",
                name, rows.size());
    }

    /**
     * Physically removes all tombstoned rows and rebuilds every index.
     * This is the only point where the ArrayList actually shrinks.
     */
    public void compact() {
        tableLock.writeLock().lock();
        try {
            if (!canCompactNow()) {
                return;
            }
            int deleted = getDeletedCount();
            // Prompt4 #39: strip physically dropped (tombstoned) column keys even
            // when no row tombstones exist - DROP COLUMN INPLACE defers the
            // physical removal to this method (vacuum/saveToFile call sites).
            java.util.Set<String> dropped = droppedColumns;
            boolean stripDropped = dropped != null && !dropped.isEmpty();
            if (deleted == 0 && !stripDropped) {
                return;
            }

            List<Map<String, Object>> source = (storage != null) ? storage.scan() : rows;
            List<Map<String, Object>> newRows = collectCompactRows(source, deleted, dropped, stripDropped);

            rows.clear();
            rows.addAll(newRows);
            syncCompactStorage(newRows);

            // Remap MVCC metadata while the old tombstone marks are still in
            // place: findNewIndexAfterCompact() counts non-deleted rows before
            // the compacted position. Resetting deletedRows first would make
            // every row look alive and leave the metadata keyed by stale
            // pre-compact positions.
            rebuildRowVersionsAfterCompact();

            deletedRows = new BitSet();

            rebuildAllIndexes();

            rowLocks = new ConcurrentHashMap<>();

            rowCount = rows.size();
            markStatsDirty();

            // Compaction rewrote the in-memory rows and storage mirror but the
            // on-disk data file still holds the removed tombstones. Mark the
            // table persist-dirty so columnar pushdown (which reads the file
            // directly) is bypassed in favour of the in-memory scan until the
            // flusher rewrites the file; otherwise deleted rows leak back into
            // query results after a VACUUM.
            if (isPersistFileBacked()) {
                persistDirty = true;
                registerPendingPersist(this);
            }
            // Note (prompt4 #39): the dropped-column hidden set is deliberately
            // NOT cleared here - MVCC pre-images and stale-storage reloads can
            // re-materialize stripped keys later; the set keeps SELECT * honest
            // until the column name is re-ADDed (which clears it) or the table
            // closes. Cost: one small set lookup per SELECT * key.

LOGGER.info("Compacted table {}: removed {} tombstones, {} live rows remain",
                name, deleted, rows.size());
        } finally {
            tableLock.writeLock().unlock();
        }
    }

    private boolean canCompactNow() {
        if (dualWrite != null) {
            // Index-shifting rewrite: defer it while an online ALTER COPY
            // journals position-based events (prompt4 #38). Vacuum retries.
            LOGGER.debug(
                    "Skipping compaction of table {}: ALTER COPY in progress", name);
            return false;
        }
        if (hasUncommittedMvccChanges()) {
            // Undo records hold raw row indexes; compacting now would
            // invalidate every pending record. Defer until the open
            // transactions commit or roll back.
            LOGGER.debug(
                    "Skipping compaction of table {}: rows carry pending MVCC changes", name);
            return false;
        }
        if (hasSnapshotDependentTombstones()) {
            // A tombstone committed after the oldest active snapshot must
            // survive physical removal: REPEATABLE READ readers still need
            // the row (and its pre-image) until their transaction ends.
            // Vacuum clears it later once the horizon passes the delete.
            LOGGER.debug(
                    "Skipping compaction of table {}: tombstones still visible to an open snapshot", name);
            return false;
        }
        return true;
    }

    private List<Map<String, Object>> collectCompactRows(List<Map<String, Object>> source,
                                                          int deleted, java.util.Set<String> dropped,
                                                          boolean stripDropped) {
        List<Map<String, Object>> newRows = new ArrayList<>(source.size() - deleted);
        for (int i = 0; i < source.size(); i++) {
            if (isDeleted(i)) {
                continue;
            }
            Map<String, Object> row = source.get(i);
            if (stripDropped) {
                // Replace the map reference instead of mutating in place:
                // concurrent readers hold snapshots of the OLD references
                // (getLiveRows), and mutating a map they iterate would CME.
                // Old-reference readers keep their consistent old view
                // (their dropped-filter hides it anyway post-swap).
                Map<String, Object> stripped = new HashMap<>(row);
                for (String c : dropped) {
                    stripped.remove(c);
                }
                newRows.add(stripped);
            } else {
                newRows.add(row);
            }
        }
        return newRows;
    }

    private void syncCompactStorage(List<Map<String, Object>> newRows) {
        if (storage != null) {
            // The storage mirror is rebuilt inside a deferred bulk window:
            // one index rebuild total, run by endBulkUpdate().
            storage.beginBulkUpdate();
            try {
                storage.setRows(newRows);
            } finally {
                storage.endBulkUpdate();
            }
        }
    }

    // ─── MVCC row version metadata support ─────────────────────────────

    /**
     * Returns the MVCC metadata for the row at the given index.
     * Returns null if no MVCC metadata is available for this row.
     */
    public RowVersionMeta getRowVersionMeta(int rowIndex) {
        return rowVersions != null ? rowVersions.get(rowIndex) : null;
    }

    /**
     * Sets MVCC metadata for the row at the given index.
     */
    public void setRowVersionMeta(int rowIndex, RowVersionMeta meta) {
        DualWriteCoordinator coordinator = dualWrite;
        DualWriteCoordinator.Token token = coordinator != null ? coordinator.beginMutation(false) : null;
        DualWriteCoordinator.Event event = null;
        try {
            if (rowVersions == null) {
                rowVersions = new ConcurrentHashMap<>();
            }
            rowVersions.put(rowIndex, meta);
            if (token != null && token.tracking) {
                event = new DualWriteCoordinator.MetaPutEvent(rowIndex, meta);
            }
        } finally {
            if (token != null) {
                coordinator.endMutation(token, event);
            }
        }
    }

    /**
     * Removes MVCC metadata for the row at the given index.
     */
    public void removeRowVersionMeta(int rowIndex) {
        DualWriteCoordinator coordinator = dualWrite;
        DualWriteCoordinator.Token token = coordinator != null ? coordinator.beginMutation(false) : null;
        DualWriteCoordinator.Event event = null;
        try {
            if (rowVersions != null) {
                rowVersions.remove(rowIndex);
            }
            if (token != null && token.tracking) {
                event = new DualWriteCoordinator.MetaRemoveEvent(rowIndex);
            }
        } finally {
            if (token != null) {
                coordinator.endMutation(token, event);
            }
        }
    }

    /**
     * Updates row metadata for an INSERT operation by the given transaction.
     */
    public void markInsert(int rowIndex, long txid, Map<String, Object> committedValues) {
        RowVersionMeta meta = new RowVersionMeta(txid, committedValues);
        setRowVersionMeta(rowIndex, meta);
        uncommittedMvccRows.add(rowIndex);
        if (visibilityMap != null) {
            visibilityMap.markPending(rowIndex);
        }
        // Mark MVCC-dirty so pushdown will bypass until clean persist
        mvccDirtySincePersist = true;
    }

    /**
     * Updates row metadata for a DELETE operation by the given transaction,
     * capturing the pre-image values so other readers keep seeing them while
     * the delete is pending. Index entries stay in place until vacuum.
     */
    public void markDelete(int rowIndex, long txid) {
        Map<String, Object> preImage = readPhysicalRow(rowIndex);
        if (preImage == null && (rowIndex < 0 || rowIndex >= getRawRowCount())) {
            throw new IndexOutOfBoundsException(ROW_INDEX_PREFIX + rowIndex + OUT_OF_BOUNDS_FOR_TABLE + name);
        }
        markDelete(rowIndex, txid, preImage);
    }

    /**
     * Updates row metadata for a DELETE operation by the given transaction.
     *
     * @param rowIndex the raw row index
     * @param txid     the deleting transaction
     * @param preImage the row values before the delete (captured by the
     *                 caller while it still holds the row lock)
     */
    public void markDelete(int rowIndex, long txid, Map<String, Object> preImage) {
        awaitAlterWritersUnblocked();
        DualWriteCoordinator coordinator = dualWrite;
        DualWriteCoordinator.Token token = coordinator != null ? coordinator.beginMutation(false) : null;
        DualWriteCoordinator.Event event = null;
        try {
            RowVersionMeta meta = getRowVersionMeta(rowIndex);
            if (meta == null) {
                // Bootstrap row being deleted
                meta = new RowVersionMeta.Builder()
                .xmin(0)
                .xmax(0)
                .commandId(0)
                .committedValues(preImage)
                .uncommittedInsert(false)
                .uncommittedDelete(false)
                .uncommittedUpdate(false)
                .ownerTxid(txid)
                .lastCommittedCsn(0)
                .build();
                setRowVersionMeta(rowIndex, meta);
            } else if (preImage != null) {
                // Refresh the retained image with the pre-delete physical values:
                // a delete does not alter data, so readers falling back to the
                // image (pending delete or old snapshot after the delete commits)
                // must see exactly what the row held before it. Undo records keep
                // their own pre-change copies, so chained own-changes are unaffected.
                meta.setCommittedValues(preImage);
            }
            meta.setXmax(txid);
            meta.setUncommittedDelete(true);
            meta.setOwnerTxid(txid);
            uncommittedMvccRows.add(rowIndex);
            if (visibilityMap != null) {
                visibilityMap.markPending(rowIndex);
            }
            // Mark MVCC-dirty so pushdown will bypass until clean persist
            mvccDirtySincePersist = true;
            if (token != null && token.tracking) {
                event = new DualWriteCoordinator.DeleteEvent(rowIndex, txid, preImage);
            }
        } finally {
            if (token != null) {
                coordinator.endMutation(token, event);
            }
        }
    }

    /**
     * Updates row metadata for an UPDATE operation by the given transaction.
     * Saves the old values in committedValues for undo (shadow model: the
     * physical row is mutated in place; other readers see the pre-image).
     */
    public void markUpdate(int rowIndex, long txid, Map<String, Object> oldValues) {
        DualWriteCoordinator coordinator = dualWrite;
        DualWriteCoordinator.Token token = coordinator != null ? coordinator.beginMutation(false) : null;
        DualWriteCoordinator.Event event = null;
        try {
            RowVersionMeta meta = getRowVersionMeta(rowIndex);
            if (meta == null) {
                // Bootstrap row being updated
                meta = new RowVersionMeta(new RowVersionMeta.Spec(0, 0, 0, oldValues,
                    false, false, false, txid, 0));
                setRowVersionMeta(rowIndex, meta);
            } else if (!(meta.isUncommittedInsert()
                    || (meta.hasUncommittedChanges() && meta.getOwnerTxid() == txid))) {
                // First pending change by another state: capture this pre-image.
                // Own pending changes keep the original pre-image (first wins), so
                // a rollback of several chained undos restores the oldest values.
                meta.setCommittedValues(oldValues);
            }
            meta.setUncommittedUpdate(true);
            meta.setOwnerTxid(txid);
            uncommittedMvccRows.add(rowIndex);
            if (visibilityMap != null) {
                visibilityMap.markPending(rowIndex);
            }
            // Mark MVCC-dirty so pushdown will bypass until clean persist
            mvccDirtySincePersist = true;
            if (token != null && token.tracking) {
                event = new DualWriteCoordinator.UncommittedStateEvent(rowIndex, true);
            }
        } finally {
            if (token != null) {
                coordinator.endMutation(token, event);
            }
        }
    }

    /**
     * Fails fast when the row at {@code rowIndex} carries a pending change from
     * another transaction, or was committed after this writer's snapshot.
     * Must be called for <em>every</em> target row before the first
     * {@code markUpdate}/{@code markDelete} of a statement: marking one row
     * and then failing on another would leave stale pending flags with no undo
     * record to clear them.
     *
     * @param rowIndex    the raw row index
     * @param txid        the writing transaction
     * @param snapshotCsn the writer's snapshot commit CSN
     * @throws TransactionException on a write-write conflict
     */
    public void checkWriteWriteConflict(int rowIndex, long txid, long snapshotCsn) {
        RowVersionMeta meta = rowVersions == null ? null : rowVersions.get(rowIndex);
        if (meta == null) {
            return;
        }
        long owner = meta.getOwnerTxid();
        if (meta.hasUncommittedChanges() && owner != 0 && owner != txid) {
            Database ownerDatabase = getDatabase();
            if (ownerDatabase != null && PreventionPolicyFactory.applyPolicy(ownerDatabase.getLockPreventionPolicy(),
                    txid, owner, ownerDatabase::abortHolderByTxid)) {
                return;
            }
            throw new TransactionException(
                    "Write-write conflict on table " + name + ROW_SEPARATOR + rowIndex
                    + ": transaction " + owner + " has an uncommitted change");
        }
        if (meta.getLastCommittedCsn() > snapshotCsn) {
            throw new TransactionException(
                    "Write-write conflict on table " + name + ROW_SEPARATOR + rowIndex
                    + ": row committed at CSN " + meta.getLastCommittedCsn()
                    + " after the writer's snapshot " + snapshotCsn);
        }
    }

    /**
     * SERIALIZABLE isolation write conflict check for SSI conflict detection.
     * Same logic as checkWriteWriteConflict but throws SerializationFailureException
     * instead of TransactionException for SERIALIZABLE isolation.
     *
     * @param rowIndex    the raw row index
     * @param txid        the transaction ID of the writer
     * @param snapshotCsn  the writer's snapshot commit CSN
     * @throws SerializationFailureException on a write-write conflict
     */
    public void checkSerializableWriteConflict(int rowIndex, long txid, long snapshotCsn) {
        RowVersionMeta meta = rowVersions == null ? null : rowVersions.get(rowIndex);
        if (meta == null) {
            return;
        }
        long owner = meta.getOwnerTxid();
        if (meta.hasUncommittedChanges() && owner != 0 && owner != txid) {
            Database ownerDatabase = getDatabase();
            if (ownerDatabase != null && PreventionPolicyFactory.applyPolicy(ownerDatabase.getLockPreventionPolicy(),
                    txid, owner, ownerDatabase::abortHolderByTxid)) {
                return;
            }
            throw new SerializationFailureException(
                    "Serialization failure: transaction " + owner + " has an uncommitted change on table " + name + ROW_SEPARATOR + rowIndex);
        }
        if (meta.getLastCommittedCsn() > snapshotCsn) {
            throw new SerializationFailureException(
                    "Serialization failure: row committed at CSN " + meta.getLastCommittedCsn()
                    + " after the writer's snapshot " + snapshotCsn + " on table " + name + ROW_SEPARATOR + rowIndex);
        }
    }

    /**
     * Marks every pending change of the row as committed at {@code commitCsn}.
     * The retained pre-image is kept for readers whose snapshot predates the
     * commit; {@code commitCsn} of 0 (batch/legacy paths) keeps the row CSN
     * unchanged.
     *
     * @param rowIndex   the raw row index
     * @param commitCsn  the commit sequence number of the committing transaction
     */
    public void markRowCommitted(int rowIndex, long commitCsn) {
        RowVersionMeta meta = rowVersions == null ? null : rowVersions.get(rowIndex);
        if (meta != null) {
            meta.markCommitted(commitCsn);
        }
        uncommittedMvccRows.remove(rowIndex);
        if (visibilityMap != null) {
            visibilityMap.markCommitted(rowIndex, commitCsn);
        }
    }

    /** @return the logical visibility map maintained for this table */
    public VisibilityMap getVisibilityMap() {
        return visibilityMap;
    }

    /** Bulk COMMIT update of the visibility map (Prompt4 #138). */
    public void markRowsCommitted(Set<Integer> rowIndices, long commitCsn) {
        if (visibilityMap == null || rowIndices == null) {
            return;
        }
        for (Integer rowIndex : rowIndices) {
            visibilityMap.markCommitted(rowIndex, commitCsn);
        }
    }

    /** Bulk ABORT update of the visibility map (Prompt4 #138). */
    public void markRowsAborted(Set<Integer> rowIndices) {
        if (visibilityMap == null || rowIndices == null) {
            return;
        }
        for (Integer rowIndex : rowIndices) {
            visibilityMap.markAborted(rowIndex);
        }
    }

    /**
     * Resolves a rolled-back row: the pending flags are cleared (the
     * TxStatusTracker entry already hides the row from every reader) and the
     * row leaves the uncommitted set. The meta itself is kept so visibility
     * still sees the ABORTED creator; physical reclamation happens at
     * compaction.
     *
     * @param rowIndex the raw row index
     */
    public void markRowRolledBack(int rowIndex) {
        DualWriteCoordinator coordinator = dualWrite;
        DualWriteCoordinator.Token token = coordinator != null ? coordinator.beginMutation(false) : null;
        DualWriteCoordinator.Event event = null;
        try {
            RowVersionMeta meta = rowVersions == null ? null : rowVersions.get(rowIndex);
            if (meta != null) {
                meta.markAborted();
            }
            uncommittedMvccRows.remove(rowIndex);
            if (visibilityMap != null) {
                visibilityMap.markAborted(rowIndex);
            }
            // Mark MVCC-dirty so pushdown will bypass until clean persist
            mvccDirtySincePersist = true;
            if (token != null && token.tracking) {
                event = new DualWriteCoordinator.UncommittedStateEvent(rowIndex, false);
            }
        } finally {
            if (token != null) {
                coordinator.endMutation(token, event);
            }
        }
    }

    /**
     * Restores the row's version metadata captured before a change (undo).
     *
     * @param rowIndex the raw row index
     * @param oldMeta  the meta to restore, or null to drop the meta entirely
     */
    public void restoreMetaAfterUndo(int rowIndex, RowVersionMeta oldMeta) {
        DualWriteCoordinator coordinator = dualWrite;
        DualWriteCoordinator.Token token = coordinator != null ? coordinator.beginMutation(false) : null;
        DualWriteCoordinator.Event event = null;
        try {
            boolean present;
            if (oldMeta == null) {
                removeRowVersionMeta(rowIndex);
                present = false;
            } else {
                setRowVersionMeta(rowIndex, oldMeta);
                present = oldMeta.hasUncommittedChanges();
                if (present) {
                    uncommittedMvccRows.add(rowIndex);
                    if (token != null && token.tracking) {
                        event = new DualWriteCoordinator.UncommittedStateEvent(rowIndex, true);
                    }
                    return;
                }
            }
            uncommittedMvccRows.remove(rowIndex);
            if (token != null && token.tracking) {
                event = new DualWriteCoordinator.UncommittedStateEvent(rowIndex, false);
            }
        } finally {
            if (token != null) {
                coordinator.endMutation(token, event);
            }
        }
    }

    /**
     * Restores a row mutated by UPDATE (undo): rewrites the physical values,
     * adjusting secondary indexes for the keys that change back. The clustered
     * index keys cannot change through UPDATE, so it is left untouched —
     * mirroring {@code UpdateQuery.applyPerRowUpdate}.
     *
     * @param rowIndex  the raw row index
     * @param oldValues the pre-update values
     * @param oldMeta   the pre-update version metadata, or null
     */
    public void restoreRowAfterUpdateUndo(int rowIndex, Map<String, Object> oldValues,
                                          RowVersionMeta oldMeta) {
        if (oldValues != null) {
            Map<String, Object> current = rows.get(rowIndex);
            Map<String, Object> restored = withExpressionIndexes(oldValues);
            for (Map.Entry<String, Object> entry : restored.entrySet()) {
                String column = entry.getKey();
                Object oldValue = entry.getValue();
                Object newValue = current.get(column);
                if (!Objects.equals(oldValue, newValue)) {
                    restoreUndoIndexEntry(rowIndex, column, oldValue, newValue);
                }
            }
            updateRowInPlace(rowIndex, new HashMap<>(restored));
        }
        restoreMetaAfterUndo(rowIndex, oldMeta);
    }

    private void restoreUndoIndexEntry(int rowIndex, String column, Object oldValue, Object newValue) {
        Index index = indexes == null ? null : indexes.get(column);
        if (index instanceof BitmapIndexAdapter bitmap) {
            bitmap.remove(newValue, rowIndex);
            bitmap.insert(oldValue, rowIndex);
        } else if (index != null) {
            if (newValue != null) {
                index.remove(newValue, rowIndex);
            }
            if (oldValue != null) {
                evictDeadUniqueEntries(column, oldValue);
                index.insert(oldValue, rowIndex);
            }
        }
    }

    /** Returns true when any row carries a pending (uncommitted) MVCC change. */
    public boolean hasUncommittedMvccChanges() {
        return uncommittedMvccRows != null && !uncommittedMvccRows.isEmpty();
    }

    /**
     * Returns true when a committed MVCC tombstone is newer than the oldest
     * active snapshot, so physically removing it would hide the row from a
     * REPEATABLE READ reader that must still see the pre-image. Legacy
     * tombstones (no version metadata) are always compactable.
     */
    boolean hasSnapshotDependentTombstones() {
        if (deletedRows == null || deletedRows.isEmpty()
                || rowVersions == null || rowVersions.isEmpty()) {
            return false;
        }
        long horizon = database != null ? database.computeVacuumHorizonCsn() : Long.MAX_VALUE;
        for (int i = deletedRows.nextSetBit(0); i >= 0; i = deletedRows.nextSetBit(i + 1)) {
            RowVersionMeta meta = rowVersions.get(i);
            if (meta != null && meta.getXmax() != 0 && meta.getLastCommittedCsn() > horizon) {
                return true;
            }
            if (i == Integer.MAX_VALUE) {
                break;
            }
        }
        return false;
    }

    /**
     * Rebuilds row version metadata after compact() due to row index shifts.
     * This must be called after compact() to maintain correct row index mapping.
     * Complexity: O(N + R) where N is raw row count, R is MVCC-versioned rows.
     */
    public void rebuildRowVersionsAfterCompact() {
        // Early exit if no MVCC metadata to remap
        if ((uncommittedMvccRows == null || uncommittedMvccRows.isEmpty())
                && (rowVersions == null || rowVersions.isEmpty())) {
            return;
        }
        
        // Build prefix-count array for O(1) index remapping
        int[] prefixAlive = buildPrefixAliveAfterCompact();
        
        // Remap uncommitted MVCC rows
        if (uncommittedMvccRows != null && !uncommittedMvccRows.isEmpty()) {
            java.util.Set<Integer> remapped = ConcurrentHashMap.newKeySet();
            for (Integer oldIndex : uncommittedMvccRows) {
                int newIndex = findNewIndexAfterCompact(oldIndex, prefixAlive);
                if (newIndex != -1) {
                    remapped.add(newIndex);
                }
            }
            uncommittedMvccRows = remapped;
        }
        if (rowVersions == null || rowVersions.isEmpty()) {
            rebuildVisibilityMapAfterCompact();
            return;
        }

        // Create a new map with updated indices
        ConcurrentHashMap<Integer, RowVersionMeta> newRowVersions = new ConcurrentHashMap<>();
        rowVersions.forEach((oldIndex, meta) -> {
            int newIndex = findNewIndexAfterCompact(oldIndex, prefixAlive);
            if (newIndex != -1) {
                newRowVersions.put(newIndex, meta);
            }
        });
        rowVersions = newRowVersions;
        rebuildVisibilityMapAfterCompact();
    }

    /** Rebuilds the logical page map after compaction renumbered raw row indexes. */
    private void rebuildVisibilityMapAfterCompact() {
        if (visibilityMap == null) {
            return;
        }
        visibilityMap.reset();
        if (rowVersions == null) {
            return;
        }
        for (Map.Entry<Integer, RowVersionMeta> entry : rowVersions.entrySet()) {
            RowVersionMeta meta = entry.getValue();
            if (meta == null) {
                continue;
            }
            if (meta.hasUncommittedChanges()) {
                visibilityMap.markPending(entry.getKey());
            } else if (meta.getLastCommittedCsn() > 0) {
                visibilityMap.markCommitted(entry.getKey(), meta.getLastCommittedCsn());
            }
        }
    }

    /**
     * Builds prefix-count array for O(1) index remapping after compact().
     * prefixAlive[i+1] = number of alive rows in [0, i].
     * Returns array of size n+1 where n = max(deletedRows.length(), maxOldIndex+1).
     */
    private int[] buildPrefixAliveAfterCompact() {
        // Find the maximum old index that needs remapping
        int maxOld = -1;
        if (uncommittedMvccRows != null) {
            for (Integer i : uncommittedMvccRows) {
                if (i > maxOld) maxOld = i;
            }
        }
        if (rowVersions != null) {
            for (Integer i : rowVersions.keySet()) {
                if (i > maxOld) maxOld = i;
            }
        }
        
        // Determine array size: cover all needed old indices
        // Use maxOld + 1 instead of deletedRows.length() to avoid huge arrays from sparse bitsets
        int n = maxOld + 1;
        int[] prefixAlive = new int[n + 1];
        
        // Build prefix array: prefixAlive[i+1] = prefixAlive[i] + (isDeleted(i) ? 0 : 1)
        for (int i = 0; i < n; i++) {
            prefixAlive[i + 1] = prefixAlive[i] + (isDeleted(i) ? 0 : 1);
        }
        
        return prefixAlive;
    }

    /**
     * Helper method to find the new index of a row after compact().
     * Returns -1 if the row was removed during compact.
     * Complexity: O(1) using precomputed prefix array.
     */
    private int findNewIndexAfterCompact(int oldIndex, int[] prefixAlive) {
        return isDeleted(oldIndex) ? -1 : prefixAlive[oldIndex];
    }

    /**
     * Clears all MVCC metadata (called after transaction commit/rollback).
     */
    public void clearRowVersions() {
        rowVersions = null;
    }

    private static byte[] serializeToBytes(Serializable obj) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        new ObjectOutputStream(baos).writeObject(obj);
        return baos.toByteArray();
    }

    private static long computeChecksum(Serializable obj) throws IOException {
        return computeChecksumFromBytes(serializeToBytes(obj));
    }

    private static long computeChecksumFromBytes(byte[] data) {
        CRC32 crc = new CRC32();
        crc.update(data);
        return crc.getValue();
    }

    private void writeObject(ObjectOutputStream oos) throws IOException {
        oos.defaultWriteObject();
        // Serialize the transient fields that were made transient for S1948 compliance
        oos.writeObject(columns);
        oos.writeObject(columnTypes);
        oos.writeObject(rows);
        oos.writeObject(indexDefinitions);
        oos.writeObject(coverColumnDefinitions);
        oos.writeObject(sequences);
        oos.writeObject(deletedRows != null ? deletedRows : new BitSet());
        writeV9AndV10Metadata(oos);
        oos.writeObject(new HashMap<>(expressionIndexes));
        // Serialize secondary indexes with checksums for integrity validation.
        oos.writeInt(indexes.size());
        for (Map.Entry<String, Index> entry : indexes.entrySet()) {
            oos.writeUTF(entry.getKey());
            byte[] indexBytes = serializeToBytes((Serializable) entry.getValue());
            oos.writeObject(indexBytes);
            oos.writeLong(computeChecksum((Serializable) entry.getValue()));
        }
        // Serialize clustered index.
        oos.writeBoolean(clusteredIndex != null);
        if (clusteredIndex != null) {
            byte[] clusterBytes = serializeToBytes(clusteredIndex);
            oos.writeObject(clusterBytes);
            oos.writeLong(computeChecksum(clusteredIndex));
        }
        oos.writeObject(new HashMap<>(namedUniqueConstraints));
        List<ForeignKeyConstraint> keys = foreignKeys;
        oos.writeObject(keys == null || keys.isEmpty() ? List.of() : new ArrayList<>(keys));
        List<CheckConstraint> checks = checkConstraints;
        oos.writeObject(checks == null || checks.isEmpty() ? List.of() : new ArrayList<>(checks));
        // Format v4: columns dropped by ALTER TABLE ... DROP COLUMN (prompt4 #39).
        // Always written last; readers of older files (formatVersion < 4) skip it.
        java.util.Set<String> dropped = droppedColumns;
        oos.writeObject(dropped == null || dropped.isEmpty()
                ? java.util.Collections.emptySet()
                : new java.util.HashSet<>(dropped));
        writeCollations(oos);
    }

    private void writeV9AndV10Metadata(ObjectOutputStream oos) throws IOException {
        // Format v9: NOT NULL columns and column DEFAULT expressions (prompt4 #92).
        Set<String> notNull = new java.util.TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        if (notNullColumns != null) {
            notNull.addAll(notNullColumns);
        }
        oos.writeObject(notNull);
        Map<String, String> defaults = columnDefaults == null ? Map.of() : columnDefaults;
        Map<String, String> defaultsCopy = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        defaultsCopy.putAll(defaults);
        oos.writeObject(defaultsCopy);
        // Format v10: constraint names for NOT NULL / DEFAULT (prompt4 #93).
        Map<String, String> nnNames = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        if (notNullConstraintNames != null) {
            nnNames.putAll(notNullConstraintNames);
        }
        oos.writeObject(nnNames);
        Map<String, String> dfNames = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        if (defaultConstraintNames != null) {
            dfNames.putAll(defaultConstraintNames);
        }
        oos.writeObject(dfNames);
    }

    private void writeCollations(ObjectOutputStream oos) throws IOException {
        // Format v5: per-column collations (prompt4 #49). Always written after
        // the v4 block; readers of older files (formatVersion < 5) skip it.
        Map<String, String> collations = columnCollations;
        if (collations == null || collations.isEmpty()) {
            oos.writeObject(java.util.Collections.emptyMap());
        } else {
            Map<String, String> copy = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
            copy.putAll(collations);
            oos.writeObject(copy);
        }
    }

    private void readObject(ObjectInputStream ois) throws IOException, ClassNotFoundException {
        ois.defaultReadObject();
        readTransientCoreFields(ois);
        readNotNullAndDefaults(ois);
        readExpressionIndexes(ois);
        readSerializedIndexBlock(ois);
        rebuildClusteredIndexAfterLoad();
        rebuildSecondaryIndexesAfterLoad();
        readConstraintsAndForeignKeys(ois);
        readDroppedColumnsAndCollations(ois);
        finishDeserialization();
    }

    private void readTransientCoreFields(ObjectInputStream ois) throws IOException, ClassNotFoundException {
        // Read the transient fields that were made transient for S1948 compliance
        @SuppressWarnings("unchecked")
        List<String> readColumns = (List<String>) ois.readObject();
        @SuppressWarnings("unchecked")
        Map<String, Class<?>> readColumnTypes = (Map<String, Class<?>>) ois.readObject();
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> readRows = (List<Map<String, Object>>) ois.readObject();
        @SuppressWarnings("unchecked")
        Map<String, String> readIndexDefinitions = (Map<String, String>) ois.readObject();
        @SuppressWarnings("unchecked")
        Map<String, List<String>> readCoverColumnDefinitions = (Map<String, List<String>>) ois.readObject();

        // Update the transient fields
        this.columns = readColumns;
        this.columnTypes = readColumnTypes;
        this.rows = readRows;
        this.indexDefinitions = readIndexDefinitions;
        this.coverColumnDefinitions = readCoverColumnDefinitions;

        // Rebuild the case-insensitive type map so lookups stay case-insensitive after load.
        // Replace the reference instead of clear()+putAll(): after a schema change
        // (prompt4 #37) columnTypes is an unmodifiableMap, whose clear() throws.
        Map<String, Class<?>> tempColumnTypes = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        tempColumnTypes.putAll(columnTypes);
        this.columnTypes = tempColumnTypes;
        this.rowLocks = new ConcurrentHashMap<>();
        this.uncommittedMvccRows = ConcurrentHashMap.newKeySet();
        this.visibilityMap = new VisibilityMap(name,
                VisibilityMap.DEFAULT_ROWS_PER_PAGE, ConfigLoader.getVisibilityMapEnabled());
        this.indexes = new ConcurrentHashMap<>();
        this.namedUniqueConstraints = new ConcurrentHashMap<>();
        this.tableLock = new ReentrantReadWriteLock();
        this.storage = StorageFactory.create(
                System.getProperty(DIESEL_STORAGE_TYPE_KEY,
                        getConfigProperty(STORAGE_TYPE_KEY, IN_MEMORY_STORAGE)),
                name, columns, columnTypes);
        if (this.storage instanceof AbstractRowStorage ars) {
            ars.setDataDir(database != null && database.getDataDir() != null ? database.getDataDir() : ".");
            if (primaryKeyColumn != null) {
                ars.setPrimaryKeyColumn(primaryKeyColumn);
            }
        }
        if (this.storage != null && !this.rows.isEmpty()) {
            this.storage.setRows(new ArrayList<>(this.rows));
        }
        // Backward compat: format v1 wrote hasClusteredIndex/clusteredIndexColumn twice
        // (once by defaultWriteObject, once explicitly). v2 removed the redundant write.
        if (formatVersion < 2) {
            this.hasClusteredIndex = (boolean) ois.readObject();
            this.clusteredIndexColumn = (String) ois.readObject();
        }
    }

    private void readNotNullAndDefaults(ObjectInputStream ois) throws IOException, ClassNotFoundException {
        this.sequences = (Map<String, Sequence>) ois.readObject();
        try {
            this.deletedRows = (BitSet) ois.readObject();
        } catch (Exception e) {
            this.deletedRows = new BitSet();
        }
        this.notNullColumns = new java.util.TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        this.columnDefaults = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        if (formatVersion >= 9) {
            @SuppressWarnings("unchecked")
            Set<String> readNotNull = (Set<String>) ois.readObject();
            if (readNotNull != null) {
                this.notNullColumns.addAll(readNotNull);
            }
            @SuppressWarnings("unchecked")
            Map<String, String> readDefaults = (Map<String, String>) ois.readObject();
            if (readDefaults != null) {
                this.columnDefaults.putAll(readDefaults);
            }
        }
        this.notNullConstraintNames = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        this.defaultConstraintNames = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        if (formatVersion >= 10) {
            readConstraintNamesV10(ois);
        } else {
            populateImplicitConstraintNames();
        }
    }

    private void readConstraintNamesV10(ObjectInputStream ois) throws IOException, ClassNotFoundException {
        @SuppressWarnings("unchecked")
        Map<String, String> readNnNames = (Map<String, String>) ois.readObject();
        if (readNnNames != null) {
            this.notNullConstraintNames.putAll(readNnNames);
        }
        @SuppressWarnings("unchecked")
        Map<String, String> readDfNames = (Map<String, String>) ois.readObject();
        if (readDfNames != null) {
            this.defaultConstraintNames.putAll(readDfNames);
        }
    }

    private void populateImplicitConstraintNames() {
        for (String column : this.notNullColumns) {
            this.notNullConstraintNames.put(column, ConstraintNames.implicitNotNull(name, column));
        }
        for (String column : this.columnDefaults.keySet()) {
            this.defaultConstraintNames.put(column, ConstraintNames.implicitDefault(name, column));
        }
    }

    private void readExpressionIndexes(ObjectInputStream ois) throws IOException, ClassNotFoundException {
        this.expressionIndexes = new ConcurrentHashMap<>();
        this.expressionIndexExpressions = new ConcurrentHashMap<>();
        if (formatVersion >= 11) {
            @SuppressWarnings("unchecked")
            Map<String, ExpressionIndexDef> readExpressions =
                    (Map<String, ExpressionIndexDef>) ois.readObject();
            if (readExpressions != null) {
                this.expressionIndexes.putAll(readExpressions);
            }
        }
    }

    private void readSerializedIndexBlock(ObjectInputStream ois) throws IOException, ClassNotFoundException {
        // Reset load counters
        this.indexesRestoredOnLoad = 0;
        this.indexesRebuiltOnLoad = 0;
        this.clusteredRestoredOnLoad = false;

        // Format v3+ stores serialized indexes with checksums.
        if (formatVersion >= 3) {
            try {
                // Restore secondary indexes from serialized data.
                int indexCount = ois.readInt();
                IntStream.range(0, indexCount).forEach(i -> {
                    if (restoreSecondaryIndex(ois, name)) {
                        indexesRestoredOnLoad++;
                    }
                });
                // Restore clustered index from serialized data.
                if (restoreClusteredIndex(ois, name)) {
                    indexesRestoredOnLoad++;
                    clusteredRestoredOnLoad = true;
                }
            } catch (Exception e) {
                LOGGER.warn(
                        "Failed to read serialized index block in table {}, will rebuild from rows: {}",
                        name, e.getMessage());
            }
        } else if (indexDefinitions != null && !indexDefinitions.isEmpty()) {
            warnLegacyIndexRebuild();
        }
    }

    private void warnLegacyIndexRebuild() {
        // Legacy format: warn about rebuilding indexes from rows
        int indexCount = indexDefinitions.size();
        if (hasClusteredIndex) {
            indexCount++;
        }
        LOGGER.warn(
                "Table {} loaded from legacy format v{} (no serialized index block): rebuilding {} index(es) from rows",
                name, formatVersion, indexCount);
    }

    private void rebuildClusteredIndexAfterLoad() {
        // Fallback: rebuild clustered index from rows if not restored from serialized data.
        if (!clusteredRestoredOnLoad && hasClusteredIndex) {
            this.clusteredIndex = new BTreeClusteredIndex(columnTypes.get(clusteredIndexColumn));
            List<Object> keys = new ArrayList<>(rows.size());
            List<Integer> indices = new ArrayList<>(rows.size());
            for (int i = 0; i < rows.size(); i++) {
                Object key = rows.get(i).get(clusteredIndexColumn);
                if (key != null) {
                    keys.add(key);
                    indices.add(i);
                }
            }
            clusteredIndex.bulkLoad(keys, indices);
            indexesRebuiltOnLoad++;
            LOGGER.debug(
                    "Rebuilt clustered index from rows for table {}", name);
        }
    }

    private void rebuildSecondaryIndexesAfterLoad() {
        // Rebuild only secondary indexes that weren't restored from serialized data.
        if (indexDefinitions != null && !indexDefinitions.isEmpty()) {
            rebuildMissingSecondaryIndexes();
        } else {
            LOGGER.debug(
                    "No secondary index definitions found for table {} during deserialization", name);
        }
    }

    private void readConstraintsAndForeignKeys(ObjectInputStream ois) throws IOException, ClassNotFoundException {
        readNamedUniqueConstraints(ois);
        this.foreignKeys = new ArrayList<>();
        if (formatVersion >= 7) {
            @SuppressWarnings("unchecked")
            List<ForeignKeyConstraint> readForeignKeys = (List<ForeignKeyConstraint>) ois.readObject();
            if (readForeignKeys != null) {
                this.foreignKeys.addAll(readForeignKeys);
            }
        }
        this.checkConstraints = new ArrayList<>();
        if (formatVersion >= 8) {
            @SuppressWarnings("unchecked")
            List<CheckConstraint> readChecks = (List<CheckConstraint>) ois.readObject();
            if (readChecks != null) {
                this.checkConstraints.addAll(readChecks);
            }
        }
    }

    private void readNamedUniqueConstraints(ObjectInputStream ois) throws IOException, ClassNotFoundException {
        if (formatVersion >= 6) {
            @SuppressWarnings("unchecked")
            Map<String, String> readConstraints = (Map<String, String>) ois.readObject();
            if (readConstraints != null) {
                this.namedUniqueConstraints = new ConcurrentHashMap<>();
                for (Map.Entry<String, String> entry : readConstraints.entrySet()) {
                    this.namedUniqueConstraints.put(
                            entry.getKey().toUpperCase(Locale.ROOT), entry.getValue());
                }
            }
        }
    }

    private void readDroppedColumnsAndCollations(ObjectInputStream ois) throws IOException, ClassNotFoundException {
        // Format v4+: hidden dropped-column keys still materialized in row maps
        // (prompt4 #39). Older files carry no such keys (set stays null).
        if (formatVersion >= 4) {
            @SuppressWarnings("unchecked")
            java.util.Set<String> readDropped = (java.util.Set<String>) ois.readObject();
            if (readDropped != null && !readDropped.isEmpty()) {
                java.util.Set<String> active = ConcurrentHashMap.newKeySet();
                active.addAll(readDropped);
                this.droppedColumns = active;
            }
        }
        // Format v5+: per-column collations (prompt4 #49). Older files carry
        // no collation entries (default case-sensitive comparison). Field
        // initializers do not run during deserialization, so the map is
        // materialized here for every format version.
        this.columnCollations = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        if (formatVersion >= 5) {
            @SuppressWarnings("unchecked")
            Map<String, String> readCollations = (Map<String, String>) ois.readObject();
            if (readCollations != null) {
                this.columnCollations.putAll(readCollations);
            }
        }
    }

    private void finishDeserialization() {
        this.database = null;
        this.statsLock = new Object();
        this.version = new AtomicLong(0);
        this.alterWriterGates = new java.util.concurrent.atomic.AtomicInteger();
        this.alterReaderGates = new java.util.concurrent.atomic.AtomicInteger();
        // Restore statistics: old serialized files carry zeroed stats fields.

        // Initialize schema versions with loaded schema as version 1
        long timeoutMinutes = Long.parseLong(
            System.getProperty(SCHEMA_OLD_VERSION_TIMEOUT_MIN, "10"));
        this.schemaVersions = new SchemaVersionRegistry(
            new ArrayList<>(this.columns),
            new TreeMap<>(String.CASE_INSENSITIVE_ORDER) {{ putAll(columnTypes); }},
            "Deserialized schema",
            timeoutMinutes
        );
        this.rowCount = rows.size();
        if (this.lastAnalyzedMillis == 0 && this.avgRowSizeBytes == 0) {
            this.avgRowSizeBytes = estimateAverageRowSizeBytes();
        }
        markStatsDirty();
    }

    /**
     * Validates and inserts a row. Missing values are filled from sequences,
     * values are checked against the column types and unique constraints, and
     * the row is either inserted at its clustered position or appended at the
     * end.
     *
     * @param row the column-to-value map
     * @throws IllegalArgumentException if a value is missing, has the wrong
     *                                  type, or the sequence-based primary key is set manually
     * @throws IllegalStateException    if a unique/clustered key is duplicated
     */
    public void addRow(Map<String, Object> row) {
        addRowWithIndex(row);
    }

    /**
     * Same as {@link #addRow(Map)} but returns the physical index of the
     * inserted row. Used by DML {@code RETURNING} to read back the full stored
     * row (including sequence-generated values) without advancing a sequence
     * a second time.
     *
     * @param row the column-to-value map
     * @return the index of the inserted row
     */
    public int addRowWithIndex(Map<String, Object> row) {
        awaitAlterWritersUnblocked();
        DualWriteCoordinator coordinator = dualWrite;
        DualWriteCoordinator.Token token = coordinator != null ? coordinator.beginMutation(true) : null;
        DualWriteCoordinator.Event event = null;
        int resultIndex;
        try {
            Map<String, Object> validatedRow = validateAndBuildRow(row, false);
            int rowIndex = insertValidatedRow(validatedRow);
            rowCount++;
            version.incrementAndGet();
            markStatsDirty();
            if (token != null && token.tracking) {
                event = new DualWriteCoordinator.InsertEvent(rowIndex, validatedRow, null);
            }
            LOGGER.debug("Inserted row into table {}: {}", name, validatedRow);
            resultIndex = rowIndex;
        } finally {
            if (token != null) {
                coordinator.endMutation(token, event);
            }
        }
        return resultIndex;
    }

    private Map<String, Object> validateAndBuildRow(Map<String, Object> row, boolean allowExplicitSequencePk) {
        Map<String, Object> validatedRow = new HashMap<>();
        columns.forEach(col -> validateColumnForInsert(col, row, validatedRow, allowExplicitSequencePk));
        applyExpressionIndexes(validatedRow);
        return validatedRow;
    }

    private void validateColumnForInsert(String col, Map<String, Object> row,
                                         Map<String, Object> validatedRow, boolean allowExplicitSequencePk) {
        Object value = resolveColumnValue(col, row, allowExplicitSequencePk);
        if (deferredIndexOps == null) {
            checkUniqueConstraint(col, value);
        }
        Class<?> expectedType = columnTypes.get(col);
        if (expectedType == null) {
            throw new IllegalArgumentException("Invalid value or type for column: " + col);
        }
        if (value == null) {
            validatedRow.put(col, null);
        } else {
            validateColumnValueType(col, expectedType, value);
            validatedRow.put(col, value);
        }
    }

    private Object resolveColumnValue(String col, Map<String, Object> row, boolean allowExplicitSequencePk) {
        Sequence sequence = sequences.get(col);
        if (sequence != null) {
            if (!allowExplicitSequencePk && col.equals(primaryKeyColumn) && row.containsKey(col)) {
                throw new IllegalArgumentException("Cannot manually specify value for sequence-based primary key column: " + col);
            }
            return row.containsKey(col) ? row.get(col) : sequence.nextValue();
        }
        if (!row.containsKey(col)) {
            if (!isAlterAddedColumn(col)) {
                throw new IllegalArgumentException("Missing value for column: " + col);
            }
            return null;
        }
        return row.get(col);
    }

    private int insertValidatedRow(Map<String, Object> validatedRow) {
        if (hasClusteredIndex) {
            Object key = validatedRow.get(clusteredIndexColumn);
            if (key == null) {
                throw new IllegalArgumentException("Null key in clustered index column: " + clusteredIndexColumn);
            }
            if (clusteredKeyBlocked(key)) {
                LOGGER.warn("Duplicate clustered key detected: key '{}' in column {}", key, clusteredIndexColumn);
                throw new IllegalStateException(ErrorMessages.DUPLICATE_KEY_PREFIX + key + "' in column " + clusteredIndexColumn);
            }
            if (getDeletedCount() > 0) {
                compact();
            }
            return insertIntoClusteredPosition(validatedRow, key);
        }
        return insertAtEnd(validatedRow);
    }

    /**
     * Adds a row to this table with MVCC support.
     *
     * @param row the row to add, keys are column names, values are the values
     * @param txid the transaction id for MVCC tracking
     * @return the index of the added row
     * @throws IllegalStateException if a unique constraint is violated
     */
    public int addRowWithMVCC(Map<String, Object> row, long txid) {
        awaitAlterWritersUnblocked();
        DualWriteCoordinator coordinator = dualWrite;
        DualWriteCoordinator.Token token = coordinator != null ? coordinator.beginMutation(true) : null;
        DualWriteCoordinator.Event event = null;
        int resultIndex;
        try {
            Map<String, Object> validatedRow = validateAndBuildRow(row, false);
            int rowIndex = insertValidatedRow(validatedRow);
            rowCount++;
            version.incrementAndGet();
            markStatsDirty();

            // Mark as insert in MVCC metadata (no committed values: the row is
            // invisible to every other reader until this transaction commits).
            markInsert(rowIndex, txid, null);

            if (token != null && token.tracking) {
                event = new DualWriteCoordinator.InsertEvent(rowIndex, validatedRow, getRowVersionMeta(rowIndex));
            }
            LOGGER.debug("Inserted row into table {}: {}", name, validatedRow);
            resultIndex = rowIndex;
        } finally {
            if (token != null) {
                coordinator.endMutation(token, event);
            }
        }
        return resultIndex;
    }

    void checkUniqueConstraint(String column, Object value) {
        Index index = indexes.get(column);
        if ((index instanceof UniqueIndex || index instanceof BTreeClusteredIndex)
                && value != null) {
            for (int hit : index.search(value)) {
                if (blocksUniqueInsert(hit, column, value)) {
                    LOGGER.warn("Duplicate key detected: key '{}' in column {}; skipping insertion", value, column);
                    throw new IllegalStateException(ErrorMessages.DUPLICATE_KEY_PREFIX + value + ErrorMessages.ALREADY_EXISTS_SUFFIX + ErrorMessages.IN_COLUMN + column);
                }
                if (isIndexEntryDead(hit)) {
                    // Stale unique slot: the holder was deleted by a committed
                    // MVCC transaction (or its creator aborted) and vacuum has
                    // not reclaimed it yet. Free the slot for key reuse.
                    index.remove(value, hit);
                    continue;
                }
                // Hidden only because it committed after this reader's
                // snapshot: a future reader would see both rows.
                throw new IllegalStateException(ErrorMessages.DUPLICATE_KEY_PREFIX + value + ErrorMessages.ALREADY_EXISTS_SUFFIX + ErrorMessages.IN_COLUMN + column);
            }
        }
    }

    /**
     * Returns true when the clustered key of the given hit is already taken
     * by a row this insert must respect. Unique slots held by rows no future
     * reader can see are recycled (removed) on the way.
     *
     * @param key the clustered key being inserted
     * @return true when the insert must fail with a duplicate-key error
     */
    private boolean clusteredKeyBlocked(Object key) {
        for (int hit : clusteredIndex.search(key)) {
            if (blocksUniqueInsert(hit, clusteredIndexColumn, key)) {
                return true;
            }
            if (isIndexEntryDead(hit)) {
                clusteredIndex.remove(key, hit);
                continue;
            }
            return true;
        }
        return false;
    }

    /**
     * Returns true when the index entry of {@code rowIndex} can never become
     * visible to any future reader: legacy tombstones, committed MVCC deletes
     * and rows whose creator aborted all hold unique slots that only vacuum
     * reclaims. Pending changes and alive rows keep their entries.
     *
     * @param rowIndex the index-hit row
     * @return true when the unique slot may be recycled
     */
    boolean isIndexEntryDead(int rowIndex) {
        if (isDeleted(rowIndex)) {
            return true;
        }
        RowVersionMeta meta = rowVersions == null ? null : rowVersions.get(rowIndex);
        if (meta == null || meta.hasUncommittedChanges()) {
            return false;
        }
        TxStatusTracker tracker = database == null ? null : database.getTxStatusTracker();
        if (tracker == null) {
            return false;
        }
        if (meta.getXmin() != 0
                && tracker.getStatus(meta.getXmin()) == TxStatusTracker.TxStatus.ABORTED) {
            return true;
        }
        return meta.getXmax() != 0
                && tracker.getStatus(meta.getXmax()) == TxStatusTracker.TxStatus.COMMITTED;
    }

    /**
     * Frees unique slots of {@code column} held by rows no future reader can
     * see. Index maintenance that re-inserts a key (UPDATE, undo) runs this
     * before {@link Index#insert} so a committed MVCC delete does not look
     * like a duplicate. Alive entries are left for the index to reject.
     *
     * @param column the indexed column
     * @param value  the key being (re)inserted
     */
    void evictDeadUniqueEntries(String column, Object value) {
        Index index = indexes.get(column);
        if (value == null || !(index instanceof UniqueIndex)) {
            return;
        }
        for (int hit : index.search(value)) {
            if (isIndexEntryDead(hit)) {
                index.remove(value, hit);
            }
        }
    }

    /**
     * Decides whether an existing index entry for a unique key blocks an INSERT.
     *
     * <p>Index entries survive MVCC deletes until vacuum, so raw hits are not
     * enough: a pending insert by another transaction is a write-write conflict
     * ({@link TransactionException}); every other entry is judged by reader
     * visibility — aborted rows, rows deleted from this reader's viewpoint and
     * rows created after its snapshot do not block the insert.
     *
     * @param rowIndex the index-hit row
     * @param column   the constrained column (message only)
     * @param value    the rejected key (message only)
     * @return true when the entry must be treated as a duplicate
     * @throws TransactionException when another transaction is inserting the key
     */
    private boolean blocksUniqueInsert(int rowIndex, String column, Object value) {
        RowVersionMeta meta = rowVersions == null ? null : rowVersions.get(rowIndex);
        if (meta != null && meta.isUncommittedInsert() && meta.getOwnerTxid() != 0) {
            MvccReadContext.Context ctx = MvccReadContext.get();
            long readerTxid = ctx == null ? -1L : ctx.readTxid;
            if (meta.getOwnerTxid() != readerTxid) {
                throw new TransactionException(
                        "Write-write conflict: transaction " + meta.getOwnerTxid()
                        + " is inserting duplicate key '" + value
                        + "' into column " + column + " of table " + name);
            }
            return true; // own pending insert of the same key → duplicate
        }
        return isRowVisibleToReader(rowIndex);
    }

    /**
     * Returns the physical row values at a raw index in O(1) by reading the
     * in-memory mirror (kept in sync by {@link #updateRowInPlace}), without
     * materializing the whole table the way {@link #getRows()} does. Index
     * lookups use this to fetch only the matched rows.
     *
     * @param rowIndex the raw row index
     * @return the physical values, or null when the index is out of bounds
     */
    Map<String, Object> readPhysicalRow(int rowIndex) {
        tableLock.readLock().lock();
        try {
            return rowIndex >= 0 && rowIndex < rows.size() ? rows.get(rowIndex) : null;
        } finally {
            tableLock.readLock().unlock();
        }
    }

    /**
     * Returns the physical row values at a raw index, reading through the
     * storage backend when one is attached (undo/rollback paths need the
     * storage representation, which is kept in sync with the internal
     * {@code rows} mirror by {@link #updateRowInPlace}).
     *
     * @param rowIndex the raw row index
     * @return the physical values, or null when the index is out of bounds
     */
    Map<String, Object> getPhysicalRow(int rowIndex) {
        if (storage != null) {
            List<Map<String, Object>> snapshot = storage.scan();
            return rowIndex >= 0 && rowIndex < snapshot.size() ? snapshot.get(rowIndex) : null;
        }
        return rowIndex >= 0 && rowIndex < rows.size() ? rows.get(rowIndex) : null;
    }

    private void validateColumnValueType(String column, Class<?> expectedType, Object value) {
        Class<?> acceptedType = COLUMN_VALUE_TYPES.get(expectedType);
        if (acceptedType == null || !acceptedType.isInstance(value)) {
            throw new IllegalArgumentException(
                    String.format("Invalid type for column %s: expected %s, got %s",
                            column, expectedType.getSimpleName(), value.getClass().getSimpleName()));
        }
        if (expectedType == diesel.types.BitType.class || expectedType == diesel.types.BitVaryingType.class) {
            BitWidth width = bitWidth(name, column);
            if (width != null) {
                diesel.types.BitType.fit((String) value, width.width(), width.varying(), column);
            }
        }
    }

    private int insertIntoClusteredPosition(Map<String, Object> row, Object clusteredKey) {
        int insertIndex = findInsertPosition(clusteredKey);
        ReentrantReadWriteLock lock = getRowLock(insertIndex);
        lock.writeLock().lock();
        try {
            rows.add(insertIndex, row);
            // Use enhanced RowStorage interface to reduce null check duplication
            RowStorage.callWith(storage,s -> s.insertAt(insertIndex, row));
            clusteredIndex.insert(clusteredKey, insertIndex);
            insertRowIntoIndexes(row, insertIndex);
            updateIndicesAfterInsert(insertIndex);
        } finally {
            lock.writeLock().unlock();
        }
        return insertIndex;
    }

    private int insertAtEnd(Map<String, Object> row) {
        int rowIndex = rows.size();
        ReentrantReadWriteLock lock = getRowLock(rowIndex);
        lock.writeLock().lock();
        try {
            // Use enhanced RowStorage interface to reduce null check duplication
            RowStorage.callWith(storage,s -> s.insert(row));
            rows.add(row);
            insertRowIntoIndexes(row, rowIndex);
        } finally {
            lock.writeLock().unlock();
        }
        return rowIndex;
    }

    /** Inserts {@code row} into every secondary index at {@code rowIndex}, skipping NULL keys. */
    private void insertRowIntoIndexes(Map<String, Object> row, int rowIndex) {
        if (indicesDisabled || deferredIndexOps != null) {
            return;
        }
        for (Map.Entry<String, Index> entry : indexes.entrySet()) {
            insertRowIntoIndex(entry, row, rowIndex);
        }
    }

    private void insertRowIntoIndex(Map.Entry<String, Index> entry, Map<String, Object> row, int rowIndex) {
        if (entry.getKey().contains("+")) {
            // Composite index: extract multi-column key
            String[] cols = entry.getKey().split("\\+");
            List<Object> compositeKey = extractCompositeKey(row, cols);
            if (compositeKey != null) {
                entry.getValue().insert(compositeKey, rowIndex);
            }
        } else if (entry.getValue() instanceof CoveringBTreeIndex coverIndex) {
            Object key = row.get(entry.getKey());
            if (key != null) {
                coverIndex.insertWithRow(key, rowIndex, row);
            }
        } else if (entry.getValue() instanceof BitmapIndexAdapter bitmap) {
            bitmap.insert(row.get(entry.getKey()), rowIndex);
        } else {
            Object key = row.get(entry.getKey());
            if (key != null) {
                entry.getValue().insert(key, rowIndex);
            }
        }
    }

    private static List<Object> extractCompositeKey(Map<String, Object> row, String[] cols) {
        List<Object> compositeKey = new ArrayList<>(cols.length);
        for (String col : cols) {
            Object val = row.get(col);
            if (val == null) {
                return null;
            }
            compositeKey.add(val);
        }
        return compositeKey;
    }

    private int findInsertPosition(Object key) {
        if (rows.isEmpty()) {
            return 0;
        }
        int low = 0;
        int high = rows.size() - 1;
        while (low <= high) {
            int mid = (low + high) / 2;
            Object midKey = rows.get(mid).get(clusteredIndexColumn);
            int cmp = compareKeys(key, midKey);
            if (cmp < 0) {
                high = mid - 1;
            } else if (cmp > 0) {
                low = mid + 1;
            } else {
                // Equal physical key: the holder was already ruled dead by
                // clusteredKeyBlocked() (unique slots are recycled there).
                // Place the new row after it; genuine duplicates never get
                // this far.
                low = mid + 1;
            }
        }
        return low;
    }

    /** Shifts the stored row index of every row after an insert into a clustered table. */
    private void updateIndicesAfterInsert(int insertIndex) {
        if (indicesDisabled || deferredIndexOps != null) {
            return;
        }
        for (int i = insertIndex + 1; i < rows.size(); i++) {
            Map<String, Object> row = rows.get(i);
            shiftClusteredIndexAfterInsert(row, i);
            for (Map.Entry<String, Index> entry : indexes.entrySet()) {
                shiftSecondaryIndexAfterInsert(entry, row, i);
            }
        }
    }

    private void shiftClusteredIndexAfterInsert(Map<String, Object> row, int rowIndex) {
        Object clusteredKey = row.get(clusteredIndexColumn);
        if (clusteredKey != null) {
            List<Integer> clusteredIndices = clusteredIndex.search(clusteredKey);
            if (clusteredIndices.contains(rowIndex - 1)) {
                clusteredIndex.remove(clusteredKey, rowIndex - 1);
                clusteredIndex.insert(clusteredKey, rowIndex);
            }
        }
    }

    private void shiftSecondaryIndexAfterInsert(Map.Entry<String, Index> entry,
                                                Map<String, Object> row, int rowIndex) {
        if (entry.getKey().contains("+")) {
            // Composite index: extract multi-column key
            String[] cols = entry.getKey().split("\\+");
            List<Object> compositeKey = extractCompositeKey(row, cols);
            if (compositeKey != null) {
                shiftIndexEntryAfterInsert(entry.getValue(), compositeKey, rowIndex);
            }
        } else {
            Object key = row.get(entry.getKey());
            if (key != null) {
                shiftIndexEntryAfterInsert(entry.getValue(), key, rowIndex);
            }
        }
    }

    private void shiftIndexEntryAfterInsert(Index index, Object key, int rowIndex) {
        List<Integer> currentIndices = index.search(key);
        if (currentIndices.contains(rowIndex - 1)) {
            index.remove(key, rowIndex - 1);
            index.insert(key, rowIndex);
        }
    }

    // ──────────────────────────────────────────────────────────────────
    //  Bulk / deferred / bulk-load index optimisation  (Prompt 51)
    // ──────────────────────────────────────────────────────────────────

    /**
     * Inserts multiple rows in one shot, rebuilding every index exactly once
     * at the end.  For a table with {@code N} existing rows and {@code M}
     * indexes the cost drops from O(N² × M × log N) (N individual inserts)
     * to O((N+K) × M × log(N+K)) where K is the batch size.
     *
     * <p>The rows are validated, sorted by clustered key (if present),
     * duplicate-checked and then merged into the row list.  All indexes are
     * rebuilt from scratch — no per-row shifting is performed.
     *
     * @param incomingRows the rows to insert
     * @throws IllegalArgumentException if a value is missing or has the wrong type
     * @throws IllegalStateException    if a unique/clustered key is duplicated
     */
    public void bulkInsert(List<Map<String, Object>> incomingRows) {
        if (incomingRows == null || incomingRows.isEmpty()) {
            return;
        }

        // Phase 1 – validate every row and collect batch-internal uniqueness keys.
        Set<Object> batchClusteredKeys = hasClusteredIndex ? new HashSet<>() : null;
        Map<String, Set<Object>> batchUniqueKeys = new HashMap<>();
        for (Map.Entry<String, Index> e : indexes.entrySet()) {
            if (e.getValue() instanceof UniqueIndex) {
                batchUniqueKeys.put(e.getKey(), new HashSet<>());
            }
        }

        List<Map<String, Object>> validatedRows = new ArrayList<>(incomingRows.size());
        for (Map<String, Object> row : incomingRows) {
            validatedRows.add(validateRowForBulk(row, batchClusteredKeys, batchUniqueKeys));
        }

        // Phase 2 – sort by clustered key so the final index build is optimal.
        if (hasClusteredIndex) {
            validatedRows.sort((a, b) -> compareKeys(
                    a.get(clusteredIndexColumn),
                    b.get(clusteredIndexColumn)));
        }

        // Phase 3-5 – merge, rebuild indexes, update stats (under write lock).
        tableLock.writeLock().lock();
        try {
            // Phase 3 – merge into the row list.
            rows.addAll(validatedRows);
            if (storage != null) {
                storage.setRows(new ArrayList<>(rows));
            }

            // Phase 4 – rebuild every index in a single pass.
            rebuildAllIndexes();

            // Phase 5 – update statistics.
            rowCount = getLiveRowCount();
            markStatsDirty();
        } finally {
            tableLock.writeLock().unlock();
        }
        LOGGER.info("Bulk inserted {} rows into table {} (total {})",
                validatedRows.size(), name, rows.size());
    }

    /**
     * Validates a single row for bulk insert: type-checks every value, fills
     * sequence defaults, and checks uniqueness against both the live index and
     * the batch-internal key sets.
     */
    private Map<String, Object> validateRowForBulk(Map<String, Object> row,
                                                   Set<Object> batchClusteredKeys,
                                                   Map<String, Set<Object>> batchUniqueKeys) {
        Map<String, Object> validatedRow = new HashMap<>();
        columns.forEach(col -> validateBulkColumnValue(col, row, validatedRow));
        checkBulkClusteredUniqueness(validatedRow, batchClusteredKeys);
        checkBulkSecondaryUniqueness(validatedRow, batchUniqueKeys);
        return validatedRow;
    }

    private void validateBulkColumnValue(String col, Map<String, Object> row,
                                         Map<String, Object> validatedRow) {
        Object value;
        Sequence sequence = sequences.get(col);
        if (sequence != null) {
            if (col.equals(primaryKeyColumn) && row.containsKey(col)) {
                throw new IllegalArgumentException(
                        "Cannot manually specify value for sequence-based primary key column: " + col);
            }
            value = row.containsKey(col) ? row.get(col) : sequence.nextValue();
        } else if (!row.containsKey(col)) {
            throw new IllegalArgumentException("Missing value for column: " + col);
        } else {
            value = row.get(col);
        }

        Class<?> expectedType = columnTypes.get(col);
        if (expectedType == null) {
            throw new IllegalArgumentException("Invalid value or type for column: " + col);
        }
        if (value == null) {
            validatedRow.put(col, null);
        } else {
            validateColumnValueType(col, expectedType, value);
            validatedRow.put(col, value);
        }
    }

    private void checkBulkClusteredUniqueness(Map<String, Object> validatedRow,
                                              Set<Object> batchClusteredKeys) {
        // Clustered uniqueness
        if (hasClusteredIndex) {
            Object key = validatedRow.get(clusteredIndexColumn);
            if (key == null) {
                throw new IllegalArgumentException(
                        "Null key in clustered index column: " + clusteredIndexColumn);
            }
            if (!clusteredIndex.search(key).isEmpty() || !batchClusteredKeys.add(key)) {
                throw new IllegalStateException(ErrorMessages.DUPLICATE_KEY_PREFIX + key
                        + "' in column " + clusteredIndexColumn);
            }
        }
    }

    private void checkBulkSecondaryUniqueness(Map<String, Object> validatedRow,
                                              Map<String, Set<Object>> batchUniqueKeys) {
        // Secondary-unique uniqueness
        for (Map.Entry<String, Set<Object>> e : batchUniqueKeys.entrySet()) {
            String col = e.getKey();
            Set<Object> seen = e.getValue();
            Object value = validatedRow.get(col);
            if (value != null) {
                Index idx = indexes.get(col);
                if (idx != null && !idx.search(value).isEmpty()) {
                    throw new IllegalStateException(
                            ErrorMessages.DUPLICATE_KEY_PREFIX + value + ErrorMessages.ALREADY_EXISTS_SUFFIX
                                    + ErrorMessages.IN_COLUMN + col);
                }
                if (!seen.add(value)) {
                    throw new IllegalStateException(
                            ErrorMessages.DUPLICATE_KEY_PREFIX + value + ErrorMessages.ALREADY_EXISTS_SUFFIX
                                    + ErrorMessages.IN_COLUMN + col + " (within batch)");
                }
            }
        }
    }

    /**
     * Disables all index maintenance.  Subsequent {@link #addRow} calls skip
     * index updates entirely — useful for bulk-load scenarios where indexes
     * will be rebuilt once at the end via {@link #enableAndRebuildIndices()}.
     */
    public void disableIndices() {
        indicesDisabled = true;
        LOGGER.info("Index maintenance disabled for table {}", name);
    }

    /**
     * Re-enables index maintenance and rebuilds every index from the current
     * row data.  Call this after a bulk-load phase that was preceded by
     * {@link #disableIndices()}.
     */
    public void enableAndRebuildIndices() {
        indicesDisabled = false;
        rebuildAllIndexes();
        LOGGER.info("Index maintenance re-enabled and indexes rebuilt for table {}", name);
    }

    /**
     * Starts deferred index mode: subsequent {@link #addRow} calls queue
     * their index operations instead of executing them immediately.  Call
     * {@link #flushDeferredIndexUpdates()} to execute all queued operations
     * and rebuild the final index state.
     */
    public void deferIndexUpdates() {
        deferredIndexOps = new ArrayList<>();
        LOGGER.debug("Deferred index mode activated for table {}", name);
    }

    /**
     * Executes all queued index operations and rebuilds every index from
     * the current row data, then exits deferred mode.
     */
    public void flushDeferredIndexUpdates() {
        if (deferredIndexOps == null) {
            return;
        }
        // Execute every queued operation (typically no-ops during bulk inserts,
        // but useful when mixed single-insert + bulk patterns are used).
        for (Runnable op : deferredIndexOps) {
            op.run();
        }
        deferredIndexOps = null;
        rebuildAllIndexes();
        LOGGER.debug("Deferred index operations flushed and indexes rebuilt for table {}", name);
    }

    /**
     * Returns whether index maintenance is currently disabled (bulk-load mode).
     *
     * @return true when index updates are skipped
     */
    public boolean isIndicesDisabled() {
        return indicesDisabled;
    }

    /**
     * Rebuilds every index (clustered + secondary) from the current row
     * data. Used by bulk insert, bulk-load rebuild, deferred flush and
     * deserialization.
     */
    void rebuildAllIndexes() {
        rebuildClusteredIndexFromRows();
        rebuildSecondaryIndexes();
    }

    /**
     * Rebuilds the clustered index from current row data using bulk-load
     * O(N) construction. Rows are expected to already be in sorted order.
     */
    private void rebuildClusteredIndexFromRows() {
        if (!hasClusteredIndex) return;
        int n = rows.size();
        List<Object> keys = new ArrayList<>(n);
        List<Integer> indices = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            Object key = rows.get(i).get(clusteredIndexColumn);
            if (key != null) {
                keys.add(key);
                indices.add(i);
            }
        }
        clusteredIndex = new BTreeClusteredIndex(columnTypes.get(clusteredIndexColumn));
        clusteredIndex.bulkLoad(keys, indices);
    }

    /**
     * Rebuilds all secondary indexes from the current row data.
     * When multiple secondary indexes exist, each is built in parallel
     * via the shared {@link #INDEX_BUILD_POOL}.
     */
    private void rebuildSecondaryIndexes() {
        if (indexDefinitions.isEmpty()) return;
        int n = rows.size();

        List<Future<Map.Entry<String, Index>>> futures = new ArrayList<>();
        for (Map.Entry<String, String> entry : indexDefinitions.entrySet()) {
            futures.add(INDEX_BUILD_POOL.submit(() -> buildIndex(entry.getKey(), columnTypes.get(entry.getKey()), entry.getValue(), n)));
        }
        collectIndexResults(futures);
    }

    /**
     * Rebuilds only secondary indexes that are missing from the in-memory
     * {@code indexes} map. Used during deserialization when some indexes were
     * restored from serialized data and others need to be rebuilt from rows.
     */
    private void rebuildMissingSecondaryIndexes() {
        if (indexDefinitions.isEmpty()) return;
        int n = rows.size();

        List<Future<Map.Entry<String, Index>>> futures = new ArrayList<>();
        indexDefinitions.entrySet().stream()
                .filter(entry -> !indexes.containsKey(entry.getKey()))
                .forEach(entry -> futures.add(INDEX_BUILD_POOL.submit(
                        () -> buildIndex(entry.getKey(), columnTypes.get(entry.getKey()), entry.getValue(), n))));
        collectIndexResults(futures);
    }

    private Map.Entry<String, Index> buildIndex(String column, Class<?> keyType, String indexType, int n) {
        if (indexType.startsWith(BTREE_EXPR_PREFIX)) {
            return buildExpressionBTreeIndex(column, indexType, n);
        }
        if (indexType.startsWith(ErrorMessages.INDEX_FULL_TEXT)) {
            return buildFullTextIndex(column, n, indexType);
        }
        if (indexType.startsWith(ErrorMessages.INDEX_BITMAP)) {
            return buildBitmapIndex(column, n);
        }
        return switch (indexType) {
            case ErrorMessages.INDEX_GIN -> buildGinIndex(column, n);
            case ErrorMessages.INDEX_BTREE -> buildBTreeIndex(column, keyType, n);
            case ErrorMessages.INDEX_HASH -> buildHashIndex(column, keyType, n);
            case ErrorMessages.INDEX_UNIQUE -> buildUniqueIndex(column, keyType, n);
            case ErrorMessages.INDEX_COMPOSITE_BTREE -> buildCompositeIndex(column, n);
            case ErrorMessages.INDEX_COVERING_BTREE -> buildCoveringIndex(column, keyType, n);
            default -> {
                LOGGER.warn(
                        "Unknown index type ''{}'' for column ''{}'' in table {}, skipping rebuild",
                        indexType, column, name);
                yield null;
            }
        };
    }

    private Map.Entry<String, Index> buildBitmapIndex(String column, int n) {
        BitmapIndexAdapter index = new BitmapIndexAdapter(column, columnTypes.get(column));
        for (int i = 0; i < n; i++) {
            index.insert(rows.get(i).get(column), i);
        }
        return Map.entry(column, index);
    }

    private Map.Entry<String, Index> buildGinIndex(String column, int n) {
        GinIndexAdapter index = new GinIndexAdapter(column, columnTypes.get(column));
        for (int i = 0; i < n; i++) {
            index.insert(rows.get(i).get(column), i);
        }
        return Map.entry(column, index);
    }

    private Map.Entry<String, Index> buildFullTextIndex(String column, int n, String indexType) {
        Language language = Language.EN;
        String suffix = indexType.substring(ErrorMessages.INDEX_FULL_TEXT.length());
        if (suffix.startsWith(":")) {
            try {
                language = Language.from(suffix.substring(1));
            } catch (IllegalArgumentException e) {
                LOGGER.warn("Unknown FTS language ''{}'' for column {}, using en", suffix.substring(1), column);
            }
        }
        FtsIndexAdapter index = new FtsIndexAdapter(column, language);
        for (int i = 0; i < n; i++) {
            index.insert(rows.get(i).get(column), i);
        }
        return Map.entry(column, index);
    }

    private Map.Entry<String, Index> buildBTreeIndex(String column, Class<?> keyType, int n) {
        BTreeIndex index = new BTreeIndex(keyType);
        Map.Entry<List<Object>, List<Integer>> sorted = bulkLoadSortedKeys(column, n);
        index.bulkLoad(sorted.getKey(), sorted.getValue());
        return Map.entry(column, index);
    }

    private Map.Entry<String, Index> buildHashIndex(String column, Class<?> keyType, int n) {
        HashIndex index = new HashIndex(keyType);
        insertOneByOne(index, column, n);
        return Map.entry(column, index);
    }

    private Map.Entry<String, Index> buildUniqueIndex(String column, Class<?> keyType, int n) {
        UniqueIndex index = new UniqueIndex(keyType);
        insertOneByOne(index, column, n);
        return Map.entry(column, index);
    }

    private Map.Entry<String, Index> buildCompositeIndex(String column, int n) {
        List<String> cols = List.of(column.split("\\+"));
        CompositeBTreeIndex compIndex = new CompositeBTreeIndex(cols);
        List<List<Object>> compositeKeys = new ArrayList<>(n);
        List<Integer> compositeIndices = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            List<Object> ck = new ArrayList<>(cols.size());
            boolean skip = false;
            for (String c : cols) {
                Object val = rows.get(i).get(c);
                if (val == null) { skip = true; break; }
                ck.add(val);
            }
            if (!skip) {
                compositeKeys.add(ck);
                compositeIndices.add(i);
            }
        }
        List<int[]> cpairs = new ArrayList<>(compositeKeys.size());
        for (int i = 0; i < compositeKeys.size(); i++) cpairs.add(new int[]{i});
        cpairs.sort((a, b) -> {
            CompositeBTreeIndex.CompositeKey k1 = new CompositeBTreeIndex.CompositeKey(compositeKeys.get(a[0]));
            CompositeBTreeIndex.CompositeKey k2 = new CompositeBTreeIndex.CompositeKey(compositeKeys.get(b[0]));
            return k1.compareTo(k2);
        });
        List<List<Object>> sortedCK = new ArrayList<>(compositeKeys.size());
        List<Integer> sortedCI = new ArrayList<>(compositeKeys.size());
        for (int[] p : cpairs) {
            sortedCK.add(compositeKeys.get(p[0]));
            sortedCI.add(compositeIndices.get(p[0]));
        }
        compIndex.bulkLoad(sortedCK, sortedCI);
        return Map.entry(column, compIndex);
    }

    private Map.Entry<String, Index> buildCoveringIndex(String column, Class<?> keyType, int n) {
        CoveringBTreeIndex coverIndex = new CoveringBTreeIndex(keyType, column, getCoverColumnNames(column));
        Map.Entry<List<Object>, List<Integer>> sorted = bulkLoadSortedKeys(column, n);
        coverIndex.bulkLoadWithCover(sorted.getKey(), sorted.getValue(), rows);
        return Map.entry(column, coverIndex);
    }

    private Map.Entry<List<Object>, List<Integer>> bulkLoadSortedKeys(String column, int n) {
        List<Object> keys = new ArrayList<>(n);
        List<Integer> indices = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            Object key = rows.get(i).get(column);
            if (key != null) {
                keys.add(key);
                indices.add(i);
            }
        }
        List<int[]> pairs = new ArrayList<>(keys.size());
        for (int i = 0; i < keys.size(); i++) pairs.add(new int[]{i});
        pairs.sort((a, b) -> {
            @SuppressWarnings("unchecked")
            Comparable<Object> c1 = (Comparable<Object>) keys.get(a[0]);
            return c1.compareTo(keys.get(b[0]));
        });
        List<Object> sortedKeys = new ArrayList<>(keys.size());
        List<Integer> sortedIdx = new ArrayList<>(keys.size());
        for (int[] pair : pairs) {
            sortedKeys.add(keys.get(pair[0]));
            sortedIdx.add(indices.get(pair[0]));
        }
        return Map.entry(sortedKeys, sortedIdx);
    }

    private void insertOneByOne(Index index, String column, int n) {
        for (int i = 0; i < n; i++) {
            Object key = rows.get(i).get(column);
            if (index instanceof BitmapIndexAdapter bitmap) {
                bitmap.insert(key, i);
            } else if (key != null) {
                index.insert(key, i);
            }
        }
    }

    private void collectIndexResults(List<Future<Map.Entry<String, Index>>> futures) {
        for (Future<Map.Entry<String, Index>> future : futures) {
            try {
                Map.Entry<String, Index> result = future.get();
                if (result != null) {
                    indexes.put(result.getKey(), result.getValue());
                    indexesRebuiltOnLoad++;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new QuerySyntaxException("", "Secondary index build interrupted");
            } catch (ExecutionException e) {
                throw new QuerySyntaxException("", "Secondary index build failed");
            }
        }
    }

    private String resolveFilePath(String tableName, String extension) {
        String dir = tablespaceStorageDir();
        return dir + File.separator + tableName + extension;
    }

    public String getTablespaceName() {
        return tablespaceName;
    }

    public void setTablespaceName(String name) {
        this.tablespaceName = name;
        rebindTablespaceStorage();
    }

    public void rebindTablespaceStorage() {
        String dir = tablespaceStorageDir();
        RowStorage.callWith(storage, s -> {
            if (s instanceof AbstractRowStorage ars) {
                ars.setDataDir(dir);
            }
        });
    }

    private String tablespaceStorageDir() {
        if (tablespaceName != null && database != null && database.getTablespaceRegistry() != null) {
            return database.getTablespaceRegistry().getTablespace(tablespaceName).getDirectoryPath().toString();
        }
        return database != null && database.getDataDir() != null ? database.getDataDir() : ".";
    }

    private static String getConfigProperty(String key, String defaultValue) {
        return ConfigLoader.getString(key, defaultValue);
    }

    /** Returns the underlying {@link RowStorage} used by this table. */
    public RowStorage getStorage() {
        return storage;
    }

    /** Returns the storage type of this table. */
    public StorageType getStorageType() {
        return StorageType.fromString(System.getProperty(DIESEL_STORAGE_TYPE_KEY,
                getConfigProperty(STORAGE_TYPE_KEY, IN_MEMORY_STORAGE)));
    }

    /**
     * Writes the table contents (header plus rows) to a CSV file in the data
     * directory. Each row is read under its lock while writing.
     *
     * <p>The save holds the table <em>write</em> lock (prompt 37): two
     * parallel {@code saveToFile} calls on the same table are serialised so
     * they can never interleave writes to the same file (paired with the
     * atomic {@link diesel.storage.AtomicFileWriter} temp+rename pattern).
     *
     * <p>Prompt 4 #20: Clear dirty flags BEFORE storage.save to avoid lost-dirty race:
     * concurrent inserts during the IO window re-mark persistDirty, so the flusher
     * will re-save on next cycle. If the save fails, restore the dirty flags.
     *
     * @param tableName the table name, used as the file base name
     * @throws RuntimeException if the file cannot be written
     */
    public void saveToFile(String tableName) {
        tableLock.writeLock().lock();
        persistSaving = true;
        try {
            // Clear dirty BEFORE the save so concurrent mutations during IO re-mark it
            boolean wasDirty = persistDirty;
            int wasPending = pendingPersistCount;
            boolean wasMvccDirty = mvccDirtySincePersist;
            persistDirty = false;
            pendingPersistCount = 0;
            // Successfully persisting clears the MVCC-dirty flag
            mvccDirtySincePersist = false;
            
            // Use enhanced RowStorage interface to reduce null check and instanceof duplication
            if (storage != null && storage.supportsPersistence()) {
                LOGGER.debug("Calling storage.saveToFile for table {}", tableName);
                try {
                    RowStorage.callWith(storage,s -> s.saveToFile(tableName));
                    LOGGER.debug("storage.saveToFile completed successfully");
                } catch (RuntimeException e) {
                    // Restore dirty flags on failure so retry can succeed
                    persistDirty = wasDirty;
                    pendingPersistCount = wasPending;
                    mvccDirtySincePersist = wasMvccDirty;
                    throw e;
                }
                return;
            }
            if (storage == null || inMemoryPersistEnabled()) {
                try {
                    writeLegacyCsv(tableName);
                } catch (RuntimeException e) {
                    persistDirty = wasDirty;
                    pendingPersistCount = wasPending;
                    mvccDirtySincePersist = wasMvccDirty;
                    throw e;
                }
            }
        } finally {
            persistSaving = false;
            tableLock.writeLock().unlock();
        }
    }

    /* ------------------------------------------------------------------ */
    /*  Coalesced persistence (auto-commit write-behind)                 */
    /*                                                                   */
    /*  Every storage format rewrites the whole data file on saveToFile,  */
    /*  so an insert burst of N rows used to cost N whole-file writes     */
    /*  (O(N^2) bytes). Auto-commit DML now marks the table dirty and     */
    /*  folds the burst into a single write. Reads are served from the    */
    /*  in-memory rows, so read-your-writes is unaffected.               */
    /*                                                                   */
    /*  With diesel.persist.background=true (default) the whole-file      */
    /*  rewrite runs on the diesel-persist-flusher daemon so writer       */
    /*  threads are not stalled by file IO. The file is still flushed     */
    /*  before anything can observe it from the outside: explicit         */
    /*  saveToFile / COMMIT, DDL, loadTablesFromDisk, Database.close,    */
    /*  the pending-row threshold (signals the flusher), and the JVM      */
    /*  shutdown hook. Set background=false or deferred=false to restore  */
    /*  synchronous on-writer flushes.                                    */
    /* ------------------------------------------------------------------ */

    /**
     * Auto-commit persist that coalesces a burst of mutations into one
     * whole-file write. With background persistence enabled the writer only
     * marks the table dirty and wakes {@link PersistFlusher}; otherwise the
     * write runs immediately when
     * {@code diesel.persist.max.pending} mutations are still unwritten, when
     * {@code diesel.persist.deferred} is {@code false}, or when the storage
     * keeps no durable file (in-memory tables without
     * {@code diesel.inmemory.persist}).
     */
    public void saveToFileDebounced(String tableName) {
        if (!isPersistFileBacked()) {
            persistDirty = false;
            pendingPersistCount = 0;
            return;
        }
        boolean flushNow;
        synchronized (this) {
            pendingPersistCount++;
            persistDirty = true;
            mvccDirtySincePersist = true; // Any auto-commit marks MVCC-dirty
            flushNow = pendingPersistCount >= persistMaxPending();
        }
        boolean background = PersistFlusher.backgroundEnabled();
        if (!persistDeferredEnabled() || !background) {
            flushPendingPersist(tableName);
            return;
        }
        registerPendingPersist(this);
        PersistFlusher.signal();
        if (flushNow) {
            LOGGER.debug(
                    "Coalesced persist for table {} signaled flusher ({} pending mutations)",
                    name, pendingPersistCount);
        } else {
            LOGGER.debug("Coalesced persist for table {} ({} pending mutations)",
                    name, pendingPersistCount);
        }
    }

    /**
     * Writes the pending whole-file persist, if any. Safe to call when clean.
     * Re-registers the table when the write fails so a later flush retries.
     */
    public void flushPendingPersist(String tableName) {
        flushPendingPersist(tableName, false);
    }

    /**
     * Background-persist entry point used by {@link PersistFlusher}. Re-checks
     * the database's closed flag under the table write lock: a flusher that was
     * already queued on the lock when {@link Database#close()} started must not
     * land a rewrite in the data directory after close returned.
     */
    void flushPendingPersistFromBackground(String tableName) {
        flushPendingPersist(tableName, true);
    }

    private void flushPendingPersist(String tableName, boolean background) {
        tableLock.writeLock().lock();
        try {
            if (background && database.isClosed()) {
                unregisterPendingPersist(this);
                return;
            }
            if (!persistDirty) {
                unregisterPendingPersist(this);
                return;
            }
            // Keep the table registered for the whole rewrite. A concurrent
            // flushPendingPersistsForDataDir(...) drain (Database.close,
            // dropTable, loadTablesFromDisk) iterates PENDING_PERSISTS and calls
            // flushPendingPersist, which then blocks on the write lock held here
            // until the in-flight save actually completes. Unregistering before
            // the file IO let a background persist land after @TempDir cleanup
            // (DirectoryNotEmpty / NoSuchFile on <table>.table.tmp).
            try {
                saveToFile(tableName);
            } catch (RuntimeException e) {
                // saveToFile restored the dirty flags; make sure the table is
                // queued for a retry even if it was never registered (direct
                // saveToSerializedFile callers).
                if (persistDirty) {
                    registerPendingPersist(this);
                }
                throw e;
            }
            // A concurrent mutation can re-mark the table dirty while the IO runs
            // (clear-before-save in saveToFile); only drop the registration once
            // the table is actually clean so the pending rewrite is not lost.
            if (!persistDirty) {
                unregisterPendingPersist(this);
            }
        } finally {
            tableLock.writeLock().unlock();
        }
    }

/**
     * Returns whether an auto-commit mutation has not reached the data file yet.
     */
    public boolean hasPendingPersist() {
        return persistDirty;
    }

    /**
     * Returns whether {@link #saveToFile} is currently rewriting the data file:
     * the dirty flags were cleared but the temp+rename has not landed yet, so
     * the on-disk file may still be the previous version. Avro pushdown readers
     * must scan in memory while this is true.
     */
    public boolean isPersistSaving() {
        return persistSaving;
    }

    /**
     * Returns whether this table has had uncommitted MVCC changes since the last
     * clean persist. When true, Avro pushdown is disabled to avoid reading
     * stale files that don't reflect the current MVCC state.
     */
    public boolean isMvccDirtySincePersist() {
        return mvccDirtySincePersist;
    }

    /** Tables whose last auto-commit mutation is not on disk yet. */
    private static final Map<String, Set<Table>> PENDING_PERSISTS = new ConcurrentHashMap<>();

    /**
     * Flushes the pending persist of every table in this JVM whose file could
     * be observed by an outside reader.
     */
    public static void flushAllPendingPersists() {
        for (Set<Table> tables : PENDING_PERSISTS.values()) {
            for (Table table : tables) {
                // A closing/closed database must not be rewritten: JUnit deletes
                // its @TempDir as soon as close() returns, so a late background
                // flush would race the cleanup (DirectoryNotEmpty on <dir>).
                if (table.database.isClosed()) {
                    unregisterPendingPersist(table);
                    LOGGER.debug("Skipped persist for table {} (database closed): {}",
                            table.name, table.database.getDataDir());
                    continue;
                }
                // Skip tables whose data directory no longer exists (e.g., @TempDir deleted by JUnit)
                if (!Files.exists(Path.of(table.database.getDataDir()))) {
                    unregisterPendingPersist(table);
                    LOGGER.debug("Skipped persist for table {} (data dir deleted): {}", 
                            table.name, table.database.getDataDir());
                    continue;
                }
                try {
                    table.flushPendingPersistFromBackground(table.name);
                } catch (RuntimeException e) {
                    LOGGER.warn("Failed to flush pending persist for table " + table.name, e);
                }
            }
        }
    }

    /**
     * Flushes the pending persist of every table associated with the given data directory.
     */
    public static void flushPendingPersistsForDataDir(String dataDir) {
        Set<Table> tables = PENDING_PERSISTS.get(dataDir);
        if (tables != null) {
            for (Table table : tables) {
                try {
                    table.flushPendingPersist(table.name);
                } catch (RuntimeException e) {
                    LOGGER.warn("Failed to flush pending persist for table " + table.name, e);
                }
            }
        }
    }

    private static void registerPendingPersist(Table table) {
        if (table.database.isClosed()) {
            return;
        }
        PENDING_PERSISTS.computeIfAbsent(table.database.getDataDir(), k -> ConcurrentHashMap.newKeySet()).add(table);
        PersistFlusher.ensureStarted();
    }

    private static void unregisterPendingPersist(Table table) {
        Set<Table> tables = PENDING_PERSISTS.get(table.database.getDataDir());
        if (tables != null) {
            tables.remove(table);
            if (tables.isEmpty()) {
                PENDING_PERSISTS.remove(table.database.getDataDir());
            }
        }
    }

    /** True when this table has a data file that a save would rewrite. */
    private boolean isPersistFileBacked() {
        return storage != null && !(storage instanceof InMemoryRowStorage);
    }

    private static boolean persistDeferredEnabled() {
        return !"false".equalsIgnoreCase(resolvePersistConfig("diesel.persist.deferred", "true"));
    }

    private static int persistMaxPending() {
        try {
            int configured = Integer.parseInt(resolvePersistConfig("diesel.persist.max.pending", "64").trim());
            return configured > 0 ? configured : 64;
        } catch (NumberFormatException e) {
            return 64;
        }
    }

    /** Sysprop overrides {@code config.properties}, matching the storage-type lookup. */
    static String resolvePersistConfig(String key, String defaultValue) {
        String sysprop = System.getProperty(key);
        if (sysprop != null && !sysprop.isBlank()) {
            return sysprop;
        }
        return getConfigProperty(key, defaultValue);
    }

    static {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            PersistFlusher.shutdown();
            Table.flushAllPendingPersists();
        }, "diesel-persist-flush"));
    }

    /**
     * Whether in-memory tables should be persisted to CSV files on every
     * save. Enabled in server mode ({@code diesel.DatabaseServer}) so that
     * server-terminated tables leave durable CSV files behind; embedded
     * {@link Database} usage keeps the in-memory fast path.
     */
    private static boolean inMemoryPersistEnabled() {
        return "true".equalsIgnoreCase(System.getProperty("diesel.inmemory.persist", "false"));
    }

    private void writeLegacyCsv(String tableName) {
        String fileName = resolveFilePath(tableName, ".csv");
        try (AtomicFileWriter afw = AtomicFileWriter.openText(new File(fileName))) {
            BufferedWriter writer = afw.bufferedWriter();
            writer.write(String.join(",", columns));
            writer.write('\n');

            IntStream.range(0, rows.size())
                    .filter(i -> !isDeleted(i))
                    .forEach(i -> {
                        ReentrantReadWriteLock lock = getRowLock(i);
                        lock.readLock().lock();
                        try {
                            Map<String, Object> row = rows.get(i);
                            List<String> values = new ArrayList<>();
                            for (String column : columns) {
                                values.add(formatValue(row.get(column)));
                            }
                            try {
                                writer.write(String.join(",", values));
                                writer.write('\n');
                            } catch (IOException e) {
                                throw new DieselIOException(e);
                            }
                        } finally {
                            lock.readLock().unlock();
                        }
                    });

            afw.commit();
            isFileInitialized = true;
            LOGGER.info("Table {} saved to file {} with {} rows",
                    tableName, fileName, rows.size());
        } catch (IOException e) {
            LOGGER.error("Failed to save table to file: {}", fileName);
            throw new DieselIOException("Failed to save table to file: " + fileName, e);
        }
    }

    private String formatValue(Object value) {
        if (value == null) {
            return "";
        }
        if (value instanceof String) {
            return "\"" + value.toString().replace("\"", "\"\"") + "\"";
        }
        if (value instanceof LocalDate || value instanceof LocalDateTime || value instanceof UUID) {
            return value.toString();
        }
        if (value instanceof BigDecimal bd) {
            return bd.toPlainString();
        }
        return value.toString();
    }

    /**
     * Serializes the whole table (schema, rows, index definitions, sequences)
     * to a {@code .table} file in the data directory.
     *
     * <p>The save holds the table <em>write</em> lock (prompt 37) so parallel
     * serialization calls on the same table cannot interleave file writes.
     *
     * @param tableName the table name, used as the file base name
     * @throws RuntimeException if the file cannot be written
     */
    public void saveToSerializedFile(String tableName) {
        flushPendingPersist(tableName);
        tableLock.writeLock().lock();
        try {
            // Compaction also physically strips dropped-column keys (prompt4 #39),
            // so a .table written after an INPLACE DROP carries clean row maps.
            java.util.Set<String> dropped = droppedColumns;
            if (getDeletedCount() > 0 || (dropped != null && !dropped.isEmpty())) {
                compact();
            }
            String fileName = resolveFilePath(tableName, ErrorMessages.TABLE_EXTENSION);
            try (AtomicFileWriter afw = AtomicFileWriter.openBinary(new File(fileName))) {
                ObjectOutputStream oos = new ObjectOutputStream(afw.outputStream());
                oos.writeObject(this);
                oos.flush();
                afw.commit();
                isFileInitialized = true;
                LOGGER.info("Table {} saved to file {} with {} rows",
                        tableName, fileName, rows.size());
            } catch (IOException e) {
                LOGGER.error("Failed to save table to file: {}", fileName);
                throw new DieselIOException("Failed to save table to file: " + fileName, e);
            }
        } finally {
            tableLock.writeLock().unlock();
        }
    }

    /**
     * Loads a table from its serialized {@code .table} file in the data
     * directory, restoring the database reference and rebuilding the indexes.
     * When the file is missing, a new empty table with the base structure is
     * created; corrupt files or unsupported format versions yield null.
     *
     * @param database  the database to attach to the loaded table
     * @param tableName the table name, used as the file base name
     * @return the loaded table, a new empty table, or null on failure
     */
    public static Table loadFromFile(Database database, String tableName) {
        String dir = database != null && database.getDataDir() != null ? database.getDataDir() : ".";
        String fileName = dir + File.separator + tableName + ErrorMessages.TABLE_EXTENSION;
        File file = new File(fileName);
        if (!file.exists()) {
            AtomicFileWriter.warnInterruptedWrite(file.toPath());
            LOGGER.info("Serialized file {} not found, creating new table {} with base structure",
                    fileName, tableName);
            Table table = new Table(database, tableName, new ArrayList<>(), new HashMap<>(), null, new HashMap<String, Sequence>());
            table.formatVersion = CURRENT_FORMAT_VERSION;
            table.setFileInitialized(false);
            return table;
        }
        try (ObjectInputStream ois = new ObjectInputStream(new FileInputStream(fileName))) {
            Object obj = ois.readObject();
            if (obj instanceof Table table) {
                if (table.formatVersion > CURRENT_FORMAT_VERSION) {
                    throw new IllegalArgumentException("Unsupported table format version: " + table.formatVersion
                            + ", max supported: " + CURRENT_FORMAT_VERSION);
                }
                table.database = database;
                if (table.storage instanceof AbstractRowStorage ars) {
                    ars.setDataDir(dir);
                    if (table.primaryKeyColumn != null) {
                        ars.setPrimaryKeyColumn(table.primaryKeyColumn);
                    }
                }
                table.setFileInitialized(true);
                LOGGER.info("Table {} loaded from file {}", tableName, fileName);
                return table;
            }
            if (obj instanceof AbstractRowStorage.SerializedTableData data) {
                LOGGER.info("Table {} .table contains storage mirror (SerializedTableData), "
                        + "loading via storage auto_mtime path", tableName);
                Table table = new Table(database, tableName,
                        new ArrayList<>(data.getColumns()), new TreeMap<>(data.getColumnTypes()),
                        null, new HashMap<String, Sequence>());
                table.formatVersion = CURRENT_FORMAT_VERSION;
                if (table.getStorage() instanceof AbstractRowStorage ars) {
                    ars.setDataDir(dir);
                    ars.loadFromFile(tableName);
                    table.reloadFromStorage();
                }
                table.setFileInitialized(true);
                return table;
            }
            throw new ClassNotFoundException("Unexpected object type in " + fileName + ": " + obj.getClass());
        } catch (Exception e) {
            LOGGER.warn("Failed to load table {}, creating empty: {}",
                    tableName, e.getMessage());
            Table empty = new Table(database, tableName, new ArrayList<>(), new HashMap<>(),
                    null, new HashMap<String, Sequence>());
            empty.formatVersion = CURRENT_FORMAT_VERSION;
            return empty;
        }
    }
    
    /**
     * Restores a secondary index from serialized data.
     * @return true if index was successfully restored, false otherwise
     */
    private boolean restoreSecondaryIndex(ObjectInputStream ois, String tableName) {
        try {
            String key = ois.readUTF();
            byte[] indexBytes = (byte[]) ois.readObject();
            long storedChecksum = ois.readLong();
            long computedChecksum = computeChecksumFromBytes(indexBytes);
            if (storedChecksum != computedChecksum) {
                LOGGER.warn(
                        "Checksum mismatch for index ''{}'' in table {}, will rebuild",
                        key, tableName);
                return false;
            } else {
                Index idx = (Index) new ObjectInputStream(
                        new ByteArrayInputStream(indexBytes)).readObject();
                indexes.put(key, idx);
                LOGGER.debug(
                        "Restored index ''{}'' from serialized data for table {}",
                        key, tableName);
                return true;
            }
        } catch (Exception e) {
            LOGGER.warn(
                    "Failed to deserialize index in table {}: {}",
                    tableName, e.getMessage());
            return false;
        }
    }
    
    /**
     * Restores the clustered index from serialized data.
     * @return true if clustered index was successfully restored, false otherwise
     */
    private boolean restoreClusteredIndex(ObjectInputStream ois, String tableName) {
        try {
            boolean hasSerializedClustered = ois.readBoolean();
            if (hasSerializedClustered) {
                byte[] clusterBytes = (byte[]) ois.readObject();
                long storedChecksum = ois.readLong();
                long computedChecksum = computeChecksumFromBytes(clusterBytes);
                if (storedChecksum == computedChecksum) {
                    this.clusteredIndex = (BTreeClusteredIndex) new ObjectInputStream(
                            new ByteArrayInputStream(clusterBytes)).readObject();
                    clusteredRestoredOnLoad = true;
                    LOGGER.debug(
                            "Restored clustered index from serialized data for table {}", tableName);
                    return true;
                } else {
                    LOGGER.warn(
                            "Checksum mismatch for clustered index in table {}, will rebuild", tableName);
                    return false;
                }
            }
        } catch (Exception e) {
            LOGGER.warn(
                    "Failed to deserialize clustered index for table {}: {}",
                    tableName, e.getMessage());
        }
        return false;
    }

    /**
     * Inserts a row without sequence-based primary key restrictions.
     * Package-private for backup/restore access; allows explicit sequence PK values.
     *
     * @param row the column-to-value map
     * @throws IllegalArgumentException if a value is missing, has the wrong type
     * @throws IllegalStateException if a unique/clustered key is duplicated
     */
    void restoreRow(Map<String, Object> row) {
        awaitAlterWritersUnblocked();
        DualWriteCoordinator coordinator = dualWrite;
        DualWriteCoordinator.Token token = coordinator != null ? coordinator.beginMutation(true) : null;
        DualWriteCoordinator.Event event = null;
        try {
            // Allow explicit sequence PK values for restore
            Map<String, Object> validatedRow = validateAndBuildRow(row, true);
            int rowIndex = insertValidatedRow(validatedRow);
            rowCount++;
            version.incrementAndGet();
            markStatsDirty();
            if (token != null && token.tracking) {
                event = new DualWriteCoordinator.InsertEvent(rowIndex, validatedRow, null);
            }
            LOGGER.debug("Restored row into table {}: {}", name, validatedRow);
        } finally {
            if (token != null) {
                coordinator.endMutation(token, event);
            }
        }
    }

    /**
     * Test-only: insert a row from CSV column names + values, bypassing the
     * SQL parser (TESTS-9). Values are converted by {@link #parseColumnValue}
     * and the row is stored via {@link #restoreRow}, which -- unlike
     * {@link #addRow} -- accepts explicit values for sequence-based primary
     * key columns. Callers that load explicit PK values must afterwards seed
     * the table's sequences past the loaded maximum (see
     * {@code Database.bulkLoadCSV}).
     *
     * <p>Empty cells are not supported (they would become null for numeric
     * columns); fixture CSVs must contain a value for every cell.
     *
     * @param colNames column names in schema case (header row of the CSV)
     * @param values   raw string values, same order as {@code colNames}
     * @param rowNum   zero-based data-row index, used in error messages only
     */
    void insertFromCsv(String[] colNames, String[] values, int rowNum) {
        if (colNames.length != values.length) {
            throw new IllegalArgumentException("CSV row " + rowNum + " has " + values.length
                    + " values but the header declares " + colNames.length + " columns");
        }
        Map<String, Object> row = new HashMap<>();
        for (int i = 0; i < colNames.length; i++) {
            try {
                row.put(colNames[i], parseColumnValue(colNames[i], values[i]));
            } catch (RuntimeException e) {
                throw new IllegalArgumentException("Bad CSV value at row " + rowNum
                        + ", column " + colNames[i] + ": '" + values[i] + "'", e);
            }
        }
        restoreRow(row);
    }

    /**
     * Converts one raw CSV cell into the typed value the column schema
     * expects, mirroring what the SQL parser produces for the equivalent
     * literal. Empty cells are rejected -- the fixture format has no NULL
     * representation.
     */
    private Object parseColumnValue(String colName, String value) {
        Class<?> expectedType = columnTypes.get(colName);
        if (expectedType == null) {
            throw new IllegalArgumentException("Unknown column: " + colName);
        }
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException("Empty CSV cell is not supported (column " + colName + ")");
        }
        if (expectedType == Long.class) {
            return Long.parseLong(value);
        }
        if (expectedType == Integer.class) {
            return Integer.parseInt(value);
        }
        if (expectedType == BigDecimal.class) {
            return new BigDecimal(value);
        }
        if (expectedType == Double.class) {
            return Double.parseDouble(value);
        }
        if (expectedType == Boolean.class) {
            return Boolean.parseBoolean(value);
        }
        if (expectedType == LocalDate.class) {
            return LocalDate.parse(value, DateTimeFormatter.ofPattern("yyyy-MM-dd"));
        }
        if (expectedType == String.class) {
            return value;
        }
        throw new IllegalArgumentException("Unsupported column type for CSV load: "
                + colName + " -> " + expectedType.getSimpleName());
    }
    
    // Package-private getters for test verification of index restoration/rebuild behavior
    int getIndexesRestoredOnLoad() {
        return indexesRestoredOnLoad;
    }
    
    int getIndexesRebuiltOnLoad() {
        return indexesRebuiltOnLoad;
    }
    
    boolean wasClusteredIndexRestoredOnLoad() {
        return clusteredRestoredOnLoad;
    }
}
