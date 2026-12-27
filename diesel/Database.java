package diesel;

import diesel.cache.CacheInvalidator;
import diesel.cache.CacheKey;
import diesel.cache.QueryResultCache;
import diesel.constraint.AlterTableAddCheckConstraintQuery;
import diesel.constraint.AlterTableAddForeignKeyQuery;
import diesel.constraint.CheckConstraint;
import diesel.constraint.ColumnDependencyChecker;
import diesel.constraint.ConstraintDependencyException;
import diesel.constraint.ConstraintRegistry;
import diesel.constraint.ConstraintValidationJob;
import diesel.constraint.DependencyChecker;
import diesel.constraint.ConstraintValidator;
import diesel.constraint.DropConstraintQuery;
import diesel.constraint.ForeignKeyConstraint;
import diesel.constraint.NamedConstraint;
import diesel.constraint.SequenceDependencyChecker;
import diesel.constraint.SequenceDependencyChecker.SequenceDependent;
import diesel.constraint.ValidateConstraintQuery;
import diesel.types.EnumType;
import diesel.materializedview.CreateMaterializedViewQuery;
import diesel.materializedview.MaterializedViewDefinition;
import diesel.materializedview.MaterializedViewDeltaJournal;
import diesel.materializedview.MaterializedViewManager;
import diesel.materializedview.MaterializedViewRefresher;
import diesel.materializedview.QueryRewriter;
import diesel.materializedview.MaterializedViewRefreshScheduler;
import diesel.materializedview.RefreshMaterializedViewQuery;
import diesel.materializedview.RefreshPolicy;
import diesel.trigger.CreateTriggerQuery;
import diesel.trigger.DropTriggerQuery;
import diesel.function.CreateFunctionQuery;
import diesel.function.CurrentTenantFunction;
import diesel.function.DefaultArgument;
import diesel.function.DropFunctionQuery;
import diesel.function.FunctionBodyEvaluator;
import diesel.function.FunctionInliningRewriter;
import diesel.function.FunctionRegistry;
import diesel.function.FunctionVolatility;
import diesel.function.RuntimeFunctionSelectQuery;
import diesel.function.SqlFunction;
import diesel.function.TableReturningFunction;
import diesel.sharding.DistributedInsertPlanner;
import diesel.sharding.DistributedJoinExecutor;
import diesel.sharding.DistributedJoinPlanner;
import diesel.sharding.DistributedQueryPlanner;
import diesel.sharding.ShardManager;
import diesel.sharding.ShardMap;
import diesel.sharding.ShardPlacement;
import diesel.sharding.ShardRouter;
import diesel.sharding.ShardRouter.Route;
import diesel.sharding.ShardedTableDefinition;
import diesel.tx.CoordinatorLog;
import diesel.tx.HeuristicDecision;
import diesel.tx.TransactionParticipant;
import diesel.tx.TwoPhaseCommitCoordinator;
import diesel.view.CheckOptionValidator;
import diesel.view.CreateViewQuery;
import diesel.view.DropViewQuery;
import diesel.view.ViewDefinition;
import diesel.view.ViewDependencyChecker;
import diesel.view.ViewDependencyException;
import diesel.view.ViewNotFoundException;
import diesel.view.ViewDmlRewriter;
import diesel.view.ViewExpander;
import diesel.view.ViewRegistry;
import diesel.security.column.ColumnAccessChecker;
import diesel.security.column.ColumnGrantQuery;
import diesel.security.column.ColumnRevokeQuery;
import diesel.security.column.CreateMaskingPolicyQuery;
import diesel.security.column.MaskingApplier;
import diesel.security.column.MaskingPolicy;
import diesel.security.column.MaskingPolicyRegistry;
import diesel.security.rls.AlterTableRlsQuery;
import diesel.security.rls.BypassRlsChecker;
import diesel.security.rls.CreatePolicyQuery;
import diesel.security.rls.DropPolicyQuery;
import diesel.security.rls.PolicyRegistry;
import diesel.security.rls.RlsApplier;
import diesel.security.rls.RlsRowValidator;
import diesel.security.rls.RowLevelSecurityPolicy;
import diesel.security.tde.EncryptionPolicy;
import diesel.security.tde.FileMasterKeyProvider;
import diesel.security.tde.KeyRotationManager;
import diesel.security.tde.MasterKeyProvider;
import diesel.security.tde.MasterKeyProviderFactory;
import diesel.security.tde.RotatableMasterKeyProvider;
import diesel.security.tde.RotatingTdeCipher;
import diesel.security.tde.TdeCipher;
import diesel.security.tde.TdeConfig;
import diesel.trigger.Trigger;
import diesel.trigger.TriggerManager;
import diesel.optimizer.CboSettings;
import diesel.optimizer.PlanCache;
import diesel.optimizer.PlanCacheKey;
import diesel.optimizer.PlanDecision;
import diesel.optimizer.PlanFeedback;
import diesel.optimizer.PlanFeedbackStore;
import diesel.optimizer.RuntimeStatisticsCollector;
import diesel.optimizer.StatisticsCollector;
import diesel.cte.CteRegistry;
import diesel.setop.SetOperationParser;
import diesel.setop.SetOperationQuery;
import diesel.bulk.BulkBatchCommitter;
import diesel.bulk.BulkErrorHandler;
import diesel.bulk.BulkLoadOptions;
import diesel.bulk.BulkProgressReporter;
import diesel.bulk.CopyFromExecutor;
import diesel.bulk.CopyToExecutor;
import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import diesel.recovery.CheckpointRecord;
import diesel.recovery.CheckpointStrategy;
import diesel.recovery.CheckpointMode;
import diesel.recovery.FuzzyCheckpoint;
import diesel.recovery.SharpCheckpoint;
import diesel.replication.ReplicationSlot;
import diesel.replication.ReplicationSlotRegistry;
import diesel.partition.PartitionManager;
import diesel.partition.PartitionExchange;
import diesel.partition.RangePartition;
import diesel.partition.ListPartition;
import diesel.partition.HashPartition;
import diesel.partition.Subpartition;
import diesel.CreateTableQuery;
import diesel.PartitionInfo;
    import java.util.concurrent.CompletableFuture;
    import java.util.concurrent.ConcurrentHashMap;
    import java.util.concurrent.ExecutionException;
    import diesel.AlterTableAddColumnQuery;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.stream.IntStream;
import diesel.concurrency.Savepoint;
import diesel.observability.Counter;
import diesel.observability.Histogram;
import diesel.observability.MetricsRegistry;
import diesel.storage.page.CatalogTable;
import diesel.storage.page.CatalogSchema;
import diesel.concurrency.ConflictDetector;
import diesel.concurrency.DeadlockPreventionPolicy;
import diesel.concurrency.PreventionPolicyFactory;
import diesel.concurrency.NestedSavepointStack;
import diesel.concurrency.Savepoint;
import diesel.wal.WALEntry;
import diesel.wal.WALConfig;
import diesel.wal.WALWriter;
import diesel.wal.WALOpcode;
import diesel.wal.AsyncWALWriter;
import diesel.wal.CommitPayload;
import diesel.wal.GroupCommitCoordinator;
import diesel.wal.FsyncPolicy;
import diesel.wal.SavepointPayload;
import diesel.wal.TruncatePayload;
import diesel.security.AccessDeniedException;
import diesel.security.AuditBackend;
import diesel.security.AuditLogger;
import diesel.security.AuditRecord;
import diesel.security.Authorizer;
import diesel.security.PasswordHasher;
import diesel.security.Privilege;
import diesel.replication.ReplicationRegistry;
import diesel.replication.Publication;
import diesel.replication.Subscription;
import diesel.replication.ReplicationApplyPipeline;
import diesel.sequence.SequenceFunctionSelectQuery;
import diesel.wal.WALManager;
import diesel.security.Session;
import diesel.security.Tenant;
import diesel.security.TenantStore;
import diesel.security.TenantStoreBackend;
import diesel.security.UserStore;
import diesel.security.UserStoreBackend;

/**
 * Central database engine. Owns the shared table map, the active client
 * transactions and the auto-commit flag, parses incoming SQL and dispatches
 * each parsed query to its dedicated execution path.
 *
 * <p>The engine is the single entry point for both in-memory use and the
 * client/server mode: {@link #executeQuery} accepts any supported SQL string
 * together with the caller's transaction id, and every data mutation is
 * persisted to the configured data directory (CSV plus serialized table
 * files).
 *
 * <p>Example:
 * <pre>{@code
 * Database db = new Database("data");
 * db.executeQuery("CREATE TABLE USERS (ID LONG PRIMARY KEY SEQUENCE(users_seq 1 1), NAME STRING)", null);
 * db.executeQuery("INSERT INTO USERS (NAME) VALUES ('Alice')", null);
 * }</pre>
 *
 * @see Table
 * @see Transaction
 * @see QueryParser
 */
public class Database {
    private static final Logger LOGGER = LoggerFactory.getLogger(Database.class);
    private static final Pattern SEQUENCE_FUNCTION_SQL =
            Pattern.compile("(?i)\\b(NEXTVAL|CURRVAL)\\s*\\(");
    private static final Pattern SCALAR_SEQUENCE_SELECT = Pattern.compile(
            "(?is)^\\s*SELECT\\s+(NEXTVAL|CURRVAL)\\s*\\(.*\\)\\s*(?:AS\\s+[\\w\"]+)?\\s*;?\\s*$");
    private final Map<String, Table> tables = new ConcurrentHashMap<>();
    private final QueryCache queryCache = new QueryCache();
    private final PlanCache planCache = new PlanCache();
    private final QueryResultCache queryResultCache = new QueryResultCache();
    private final Map<UUID, Transaction> activeTransactions = new ConcurrentHashMap<>();
    private static final String ALREADY_EXISTS_SUFFIX = " already exists";
    private static final String DOES_NOT_EXIST_SUFFIX = " does not exist";
    private static final String SKIP_DROP_SUFFIX = "' does not exist, skipping DROP";
    private static final String IF_EXISTS_ANY_PATTERN = "(?i)^IF\\s+EXISTS\\b.*";
    private static final String IF_EXISTS_PREFIX_PATTERN = "(?i)^IF\\s+EXISTS\\s+";
    private static final String USE_CASCADE_SUFFIX = "; use CASCADE";
    private static final String BROADCAST_MODE = "BROADCAST";
    private static final String CATALOG_BYPASSRLS = "BYPASSRLS";
    private static final String CATALOG_COLUMNS = "COLUMNS";
    private static final String COL_COLUMNS_SQL = "COLUMNS_SQL";
    private static final String COL_CONFIRMED_FLUSH_LSN = "CONFIRMED_FLUSH_LSN";
    private static final String SQL_COPY_PREFIX = "COPY ";
    private static final String COL_CREATED_AT = "CREATED_AT";
    private static final String QUERY_TYPE_DELETE = "DELETE";
    private static final String QUERY_TYPE_INSERT = "INSERT";
    private static final String INDEX_NAME_PREFIX = "Index '";
    private static final String COL_NODE_ID = "NODE_ID";
    private static final String COL_NODE_SPEC = "NODE_SPEC";
    private static final String NO_ROW_WITH_ID_PREFIX = "No row with ID ";
    private static final String QUERY_TYPE_OTHER = "OTHER";
    private static final String CATALOG_PHYSICAL_TABLE = "PHYSICAL_TABLE";
    private static final String COL_PUBLICATION_NAME = "PUBLICATION_NAME";
    private static final String COL_RESTART_LSN = "RESTART_LSN";
    private static final String QUERY_TYPE_SELECT = "SELECT";
    private static final String COL_SHARD_COUNT = "SHARD_COUNT";
    private static final String COL_SHARD_ID = "SHARD_ID";
    private static final String COL_SHARD_KEY = "SHARD_KEY";
    private static final String COL_SLOT_NAME = "SLOT_NAME";
    private static final String SEQUENCE_NAME_PREFIX = "Sequence '";
    private static final String COL_TABLE_NAME = "TABLE_NAME";
    private static final String COL_TABLE_PREFIX = "TABLE_PREFIX";
    private static final String QUERY_TYPE_UPDATE = "UPDATE";
    private static final String REPLICATION_REGISTRY_TABLE = "diesel_replication_registry";
    private static final String REPLICATION_SLOTS_TABLE = "diesel_replication_slots";
    private static final String COL_STATUS = "status";
    private static final String UNCHECKED_MODE = "unchecked";
    // Prompt4 #44: hot-path query metric handles are resolved once per type and
    // cached (label rendering + CHM lookup must not run on every query).
    private static final String[] QUERY_METRIC_TYPES =
            {QUERY_TYPE_SELECT, QUERY_TYPE_INSERT, QUERY_TYPE_UPDATE, QUERY_TYPE_DELETE, "DDL", QUERY_TYPE_OTHER};
    private volatile QueryMetricHandles[] queryMetricHandles;

    /** Cached counter/histogram handles for one query type label. */
    private static final class QueryMetricHandles {
        private final Counter okCounter;
        private final Counter errorCounter;
        private final Histogram histogram;

        private QueryMetricHandles(Counter okCounter, Counter errorCounter, Histogram histogram) {
            this.okCounter = okCounter;
            this.errorCounter = errorCounter;
            this.histogram = histogram;
        }
    }
    private final SequenceManager sequenceManager = new SequenceManager(this);
    // prompt4 #58: hot-standby replica — reads allowed, writes rejected by
    // HotStandbyHandler before parsing. The replication apply pipeline does
    // not go through executeQuery, so it bypasses this gate by design.
    private volatile boolean hotStandbyMode;
    private final TxStatusTracker txStatusTracker = new TxStatusTracker();        // MVCC: tracks transaction status and commit CSNs
    private final VacuumManager vacuumManager = new VacuumManager(this);           // MVCC: dead row version reclamation
    private final ConflictDetector conflictDetector = new ConflictDetector();     // MVCC: SERIALIZABLE SSI conflict detection (prompt4 #5)
    // prompt4 #147: config-driven deadlock prevention; null = detection-based (legacy)
    private volatile DeadlockPreventionPolicy lockPreventionPolicy = PreventionPolicyFactory.fromConfig();
    private CatalogTable catalog;                                               // System catalog for table schemas
    private diesel.storage.page.PageManager pageManager;                             // Page manager for catalog storage
    private volatile KeyRotationManager keyRotationManager;                          // TDE background master-key rotation (#124)
    private volatile diesel.storage.tablespace.TablespaceRegistry tablespaceRegistry; // Per-tablespace encryption (#125)
    private volatile MasterKeyProvider masterKeyProvider;                            // Shared TDE master-key provider
    private volatile byte[] masterKeyBytes;                                          // Current master key copy
    private volatile byte[] previousMasterKeyBytes;                                  // Previous master key copy
    private volatile RotatingTdeCipher tdeMasterCipher;                              // Cipher shared by pages/WAL
    private volatile diesel.storage.page.PageScrubber pageScrubber;                  // Background page scrubber (prompt4 #53)
    private IsolationLevel defaultIsolationLevel = IsolationLevel.READ_UNCOMMITTED;
    private boolean autoCommit = true;
    private String dataDir = "data";
    private volatile BulkProgressReporter.Listener bulkProgressListener; // prompt4 #157
    
    // WAL subsystem (prompt4.md #15 - group commit coordinator)
    private volatile WALConfig walConfig;
    private volatile WALWriter walWriter;
    private volatile AsyncWALWriter asyncWALWriter;
    private volatile GroupCommitCoordinator groupCoordinator;
    private volatile RecoveryManager recoveryManager;                             // ARIES startup recovery (prompt4 #19)
    private volatile diesel.storage.page.BufferPoolFlusher bufferPoolFlusher;   // Background page flusher (prompt4 #20)
    private volatile diesel.storage.page.CheckpointManager checkpointManager;  // Background checkpoint manager (prompt4 #21)
    private volatile UserStore userStore;                                      // RBAC account store (prompt4 #30), lazy
    private volatile Authorizer authorizer;                                     // Privilege checker (prompt4 #32), lazy
    private volatile AuditLogger auditLogger;                                   // SQL audit logger (prompt4 #33), lazy
    private volatile TenantStore tenantStore;                                   // SNI tenant store (prompt4 #36), lazy
    private volatile boolean auditInitDone;                                     // audit config resolved at most once
    private volatile ReplicationSlotRegistry replicationSlotRegistry;            // Replication slot registry (prompt4 #59), lazy
    private volatile SyncReplicationCoordinator syncReplicationCoordinator;     // Synchronous replication coordinator (prompt4 #60), lazy
    private volatile ReplicationRegistry replicationRegistry;                   // Logical replication registry (prompt4 #61), lazy
    private final Map<String, ReplicationApplyPipeline> replicationPipelines = new ConcurrentHashMap<>();  // Active replication apply pipelines (prompt4 #61)
    // Online ALTER TABLE ... ALGORITHM=COPY (prompt4 #38): running copies by
    // table name + bounded history of finished ones for ALTER STATUS.
    private final Map<String, AlterTableCopyAlgorithm> activeAlters = new ConcurrentHashMap<>();
    private final java.util.ArrayDeque<Map<String, Object>> alterHistory = new java.util.ArrayDeque<>();
    private static final int ALTER_HISTORY_LIMIT = 32;
    private volatile java.util.concurrent.ExecutorService alterCopyExecutor;     // single daemon thread for background copies
    /** Set once {@link #close()} starts so the JVM-global persist flusher stops touching this data dir. */
    private volatile boolean closed;
    private final Map<String, ConstraintValidationJob> activeConstraintValidations = new ConcurrentHashMap<>();
    private final Map<String, java.util.concurrent.Future<?>> constraintValidationFutures = new ConcurrentHashMap<>();
    private volatile java.util.concurrent.ExecutorService constraintValidationExecutor;
    /** Row-level BEFORE trigger definitions, restored from the catalog on startup (prompt4 #97). */
    private final TriggerManager triggerManager = new TriggerManager();
    /** Named ENUM definitions and their table-column usages (prompt4 #108). */
    private final Map<String, List<String>> enumTypes = new ConcurrentHashMap<>();
    private final Map<String, String> enumColumns = new ConcurrentHashMap<>();
    private final FunctionRegistry functionRegistry = new FunctionRegistry();
    /** Materialized view definitions, restored from the catalog on startup (prompt4 #94). */
    private final MaterializedViewManager materializedViewManager = new MaterializedViewManager();
    /** Non-materialized view definitions, restored from DIESEL_VIEWS on startup (prompt4 #100). */
    private final ViewRegistry viewRegistry = new ViewRegistry();
    /** Row-level security policies and enable flags, restored from DIESEL_RLS_* on startup (prompt4 #119). */
    private final PolicyRegistry policyRegistry = new PolicyRegistry();
    /** Column masking policies, restored from DIESEL_MASKING_POLICIES on startup (prompt4 #122). */
    private final MaskingPolicyRegistry maskingPolicyRegistry = new MaskingPolicyRegistry();
    /** Sharded table placement map, restored from DIESEL_SHARD_MAP on startup (prompt4 #113). */
    private final ShardMap shardMap = new ShardMap();
    /** Cardinality feedback restored from DIESEL_PLAN_FEEDBACK on startup (prompt4 #131). */
    private final PlanFeedbackStore planFeedbackStore = new PlanFeedbackStore();
    /** Worker count for the opt-in parallel scan (prompt4 #132), changed by SET. */
    private volatile int maxParallelWorkers = ConfigLoader.getMaxParallelWorkers();
    private volatile ShardManager shardManager;
    private final Map<String, PreparedTransaction> preparedTransactions = new ConcurrentHashMap<>();
    private volatile TwoPhaseCommitCoordinator twoPhaseCoordinator;
    private static final ThreadLocal<Route> SHARD_ROUTE = new ThreadLocal<>();
    private static final ThreadLocal<DistributedQueryPlanner.Plan> SHARD_PLAN = new ThreadLocal<>();
    private static final ThreadLocal<DistributedJoinPlanner.JoinPlan> SHARD_JOIN = new ThreadLocal<>();
    private static final ThreadLocal<DistributedInsertPlanner.InsertPlan> SHARD_INSERT = new ThreadLocal<>();
    /** Row-level change journal consumed by diff-based MV refresh (prompt4 #95). */
    private final MaterializedViewDeltaJournal materializedViewDeltaJournal =
            new MaterializedViewDeltaJournal(this);
    /** Periodic REFRESH EVERY scheduler (prompt4 #95). */
    private final MaterializedViewRefreshScheduler materializedViewRefreshScheduler =
            new MaterializedViewRefreshScheduler(this::refreshScheduledView);
    /** Guards against recursive MV refresh from a refresh's own writes. */
    private static final ThreadLocal<Boolean> MV_REFRESHING = ThreadLocal.withInitial(() -> Boolean.FALSE);
    private static final ThreadLocal<Boolean> MV_QUERY_REWRITE_SUPPRESSED =
            ThreadLocal.withInitial(() -> Boolean.FALSE);
    /** True while an audited top-level statement runs on this thread; subquery/batch re-entries skip their own audit record. */
    private static final ThreadLocal<Boolean> AUDIT_INNER = ThreadLocal.withInitial(() -> Boolean.FALSE);
    private final ScheduledExecutorService walScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "diesel-wal-scheduler");
        t.setDaemon(true);
        return t;
    });

    /**
     * Creates an empty in-memory database whose data files live in the
     * "data" subdirectory.
     */
    public Database() {
        // The no-arg constructor defaults to dataDir="data", but (unlike
        // Database(String)) it used to skip creating it. On a fresh CI checkout
        // data/ does not exist, so PageManager.open and every CSV save failed
        // with NoSuchFileException (AllTestsSampleTest cascade). Create it here
        // before anything touches the directory.
        File dir = new File(this.dataDir);
        if (!dir.exists()) {
            dir.mkdirs();
        }
        Table.flushPendingPersistsForDataDir(this.dataDir);
        configureDeadlockPrevention();
        this.catalog = new CatalogTable(null);
        try {
            createPageManager();
            // Initialize catalog with page manager if available
            if (pageManager != null) {
                try {
                    setCatalogPageManager(pageManager);
                } catch (Exception e) {
                    LOGGER.warn("Failed to load catalog from pages, using heap-only catalog: " + e.getMessage(), e);
                    // Keep heap-only catalog
                }
            }
        } catch (IOException e) {
            LOGGER.warn("Failed to create PageManager: " + e.getMessage(), e);
        }
        registerMetricsGauges();
    }

    /**
     * Creates an in-memory database whose data files live in the given
     * directory, creating the directory when it does not exist yet.
     *
     * @param dataDir directory for the CSV and serialized table files, or
     *                null/empty to keep the current working directory
     */
    public Database(String dataDir) {
        this(dataDir, (WALConfig) null);
    }

    /**
     * Creates a database with an explicit WAL configuration (recovery tests,
     * prompt4 #19). Passing a config with {@code enabled=true} turns the WAL
     * subsystem on without touching global system properties, so the test
     * stays safe under parallel class execution.
     *
     * @param dataDir          directory for the table files
     * @param walConfigOverride explicit WAL configuration, or null to resolve
     *                          wal.* from system properties/config.properties
     */
    public Database(String dataDir, WALConfig walConfigOverride) {
        if (dataDir != null && !dataDir.isBlank()) {
            this.dataDir = dataDir;
        }
        File dir = new File(this.dataDir);
        if (!dir.exists()) {
            dir.mkdirs();
        }
        Table.flushPendingPersistsForDataDir(this.dataDir);
        configureDeadlockPrevention();
        // Initialize catalog with null page manager (will be set later)
        this.catalog = new CatalogTable(null);
        try {
            createPageManager();
            // Initialize catalog with page manager if available
            if (pageManager != null) {
                setCatalogPageManager(pageManager);
            }
            initializeWAL(walConfigOverride);
            loadTablesFromDisk();
        } catch (IOException e) {
            LOGGER.warn("Failed to create PageManager: " + e.getMessage(), e);
        }
        registerMetricsGauges();
    }

    /**
     * Registers the JVM-wide metric gauges owned by this instance (prompt4
     * #44). Registration has replace semantics — the most recently created
     * database reports under the gauge name, so a closed instance is never
     * kept reachable by the global registry.
     */
    private void registerMetricsGauges() {
        MetricsRegistry.getInstance().registerGauge(
                MetricsRegistry.TRANSACTIONS_ACTIVE, () -> activeTransactions.size());
    }

    /**
     * Returns the directory used for the CSV and serialized table files.
     *
     * @return the data directory, never null
     */
    public String getDataDir() {
        return dataDir;
    }

    /**
     * Returns this database's query-plan cache (Prompt 16), which serves
     * repeated SELECTs from the cached AST and tracks hit/miss metrics.
     *
     * @return the query cache, never null
     */
    QueryCache getQueryCache() {
        return queryCache;
    }

    public PlanCache getPlanCache() {
        return planCache;
    }

    /**
     * Returns this database's SELECT result cache (prompt4 #154), which serves
     * repeated queries from cached rows with TTL expiry and LRU eviction.
     *
     * @return the result cache, never null
     */
    public QueryResultCache getQueryResultCache() {
        return queryResultCache;
    }

    void invalidateCaches() {
        queryCache.invalidateAll();
        planCache.invalidateAll();
        queryResultCache.invalidateAll();
    }

    /**
     * Returns this database's catalog for table schemas.
     *
     * @return the catalog, never null
     */
    CatalogTable getCatalog() {
        return catalog;
    }

    /**
     * Initializes the WAL subsystem if enabled.
     *
     * @param override explicit configuration (recovery tests), or null to
     *                 resolve wal.* from system properties/config.properties
     * @throws IOException if initialization fails
     */
    private void initializeWAL(WALConfig override) throws IOException {
        // Resolve WAL config: explicit override (tests) > system properties > config.properties
        this.walConfig = override != null ? override : WALConfig.fromConfig();
        
        if (!walConfig.isEnabled()) {
            LOGGER.info("WAL subsystem disabled (wal.enabled=false)");
            return;
        }
        
        try {
            // Initialize WAL writer with async wrapper and group coordinator
            this.walWriter = WALWriter.open(walConfig, this, tdeMasterCipher);
            this.asyncWALWriter = new AsyncWALWriter(walWriter, walConfig.getFsyncPolicy(),
                walConfig.getGroupWindowMs(), walConfig.getGroupMaxSize(), walScheduler);
            this.groupCoordinator = asyncWALWriter.getCoordinator();
            
            // Wire WAL manager to PageManager for page recovery
            if (pageManager != null) {
                pageManager.setWalManager(walWriter.getManager());
            }
            
            // Load checkpoint record for ARIES recovery
            try {
                CheckpointRecord checkpointRecord = walWriter.getManager().loadCheckpointRecord();
                if (checkpointRecord != null) {
                    LOGGER.info(String.format("Loaded checkpoint from LSN %d with %d active txids at %s",
                        checkpointRecord.getLastLSN(), checkpointRecord.getActiveTxidCount(), 
                        new Date(checkpointRecord.getTimestampEpochMs())));
                } else {
                    LOGGER.info("No checkpoint found, starting with clean state");
                }
            } catch (Exception e) {
                LOGGER.warn("Failed to load checkpoint: " + e.getMessage());
                // Continue without checkpoint - will recover from WAL entries
            }
            
            // ARIES recovery orchestrator (prompt4 #19): applied by
            // DatabaseServer.start() via runRecovery() before clients connect.
            this.recoveryManager = new RecoveryManager(this);
            
            LOGGER.info("WAL subsystem enabled with policy=" + walConfig.getFsyncPolicy() + 
                ", groupWindow=" + walConfig.getGroupWindowMs() + "ms, groupSize=" + walConfig.getGroupMaxSize());
        } catch (IOException e) {
            LOGGER.error("Failed to initialize WAL subsystem: " + e.getMessage(), e);
            throw e;
        }
    }

    /**
     * Returns whether WAL is enabled for this database.
     *
     * @return true if WAL is enabled, false otherwise
     */
    public boolean isWALEnabled() {
        return walConfig != null && walConfig.isEnabled();
    }

    /**
     * Returns the async WAL writer, or null if WAL is disabled.
     *
     * @return the async WAL writer, or null
     */
    public AsyncWALWriter getAsyncWALWriter() {
        return asyncWALWriter;
    }

    /**
     * Returns the synchronous WAL writer, or null when the WAL is disabled.
     *
     * <p>Used by the health probe (prompt4 #46) to detect a dead writer thread.
     *
     * @return the WAL writer, or null
     */
    public WALWriter getWalWriter() {
        return walWriter;
    }

    /**
     * Returns the group commit coordinator, or null if WAL is disabled.
     *
     * @return the group commit coordinator, or null
     */
    public GroupCommitCoordinator getGroupCoordinator() {
        return groupCoordinator;
    }

    /**
     * Returns the WAL manager behind the writer, or null if WAL is disabled.
     * Used by recovery and by crash-simulation test hooks to flush segments.
     *
     * @return the WAL manager, or null
     */
    public diesel.wal.WALManager getWalManager() {
        WALWriter writer = walWriter;
        return writer != null ? writer.getManager() : null;
    }

    /**
     * Returns the synchronous replication coordinator, or null if not configured.
     * Used by the commit flow to wait for standby acknowledgments.
     *
     * @return the synchronous replication coordinator, or null
     */
    public SyncReplicationCoordinator getSyncReplicationCoordinator() {
        if (syncReplicationCoordinator == null && ConfigLoader.getSynchronousCommit().equals("on")) {
            synchronized (this) {
                if (syncReplicationCoordinator == null) {
                    syncReplicationCoordinator = new SyncReplicationCoordinator(this);
                }
            }
        }
        return syncReplicationCoordinator;
    }

    /**
     * Returns the LSN of the last commit record written to WAL.
     * Used by synchronous replication to determine which records need acknowledgment.
     *
     * @return the last commit LSN, or 0 if no commits have been written
     */
    private long getLastCommitLsn() {
        if (walWriter != null) {
            return walWriter.getLastCommitLsn();
        }
        return 0;
    }

    /**
     * Returns the page manager of this database, or null when it could not
     * be created.
     *
     * @return the page manager, or null
     */
    public diesel.storage.page.PageManager getPageManager() {
        return pageManager;
    }

    public diesel.storage.tablespace.TablespaceRegistry getTablespaceRegistry() {
        return tablespaceRegistry;
    }

    public RotatingTdeCipher getTdeMasterCipher() {
        return tdeMasterCipher;
    }

    /**
     * Returns the ARIES recovery manager (prompt4 #19), or null when the WAL
     * is disabled (recovery is skipped entirely).
     *
     * @return the recovery manager, or null
     */
    public RecoveryManager getRecoveryManager() {
        return recoveryManager;
    }

    /**
     * Runs ARIES startup recovery (analysis → redo → undo) when the WAL is
     * enabled; a no-op otherwise. Invoked by {@code DatabaseServer.start()}
     * after tables are loaded and strictly before client connections are
     * accepted.
     */
    public void runRecovery() {
        if (!isWALEnabled() || recoveryManager == null) {
            LOGGER.debug("WAL disabled - skipping ARIES startup recovery");
            return;
        }
        try {
            recoveryManager.recover();
        } catch (IOException e) {
            throw new IllegalStateException("ARIES startup recovery failed: " + e.getMessage(), e);
        }
    }

    /**
     * Starts the background page flusher if enabled and not already running.
     * The flusher uses the WAL manager's last flushed LSN to implement the
     * WAL-before-page rule. If WAL is disabled, uses Long.MAX_VALUE as
     * watermark (flush all pages).
     */
    public void startPageFlusher() {
        if (bufferPoolFlusher != null && bufferPoolFlusher.isRunning()) {
            LOGGER.debug("BufferPoolFlusher already running");
            return;
        }

        if (pageManager == null) {
            LOGGER.warn("Cannot start page flusher: PageManager not initialized");
            return;
        }

        // Determine WAL watermark
        LongSupplier walLsnSupplier = () -> {
            if (isWALEnabled() && walWriter != null) {
                return walWriter.getManager().getLastFlushedLsn();
            }
            return Long.MAX_VALUE; // No WAL: flush all pages
        };

        // Create and start flusher
        try {
            Properties props = ConfigLoader.load();
            int flushInterval = Integer.parseInt(
                props.getProperty("bufferpool.flush.interval.ms", "200"));
            boolean enabled = Boolean.parseBoolean(
                props.getProperty("bufferpool.flusher.enabled", "true"));

            if (enabled) {
                bufferPoolFlusher = new diesel.storage.page.BufferPoolFlusher(
                    pageManager.getBufferPool(), walLsnSupplier, flushInterval);
                bufferPoolFlusher.start();
                LOGGER.info("BufferPoolFlusher started with interval " + flushInterval + "ms");
            }
        } catch (Exception e) {
            LOGGER.error("Failed to start BufferPoolFlusher: " + e.getMessage(), e);
        }
    }

    /**
     * Stops the background page flusher after a final flush.
     * Idempotent: does nothing if not running.
     */
    public void stopPageFlusher() {
        if (bufferPoolFlusher != null) {
            try {
                bufferPoolFlusher.stop();
                LOGGER.info("BufferPoolFlusher stopped with final flush");
            } catch (IOException e) {
                LOGGER.warn("BufferPoolFlusher final flush failed: " + e.getMessage(), e);
            }
        }
    }

    /**
     * Stops the background page flusher without doing a final flush.
     * Useful for crash simulation: dirty pages are left dirty as expected.
     * Idempotent: does nothing if not running.
     */
    public void stopPageFlusherWithoutFinalFlush() {
        if (bufferPoolFlusher != null) {
            bufferPoolFlusher.stopWithoutFlush();
            LOGGER.info("BufferPoolFlusher stopped without final flush");
        }
    }

    /**
     * Starts the background checkpoint manager if enabled and WAL is enabled.
     * Reads configuration and creates the checkpoint manager with the given
     * dependencies and strategy. Idempotent: does nothing if already running.
     */
    public void startCheckpointManager() {
        if (checkpointManager != null && checkpointManager.isRunning()) {
            LOGGER.debug("CheckpointManager already running");
            return;
        }

        if (pageManager == null) {
            LOGGER.warn("Cannot start checkpoint manager: PageManager not initialized");
            return;
        }

        if (!isWALEnabled()) {
            LOGGER.info("CheckpointManager not started: WAL is disabled");
            return;
        }

        try {
            Properties props = ConfigLoader.load();
            boolean enabled = Boolean.parseBoolean(
                props.getProperty("checkpoint.enabled", "true"));
            long intervalMs = Long.parseLong(
                props.getProperty("checkpoint.interval.ms", "300000"));
            long maxWalBytes = Long.parseLong(
                props.getProperty("checkpoint.max.wal.bytes", "268435456"));

            if (enabled) {
                // Create checkpoint strategy based on configuration
                String modeStr = ConfigLoader.getCheckpointMode();
                CheckpointMode mode = CheckpointMode.parse(modeStr);
                CheckpointStrategy strategy;
                
                if (mode == CheckpointMode.FUZZY) {
                    strategy = new FuzzyCheckpoint(
                        walWriter.getManager(),
                        bufferPoolFlusher,
                        pageManager.getBufferPool(),
                        txStatusTracker);
                } else {
                    strategy = new SharpCheckpoint(
                        walWriter.getManager(),
                        bufferPoolFlusher,
                        pageManager.getBufferPool(),
                        txStatusTracker,
                        checkpointManager != null ? checkpointManager.getWriteGate() : null);
                }

                // Create checkpoint manager with strategy
                checkpointManager = new diesel.storage.page.CheckpointManager(
                    walWriter.getManager(),
                    bufferPoolFlusher,
                    pageManager.getBufferPool(),
                    txStatusTracker,
                    intervalMs,
                    maxWalBytes,
                    enabled,
                    strategy);

                // Set write gate in page manager (always set, even for fuzzy strategy)
                pageManager.setWriteGate(checkpointManager.getWriteGate());

                // Start the checkpoint manager
                checkpointManager.start();
                LOGGER.info("CheckpointManager started with interval " + intervalMs + "ms, maxWalBytes " + maxWalBytes + 
                           ", mode=" + mode.toLowerCase());
            }
        } catch (Exception e) {
            LOGGER.error("Failed to start CheckpointManager: " + e.getMessage(), e);
        }
    }
    
    /**
     * Starts the background page scrubber if enabled.
     * Reads configuration and creates the scrubber with the given dependencies.
     * Idempotent: does nothing if already running.
     */
    public void startPageScrubber() {
        if (pageScrubber != null) {
            LOGGER.debug("PageScrubber already running");
            return;
        }

        if (pageManager == null) {
            LOGGER.warn("Cannot start page scrubber: PageManager not initialized");
            return;
        }

        try {
            boolean enabled = ConfigLoader.getScrubberEnabled();
            int intervalDays = ConfigLoader.getScrubberIntervalDays();
            
            if (enabled) {
                // Create page scrubber
                pageScrubber = new diesel.storage.page.PageScrubber(
                    pageManager.getPageFile(),
                    pageManager.pageSize(),
                    intervalDays,
                    enabled);

                // Start the scrubber
                pageScrubber.start();
                LOGGER.info("PageScrubber started with interval " + intervalDays + " days");
            }
        } catch (Exception e) {
            LOGGER.warn("Failed to start PageScrubber: " + e.getMessage(), e);
        }
    }
    
    /**
     * Stops the background page scrubber.
     * Idempotent: does nothing if not running.
     */
    public void stopPageScrubber() {
        if (pageScrubber != null) {
            try {
                pageScrubber.stop();
                LOGGER.info("PageScrubber stopped");
            } catch (Exception e) {
                LOGGER.warn("Failed to stop PageScrubber: " + e.getMessage(), e);
            } finally {
                pageScrubber = null;
            }
        }
    }

    /**
     * Stops the background checkpoint manager after a final checkpoint.
     * Idempotent: does nothing if not running.
     *
     * @throws IOException if the final checkpoint fails
     */
    public void stopCheckpointManager() throws IOException {
        if (checkpointManager != null) {
            try {
                checkpointManager.stop();
                LOGGER.info("CheckpointManager stopped with final checkpoint");
            } catch (IOException e) {
                LOGGER.warn("CheckpointManager final checkpoint failed: " + e.getMessage(), e);
                throw e;
            }
        }
    }

    /**
     * Stops the background checkpoint manager without doing a final checkpoint.
     * Useful for crash simulation: checkpoint state is left incomplete.
     * Idempotent: does nothing if not running.
     */
    public void stopCheckpointManagerWithoutFinalCheckpoint() {
        if (checkpointManager != null) {
            checkpointManager.stopWithoutCheckpoint();
            LOGGER.info("CheckpointManager stopped without final checkpoint");
        }
    }

    /**
     * Returns the checkpoint manager for testing or advanced operations.
     *
     * @return the checkpoint manager, or null if not created
     */
    public diesel.storage.page.CheckpointManager getCheckpointManager() {
        return checkpointManager;
    }

    /**
     * Appends a logical DML record (INSERT/UPDATE/DELETE) to the WAL when
     * enabled (prompt4 #19). Non-blocking enqueue into the writer's FIFO
     * queue: successive puts from one thread are ordered, so a
     * transaction's records keep their program order in the log (the undo
     * phase replays them in reverse LSN order). The statement does not wait
     * for the write; COMMIT still blocks for durability and thereby waits
     * behind every queued DML record of its transaction.
     *
     * @param txid   the writing transaction id
     * @param op     INSERT, UPDATE or DELETE
     * @param before the before-image payload, or null
     * @param after  the after-image payload, or null
     */
    void appendWalDml(long txid, WALOpcode op, byte[] before, byte[] after) {
        WALWriter writer = walWriter;
        if (writer == null || walConfig == null || !walConfig.isEnabled() || txid <= 0) {
            return;
        }
        try {
            writer.appendAsync(txid, op, before, after);
        } catch (RuntimeException e) {
            LOGGER.warn("WAL DML append failed (statement continues): " + e.getMessage());
        }
    }

    /**
     * Creates a new PageManager for the database.
     *
     * @return the created PageManager
     * @throws IOException if the PageManager cannot be created
     */
    public diesel.storage.page.PageManager createPageManager() throws IOException {
        closeKeyRotationManager();
        Path pageFile = Path.of(dataDir, "pages.db");
        diesel.storage.page.PageCipher cipher = initTdeEncryption(pageFile);
        initTablespaceRegistry(masterKeyBytes, previousMasterKeyBytes);
        this.pageManager = diesel.storage.page.PageManager.open(pageFile, 100, cipher, tablespaceRegistry);
        if (cipher != null && TdeConfig.isRotationEnabled()) {
            startKeyRotation(masterKeyProvider, cipher);
        }
        return pageManager;
    }

    private void closeKeyRotationManager() throws IOException {
        if (keyRotationManager != null) {
            keyRotationManager.close();
            keyRotationManager = null;
        }
    }

    private diesel.storage.page.PageCipher initTdeEncryption(Path pageFile) throws IOException {
        if (!TdeConfig.isEnabled()) {
            this.masterKeyProvider = null;
            this.masterKeyBytes = null;
            this.previousMasterKeyBytes = null;
            this.tdeMasterCipher = null;
            return null;
        }
        String passphrase = TdeConfig.getPassphrase();
        if ("file".equals(TdeConfig.getKeyProvider()) && passphrase == null) {
            throw new IOException("TDE is enabled but no passphrase is configured "
                    + "(set tde.passphrase or DIESEL_TDE_PASSPHRASE)");
        }
        RotatableMasterKeyProvider provider = MasterKeyProviderFactory.create(dataDir, passphrase);
        byte[] previous = provider.getPreviousMasterKey();
        byte[] current = provider.getMasterKey();
        RotatingTdeCipher rotating = new RotatingTdeCipher(new TdeCipher(current),
                previous == null ? null : new TdeCipher(previous));
        diesel.storage.page.PageCipher cipher = new diesel.storage.page.PageCipher(pageFile, rotating);
        this.masterKeyProvider = provider;
        this.masterKeyBytes = current;
        this.previousMasterKeyBytes = previous;
        this.tdeMasterCipher = rotating;
        LOGGER.info("TDE at-rest encryption enabled (provider={}): {}",
                TdeConfig.getKeyProvider(), cipher.getMetadataPath());
        return cipher;
    }

    private void initTablespaceRegistry(byte[] current, byte[] previous) throws IOException {
        if (tablespaceRegistry == null) {
            Path defaultPath = Path.of(ConfigLoader.getTablespaceDefaultPath(dataDir + "/tablespaces/default"));
            tablespaceRegistry = new diesel.storage.tablespace.TablespaceRegistry(defaultPath,
                    diesel.storage.tablespace.TablespaceRegistry.defaultMaxFileSizeBytes(), current, previous);
        } else {
            tablespaceRegistry.updateMasterKeys(current, previous);
        }
    }

    private void startKeyRotation(MasterKeyProvider provider, diesel.storage.page.PageCipher cipher) {
        RotatableMasterKeyProvider rotatable = (RotatableMasterKeyProvider) provider;
        keyRotationManager = KeyRotationManager.create(rotatable, pageManager, cipher);
        keyRotationManager.setAfterKeyChange(() -> refreshTablespaceKeys(rotatable));
        keyRotationManager.start();
    }

    private void refreshTablespaceKeys(RotatableMasterKeyProvider provider) {
        if (tablespaceRegistry == null) {
            return;
        }
        try {
            tablespaceRegistry.updateMasterKeys(provider.getMasterKey(), provider.getPreviousMasterKey());
        } catch (IOException e) {
            LOGGER.warn("Failed to refresh tablespace keys after rotation: " + e.getMessage(), e);
        }
    }

    /**
     * Sets the page manager for the catalog and loads the catalog from disk.
     * This should be called during database initialization.
     *
     * @param pageManager the page manager to use for catalog storage
     */
    public void setCatalogPageManager(diesel.storage.page.PageManager pageManager) {
        // Reinitialize catalog with page manager
        this.catalog = new CatalogTable(pageManager);
        this.catalog.loadCatalog();
    }

    /**
     * Changes the directory used for the CSV and serialized table files,
     * creating it when it does not exist yet. If the page manager exists
     * and the data directory changes, rebinds the catalog to the new location.
     *
     * @param dataDir new data directory, or null/empty to keep the current one
     */
    public void setDataDir(String dataDir) {
        String oldDataDir = this.dataDir;
        if (dataDir != null && !dataDir.isBlank()) {
            this.dataDir = dataDir;
        }
        File dir = new File(this.dataDir);
        if (!dir.exists()) {
            dir.mkdirs();
        }
        
        // If page manager exists and data directory changed, rebind catalog
        if (pageManager != null && !oldDataDir.equals(this.dataDir)) {
            try {
                // Stop existing subsystems that might be using the old page manager
                stopPageFlusher();
                stopPageScrubber();
                
                // Create new page manager in new location
                diesel.storage.page.PageManager newPageManager = createPageManager();
                
                // Rebind catalog to new page manager
                try {
                    setCatalogPageManager(newPageManager);
                } catch (Exception e) {
                    LOGGER.warn("Failed to load catalog from new pages, keeping current catalog: " + e.getMessage(), e);
                    // Keep current catalog
                }
                
                // Note: RecoveryManager gets page manager from database when needed
                
                LOGGER.info("Rebound catalog to new data directory: {}", this.dataDir);
            } catch (IOException e) {
                LOGGER.warn("Failed to rebind catalog to new data directory: " + e.getMessage(), e);
            }
        }
    }

    /**
     * Creates a table with the given schema and registers it in the shared
     * table map. When a primary key column is specified, a unique clustered
     * index is built over it automatically.
     *
     * @param tableName        the table name, must be unique
     * @param columns          the ordered list of column names
     * @param columnTypes      the column name to type mapping
     * @param primaryKeyColumn the primary key column, or null for none
     * @throws IllegalArgumentException if the table already exists or the
     *                                  primary key column is not part of the schema
     */
    public void createTable(String tableName, List<String> columns, Map<String, Class<?>> columnTypes, String primaryKeyColumn) {
        createTable(tableName, columns, columnTypes, primaryKeyColumn, java.util.Collections.emptyMap());
    }

    /**
     * Creates a table with per-column collations (prompt4 #49).
     *
     * @param tableName        the table name, must be unique
     * @param columns          the ordered list of column names
     * @param columnTypes      the column name to type mapping
     * @param primaryKeyColumn the primary key column, or null for none
     * @param columnCollations  the column name to collation mapping (only
     *                         CASE_INSENSITIVE is supported today)
     * @throws IllegalArgumentException if the table already exists or the
     *                                  primary key column is not part of the schema
     */
    public void createTable(String tableName, List<String> columns, Map<String, Class<?>> columnTypes,
                            String primaryKeyColumn, Map<String, String> columnCollations) {
        if (tables.containsKey(tableName)) {
            throw new IllegalArgumentException(ErrorMessages.TABLE_PREFIX + tableName + ALREADY_EXISTS_SUFFIX);
        }
        
        // Create table
        Table newTable = new Table(this, tableName, columns, columnTypes, primaryKeyColumn, new HashMap<String, Sequence>());
        // Prompt 4 #49: collations are installed after construction (the Table
        // ctor has no collation parameter - many call sites use the 6-arg form).
        newTable.setColumnCollations(columnCollations);
        tables.put(tableName, newTable);
        invalidateCaches();
        for (Transaction transaction : activeTransactions.values()) {
            if (transaction.isActive()) {
                transaction.updateTable(tableName, newTable);
            }
        }
        
        // Update catalog
        try {
            List<CatalogSchema.ColumnSchema> columnSchemas = new ArrayList<>();
            for (String column : columns) {
                Class<?> type = columnTypes.get(column);
                columnSchemas.add(new CatalogSchema.ColumnSchema(
                    column, 
                    type.getSimpleName(), 
                    true, // nullable by default
                    column.equals(primaryKeyColumn) // unique if primary key
                ));
            }
            
            List<String> sequences = new ArrayList<>();
            for (Map.Entry<String, Sequence> entry : newTable.getSequences().entrySet()) {
                sequences.add(entry.getKey());
            }
            
            List<CatalogSchema.IndexSchema> indexSchemas = new ArrayList<>();
            // TODO: Add index information when we have index metadata
            
            catalog.createTableSchema(
                tableName, 
                columnSchemas, 
                primaryKeyColumn, 
                newTable.getStorageType(), 
                sequences, 
                indexSchemas
);
        } catch (IllegalStateException e) {
            LOGGER.warn("Failed to update catalog for table " + tableName, e);
}
          
        LOGGER.info("Created table {} with primary key {}", tableName, primaryKeyColumn);
    }

    /**
     * Creates a partitioned table with per-column collations (prompt4 #49).
     *
     * @param tableName        the table name, must be unique
     * @param columns          the ordered list of column names
     * @param columnTypes      the column name to type mapping
     * @param primaryKeyColumn the primary key column, or null for none
     * @param columnCollations  the column name to collation mapping (only
     *                         CASE_INSENSITIVE is supported today)
     * @param partitionInfo    the partitioning information, or null for non-partitioned tables
     * @throws IllegalArgumentException if the table already exists or the
     *                                  primary key column is not part of the schema
     */
    public void createTable(String tableName, List<String> columns, Map<String, Class<?>> columnTypes,
                            String primaryKeyColumn, Map<String, String> columnCollations,
                            PartitionInfo partitionInfo) {
        createTable(tableName, columns, columnTypes, primaryKeyColumn, columnCollations,
                partitionInfo, Collections.emptyList());
    }

    public void createTable(String tableName, List<String> columns, Map<String, Class<?>> columnTypes,
                            String primaryKeyColumn, Map<String, String> columnCollations,
                            PartitionInfo partitionInfo, List<ForeignKeyConstraint> foreignKeys) {
        createTable(tableName, columns, columnTypes, primaryKeyColumn, columnCollations,
                partitionInfo, foreignKeys, Collections.emptyList());
    }

    public void createTable(String tableName, List<String> columns, Map<String, Class<?>> columnTypes,
                            String primaryKeyColumn, Map<String, String> columnCollations,
                            PartitionInfo partitionInfo, List<ForeignKeyConstraint> foreignKeys,
                            List<CheckConstraint> checkConstraints) {
        createTable(tableName, columns, columnTypes, primaryKeyColumn, columnCollations,
                partitionInfo, foreignKeys, checkConstraints, Set.of(), Map.of());
    }

    public void createTable(String tableName, List<String> columns, Map<String, Class<?>> columnTypes,
                            String primaryKeyColumn, Map<String, String> columnCollations,
                            PartitionInfo partitionInfo, List<ForeignKeyConstraint> foreignKeys,
                            List<CheckConstraint> checkConstraints, Set<String> notNullColumns,
                            Map<String, String> defaultExpressions) {
        createTable(tableName, columns, columnTypes, primaryKeyColumn, columnCollations,
                partitionInfo, foreignKeys, checkConstraints, notNullColumns, defaultExpressions,
                Map.of(), Map.of());
    }

    public void createTable(String tableName, List<String> columns, Map<String, Class<?>> columnTypes,
                            String primaryKeyColumn, Map<String, String> columnCollations,
                            PartitionInfo partitionInfo, List<ForeignKeyConstraint> foreignKeys,
                            List<CheckConstraint> checkConstraints, Set<String> notNullColumns,
                            Map<String, String> defaultExpressions,
                             Map<String, String> notNullConstraintNames,
                             Map<String, String> defaultConstraintNames) {
        createTable(tableName, columns, columnTypes, primaryKeyColumn, columnCollations,
                partitionInfo, foreignKeys, checkConstraints, notNullColumns, defaultExpressions,
                notNullConstraintNames, defaultConstraintNames, null);
    }

    public void createTable(String tableName, List<String> columns, Map<String, Class<?>> columnTypes,
                            String primaryKeyColumn, Map<String, String> columnCollations,
                            PartitionInfo partitionInfo, List<ForeignKeyConstraint> foreignKeys,
                            List<CheckConstraint> checkConstraints, Set<String> notNullColumns,
                            Map<String, String> defaultExpressions,
                            Map<String, String> notNullConstraintNames,
                            Map<String, String> defaultConstraintNames, String tablespaceName) {
        if (tables.containsKey(tableName)) {
            throw new IllegalArgumentException(ErrorMessages.TABLE_PREFIX + tableName + ALREADY_EXISTS_SUFFIX);
        }

        if (tablespaceName != null && tablespaceRegistry != null) {
            tablespaceRegistry.getTablespace(tablespaceName);
        }

        Table newTable = new Table(this, tableName, columns, columnTypes, primaryKeyColumn, new HashMap<String, Sequence>());
        if (tablespaceName != null && tablespaceRegistry != null) {
            newTable.setTablespaceName(tablespaceName);
        }
        // Prompt 4 #49: collations are installed after construction (the Table
        // ctor has no collation parameter - many call sites use the 6-arg form).
        newTable.setColumnCollations(columnCollations);
        newTable.setNotNullColumns(notNullColumns);
        newTable.setColumnDefaults(defaultExpressions);
        newTable.setNotNullConstraintNames(notNullConstraintNames);
        newTable.setDefaultConstraintNames(defaultConstraintNames);
        installForeignKeys(newTable, foreignKeys, false);
        installCheckConstraints(newTable, checkConstraints);
        tables.put(tableName, newTable);
        invalidateCaches();
        updateActiveTransactions(tableName, newTable);

        // Setup partitioning if specified
        if (partitionInfo != null) {
            setupPartitioning(newTable, partitionInfo);
        }

        // Update catalog
        try {
            createTableCatalogEntry(tableName, primaryKeyColumn, newTable);
        } catch (IllegalStateException e) {
            LOGGER.warn("Failed to update catalog for table " + tableName, e);
        }

        if (partitionInfo != null) {
            LOGGER.info("Created partitioned table {} with primary key {} partitioned by {} on column {}",
                    tableName, primaryKeyColumn, partitionInfo.type, partitionInfo.column);
        } else {
            LOGGER.info("Created table {} with primary key {}", tableName, primaryKeyColumn);
        }
    }

    private void updateActiveTransactions(String tableName, Table newTable) {
        for (Transaction transaction : activeTransactions.values()) {
            if (transaction.isActive()) {
                transaction.updateTable(tableName, newTable);
            }
        }
    }

    private void createTableCatalogEntry(String tableName, String primaryKeyColumn, Table newTable) {
        List<CatalogSchema.ColumnSchema> columnSchemas = buildCatalogColumns(newTable);
        List<String> sequences = new ArrayList<>();
        for (Map.Entry<String, Sequence> entry : newTable.getSequences().entrySet()) {
            sequences.add(entry.getKey());
        }
        List<CatalogSchema.IndexSchema> indexSchemas = new ArrayList<>();
        // TODO: Add index information when we have index metadata
        catalog.createTableSchema(
                tableName,
                columnSchemas,
                primaryKeyColumn,
                newTable.getStorageType(),
                sequences,
                indexSchemas
        );
        CatalogSchema createdSchema = catalog.getTableSchema(tableName);
        if (createdSchema != null) {
            boolean dirty = false;
            if (!newTable.getForeignKeys().isEmpty()) {
                createdSchema.setForeignKeys(newTable.getForeignKeys());
                dirty = true;
            }
            if (!newTable.getCheckConstraints().isEmpty()) {
                createdSchema.setCheckConstraints(newTable.getCheckConstraints());
                dirty = true;
            }
            if (dirty) {
                catalog.updateTableSchema(createdSchema);
            }
        }
    }
    
    private static boolean containsIgnoreCase(Set<String> values, String value) {
        for (String candidate : values) {
            if (candidate.equalsIgnoreCase(value)) {
                return true;
            }
        }
        return false;
    }

    private static String findIgnoreCase(Map<String, String> values, String key) {
        for (Map.Entry<String, String> entry : values.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(key)) {
                return entry.getValue();
            }
        }
        return null;
    }

    private void installForeignKeys(Table child, List<ForeignKeyConstraint> constraints,
                                    boolean validateExisting) {
        if (constraints == null || constraints.isEmpty()) {
            return;
        }
        Set<String> names = new HashSet<>();
        for (ForeignKeyConstraint constraint : constraints) {
            validateForeignKey(child, constraint, names);
        }
        if (validateExisting) {
            ConstraintValidator validator = ConstraintValidator.forTable(child);
            for (ForeignKeyConstraint constraint : constraints) {
                validator.validateExistingRows(child, constraint, null, null);
            }
        }
        for (ForeignKeyConstraint constraint : constraints) {
            child.addForeignKey(constraint);
            if (constraint.isValidated() && !child.hasIndexOn(constraint.getChildColumn())) {
                child.createHashIndex(constraint.getChildColumn());
            }
        }
    }

    private void validateForeignKey(Table child, ForeignKeyConstraint constraint, Set<String> names) {
        Table parent = constraint.getParentTable().equalsIgnoreCase(child.getName())
                ? child : findTable(constraint.getParentTable());
        if (parent == null) {
            throw new IllegalArgumentException("Foreign key parent table does not exist: "
                    + constraint.getParentTable());
        }
        if (!child.getColumnTypes().containsKey(constraint.getChildColumn())) {
            throw new IllegalArgumentException("Foreign key column does not exist in "
                    + child.getName() + ": " + constraint.getChildColumn());
        }
        if (!parent.getColumnTypes().containsKey(constraint.getParentColumn())) {
            throw new IllegalArgumentException("Foreign key references unknown column in "
                    + parent.getName() + ": " + constraint.getParentColumn());
        }
        if (!parent.isUniqueIndexOn(constraint.getParentColumn())) {
            throw new IllegalArgumentException("Foreign key must reference a primary key or unique column: "
                    + constraint.getParentTable() + "(" + constraint.getParentColumn() + ")");
        }
        Class<?> childType = child.getColumnTypes().get(constraint.getChildColumn());
        Class<?> parentType = parent.getColumnTypes().get(constraint.getParentColumn());
        if (!foreignKeyTypesCompatible(childType, parentType)) {
            throw new IllegalArgumentException("Foreign key type mismatch: " + child.getName() + "."
                    + constraint.getChildColumn() + " (" + childType.getSimpleName() + ") vs "
                    + parent.getName() + "." + constraint.getParentColumn()
                    + " (" + parentType.getSimpleName() + ")");
        }
        if (constraint.getName() != null && !names.add(constraint.getName())) {
            throw new IllegalArgumentException("Duplicate foreign key constraint name: " + constraint.getName());
        }
    }

    private void installCheckConstraints(Table table, List<CheckConstraint> constraints) {
        if (constraints == null || constraints.isEmpty()) {
            return;
        }
        for (CheckConstraint constraint : constraints) {
            if (constraint == null) {
                continue;
            }
            QueryParser.parseCheckConditions(constraint.getExpression(), table);
            ConstraintRegistry.requireUniqueName(table, constraint.getName());
            CheckConstraintEvaluator.validateExistingRows(table, constraint);
            table.addCheckConstraint(constraint);
        }
    }

    public void addCheckConstraint(Table table, CheckConstraint constraint) {
        table.getTableLock().writeLock().lock();
        try {
            installCheckConstraints(table, List.of(constraint));
            publishAlterCatalog(table.getName(), table);
        } finally {
            table.getTableLock().writeLock().unlock();
        }
    }

    private static boolean foreignKeyTypesCompatible(Class<?> childType, Class<?> parentType) {
        if (childType == null || parentType == null) {
            return false;
        }
        if (childType.equals(parentType)) {
            return true;
        }
        boolean childNumber = Number.class.isAssignableFrom(childType);
        boolean parentNumber = Number.class.isAssignableFrom(parentType);
        return childNumber && parentNumber;
    }

    public void addForeignKey(Table child, ForeignKeyConstraint constraint, boolean validateExisting) {
        if (child == null || constraint == null) {
            throw new IllegalArgumentException("Foreign key and child table are required");
        }
        if (!constraint.getChildTable().equalsIgnoreCase(child.getName())) {
            throw new IllegalArgumentException("Foreign key belongs to table " + constraint.getChildTable()
                    + ", not " + child.getName());
        }
        child.getTableLock().writeLock().lock();
        try {
            installForeignKeys(child, List.of(constraint), validateExisting);
            publishAlterCatalog(child.getName(), child);
        } finally {
            child.getTableLock().writeLock().unlock();
        }
    }

    public static java.util.function.Function<String, Table> currentTableResolver(Table table) {
        MvccReadContext.Context context = MvccReadContext.get();
        Transaction transaction = context == null ? null : context.getTransaction();
        Database database = table == null ? null : table.getDatabase();
        return name -> {
            if (transaction != null && transaction.isActive()
                    && transaction.getModifiedTables().containsKey(name)) {
                return transaction.getModifiedTables().get(name);
            }
            return database == null ? null : database.findTable(name);
        };
    }

    public List<ForeignKeyConstraint> getForeignKeysReferencing(String parentTable) {
        List<ForeignKeyConstraint> references = new ArrayList<>();
        for (Table table : tables.values()) {
            for (ForeignKeyConstraint constraint : table.getForeignKeys()) {
                if (constraint.getParentTable().equalsIgnoreCase(parentTable)) {
                    references.add(constraint);
                }
            }
        }
        return references;
    }

    private void setupPartitioning(Table table, PartitionInfo partitionInfo) {
        // Initialize partition manager for this table
        LOGGER.info("Setting up partitioning for table {} on column {} with type {}", 
                table.getName(), partitionInfo.column, partitionInfo.type);
        
        // Convert PartitionInfo to PartitionManager.PartitionType
        PartitionManager.PartitionType pmType = PartitionManager.PartitionType.valueOf(partitionInfo.type.name());
        
        // Create partition manager
        PartitionManager partitionManager = new PartitionManager(this, table.getName(), pmType, partitionInfo.column, new ArrayList<>(), null);
        
        // Create actual partitions based on definitions if available
        if (partitionInfo.partitionDefinitions != null && !partitionInfo.partitionDefinitions.isEmpty()) {
            createPartitionsFromDefinitions(table, partitionManager, partitionInfo);
        } else {
            // Create default partition if no definitions provided
            createDefaultPartition(table, partitionManager, partitionInfo);
        }
        
        // Store partition manager in the table
        table.setPartitionManager(partitionManager);
        
        // Mark table as partitioned
        table.setPartitioned(true);
        table.setPartitionType(partitionInfo.type.name());
        table.setPartitionColumn(partitionInfo.column);
        
        LOGGER.info("Created partitioned table {} with primary key {} partitioned by {} on column {}", 
                table.getName(), table.getPrimaryKeyColumn(), partitionInfo.type, partitionInfo.column);
    }
    
    private void createPartitionsFromDefinitions(Table table, PartitionManager partitionManager, PartitionInfo partitionInfo) {
        Class<?> columnType = table.getColumnTypes().get(partitionInfo.column);
        Comparable<Object> comparator = createComparator(partitionInfo.column, table.getColumnTypes());

        Object previousMaxValue = null;
        for (Map<String, Object> partitionDef : partitionInfo.partitionDefinitions) {
            previousMaxValue = createPartitionFromDefinition(table, partitionManager, partitionInfo,
                    partitionDef, previousMaxValue, columnType, comparator);
        }
    }

    private Object createPartitionFromDefinition(Table table, PartitionManager partitionManager,
                                                 PartitionInfo partitionInfo, Map<String, Object> partitionDef,
                                                 Object previousMaxValue, Class<?> columnType,
                                                 Comparable<Object> comparator) {
        String partitionName = (String) partitionDef.get("name");
        String type = (String) partitionDef.get("type");
        if (partitionInfo.type == PartitionInfo.PartitionType.RANGE) {
            return createRangePartition(table, partitionManager, partitionName, type,
                    partitionDef, previousMaxValue, columnType, comparator);
        }
        if (partitionInfo.type == PartitionInfo.PartitionType.LIST) {
            createListPartition(table, partitionManager, partitionName, partitionDef);
        } else if (partitionInfo.type == PartitionInfo.PartitionType.HASH) {
            createHashPartitions(table, partitionManager, partitionDef);
        }
        return previousMaxValue;
    }

    private Object createRangePartition(Table table, PartitionManager partitionManager, String partitionName,
                                        String type, Map<String, Object> partitionDef, Object previousMaxValue,
                                        Class<?> columnType, Comparable<Object> comparator) {
        if ("LESS_THAN".equals(type)) {
            Object value = parsePartitionValue((String) partitionDef.get("value"), columnType);
            RangePartition partition = new RangePartition(
                partitionName,
                table,
                previousMaxValue, // lower bound is previous partition's max
                value, // upper bound
                comparator
            );
            partitionManager.addPartition(partition);
            LOGGER.info("Created range partition {} with min={}, max={}", partitionName, previousMaxValue, value);
            return value; // update for next partition
        }
        if ("LESS_THAN_MAXVALUE".equals(type)) {
            // This is the last partition, no upper bound
            RangePartition partition = new RangePartition(
                partitionName,
                table,
                previousMaxValue, // lower bound is previous partition's max
                null, // no upper bound (MAXVALUE)
                comparator
            );
            partitionManager.addPartition(partition);
            partitionManager.setDefaultPartition(partition);
            LOGGER.info("Created MAXVALUE partition {} with min={}", partitionName, previousMaxValue);
        }
        return previousMaxValue;
    }

    private void createListPartition(Table table, PartitionManager partitionManager,
                                     String partitionName, Map<String, Object> partitionDef) {
        List<Object> values = (List<Object>) partitionDef.get("values");
        ListPartition partition = new ListPartition(
            partitionName,
            table,
            values
        );
        partitionManager.addPartition(partition);
        if (values.contains(null)) {
            partitionManager.setDefaultPartition(partition);
        }
    }

    private void createHashPartitions(Table table, PartitionManager partitionManager,
                                      Map<String, Object> partitionDef) {
        // For HASH partitioning, the definition should specify total partitions
        Integer totalPartitions = (Integer) partitionDef.get("total_partitions");
        if (totalPartitions == null) {
            return;
        }
        for (int i = 0; i < totalPartitions; i++) {
            HashPartition partition = new HashPartition(
                table.getName() + "_partition_" + i,
                table,
                i,
                totalPartitions
            );
            partitionManager.addPartition(partition);
        }
    }
    
    private void createDefaultPartition(Table table, PartitionManager partitionManager, PartitionInfo partitionInfo) {
        if (partitionInfo.type == PartitionInfo.PartitionType.RANGE) {
            // Create a default partition for all values
            RangePartition defaultPartition = new RangePartition(
                table.getName() + "_default", 
                table,
                null, // no lower bound
                null, // no upper bound
                createComparator(partitionInfo.column, table.getColumnTypes())
            );
            partitionManager.addPartition(defaultPartition);
            partitionManager.setDefaultPartition(defaultPartition);
        }
        // For LIST partitioning, create default partition
        else if (partitionInfo.type == PartitionInfo.PartitionType.LIST) {
            // Create a default partition for null values
            ListPartition defaultPartition = new ListPartition(
                table.getName() + "_default", 
                table,
                Collections.singletonList(null)
            );
            partitionManager.addPartition(defaultPartition);
            partitionManager.setDefaultPartition(defaultPartition);
        }
        // For HASH partitioning, create partitions based on hash function
        else if (partitionInfo.type == PartitionInfo.PartitionType.HASH) {
            // Create 4 hash partitions by default
            for (int i = 0; i < 4; i++) {
                HashPartition partition = new HashPartition(
                    table.getName() + "_partition_" + i, 
                    table,
                    i,
                    4
                );
                partitionManager.addPartition(partition);
            }
        }
    }
    
    private Object parsePartitionValue(String value, Class<?> expectedType) {
        if (value == null) {
            return null;
        }
        
        if (expectedType == String.class) {
            return value;
        } else if (expectedType == Integer.class || expectedType == int.class) {
            return Integer.parseInt(value);
        } else if (expectedType == Long.class || expectedType == long.class) {
            return Long.parseLong(value);
        } else if (expectedType == Double.class || expectedType == double.class) {
            return Double.parseDouble(value);
        } else if (expectedType == java.math.BigDecimal.class) {
            return new java.math.BigDecimal(value);
        } else if (expectedType == java.time.LocalDate.class) {
            return java.time.LocalDate.parse(value);
        } else if (expectedType == java.sql.Date.class) {
            return java.sql.Date.valueOf(value);
        } else if (expectedType == java.time.LocalDateTime.class) {
            return java.time.LocalDateTime.parse(value);
        } else {
            // Default to string
            return value;
        }
    }

    /**
     * Applies a schema change to a table (internal API for ALTER TABLE ADD COLUMN).
     * 
     * @param tableName Name of the table to modify
     * @param columns Updated column list (must be current + exactly one new column)
     * @param types Updated column type mapping (must be current + exactly one new type)
     * @param description Description of the change
     * @throws diesel.TableNotFoundException if the table doesn't exist
     * @throws IllegalArgumentException if validation fails
     */
    public void applySchemaChange(String tableName, List<String> columns, Map<String, Class<?>> types, String description) {
        // getTable throws TableNotFoundException for unknown tables (engine-wide convention)
        Table table = getTable(tableName);
        
        // Apply schema change under write lock
        table.getTableLock().writeLock().lock();
        try {
            table.applySchemaChange(columns, types, description);
            
            // Update catalog
            List<CatalogSchema.ColumnSchema> columnSchemas = new ArrayList<>();
            for (Map.Entry<String, Class<?>> entry : types.entrySet()) {
                columnSchemas.add(new CatalogSchema.ColumnSchema(
                    entry.getKey(),
                    entry.getValue().getSimpleName(),
                    true, // nullable by default for ADD COLUMN
                    entry.getKey().equals(table.getPrimaryKeyColumn()) // unique if primary key
                ));
            }
            
            CatalogSchema catalogSchema = new CatalogSchema(
                tableName,
                columnSchemas,
                table.getPrimaryKeyColumn(),
                table.getStorageType(),
                new ArrayList<>(table.getSequences().keySet()),
                new ArrayList<>() // indices not supported in step 1
            );
            catalogSchema.setSchemaVersion(table.getSchemaVersions().currentVersion());
            preserveMaterializedViewMetadata(tableName, catalogSchema);
            // Update catalog with the new schema version (full CatalogSchema overload
            // so the version is preserved — the field-by-field overload resets it)
            getCatalog().updateTableSchema(catalogSchema);
            
            // Invalidate query cache (DDL contract)
            invalidateCaches();
        } finally {
            table.getTableLock().writeLock().unlock();
        }
    }

    /**
     * Parses and executes a query. {@code transactionId} is the caller's active
     * transaction session, or null when the caller is not in a transaction.
     *
     * <p>The result depends on the query type: SELECT yields a
     * {@code List<Map<String, Object>>} of rows, INSERT/UPDATE/DELETE yield
     * null, and transaction/DDL statements yield a String status message.
     * Errors are wrapped in a {@link RuntimeException} whose message is
     * prefixed with {@code Query execution failed: }.
     *
     * @param query         the SQL query to execute
     * @param transactionId the caller's transaction id, or null when not in a
     *                      transaction
     * @return the query result (row list, null, or a status String)
     * @throws RuntimeException when the query cannot be parsed or executed
     */
    public Object executeQuery(String query, UUID transactionId) {
        // Prompt 22 (java:S2259): a null query would NPE below on
        // cleanQuery.trim() before the try-block that formats execution
        // errors; reject it up front with a clear IllegalArgumentException.
        if (query == null) {
            throw new IllegalArgumentException(ErrorMessages.QUERY_NULL);
        }
        SequenceManager previousEmbeddedManager = SequenceManager.CURRENT.get();
        SequenceManager.CURRENT.set(sequenceManager);
        try {
            return audited(AuditRecord.USER_EMBEDDED, AuditRecord.USER_EMBEDDED, query,
                    () -> executeQueryInternal(query, transactionId));
        } finally {
            if (previousEmbeddedManager == null) {
                SequenceManager.CURRENT.remove();
            } else {
                SequenceManager.CURRENT.set(previousEmbeddedManager);
            }
        }
    }

    /**
     * Executes a fully parsed SQL string (prompt4 #33): the audit-free core
     * shared by both public {@link #executeQuery} overloads so a session
     * query is recorded exactly once with its session identity.
     */
    Object executeQueryInternal(String query, UUID transactionId) {
        LOGGER.debug("Executing query: {}", query);
        clearShardRouting();
        // prompt4 #58: hot standby serves reads only — reject writes before
        // parsing so the gate costs one volatile read on the read path.
        if (hotStandbyMode) {
            diesel.replication.HotStandbyHandler.checkAllowed(query);
        }
        QueryExecution exec = new QueryExecution(query, transactionId);
        exec.rewriteQuery();
        exec.planShards();
        Object cached = exec.tryResultCache();
        if (exec.cacheHit) {
            return cached;
        }
        exec.parseAndCache();
        exec.preparePlanCache();
        return exec.dispatchAndRecord();
    }

    private void clearShardRouting() {
        SHARD_ROUTE.remove();
        SHARD_JOIN.remove();
        SHARD_INSERT.remove();
        ShardRouter.clearExplainRouting();
    }

    /** Per-query mutable state shared by the phases of {@link #executeQueryInternal}. */
    private final class QueryExecution {
        final String originalQuery;
        final UUID transactionId;
        Long maxRowsHint;
        String cleanQuery;
        ViewDmlRewriter.Rewrite viewDmlRewrite;
        RlsApplier.Rewrite rlsRewrite;
        DistributedInsertPlanner.InsertPlan shardInsert;
        DistributedJoinPlanner.JoinPlan shardJoin;
        DistributedQueryPlanner.Plan shardPlan;
        Route shardRoute;
        Transaction currentTransaction;
        QueryCache.NormalizedSql normalizedSelect;
        Query<?> parsedQuery;
        long parseNanos;
        CacheKey resultCacheKey;
        long resultCacheVersion;
        PlanCacheKey planCacheKey;
        PlanDecision cachedPlan;
        boolean feedbackContextSet;
        boolean cacheHit;
        long execStart;
        String metricType;
        CheckOptionValidator.Check previousCheck;
        RlsRowValidator.Check previousRlsCheck;

        QueryExecution(String query, UUID transactionId) {
            this.originalQuery = query;
            this.transactionId = transactionId;
        }

        void rewriteQuery() {
            maxRowsHint = parseMaxRowsHint(originalQuery);
            cleanQuery = stripMaxRowsHint(originalQuery);
            if (CboSettings.enabled() && ConfigLoader.getMaterializedViewQueryRewrite()
                    && !MV_QUERY_REWRITE_SUPPRESSED.get() && !hasRlsTarget(cleanQuery)) {
                QueryRewriter.Rewrite rewrite = new QueryRewriter(materializedViewManager,
                        Database.this::materializedViewColumns, Database.this::isMaterializedViewUsable)
                        .rewrite(cleanQuery);
                if (rewrite != null) {
                    cleanQuery = rewrite.sql();
                }
            }
            ViewExpander.Rewrite viewRewrite = new ViewExpander(viewRegistry).expand(cleanQuery);
            if (viewRewrite != null) {
                cleanQuery = viewRewrite.sql();
            }
            viewDmlRewrite = new ViewDmlRewriter(viewRegistry).rewrite(cleanQuery);
            if (viewDmlRewrite != null) {
                cleanQuery = viewDmlRewrite.sql();
            }
            rewriteRls();
        }

        // Prompt4 #119: inject enabled policies before the query-cache key and
        // parse, so cached plans can never bypass row-level security.
        private void rewriteRls() {
            if (policyRegistry.isEmpty()
                    || BypassRlsChecker.bypass(getUserStore(), CurrentUserContext.currentLogin(),
                            CurrentUserContext.activeRole())) {
                return;
            }
            rlsRewrite = new RlsApplier(policyRegistry).rewrite(cleanQuery,
                    CurrentUserContext.currentUser(), CurrentUserContext.currentTenant());
            if (rlsRewrite != null) {
                cleanQuery = rlsRewrite.sql();
            }
        }

        void planShards() {
            shardInsert = DistributedInsertPlanner.plan(cleanQuery, shardMap);
            shardJoin = shardInsert == null
                    ? DistributedJoinPlanner.plan(cleanQuery, shardMap) : null;
            shardPlan = (shardJoin == null && shardInsert == null)
                    ? DistributedQueryPlanner.plan(cleanQuery, shardMap) : null;
            shardRoute = shardPlan == null ? null : shardPlan.route();
            applyShardRewrite();
        }

        private void applyShardRewrite() {
            if (shardJoin != null) {
                if (shardJoin.isExplain()) {
                    ShardRouter.setExplainRouting(shardJoin.explainText());
                } else {
                    cleanQuery = shardJoin.executeSql();
                }
            } else if (shardPlan != null) {
                if (shardPlan.isExplain()) {
                    ShardRouter.setExplainRouting(shardPlan.explainText());
                } else {
                    cleanQuery = shardPlan.executeSql();
                }
            }
        }

        // Prompt 16: plain SELECTs are served from the query-plan cache when
        // the normalized (literal-free) structure and the actual literal
        // values match an entry from the current schema epoch; the MAX_ROWS
        // hint is excluded because it mutates the parsed AST per execution.
        Object tryResultCache() {
            currentTransaction = transactionId != null ? activeTransactions.get(transactionId) : null;
            boolean inActiveTransaction = currentTransaction != null && currentTransaction.isActive();
            if (!isNormalizationEligible()) {
                return null;
            }
            String trimmed = cleanQuery.trim();
            // Prompt 38 (java:S2259): toUpperCasePreservingQuotedIdentifiers can
            // return null; wrap in Optional to avoid NPE.
            if (!Optional.ofNullable(QueryParser.toUpperCasePreservingQuotedIdentifiers(trimmed))
                    .orElse("").startsWith(SqlKeywords.SELECT)) {
                return null;
            }
            try {
                normalizedSelect = QueryCache.normalize(trimmed);
                // Prompt 4 #49 (R3-013c): the compat flag changes literal
                // values inside the AST, so entries parsed under one flag
                // must not be served to the other; prefix the key.
                if (ConfigLoader.getCompatUppercaseStringLiterals()) {
                    normalizedSelect = new QueryCache.NormalizedSql(
                            "COMPAT_UC " + normalizedSelect.key, normalizedSelect.literals);
                }
                Object cached = serveResultCache(inActiveTransaction);
                if (cacheHit) {
                    return cached;
                }
                parsedQuery = queryCache.get(normalizedSelect, queryCache.currentEpoch());
            } catch (IllegalArgumentException e) {
                normalizedSelect = null;
            }
            return null;
        }

        private boolean isNormalizationEligible() {
            return maxRowsHint == null && shardRoute == null && (shardJoin == null || shardJoin.isExplain());
        }

        // Prompt4 #154: serve repeated SELECTs from the result cache before
        // parsing/executing. Active transactions keep their own snapshot and
        // never read or populate the shared cache.
        private Object serveResultCache(boolean inActiveTransaction) {
            // Eligibility is checked on the normalized (literal-free) key so
            // volatile tokens inside string literals do not exclude a query.
            boolean resultCacheEligible = !inActiveTransaction && queryResultCache.isEnabled()
                    && CteRegistry.current() == null
                    && CacheInvalidator.isCacheable(normalizedSelect.key);
            if (!resultCacheEligible) {
                return null;
            }
            resultCacheKey = new CacheKey(normalizedSelect.key, normalizedSelect.literals);
            resultCacheVersion = queryResultCache.getVersion();
            Optional<List<Map<String, Object>>> cached = queryResultCache.lookup(resultCacheKey);
            if (cached.isEmpty()) {
                return null;
            }
            List<Map<String, Object>> cachedRows = cached.get();
            cacheHit = true;
            recordQueryMetrics(QUERY_TYPE_SELECT, true, 0L);
            QueryProfiler.getInstance().record(cleanQuery, 0L, 0L, 0L, 0L, 0, 0);
            return MaskingApplier.apply(cleanQuery, cachedRows, maskingPolicyRegistry,
                    CurrentUserContext.currentUser());
        }

        void parseAndCache() {
            if (parsedQuery != null) {
                return;
            }
            long parseStart = System.nanoTime();
            // Prompt4 #44: a parse failure (e.g. unknown table) happens before
            // the dispatch try-block below, so record it as a query error here
            // instead of losing it; the type is classified from the SQL text
            // because no AST exists yet.
            try {
                parsedQuery = parse(cleanQuery);
            } catch (RuntimeException e) {
                recordQueryMetrics(queryTypeOfText(cleanQuery), false, System.nanoTime() - parseStart);
                throw e;
            }
            parseNanos = System.nanoTime() - parseStart;
            // Derived tables materialize their inner SELECT at parse time, so
            // their plans are never reused (a later hit would scan stale rows).
            if (normalizedSelect != null && parsedQuery instanceof SelectQuery sq
                    && sq.getDerivedMainTable() == null) {
                queryCache.put(normalizedSelect, parsedQuery, parseNanos, queryCache.currentEpoch());
            }
        }

        void preparePlanCache() {
            if (CboSettings.enabled() && normalizedSelect != null) {
                planCacheKey = PlanCacheKey.of(normalizedSelect.key, normalizedSelect.literals,
                        StatisticsCollector.currentVersion());
                cachedPlan = planCache.get(planCacheKey);
            }
            bindPlanCacheToSelect();
            if (normalizedSelect != null && parsedQuery instanceof SelectQuery && planFeedbackStore.enabled()) {
                PlanFeedbackStore.setCurrentQuery(Database.this, normalizedSelect.key);
                feedbackContextSet = true;
            }
            applyMaxRowsHint(parsedQuery, maxRowsHint);
        }

        private void bindPlanCacheToSelect() {
            if (planCacheKey != null && parsedQuery instanceof SelectQuery select) {
                select.setPlanCacheKey(planCacheKey);
                select.setCachedPlan(cachedPlan);
            } else if (!CboSettings.enabled() && parsedQuery instanceof SelectQuery select) {
                select.setCachedPlan(null);
            }
        }

        // Prompt 18: the execution phase is timed around the dispatch and the
        // phase breakdown is reported to the QueryProfiler (parse time is known
        // above; plan/sort time come from the SelectQuery that just executed).
        Object dispatchAndRecord() {
            execStart = System.nanoTime();
            // Prompt4 #44: standard metrics — query counter by type/status plus a
            // latency histogram. The duration mirrors QueryProfiler semantics
            // (dispatch wall time; parsing is timed separately above).
            metricType = queryTypeOf(parsedQuery);
            previousCheck = CheckOptionValidator.current();
            armCheckOptionValidator();
            previousRlsCheck = RlsRowValidator.current();
            armRlsRowValidator();
            setShardContext();
            try {
                Object result = dispatch(parsedQuery, cleanQuery, currentTransaction, transactionId);
                cacheExecutionResult(result);
                recordQueryProfiling(parsedQuery, cleanQuery, parseNanos, System.nanoTime() - execStart);
                recordQueryMetrics(metricType, true, System.nanoTime() - execStart);
                return MaskingApplier.apply(cleanQuery, result, maskingPolicyRegistry,
                        CurrentUserContext.currentUser());
            } catch (RuntimeException e) {
                recordQueryProfiling(parsedQuery, cleanQuery, parseNanos, System.nanoTime() - execStart);
                recordQueryMetrics(metricType, false, System.nanoTime() - execStart);
                throw e;
            } finally {
                cleanupQueryContext();
            }
        }

        private void armCheckOptionValidator() {
            CheckOptionValidator.arm(viewDmlRewrite != null && viewDmlRewrite.checkOption()
                    ? new CheckOptionValidator.Check(viewDmlRewrite.viewName(), viewDmlRewrite.baseTable(),
                            viewDmlRewrite.where())
                    : null);
        }

        private void armRlsRowValidator() {
            RlsRowValidator.arm(rlsRewrite != null
                    && rlsRewrite.command() == RowLevelSecurityPolicy.Command.INSERT
                    ? new RlsRowValidator.Check(rlsRewrite.tableName(), rlsRewrite.expressions(),
                            rlsRewrite.policyNames(), rlsRewrite.kinds())
                    : null);
        }

        private void setShardContext() {
            if (shardInsert != null) {
                SHARD_INSERT.set(shardInsert);
                cleanQuery = shardInsert.works().get(0).sql();
            } else if (shardJoin != null && !shardJoin.isExplain()) {
                SHARD_JOIN.set(shardJoin);
            } else if (shardPlan != null && !shardPlan.isExplain()) {
                SHARD_ROUTE.set(shardRoute);
                SHARD_PLAN.set(shardPlan);
            }
        }

        private void cacheExecutionResult(Object result) {
            if (cachedPlan == null && planCacheKey != null && parsedQuery instanceof SelectQuery select) {
                PlanDecision decision = select.getPlanDecision();
                if (decision != null) {
                    planCache.put(planCacheKey, decision, select.getLastPlanNanos());
                }
            }
            if (resultCacheKey != null && normalizedSelect != null
                    && parsedQuery instanceof SelectQuery selectForCache
                    && selectForCache.getDerivedMainTable() == null
                    && result instanceof List<?>) {
                queryResultCache.putIfVersion(resultCacheKey, cachedRowMaps(result),
                        CacheInvalidator.dependentTables(normalizedSelect.key), resultCacheVersion);
            }
        }

        private void cleanupQueryContext() {
            SHARD_ROUTE.remove();
            SHARD_PLAN.remove();
            SHARD_JOIN.remove();
            SHARD_INSERT.remove();
            ShardRouter.clearExplainRouting();
            CheckOptionValidator.arm(previousCheck);
            RlsRowValidator.arm(previousRlsCheck);
            if (feedbackContextSet) {
                PlanFeedbackStore.clearCurrentQuery();
            }
        }
    }

    /**
     * Executes a query with privilege checking (prompt4 #32). This overload
     * is used by the server when a session is available; embedded usage
     * (without session) bypasses all privilege checks.
     *
     * @param query         the SQL to execute
     * @param transactionId the caller's transaction id, or null
     * @param session       the authenticated session (for privilege checking), or null for embedded
     * @return the query result (row list, null, or a status String)
     * @throws RuntimeException when the query cannot be parsed or executed
     */
    public Object executeQuery(String query, UUID transactionId, Session session) {
        if (query == null) {
            throw new IllegalArgumentException(ErrorMessages.QUERY_NULL);
        }
        String user = session != null ? session.getUserName() : AuditRecord.USER_EMBEDDED;
        String ip = session != null ? session.getSourceIp() : AuditRecord.USER_EMBEDDED;
        CurrentUserContext.State previousState = CurrentUserContext.capture();
        SequenceManager previousManager = SequenceManager.CURRENT.get();
        SequenceManager.CURRENT.set(sequenceManager);
        String effectiveUser = session != null && session.getActiveRole() != null
                ? session.getActiveRole() : user;
        CurrentUserContext.set(session != null ? effectiveUser : null,
                session != null ? session.getActiveRole() : null,
                session != null ? session.getTenantId() : null,
                session);
        try {
            // The authorize() call sits inside the audited body (prompt4 #33) so
            // AccessDeniedException rejections are recorded as ERROR audit events
            // — denied attempts are the most security-relevant records.
            Object result = audited(user, ip, query, () -> {
                if (session != null) {
                    authorize(session, query);
                }
                return executeQueryInternal(query, transactionId);
            });

            clearMustChangePasswordIfNeeded(session, query);
            return result;
        } finally {
            CurrentUserContext.restore(previousState);
            restoreSequenceManager(previousManager);
        }
    }

    // A successful own-account password change clears the must-change flag
    // on the live session (prompt4 #32): the flag inside the password hash
    // was already rewritten by UserStore.updatePassword, but Session keeps
    // its own volatile copy that must follow suit.
    private void clearMustChangePasswordIfNeeded(Session session, String query) {
        if (session == null || !session.isMustChangePassword() || !AlterUserQuery.isAlterUser(query)) {
            return;
        }
        String target = AlterUserQuery.targetUserName(query);
        if (target != null && target.equalsIgnoreCase(session.getUserName())) {
            session.setMustChangePassword(false);
        }
    }

    private void restoreSequenceManager(SequenceManager previousManager) {
        if (previousManager == null) {
            SequenceManager.CURRENT.remove();
        } else {
            SequenceManager.CURRENT.set(previousManager);
        }
    }

    /**
     * Records one SQL operation in the audit log (prompt4 #33) around the
     * given body. When auditing is off (the default) the body runs with no
     * added work beyond a null check; nested re-entries on the same thread
     * (subquery evaluation, batch items) inherit the outer statement's single
     * audit record instead of producing their own.
     *
     * @param userName the acting user, or {@code "embedded"} without a session
     * @param sourceIp the client address, or {@code "embedded"}
     * @param query    the SQL being executed (already null-checked by callers)
     * @param body     the execution to audit
     * @return the body's result
     */
    private <T> T audited(String userName, String sourceIp, String query, Supplier<T> body) {
        AuditLogger audit = getAuditLogger();
        if (audit == null || AUDIT_INNER.get()) {
            return body.get();
        }
        AUDIT_INNER.set(Boolean.TRUE);
        long start = System.nanoTime();
        try {
            T result = body.get();
            audit.record(userName, sourceIp, query, auditStatus(result),
                    (System.nanoTime() - start) / 1_000_000L);
            return result;
        } catch (RuntimeException e) {
            audit.record(userName, sourceIp, query, AuditRecord.STATUS_ERROR,
                    (System.nanoTime() - start) / 1_000_000L);
            throw e;
        } finally {
            AUDIT_INNER.set(Boolean.FALSE);
        }
    }

    /** ERROR when the result carries the engine's error prefix, else OK. */
    private static String auditStatus(Object result) {
        if (result instanceof String s && s.startsWith(ErrorMessages.ERROR_PREFIX)) {
            return AuditRecord.STATUS_ERROR;
        }
        return AuditRecord.STATUS_OK;
    }

    /**
     * Authorizes the given query for the session (prompt4 #32).
     *
     * <p>Order of checks: the must-change password hard block fires before
     * parsing (every statement except {@code ALTER USER} is rejected), then
     * account-targeted and meta operations are resolved, and finally the
     * table-level privileges are checked for each table the statement touches.
     */
    private void authorize(Session session, String query) {
        // Hard must-change password block (prompt4 #32): everything except
        // ALTER USER is rejected before parsing.
        if (session.isMustChangePassword() && !AlterUserQuery.isAlterUser(query)) {
            throw new AccessDeniedException(
                "Password change required: user '" + session.getUserName() + "' must change password first");
        }

        Query<?> parsedQuery = parse(query);
        String cleanQuery = stripMaxRowsHint(query);

        // ALTER USER: self-service is always allowed, cross-account changes
        // require the database-wide ADMIN privilege (prompt4 #32). With the
        // must-change flag still set, the check inside denies cross-account.
        if (parsedQuery instanceof AlterUserQuery aq) {
            checkAlterUserAuthorization(session, aq);
            return;
        }

        // Meta-operations (CREATE USER/ROLE, GRANT/REVOKE) require the
        // database-wide ADMIN privilege and no table-level lookup.
        Privilege.Action action = extractAction(parsedQuery);
        if (action == Privilege.Action.ADMIN) {
            getAuthorizer().check(session, Privilege.Action.ADMIN, "");
            return;
        }

        // Table-level checks
        List<String> tables;
        try {
            tables = extractTables(parsedQuery, cleanQuery);
        } catch (IllegalArgumentException unsupported) {
            // Statements without a table model (BEGIN/COMMIT/ROLLBACK/
            // SAVEPOINT/EXPLAIN/SET/VACUUM/ANALYZE/BATCH ...) carry no
            // table-level privilege requirement.
            return;
        }
        checkTableAccess(session, action, tables, parsedQuery);
    }

    private void checkAlterUserAuthorization(Session session, AlterUserQuery aq) {
        if (aq.getUserName() != null && aq.getUserName().equalsIgnoreCase(session.getUserName())) {
            return;
        }
        getAuthorizer().check(session, Privilege.Action.ADMIN, "");
    }

    private void checkTableAccess(Session session, Privilege.Action action,
                                  List<String> tables, Query<?> parsedQuery) {
        if (tables.size() == 1) {
            // Single table access
            getAuthorizer().check(session, action, tables.get(0));
        } else {
            // Multi-table access (e.g., JOIN) - check each table
            Set<Privilege.Action> actions = Set.of(action);
            for (String table : tables) {
                getAuthorizer().checkAny(session, actions, table);
            }
        }

        // Prompt4 #122: column-scoped SELECT/UPDATE grants are checked after
        // the table-level gate. A bare "*" requires a table-wide grant.
        if (tables.isEmpty()) {
            return;
        }
        if (parsedQuery instanceof SelectQuery select && action == Privilege.Action.SELECT) {
            checkColumnAccess(session, action, tables, select.getColumns());
        } else if (parsedQuery instanceof UpdateQuery update && action == Privilege.Action.UPDATE) {
            checkColumnAccess(session, action, tables, update.getUpdates().keySet());
        }
    }

    private void checkColumnAccess(Session session, Privilege.Action action,
                                   List<String> tables, Collection<String> columns) {
        if (tables.size() == 1) {
            ColumnAccessChecker.check(getAuthorizer(), session, action, tables.get(0), columns);
        } else {
            ColumnAccessChecker.checkAnyTable(getAuthorizer(), session, action, tables, columns);
        }
    }

    /**
     * Extracts the action type from a parsed query.
     */
    private Privilege.Action extractAction(Query<?> parsedQuery) {
        if (parsedQuery instanceof CteQuery cte) return extractAction(cte.getInner());
        if (parsedQuery instanceof SelectQuery) return Privilege.Action.SELECT;
        if (parsedQuery instanceof InsertQuery || parsedQuery instanceof BulkInsertQuery) {
            return Privilege.Action.INSERT;
        }
        if (parsedQuery instanceof CopyQuery copy) {
            return copy.isFrom() ? Privilege.Action.INSERT : Privilege.Action.SELECT;
        }
        if (parsedQuery instanceof UpdateQuery) return Privilege.Action.UPDATE;
        if (parsedQuery instanceof DeleteQuery) return Privilege.Action.DELETE;
        Privilege.Action ddlAction = actionForSchemaQuery(parsedQuery);
        if (ddlAction != null) {
            return ddlAction;
        }
        if (isAdminQuery(parsedQuery)) {
            return Privilege.Action.ADMIN;
        }
        if (isAlterQuery(parsedQuery)) {
            return Privilege.Action.ALTER;
        }
        return Privilege.Action.SELECT; // Default for unknown query types
    }

    private static Privilege.Action actionForSchemaQuery(Query<?> parsedQuery) {
        if (parsedQuery instanceof CreateTableQuery || parsedQuery instanceof CreateMaterializedViewQuery
                || parsedQuery instanceof CreateTriggerQuery || parsedQuery instanceof CreateViewQuery
                || parsedQuery instanceof CreateTypeQuery || parsedQuery instanceof CreateFunctionQuery
                || parsedQuery instanceof CreateShardedTableQuery || parsedQuery instanceof CreatePolicyQuery
                || parsedQuery instanceof CreateMaskingPolicyQuery || parsedQuery instanceof CreateTablespaceQuery
                || parsedQuery instanceof CreateSequenceQuery
                || parsedQuery instanceof CreateIndexQueryBase
                || parsedQuery instanceof CreateCompositeIndexQuery
                || parsedQuery instanceof CreateCoveringIndexQuery
                || parsedQuery instanceof CreateExpressionIndexQuery) {
            return Privilege.Action.CREATE;
        }
        if (parsedQuery instanceof DropTableQuery || parsedQuery instanceof DropTriggerQuery
                || parsedQuery instanceof DropViewQuery || parsedQuery instanceof DropFunctionQuery
                || parsedQuery instanceof DropShardedTableQuery || parsedQuery instanceof DropPolicyQuery
                || parsedQuery instanceof DropIndexQuery || parsedQuery instanceof DropSequenceQuery
                || parsedQuery instanceof TruncateTableQuery) {
            return Privilege.Action.DROP;
        }
        return null;
    }

    private static boolean isAdminQuery(Query<?> parsedQuery) {
        return parsedQuery instanceof CreateUserQuery || parsedQuery instanceof CreateRoleQuery
            || parsedQuery instanceof DropUserQuery || parsedQuery instanceof DropRoleQuery
            || parsedQuery instanceof AlterRoleQuery ||
            parsedQuery instanceof CreateTenantQuery || parsedQuery instanceof DropTenantQuery ||
            parsedQuery instanceof GrantRoleQuery || parsedQuery instanceof GrantPrivilegeQuery ||
            parsedQuery instanceof RevokePrivilegeQuery || parsedQuery instanceof AlterUserQuery
            || parsedQuery instanceof ColumnGrantQuery || parsedQuery instanceof ColumnRevokeQuery
            || parsedQuery instanceof HeuristicResolutionQuery;
    }

    private static boolean isAlterQuery(Query<?> parsedQuery) {
        return parsedQuery instanceof AlterTableAddForeignKeyQuery
                || parsedQuery instanceof AlterTableAddCheckConstraintQuery
                || parsedQuery instanceof ValidateConstraintQuery
                || parsedQuery instanceof DropConstraintQuery
                || parsedQuery instanceof AlterTableAddColumnQuery
                || parsedQuery instanceof AlterTableDropColumnQuery
                    || parsedQuery instanceof AlterTableExchangePartitionQuery
                    || parsedQuery instanceof AlterStatusQuery || parsedQuery instanceof AlterTableRlsQuery
                    || parsedQuery instanceof RefreshMaterializedViewQuery;
    }

    /**
     * Extracts table names from a query using existing helpers. Statements
     * without a table model (transaction control, EXPLAIN, VACUUM ...) fail
     * the extraction with {@link IllegalArgumentException}, which the caller
     * treats as "no table privileges required".
     */
    private List<String> extractTables(Query<?> parsedQuery, String cleanQuery) {
        List<String> tables = new ArrayList<>();

        if (parsedQuery instanceof SetOperationQuery setOperation) {
            for (String branch : setOperation.getBranches()) {
                tables.addAll(extractTables(parse(branch), branch));
            }
            return tables;
        }

        if (parsedQuery instanceof TruncateTableQuery truncate) {
            tables.addAll(truncate.getTableNames());
            return tables;
        }

        if (parsedQuery instanceof BulkInsertQuery bulk) {
            tables.add(bulk.getTableName());
            return tables;
        }

        if (parsedQuery instanceof CopyQuery copy) {
            tables.add(copy.getTableName());
            return tables;
        }

        if (parsedQuery instanceof SelectQuery sq) {
            tables.addAll(extractSelectTables(sq));
        } else {
            String tableName = extractTableName(cleanQuery);
            if (tableName != null) {
                tables.add(tableName);
            }
        }

        return tables;
    }

    private List<String> extractSelectTables(SelectQuery sq) {
        List<String> tables = new ArrayList<>();
        if (sq.getDerivedMainTable() != null) {
            tables.add(sq.getDerivedMainTable().getName());
            return tables;
        }
        // Plain SELECT: authorize the main table and every joined table
        if (sq.getTableName() != null && !sq.getTableName().isEmpty()) {
            tables.add(sq.getTableName());
        }
        for (QueryParser.JoinInfo join : sq.getJoins()) {
            if (join.tableName != null && !join.tableName.isEmpty()
                    && !join.tableName.equals(sq.getTableName())) {
                tables.add(join.tableName);
            }
        }
        return tables;
    }

    /**
     * Opens a server-side cursor over a SELECT query (Prompt 81). The query is
     * parsed and executed immediately, and the resulting rows are exposed via
     * the returned {@link Cursor}, which the caller (typically the server's
     * {@code ClientHandler}) uses to hand the client paginated batches of up to
     * {@code fetchSize} rows.
     *
     * <p>Only plain SELECT statements support cursors; any other statement kind
     * fails with an {@link IllegalArgumentException}. Transaction resolution,
     * table lookup and error handling mirror {@link #executeQuery}.
     *
     * @param query         the SQL SELECT to run (cursor semantics apply only
     *                      when the statement is a SELECT)
     * @param fetchSize     the number of rows each {@link Cursor#fetch()} returns
     * @param transactionId the caller's transaction id, or null
     * @return a new open cursor over the query result
     * @throws IllegalArgumentException when the query is null, not a SELECT, or
     *                                  references a missing table
     */
    public Cursor executeCursor(String query, int fetchSize, UUID transactionId) {
        if (query == null) {
            throw new IllegalArgumentException(ErrorMessages.QUERY_NULL);
        }
        if (AUDIT_INNER.get()) {
            return executeCursorInternal(query, fetchSize, transactionId);
        }
        return audited(AuditRecord.USER_EMBEDDED, AuditRecord.USER_EMBEDDED, query,
                () -> executeCursorInternal(query, fetchSize, transactionId));
    }

    /** Audit-free cursor core shared by both {@link #executeCursor} overloads (prompt4 #33). */
    private Cursor executeCursorInternal(String query, int fetchSize, UUID transactionId) {
        if (fetchSize <= 0) {
            throw new IllegalArgumentException("Cursor fetch size must be positive, got " + fetchSize);
        }
        String cleanQuery = stripMaxRowsHint(query);
        if (hasRlsTarget(cleanQuery)) {
            throw new AccessDeniedException(
                    "Cursors are not supported on tables with row-level security enabled");
        }
        // Prompt 38 (java:S2259): toUpperCasePreservingQuotedIdentifiers can
        // return null; wrap in Optional to avoid NPE.
        String normalized = Optional.ofNullable(
                QueryParser.toUpperCasePreservingQuotedIdentifiers(cleanQuery.trim())).orElse("");
        if (!normalized.startsWith(SqlKeywords.SELECT)) {
            throw new IllegalArgumentException(
                    "Cursor can only be opened over a SELECT query, got: " + cleanQuery.trim());
        }
        Query<?> parsedQuery = parse(cleanQuery);
        Transaction currentTransaction = transactionId != null ? activeTransactions.get(transactionId) : null;

        Table table;
        if (parsedQuery instanceof SelectQuery sq && sq.getDerivedMainTable() != null) {
            table = sq.getDerivedMainTable();
        } else {
            String tableName = extractTableName(cleanQuery);
            table = getTableForQuery(tableName, currentTransaction);
            if (table == null) {
                throw new TableNotFoundException(ErrorMessages.TABLE_PREFIX + tableName + ErrorMessages.DOES_NOT_EXIST);
            }
        }

        if (!(parsedQuery instanceof SelectQuery selectQuery)) {
            throw new IllegalArgumentException(
                    "Cursor can only be opened over a SELECT query, got: " + cleanQuery.trim());
        }
        // MVCC: install the caller's reader context while the cursor query runs.
        refreshReadCommittedSnapshot(currentTransaction);
        MvccReadContext.Context previousContext = MvccReadContext.get();
        MvccReadContext.set(MvccReadContext.contextFor(currentTransaction));
        try {
            Iterator<Map<String, Object>> iterator = selectQuery.executeAsIterator(table);
            return new Cursor(UUID.randomUUID(), cleanQuery.trim(), fetchSize, iterator);
        } finally {
            MvccReadContext.set(previousContext);
        }
    }

    /**
     * Opens a server-side cursor over a SELECT query with privilege checking (prompt4 #32).
     * This overload is used by the server when a session is available.
     *
     * @param query         the SQL SELECT to run
     * @param fetchSize     the number of rows each {@link Cursor#fetch()} returns
     * @param transactionId the caller's transaction id, or null
     * @param session       the authenticated session (for privilege checking), or null for embedded
     * @return a new open cursor over the query result
     * @throws IllegalArgumentException when the query is null, not a SELECT, or
     *                                  references a missing table
     */
    public Cursor executeCursor(String query, int fetchSize, UUID transactionId, Session session) {
        if (query == null) {
            throw new IllegalArgumentException(ErrorMessages.QUERY_NULL);
        }
        String user = session != null ? session.getUserName() : AuditRecord.USER_EMBEDDED;
        String ip = session != null ? session.getSourceIp() : AuditRecord.USER_EMBEDDED;
        // authorize() sits inside the audited body so a denied cursor-open is
        // recorded as an ERROR audit event (prompt4 #33).
        return audited(user, ip, query, () -> {
            // Authorizer check first (prompt4 #32): a cursor must never expose
            // rows the session is not allowed to read.
            if (session != null) {
                authorize(session, query);
            }
            return executeCursor(query, fetchSize, transactionId);
        });
    }

    /**
     * Executes an already-parsed query (from a {@link PreparedStatement})
     * against the database, reusing the caller's derived bindings but skipping
     * the parse phase (Prompt 79). The query string is the concrete SQL the
     * prepared statement rendered from its bound parameters; it is used only
     * for table resolution and profiling, never re-parsed.
     *
     * <p>The query is dispatched exactly like a normal {@link #executeQuery}
     * call: transaction-aware DML, auto-commit persistence and profiling all
     * behave identically, but the parsed AST from the prepared statement's
     * cache is executed directly.
     *
     * @param parsedQuery   the pre-parsed query (never null)
     * @param concreteSql   the concrete SQL rendered from the bound parameters
     * @param transactionId the caller's transaction id, or null
     * @return the query result (row list, null, or a status String)
     */
    public Object executeParsedPrepared(Query<?> parsedQuery, String concreteSql, UUID transactionId) {
        if (parsedQuery == null || concreteSql == null) {
            throw new IllegalArgumentException("Parsed query and SQL must not be null");
        }
        if (AUDIT_INNER.get()) {
            return executeParsedPreparedInternal(parsedQuery, concreteSql, transactionId);
        }
        return audited(AuditRecord.USER_EMBEDDED, AuditRecord.USER_EMBEDDED, concreteSql,
                () -> executeParsedPreparedInternal(parsedQuery, concreteSql, transactionId));
    }

    /** Audit-free prepared core shared by both overloads (prompt4 #33). */
    private Object executeParsedPreparedInternal(Query<?> parsedQuery, String concreteSql, UUID transactionId) {
        LOGGER.debug("Executing prepared query: {}", concreteSql);
        // prompt4 #58: same hot-standby gate as executeQueryInternal — the
        // prepared path parses a cached AST, so the text check is mandatory.
        if (hotStandbyMode) {
            diesel.replication.HotStandbyHandler.checkAllowed(concreteSql);
        }
        if (hasRlsTarget(concreteSql)) {
            throw new AccessDeniedException(
                    "Prepared statements are not supported on tables with row-level security enabled");
        }
        Transaction currentTransaction = transactionId != null ? activeTransactions.get(transactionId) : null;
        long execStart = System.nanoTime();
        try {
            Object result = dispatch(parsedQuery, concreteSql, currentTransaction, transactionId);
            recordQueryProfiling(parsedQuery, concreteSql, 0, System.nanoTime() - execStart);
            return result;
        } catch (DieselException e) {
            recordQueryProfiling(parsedQuery, concreteSql, 0, System.nanoTime() - execStart);
            throw e;
        } catch (RuntimeException e) {
            recordQueryProfiling(parsedQuery, concreteSql, 0, System.nanoTime() - execStart);
            throw e;
        }
    }

    /**
     * Executes a prepared statement with privilege checking (prompt4 #32).
     */
    public Object executeParsedPreparedWithSession(Query<?> parsedQuery, String concreteSql, UUID transactionId, Session session) {
        if (concreteSql == null) {
            throw new IllegalArgumentException("Parsed query and SQL must not be null");
        }
        String user = session != null ? session.getUserName() : AuditRecord.USER_EMBEDDED;
        String ip = session != null ? session.getSourceIp() : AuditRecord.USER_EMBEDDED;
        CurrentUserContext.State previousState = CurrentUserContext.capture();
        SequenceManager previousPreparedManager = SequenceManager.CURRENT.get();
        SequenceManager.CURRENT.set(sequenceManager);
        String effectiveUser = session != null && session.getActiveRole() != null
                ? session.getActiveRole() : user;
        CurrentUserContext.set(session != null ? effectiveUser : null,
                session != null ? session.getActiveRole() : null,
                session != null ? session.getTenantId() : null,
                session);
        try {
            // authorize() inside the audited body so denied prepared executions
            // are recorded as ERROR audit events (prompt4 #33).
            return audited(user, ip, concreteSql, () -> {
                // Authorizer check first (prompt4 #32): never execute before the
                // privilege decision.
                if (session != null) {
                    authorize(session, concreteSql);
                }
                return executeParsedPrepared(parsedQuery, concreteSql, transactionId);
            });
        } finally {
            CurrentUserContext.restore(previousState);
            if (previousPreparedManager == null) {
                SequenceManager.CURRENT.remove();
            } else {
                SequenceManager.CURRENT.set(previousPreparedManager);
            }
        }
    }

    /**
     * Creates a prepared statement from the given SQL template (Prompt 79).
     *
     * @param sql the SQL template with {@code ?} placeholders
     * @return a new prepared statement wrapping the template
     */
    public PreparedStatement prepareStatement(String sql) {
        return new PreparedStatement(sql);
    }

    /**
     * Routes a parsed query to its execution path. Extracted from
     * {@link #executeQuery} so the execution phase can be timed as a unit for
     * the query profiler.
     */
    private Object dispatch(Query<?> parsedQuery, String cleanQuery, Transaction currentTransaction, UUID transactionId) {
        // MVCC (prompt4.md #4): READ COMMITTED refreshes the snapshot at every
        // statement, so the statement sees everything committed before it
        // started; REPEATABLE READ keeps the BEGIN-time snapshot untouched.
        refreshReadCommittedSnapshot(currentTransaction);
        // MVCC: every statement runs with the caller's reader identity so read
        // paths can apply snapshot/dirty-read visibility (prompt 67/68).
        MvccReadContext.Context previousContext = MvccReadContext.get();
        MvccReadContext.set(MvccReadContext.contextFor(currentTransaction));
        try {
            return dispatchInternal(parsedQuery, cleanQuery, currentTransaction, transactionId);
        } finally {
            MvccReadContext.set(previousContext);
        }
    }

    /**
     * Advances an active READ COMMITTED transaction's snapshot to the current
     * commit CSN so each statement observes every transaction committed before
     * it began. Batch transactions and every other isolation level keep their
     * BEGIN-time snapshot.
     *
     * @param transaction the caller's transaction, or null
     */
    private void refreshReadCommittedSnapshot(Transaction transaction) {
        if (transaction == null || !transaction.isActive() || transaction.isBatchMode()
                || transaction.getTxid() <= 0
                || transaction.getIsolationLevel() != IsolationLevel.READ_COMMITTED) {
            return;
        }
        transaction.setSnapshotCsn(txStatusTracker.getCurrentCommitCsn());
    }

    private static final Object UNHANDLED = new Object();

    private Object dispatchInternal(Query<?> parsedQuery, String cleanQuery, Transaction currentTransaction, UUID transactionId) {
        Object result = dispatchShardRouting(parsedQuery);
        if (result != UNHANDLED) {
            return result;
        }
        result = dispatchTransactionControl(parsedQuery, currentTransaction, transactionId);
        if (result != UNHANDLED) {
            return result;
        }
        result = dispatchSchemaChanges(parsedQuery, currentTransaction);
        if (result != UNHANDLED) {
            return result;
        }
        return dispatchAdminAndData(parsedQuery, cleanQuery, currentTransaction);
    }

    private Object dispatchShardRouting(Query<?> parsedQuery) {
        DistributedInsertPlanner.InsertPlan shardInsert = SHARD_INSERT.get();
        if (shardInsert != null) {
            SHARD_INSERT.remove();
            return executeDistributedInsert(shardInsert);
        }
        DistributedJoinPlanner.JoinPlan shardJoin = SHARD_JOIN.get();
        if (shardJoin != null) {
            SHARD_JOIN.remove();
            return DistributedJoinExecutor.execute(getShardManager(), shardJoin);
        }
        DistributedQueryPlanner.Plan shardPlan = SHARD_PLAN.get();
        if (shardPlan != null) {
            SHARD_PLAN.remove();
            return getShardManager().execute(shardPlan);
        }
        Route shardRoute = SHARD_ROUTE.get();
        if (shardRoute != null) {
            SHARD_ROUTE.remove();
            return getShardManager().execute(shardRoute);
        }
        return UNHANDLED;
    }

    private Object dispatchTransactionControl(Query<?> parsedQuery, Transaction currentTransaction,
                                              UUID transactionId) {
        Object result = dispatchSessionSettings(parsedQuery, currentTransaction, transactionId);
        if (result != UNHANDLED) {
            return result;
        }
        return dispatchTransactionCommands(parsedQuery, currentTransaction, transactionId);
    }

    private Object dispatchSessionSettings(Query<?> parsedQuery, Transaction currentTransaction,
                                           UUID transactionId) {
        if (parsedQuery instanceof SetIsolationLevelQuery q) {
            return executeSetIsolationLevel(q);
        }
        if (parsedQuery instanceof SetAutoCommitQuery q) {
            return executeSetAutoCommit(q);
        }
        if (parsedQuery instanceof SetRoleQuery q) {
            return executeSetRole(q);
        }
        if (parsedQuery instanceof SetTenantQuery q) {
            return executeSetTenant(q);
        }
        if (parsedQuery instanceof SetMaxParallelWorkersQuery q) {
            return executeSetMaxParallelWorkers(q);
        }
        if (parsedQuery instanceof ResetPlanFeedbackQuery) {
            return executeResetPlanFeedback();
        }
        return dispatchTransactionLifecycle(parsedQuery, currentTransaction, transactionId);
    }

    private Object dispatchTransactionLifecycle(Query<?> parsedQuery, Transaction currentTransaction,
                                                UUID transactionId) {
        if (parsedQuery instanceof BeginTransactionQuery q) {
            return executeBeginTransaction(q, currentTransaction);
        }
        if (parsedQuery instanceof CommitTransactionQuery) {
            return executeCommit(currentTransaction, transactionId);
        }
        if (parsedQuery instanceof PrepareTransactionQuery q) {
            return prepareTransaction(q.gid(), transactionId);
        }
        if (parsedQuery instanceof CommitPreparedTransactionQuery q) {
            return commitPreparedTransaction(q.gid());
        }
        if (parsedQuery instanceof RollbackPreparedTransactionQuery q) {
            return rollbackPreparedTransaction(q.gid());
        }
        return UNHANDLED;
    }

    private Object dispatchTransactionCommands(Query<?> parsedQuery, Transaction currentTransaction,
                                               UUID transactionId) {
        if (parsedQuery instanceof HeuristicResolutionQuery q) {
            return resolveTwoPcHeuristically(q.gid(), q.decision());
        }
        if (parsedQuery instanceof SavepointQuery q) {
            return executeSavepoint(q, currentTransaction);
        }
        if (parsedQuery instanceof RollbackToSavepointQuery q) {
            return executeRollbackToSavepoint(q, currentTransaction);
        }
        if (parsedQuery instanceof ReleaseSavepointQuery q) {
            return executeReleaseSavepoint(q, currentTransaction);
        }
        if (parsedQuery instanceof RollbackTransactionQuery) {
            return executeRollback(currentTransaction, transactionId);
        }
        if (parsedQuery instanceof BatchQuery batchQuery) {
            return executeBatchQuery(batchQuery, currentTransaction, transactionId);
        }
        return UNHANDLED;
    }

    private Object dispatchSchemaChanges(Query<?> parsedQuery, Transaction currentTransaction) {
        Object result = dispatchCreateObjects(parsedQuery);
        if (result != UNHANDLED) {
            return result;
        }
        return dispatchDropAndAlter(parsedQuery, currentTransaction);
    }

    private Object dispatchCreateObjects(Query<?> parsedQuery) {
        if (parsedQuery instanceof CreateTableQuery q) {
            return executeCreateTable(q);
        }
        if (parsedQuery instanceof CreateShardedTableQuery q) {
            return createShardedTable(q);
        }
        if (parsedQuery instanceof DropShardedTableQuery q) {
            return dropShardedTable(q.getTableName());
        }
        if (parsedQuery instanceof CreateTypeQuery q) {
            return createType(q);
        }
        if (parsedQuery instanceof CreateFunctionQuery q) {
            return createFunction(q);
        }
        if (parsedQuery instanceof CreateMaterializedViewQuery q) {
            return createMaterializedView(q);
        }
        if (parsedQuery instanceof CreateViewQuery q) {
            return createView(q);
        }
        if (parsedQuery instanceof CreatePolicyQuery q) {
            return createPolicy(q);
        }
        return UNHANDLED;
    }

    private Object dispatchCreateObjectsContinued(Query<?> parsedQuery) {
        if (parsedQuery instanceof DropPolicyQuery q) {
            return dropPolicy(q);
        }
        if (parsedQuery instanceof CreateMaskingPolicyQuery q) {
            return createMaskingPolicy(q);
        }
        if (parsedQuery instanceof CreateTablespaceQuery q) {
            return createTablespace(q);
        }
        if (parsedQuery instanceof AlterTableRlsQuery q) {
            return setTableRls(q);
        }
        if (parsedQuery instanceof CreateTriggerQuery q) {
            return createTrigger(q);
        }
        if (parsedQuery instanceof DropTriggerQuery q) {
            return dropTrigger(q);
        }
        if (parsedQuery instanceof RefreshMaterializedViewQuery q) {
            return refreshMaterializedView(q);
        }
        return UNHANDLED;
    }

    private Object dispatchDropAndAlter(Query<?> parsedQuery, Transaction currentTransaction) {
        Object result = dispatchCreateObjectsContinued(parsedQuery);
        if (result != UNHANDLED) {
            return result;
        }
        return dispatchDropTableAndConstraints(parsedQuery, currentTransaction);
    }

    private Object dispatchDropTableAndConstraints(Query<?> parsedQuery, Transaction currentTransaction) {
        if (parsedQuery instanceof DropTableQuery q) {
            dropTable(q.getTableName(), q.isCascade());
            return "Table dropped successfully";
        }
        if (parsedQuery instanceof DropViewQuery q) {
            return dropView(q);
        }
        if (parsedQuery instanceof DropIndexQuery q) {
            return dropIndex(q, currentTransaction);
        }
        if (parsedQuery instanceof TruncateTableQuery q) {
            return truncateTables(q, currentTransaction);
        }
        if (parsedQuery instanceof CreateSequenceQuery q) {
            return q.execute(this, -1);
        }
        if (parsedQuery instanceof DropSequenceQuery q) {
            return dropSequence(q, currentTransaction);
        }
        if (parsedQuery instanceof DropFunctionQuery q) {
            return dropFunction(q);
        }
        if (parsedQuery instanceof AlterTableAddForeignKeyQuery q) {
            return dispatchAlterAddForeignKey(q);
        }
        return UNHANDLED;
    }

    private Object dispatchAlterTail(Query<?> parsedQuery) {
        if (parsedQuery instanceof AlterTableAddCheckConstraintQuery q) {
            CheckConstraint constraint = q.getConstraint();
            addCheckConstraint(getTable(constraint.getTableName()), constraint);
            return "Table altered successfully: added check constraint " + constraint.describe();
        }
        if (parsedQuery instanceof ValidateConstraintQuery q) {
            return dispatchValidateConstraint(q);
        }
        if (parsedQuery instanceof DropConstraintQuery q) {
            return dispatchDropConstraint(q);
        }
        if (parsedQuery instanceof AlterTableAddColumnQuery q) {
            return executeAlterTableAddColumn(q);
        }
        if (parsedQuery instanceof AlterTableDropColumnQuery q) {
            return executeAlterTableDropColumn(q);
        }
        if (parsedQuery instanceof AlterTableExchangePartitionQuery q) {
            return executeExchangePartition(q);
        }
        if (parsedQuery instanceof AlterStatusQuery) {
            return executeAlterStatus();
        }
        return UNHANDLED;
    }

    private Object dispatchAdminAndData(Query<?> parsedQuery, String cleanQuery, Transaction currentTransaction) {
        Object result = dispatchAlterTail(parsedQuery);
        if (result != UNHANDLED) {
            return result;
        }
        result = dispatchSecurityAndShow(parsedQuery);
        if (result != UNHANDLED) {
            return result;
        }
        result = dispatchIndexesAndMaintenance(parsedQuery, currentTransaction);
        if (result != UNHANDLED) {
            return result;
        }
        return dispatchIngestionAndSpecialSelects(parsedQuery, cleanQuery, currentTransaction);
    }

    private Object dispatchSecurityAndShow(Query<?> parsedQuery) {
        if (parsedQuery instanceof CreateUserQuery q) {
            return executeCreateUser(q);
        }
        if (parsedQuery instanceof ShowTablesQuery q) {
            return executeShowTables(q);
        }
        if (parsedQuery instanceof ShowCreateTableQuery q) {
            return executeShowCreateTable(q);
        }
        if (parsedQuery instanceof ShowCreateIndexesQuery q) {
            return executeShowCreateIndexes(q);
        }
        if (parsedQuery instanceof CreateRoleQuery q) {
            return executeCreateRole(q);
        }
        if (parsedQuery instanceof DropUserQuery q) {
            return executeDropUser(q);
        }
        if (parsedQuery instanceof DropRoleQuery q) {
            return executeDropRole(q);
        }
        if (parsedQuery instanceof AlterRoleQuery q) {
            return executeAlterRole(q);
        }
        return dispatchGrants(parsedQuery);
    }

    private Object dispatchGrants(Query<?> parsedQuery) {
        if (parsedQuery instanceof CreateTenantQuery q) {
            return executeCreateTenant(q);
        }
        if (parsedQuery instanceof DropTenantQuery q) {
            return executeDropTenant(q);
        }
        if (parsedQuery instanceof GrantRoleQuery q) {
            return executeGrantRole(q);
        }
        if (parsedQuery instanceof GrantPrivilegeQuery q) {
            return executeGrantPrivilege(q);
        }
        if (parsedQuery instanceof RevokePrivilegeQuery q) {
            return executeRevokePrivilege(q);
        }
        if (parsedQuery instanceof ColumnGrantQuery q) {
            return executeColumnGrant(q);
        }
        if (parsedQuery instanceof ColumnRevokeQuery q) {
            return executeColumnRevoke(q);
        }
        if (parsedQuery instanceof AlterUserQuery q) {
            return executeAlterUser(q);
        }
        return UNHANDLED;
    }

    private Object dispatchIndexesAndMaintenance(Query<?> parsedQuery, Transaction currentTransaction) {
        if (parsedQuery instanceof CreateCompositeIndexQuery q) {
            return executeCreateCompositeIndex(q, currentTransaction);
        }
        if (parsedQuery instanceof CreateCoveringIndexQuery q) {
            return executeCreateCoveringIndex(q, currentTransaction);
        }
        if (parsedQuery instanceof CreateIndexQueryBase q) {
            return executeCreateIndex(q, currentTransaction);
        }
        if (parsedQuery instanceof CreateExpressionIndexQuery q) {
            return executeCreateExpressionIndex(q, currentTransaction);
        }
        if (parsedQuery instanceof ExplainQuery q) {
            return executeExplain(q, currentTransaction);
        }
        if (parsedQuery instanceof AnalyzeTableQuery q) {
            return executeAnalyzeTable(q);
        }
        if (parsedQuery instanceof VacuumQuery q) {
            return executeVacuum(q);
        }
        if (parsedQuery instanceof FlushCacheQuery q) {
            return executeFlushCache(q);
        }
        return UNHANDLED;
    }

    private Object dispatchIngestionAndSpecialSelects(Query<?> parsedQuery, String cleanQuery,
                                                      Transaction currentTransaction) {
        if (parsedQuery instanceof BulkInsertQuery q) {
            return executeBulkInsert(q, currentTransaction);
        }
        if (parsedQuery instanceof BulkStatusQuery) {
            return executeBulkStatus();
        }
        if (parsedQuery instanceof CopyQuery q) {
            return executeCopy(q, currentTransaction);
        }
        if (parsedQuery instanceof CreatePublicationQuery q) {
            return executeCreatePublication(q);
        }
        if (parsedQuery instanceof DropPublicationQuery q) {
            return executeDropPublication(q);
        }
        if (parsedQuery instanceof CreateSubscriptionQuery q) {
            return executeCreateSubscription(q);
        }
        if (parsedQuery instanceof DropSubscriptionQuery q) {
            return executeDropSubscription(q);
        }
        return dispatchSpecialSelects(parsedQuery, cleanQuery, currentTransaction);
    }

    private Object dispatchSpecialSelects(Query<?> parsedQuery, String cleanQuery,
                                          Transaction currentTransaction) {
        // Prompt 4 #48 (R3-013b): constant SELECT without FROM (SELECT 1 = 1)
        // has no table, so it must be answered before executeDataQuery, which
        // would try to extract a table name and throw.
        if (parsedQuery instanceof ConstantSelectQuery q) {
            return q.execute(this, -1L);
        }
        if (parsedQuery instanceof RuntimeFunctionSelectQuery q) {
            return q.execute(this, currentTransaction == null ? -1L : currentTransaction.getTxid());
        }
        if (parsedQuery instanceof SequenceFunctionSelectQuery q) {
            return q.execute(this, -1L);
        }
        return executeDataQuery(parsedQuery, cleanQuery, currentTransaction);
    }

    /**
     * Reports a query's phase breakdown to the query profiler: parse time is
     * measured in {@link #executeQuery}, while the plan and sort phases come
     * from the {@link SelectQuery} instance that just executed (EXPLAIN is
     * unwrapped to its inner statement). The execute phase is the measured
     * execution wall time minus the plan and sort phases, clamped at zero so
     * a failed early dispatch cannot report negative time.
     */
    private void recordQueryProfiling(Query<?> parsedQuery, String sql, long parseNanos, long execTotalNanos) {
        Query<?> profiled = parsedQuery;
        if (profiled instanceof ExplainQuery eq) {
            profiled = eq.getInnerQuery();
        }
        if (profiled instanceof CteQuery cq) {
            profiled = cq.getInner();
        }
        long planNanos = 0;
        long sortNanos = 0;
        long indexLookups = 0;
        long indexOnlyScans = 0;
        if (profiled instanceof SelectQuery sq) {
            planNanos = sq.getLastPlanNanos();
            sortNanos = sq.getLastSortNanos();
            indexLookups = sq.getLastIndexLookupCount();
            indexOnlyScans = sq.getLastIndexOnlyScanCount();
        }
        long executeNanos = Math.max(0, execTotalNanos - planNanos - sortNanos);
        QueryProfiler.getInstance().record(sql, parseNanos, planNanos, executeNanos, sortNanos,
                indexLookups, indexOnlyScans);
    }

    /**
     * Classifies a parsed query for the {@code diesel_queries_total{type}}
     * label (prompt4 #44).
     */
    private static String queryTypeOf(Query<?> parsedQuery) {
        return QueryOptimizer.queryTypeOf(parsedQuery);
    }

    /**
     * Classifies raw SQL by its leading keyword for the error metric of a
     * failed parse (prompt4 #44): no AST exists yet, so the parsed type is
     * unavailable and the text is the only signal.
     */
    private static String queryTypeOfText(String sql) {
        String upper = Optional.ofNullable(
                QueryParser.toUpperCasePreservingQuotedIdentifiers(sql.trim())).orElse("");
        if (upper.startsWith(QUERY_TYPE_SELECT)) return QUERY_TYPE_SELECT;
        if (upper.startsWith(QUERY_TYPE_INSERT) || upper.startsWith("BULK")) return QUERY_TYPE_INSERT;
        if (upper.startsWith("COPY")) {
            return upper.contains(" FROM ") ? QUERY_TYPE_INSERT : QUERY_TYPE_SELECT;
        }
        if (upper.startsWith(QUERY_TYPE_UPDATE)) return QUERY_TYPE_UPDATE;
        if (upper.startsWith(QUERY_TYPE_DELETE)) return QUERY_TYPE_DELETE;
        if (upper.startsWith("CREATE") || upper.startsWith("DROP") || upper.startsWith("ALTER")
                || upper.startsWith("VALIDATE") || upper.startsWith("REFRESH")
                || upper.startsWith("TRUNCATE")) return "DDL";
        return QUERY_TYPE_OTHER;
    }

    /**
     * Records one finished query into the standard metrics (prompt4 #44):
     * a counter by type/status and a latency histogram by type.
     */
    void recordQueryMetrics(String type, boolean ok, long execNanos) {
        QueryMetricHandles[] handles = queryMetricHandles;
        if (handles == null) {
            handles = initQueryMetricHandles();
        }
        int index = queryMetricIndex(type);
        if (index < 0) {
            MetricsRegistry registry = MetricsRegistry.getInstance();
            registry.counter(MetricsRegistry.QUERIES_TOTAL, "type", type,
                    COL_STATUS, ok ? "ok" : "error").increment();
            registry.histogram(MetricsRegistry.QUERY_DURATION_SECONDS, "type", type).recordNanos(execNanos);
            return;
        }
        QueryMetricHandles metricHandles = handles[index];
        (ok ? metricHandles.okCounter : metricHandles.errorCounter).increment();
        metricHandles.histogram.recordNanos(execNanos);
    }

    private QueryMetricHandles[] initQueryMetricHandles() {
        MetricsRegistry registry = MetricsRegistry.getInstance();
        QueryMetricHandles[] handles = new QueryMetricHandles[QUERY_METRIC_TYPES.length];
        for (int i = 0; i < QUERY_METRIC_TYPES.length; i++) {
            String type = QUERY_METRIC_TYPES[i];
            handles[i] = new QueryMetricHandles(
                    registry.counter(MetricsRegistry.QUERIES_TOTAL, "type", type, COL_STATUS, "ok"),
                    registry.counter(MetricsRegistry.QUERIES_TOTAL, "type", type, COL_STATUS, "error"),
                    registry.histogram(MetricsRegistry.QUERY_DURATION_SECONDS, "type", type));
        }
        queryMetricHandles = handles;
        return handles;
    }

    private static int queryMetricIndex(String type) {
        return switch (type) {
            case QUERY_TYPE_SELECT -> 0;
            case QUERY_TYPE_INSERT -> 1;
            case QUERY_TYPE_UPDATE -> 2;
            case QUERY_TYPE_DELETE -> 3;
            case "DDL" -> 4;
            case QUERY_TYPE_OTHER -> 5;
            default -> -1;
        };
    }

    private static boolean isMaterializedViewStatement(String query) {
        String upper = Optional.ofNullable(
                QueryParser.toUpperCasePreservingQuotedIdentifiers(query.trim())).orElse("");
        return upper.startsWith(SqlKeywords.CREATE_MATERIALIZED_VIEW)
                || upper.startsWith(SqlKeywords.REFRESH_MATERIALIZED_VIEW);
    }

    /** Stable literal-free identity used as the persisted plan-feedback query hash (prompt4 #131). */
    public static String normalizedSqlKey(String sql) {
        if (sql == null || sql.isBlank()) {
            return "";
        }
        try {
            return QueryCache.normalize(sql.trim()).key;
        } catch (RuntimeException e) {
            return sql.trim();
        }
    }

    private Query<?> parse(String query) {
        diesel.expression.sql.SqlMarkerContext.begin();
        try {
            return parseInMarkerScope(query);
        } finally {
            diesel.expression.sql.SqlMarkerContext.end();
        }
    }

    private Query<?> parseInMarkerScope(String query) {
        String upperForRewrite = Optional.ofNullable(
                QueryParser.toUpperCasePreservingQuotedIdentifiers(query.trim())).orElse("");
        boolean sequenceSelect = upperForRewrite.startsWith(QUERY_TYPE_SELECT)
                && SEQUENCE_FUNCTION_SQL.matcher(query).find();
        if (sequenceSelect && SCALAR_SEQUENCE_SELECT.matcher(query).matches()) {
            return parseRewritten(query);
        }
        if ((upperForRewrite.startsWith(QUERY_TYPE_SELECT) || upperForRewrite.startsWith("WITH"))
                && (BenchmarkSupport.isCanonicalRewriteEnabled() || sequenceSelect)) {
            diesel.expression.sql.CanonicalRewriteResult rewriteResult =
                    diesel.expression.sql.CanonicalSqlRewriter.rewrite(query);
            for (diesel.expression.sql.SqlMarker marker : rewriteResult.markers()) {
                diesel.expression.sql.SqlMarkerContext.add(marker);
            }
            return parseRewritten(rewriteResult.sql());
        }
        return parseRewritten(query);
    }

    private Query<?> parseRewritten(String query) {
        // Materialized-view DDL carries an inner SELECT; route it straight to
        // QueryParser so set-operation and subquery detection cannot hijack it.
        if (isMaterializedViewStatement(query) || isTriggerStatement(query) || isViewStatement(query)
                || isTypeStatement(query) || isFunctionStatement(query) || isShardedStatement(query)
                || isHeuristicStatement(query) || isRlsStatement(query)) {
            return new QueryParser().parse(query, this);
        }
        // EXPLAIN must be handled before the subquery check: SubqueryParser would
        // mistake the inner statement's (SELECT ...) for its own input, whereas
        // QueryParser.parseExplainQuery parses the inner statement with the full
        // subquery-aware pipeline.
        if (QueryParser.isExplainQuery(query)) {
            return new QueryParser().parse(query, this);
        }
        if (SetOperationParser.containsSetOperation(query)) {
            return new QueryParser().parse(query, this);
        }
        SubqueryParser subqueryParser = new SubqueryParser();
        return subqueryParser.containsSubquery(query)
                ? subqueryParser.parse(query, this)
                : new QueryParser().parse(query, this);
    }

    private static boolean isShardedStatement(String query) {
        String upper = Optional.ofNullable(
                QueryParser.toUpperCasePreservingQuotedIdentifiers(query.trim())).orElse("");
        return upper.startsWith(SqlKeywords.CREATE_SHARDED_TABLE)
                || upper.startsWith(SqlKeywords.DROP_SHARDED_TABLE);
    }

    private static boolean isHeuristicStatement(String query) {
        String upper = Optional.ofNullable(
                QueryParser.toUpperCasePreservingQuotedIdentifiers(query.trim())).orElse("");
        return upper.startsWith(SqlKeywords.HEURISTIC);
    }

    private static boolean isTriggerStatement(String query) {
        String upper = Optional.ofNullable(
                QueryParser.toUpperCasePreservingQuotedIdentifiers(query.trim())).orElse("");
        return upper.startsWith(SqlKeywords.CREATE_TRIGGER) || upper.startsWith(SqlKeywords.DROP_TRIGGER);
    }

    private static boolean isTypeStatement(String query) {
        String upper = Optional.ofNullable(
                QueryParser.toUpperCasePreservingQuotedIdentifiers(query.trim())).orElse("");
        return upper.startsWith(SqlKeywords.CREATE_TYPE) || upper.startsWith(SqlKeywords.CREATE_TABLESPACE);
    }

    private static boolean isViewStatement(String query) {
        String upper = Optional.ofNullable(
                QueryParser.toUpperCasePreservingQuotedIdentifiers(query.trim())).orElse("");
        return upper.startsWith(SqlKeywords.CREATE_VIEW) || upper.startsWith(SqlKeywords.CREATE_OR_REPLACE_VIEW)
                || upper.startsWith(SqlKeywords.DROP_VIEW);
    }

    private static boolean isFunctionStatement(String query) {
        String upper = Optional.ofNullable(
                QueryParser.toUpperCasePreservingQuotedIdentifiers(query.trim())).orElse("");
        return upper.startsWith(SqlKeywords.CREATE_FUNCTION) || upper.startsWith(SqlKeywords.DROP_FUNCTION);
    }

    private boolean hasRlsTarget(String sql) {
        return hasRlsTarget(sql, new HashSet<>());
    }

    private boolean hasRlsTarget(String sql, Set<String> visited) {
        if (policyRegistry.isEmpty()) {
            return false;
        }
        String table = new RlsApplier(policyRegistry).targetTable(sql);
        if (table == null || !visited.add(RowLevelSecurityPolicy.upper(table))) {
            return false;
        }
        if (policyRegistry.isEnabled(table)) {
            return true;
        }
        ViewDefinition view = viewRegistry.getView(table);
        if (view == null) {
            return false;
        }
        for (String source : view.getSourceTables()) {
            if (policyRegistry.isEnabled(source) || hasRlsTarget("SELECT * FROM " + source, visited)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isRlsStatement(String query) {
        String upper = Optional.ofNullable(
                QueryParser.toUpperCasePreservingQuotedIdentifiers(query.trim())).orElse("");
        return upper.startsWith(SqlKeywords.CREATE_POLICY)
                || upper.startsWith(SqlKeywords.DROP_POLICY)
                || upper.startsWith(SqlKeywords.CREATE_MASKING_POLICY)
                || (upper.startsWith(SqlKeywords.ALTER_TABLE)
                    && upper.contains(SqlKeywords.ROW_LEVEL_SECURITY));
    }

    /** Matches the {@code /* MAX_ROWS=N *&#47;} result-limit override hint. */
    private static final java.util.regex.Pattern MAX_ROWS_HINT_PATTERN =
            java.util.regex.Pattern.compile("(?i)/\\*\\s*MAX_ROWS\\s*=\\s*(\\d+)\\s*\\*/");

    /**
     * Extracts the {@code /* MAX_ROWS=N *&#47;} hint value from a query string,
     * or returns null when the query carries no hint.
     */
    private static Long parseMaxRowsHint(String query) {
        if (query == null) {
            return null;
        }
        java.util.regex.Matcher matcher = MAX_ROWS_HINT_PATTERN.matcher(query);
        if (matcher.find()) {
            return Long.parseLong(matcher.group(1));
        }
        return null;
    }

    /**
     * Removes any {@code /* MAX_ROWS=N *&#47;} hint comments from a query string so
     * the parser never sees them.
     */
    private static String stripMaxRowsHint(String query) {
        if (query == null) {
            return query;
        }
        return MAX_ROWS_HINT_PATTERN.matcher(query).replaceAll("");
    }

    /**
     * Applies a parsed {@code /* MAX_ROWS=N *&#47;} hint to the query that executes
     * the SELECT (or, for EXPLAIN, to its inner SELECT).
     */
    private void applyMaxRowsHint(Query<?> parsedQuery, Long maxRowsHint) {
        if (maxRowsHint == null) {
            return;
        }
        if (parsedQuery instanceof SelectQuery sq) {
            sq.setPerQueryMaxRows(maxRowsHint);
        } else if (parsedQuery instanceof SetOperationQuery uq) {
            uq.setMaxResultRows(maxRowsHint);
        } else if (parsedQuery instanceof ExplainQuery eq) {
            Query<?> inner = eq.getInnerQuery();
            if (inner instanceof SelectQuery isq) {
                isq.setPerQueryMaxRows(maxRowsHint);
            }
        }
    }

    private Object executeSetIsolationLevel(SetIsolationLevelQuery isolationQuery) {
        defaultIsolationLevel = isolationQuery.getIsolationLevel();
        return "Isolation level set to " + defaultIsolationLevel;
    }

    private Object executeSetAutoCommit(SetAutoCommitQuery autoCommitQuery) {
        boolean autoCommitValue = autoCommitQuery.isAutoCommit();
        setAutoCommit(autoCommitValue);
        return "AUTOCOMMIT set to " + (autoCommitValue ? SqlKeywords.ON : "OFF");
    }

    /** SET ROLE / RESET ROLE (prompt4 #121) — changes the effective identity. */
    private Object executeSetRole(SetRoleQuery query) {
        Session session = CurrentUserContext.currentSession();
        if (session == null) {
            throw new AccessDeniedException("SET ROLE requires an authenticated session");
        }
        if (query.isReset()) {
            session.setActiveRole(null);
            CurrentUserContext.setActiveRole(null);
            getAuthorizer().invalidateAll();
            return "Role reset";
        }
        String role = query.getRoleName();
        UserStore store = getUserStore();
        if (!store.roleExists(role)) {
            throw new AccessDeniedException("Role not found: " + role);
        }
        boolean member = store.rolesOfUser(session.getUserName()).stream()
                .anyMatch(candidate -> candidate.getName().equalsIgnoreCase(role));
        if (!member) {
            try {
                getAuthorizer().check(session, Privilege.Action.ADMIN, "");
            } catch (AccessDeniedException denied) {
                throw new AccessDeniedException("Access denied: user '" + session.getUserName()
                        + "' is not a member of role '" + role + "'");
            }
        }
        session.setActiveRole(role);
        CurrentUserContext.setActiveRole(role);
        getAuthorizer().invalidateAll();
        return "Role set to " + role;
    }

    /** SET TENANT_ID / RESET TENANT_ID (prompt4 #121). */
    private Object executeSetTenant(SetTenantQuery query) {
        Session session = CurrentUserContext.currentSession();
        if (session == null) {
            throw new AccessDeniedException("SET TENANT_ID requires an authenticated session");
        }
        String tenant = query.isReset() ? null : query.getTenantId();
        session.setTenantId(tenant);
        CurrentTenantFunction.setTenant(tenant);
        return tenant == null ? "TENANT_ID reset" : "TENANT_ID set to " + tenant;
    }

    /** SET / RESET max_parallel_workers (prompt4 #132): runtime worker count, not persisted. */
    private Object executeSetMaxParallelWorkers(SetMaxParallelWorkersQuery query) {
        maxParallelWorkers = query.isReset()
                ? ConfigLoader.getMaxParallelWorkers() : query.getWorkers();
        invalidateCaches();
        return query.isReset()
                ? "max_parallel_workers reset to " + maxParallelWorkers
                : "max_parallel_workers set to " + maxParallelWorkers;
    }

    /** RESET PLAN FEEDBACK (prompt4 #131): drops learned cardinalities and their persisted rows. */
    private Object executeResetPlanFeedback() {
        planFeedbackStore.clear(this);
        invalidateCaches();
        return "Plan feedback cleared";
    }

    /**
     * Prompt 4 #155: loads a file into a table as one atomic statement. Outside
     * an explicit transaction a private transaction is started and committed
     * only after the whole file succeeded; inside a transaction the inserted
     * rows are bounded by an internal undo-log marker so a failure rolls back
     * only this statement.
     */
    private Object executeBulkInsert(BulkInsertQuery bulk, Transaction currentTransaction) {
        String tableName = bulk.getTableName();
        Table table = getTableForQuery(tableName, currentTransaction);
        if (table == null) {
            throw new TableNotFoundException(ErrorMessages.TABLE_PREFIX + tableName + ErrorMessages.DOES_NOT_EXIST);
        }
        Path file = bulk.getPath();
        if (!Files.isRegularFile(file)) {
            throw new DieselException("BULK INSERT source file is not a regular file: " + file);
        }
        BulkLoadOptions options = bulk.getOptions();
        boolean header = bulk.getFormat().equals("csv") || bulk.getFormat().equals("tsv");
        long total = options.progress() ? countBulkRows(file, header) : -1;
        long count = executeAtomicLoad(table, tableName, currentTransaction, SqlKeywords.BULK + " "
                + SqlKeywords.INSERT, options, total, context -> {
            try {
                return BulkLoader.load(table, file, bulk.getFormat(), context);
            } catch (IOException e) {
                throw new DieselException("BULK INSERT failed: " + e.getMessage(), e);
            }
        });
        String result = "Bulk inserted " + count + " rows into " + tableName + " from " + file
                + " (" + bulk.getFormat().toUpperCase(Locale.ROOT) + ")";
        if (options.onError() == BulkLoadOptions.OnError.CONTINUE
                && BulkErrorHandler.lastSkipped() > 0) {
            result += " (skipped " + BulkErrorHandler.lastSkipped() + " bad rows; see BULK STATUS)";
        }
        return result;
    }

    private static long countBulkRows(Path file, boolean header) {
        try {
            return BulkProgressReporter.countRows(file, header);
        } catch (IOException e) {
            return -1;
        }
    }

    /** Mutable per-load state shared by the executor, the loader and the COPY sink. */
    static final class BulkLoadContext {
        final AtomicLong inserted = new AtomicLong();
        final BulkLoadOptions options;
        final BulkErrorHandler errors;
        BulkBatchCommitter committer;
        BulkProgressReporter progress;
        Transaction transaction;
        int deltaStart;
        long statsMark;
        boolean implicit;
        boolean previousAutoCommit;
        MvccReadContext.Context previousContext;
        Table table;
        String tableName;
        String operation;
        String marker;
        Transaction.BookkeepingSnapshot bookkeeping;
        Set<Integer> modifiedRowsBefore;

        BulkLoadContext(BulkLoadOptions options) {
            this.options = options;
            this.errors = new BulkErrorHandler(options.onError());
        }

        void rowInserted() {
            inserted.incrementAndGet();
            if (committer != null) {
                committer.rowLoaded();
            }
            if (progress != null) {
                progress.rowLoaded();
            }
        }

        void rowSkipped() {
            if (progress != null) {
                progress.rowSkipped();
            }
        }
    }

    @FunctionalInterface
    private interface BulkLoadAction {
        long load(BulkLoadContext context) throws IOException;
    }

    /**
     * Runs a bulk row load (prompt4 #155/#157). Outside an explicit transaction
     * the load uses a private MVCC transaction committed at every BATCH SIZE
     * boundary and once more for the trailing rows; inside a transaction an
     * internal undo-log marker keeps the whole statement atomic.
     */
    private long executeAtomicLoad(Table table, String tableName, Transaction currentTransaction,
                                   String operation, BulkLoadOptions options, long rowsTotal,
                                   BulkLoadAction action) {
        boolean implicit = currentTransaction == null || !currentTransaction.isActive();
        if (!implicit && currentTransaction.isBatchMode()) {
            throw new DieselException(operation + " is not supported in batch mode");
        }

        BulkBatchCommitter.resetStats();
        BulkErrorHandler.resetStats();
        BulkProgressReporter.reset();
        BulkLoadContext context = new BulkLoadContext(options);
        context.implicit = implicit;
        context.table = table;
        context.tableName = tableName;
        context.operation = operation;
        context.previousAutoCommit = autoCommit;
        context.previousContext = MvccReadContext.get();
        context.deltaStart = table.rowMirror().size();
        initBulkLoadTransaction(context, currentTransaction);
        configureBulkCommitter(context, rowsTotal);

        try {
            if (implicit) {
                MvccReadContext.set(MvccReadContext.contextFor(context.transaction));
            }
            return runBulkLoad(context, action, operation);
        } catch (RuntimeException | Error e) {
            // Rollback and progress reporting belong to the failure path, not to
            // finally: a rollback failure must be suppressed onto e, never replace it.
            finishFailedBulkLoad(context, implicit, e);
            throw e;
        } finally {
            restoreBulkLoadState(context, implicit);
        }
    }

    private void initBulkLoadTransaction(BulkLoadContext context, Transaction currentTransaction) {
        if (context.implicit) {
            context.transaction = beginInternalTransaction();
            return;
        }
        context.transaction = currentTransaction;
        context.bookkeeping = currentTransaction.snapshotBookkeeping();
        Set<Integer> existing = currentTransaction.getModifiedRows().get(context.tableName);
        context.modifiedRowsBefore = existing == null ? Set.of() : new HashSet<>(existing);
        context.marker = "__BULK_" + UUID.randomUUID().toString().replace("-", "").toUpperCase(Locale.ROOT);
        currentTransaction.getUndoLog().appendSavepointMarker(context.marker);
    }

    private void configureBulkCommitter(BulkLoadContext context, long rowsTotal) {
        if (context.implicit && context.options.batchSize() > 0) {
            context.committer = new BulkBatchCommitter(context.options.batchSize(),
                    () -> commitBulkBatch(context));
        }
        if (context.options.progress()) {
            context.progress = new BulkProgressReporter(rowsTotal, bulkProgressListener);
        }
    }

    private void commitBulkBatch(BulkLoadContext context) {
        Transaction current = context.transaction;
        if (current == null || !current.isActive()) {
            return;
        }
        executeCommit(current, current.getTransactionId());
        recordAutoCommitDeltas(context.tableName, context.table, context.deltaStart);
        refreshMaterializedViewsAfterAutoCommit(context.tableName);
        queryResultCache.invalidateTable(context.tableName);
        StatisticsCollector.noteRowsChanged(context.table, context.inserted.get() - context.statsMark);
        context.statsMark = context.inserted.get();
        context.deltaStart = context.table.rowMirror().size();
        context.transaction = beginInternalTransaction();
        MvccReadContext.set(MvccReadContext.contextFor(context.transaction));
    }

    private long runBulkLoad(BulkLoadContext context, BulkLoadAction action, String operation) {
        long count;
        try {
            count = action.load(context);
        } catch (IOException e) {
            throw new DieselException(operation + " failed: " + e.getMessage(), e);
        }
        count = context.inserted.get();
        queryResultCache.invalidateTable(context.tableName);
        StatisticsCollector.noteRowsChanged(context.table, count - context.statsMark);
        StatisticsCollector.maybeAutoAnalyze(this, context.table);
        if (context.implicit) {
            finishImplicitAfterLoad(context);
        }
        if (context.progress != null) {
            context.progress.finish();
        }
        return count;
    }

    private void finishImplicitAfterLoad(BulkLoadContext context) {
        boolean pending = context.committer == null || !context.committer.enabled()
                || context.committer.pendingRows() > 0;
        Transaction current = context.transaction;
        if (pending && current != null && current.isActive()) {
            executeCommit(current, current.getTransactionId());
            if (context.committer != null) {
                context.committer.noteCommit();
            }
            recordAutoCommitDeltas(context.tableName, context.table, context.deltaStart);
            refreshMaterializedViewsAfterAutoCommit(context.tableName);
        } else if (current != null && current.isActive()) {
            executeRollback(current, current.getTransactionId());
        }
    }

    /** Restores thread-local state; idempotent so the failure path can restore before rolling back. */
    private void restoreBulkLoadState(BulkLoadContext context, boolean implicit) {
        MvccReadContext.set(context.previousContext);
        if (implicit) {
            autoCommit = context.previousAutoCommit;
        }
    }

    private void finishFailedBulkLoad(BulkLoadContext context, boolean implicit, Throwable failure) {
        restoreBulkLoadState(context, implicit);
        if (failure instanceof RuntimeException && context.progress != null) {
            try {
                context.progress.fail(failure.getMessage());
            } catch (RuntimeException progressFailure) {
                failure.addSuppressed(progressFailure);
            }
        }
        if (implicit) {
            rollbackImplicitBulkLoad(context);
        } else {
            DieselException rollbackFailure = rollbackExplicitBulkLoad(context);
            if (rollbackFailure != null) {
                failure.addSuppressed(rollbackFailure);
            }
        }
    }

    private void rollbackImplicitBulkLoad(BulkLoadContext context) {
        Transaction transaction = context.transaction;
        if (transaction == null || !transaction.isActive()) {
            return;
        }
        try {
            executeRollback(transaction, transaction.getTransactionId());
        } catch (RuntimeException e) {
            LOGGER.error("{} rollback failed: {}", context.operation, e.getMessage());
        }
    }

    /** Returns any rollback failure for the caller to suppress instead of throwing from cleanup. */
    private DieselException rollbackExplicitBulkLoad(BulkLoadContext context) {
        try {
            if (context.inserted.get() > 0) {
                rollbackExplicitBulkRows(context);
            }
            context.transaction.restoreBookkeeping(context.bookkeeping);
            queryResultCache.invalidateAll();
        } catch (IOException | RuntimeException e) {
            LOGGER.error("{} statement rollback failed: {}", context.operation, e.getMessage());
            return new DieselException(context.operation + " rollback failed: " + e.getMessage(), e);
        }
        return null;
    }

    private void rollbackExplicitBulkRows(BulkLoadContext context) throws IOException {
        Transaction transaction = context.transaction;
        transaction.getUndoLog().rollbackToMarker(this, context.marker);
        Set<Integer> after = transaction.getModifiedRows().get(context.tableName);
        List<Integer> added = new ArrayList<>();
        if (after != null) {
            for (Integer rowIndex : after) {
                if (!context.modifiedRowsBefore.contains(rowIndex)) {
                    added.add(rowIndex);
                }
            }
        }
        added.sort(Collections.reverseOrder());
        for (Integer rowIndex : added) {
            if (rowIndex < context.table.rowMirror().size()) {
                Map<String, Object> preImage = new HashMap<>(context.table.rowMirror().get(rowIndex));
                DeleteQuery.appendDeleteWal(context.table, transaction.getTxid(), rowIndex, preImage);
                context.table.removeRow(rowIndex);
            }
        }
    }

    /**
     * Prompt 4 #156: server-side COPY FROM/TO. STDIN/STDOUT targets are parsed
     * for protocol clients but can only be executed through the libpq handler.
     */
    private Object executeCopy(CopyQuery copy, Transaction currentTransaction) {
        if (copy.getTarget() != CopyQuery.Target.FILE) {
            throw new DieselException(SQL_COPY_PREFIX + (copy.isFrom() ? "FROM STDIN" : "TO STDOUT")
                    + " requires a libpq client; embedded execution only supports file paths");
        }
        String tableName = copy.getTableName();
        Table table = getTableForQuery(tableName, currentTransaction);
        if (table == null) {
            throw new TableNotFoundException(ErrorMessages.TABLE_PREFIX + tableName + ErrorMessages.DOES_NOT_EXIST);
        }
        Path file = copy.getPath();
        if (copy.isFrom()) {
            return copyFrom(copy, table, tableName, currentTransaction, file);
        }
        try {
            long count = CopyToExecutor.export(table, file, copy.getOptions());
            return SQL_COPY_PREFIX + count;
        } catch (IOException e) {
            throw new DieselException("COPY TO failed: " + e.getMessage(), e);
        }
    }

    private String copyFrom(CopyQuery copy, Table table, String tableName,
                            Transaction currentTransaction, Path file) {
        if (!Files.isRegularFile(file)) {
            throw new DieselException("COPY FROM source file is not a regular file: " + file);
        }
        BulkLoadOptions options = copy.getOptions().load();
        boolean deferIndexes = options.disableIndexes();
        long total = options.progress()
                ? countBulkRows(file, copy.getOptions().header()) : -1;
        long count = executeAtomicLoad(table, tableName, currentTransaction, "COPY FROM",
                options, total, context -> {
            if (deferIndexes) {
                table.beginBulkUpdate();
            }
            try {
                return CopyFromExecutor.load(file, copy.getOptions(), table.getColumns(),
                        BulkLoader.insertSink(table, context));
            } catch (IOException e) {
                throw new DieselException("COPY FROM failed: " + e.getMessage(), e);
            } finally {
                if (deferIndexes) {
                    table.endBulkUpdate();
                }
            }
        });
        return SQL_COPY_PREFIX + count;
    }

    /**
     * Prompt 4 #156: executes a COPY FROM STDIN received over libpq. The SQL
     * has already been parsed by the handler; the buffered CopyData rows are
     * replayed through the same atomic load wrapper as file-based COPY FROM.
     */
    Object executeCopyStream(CopyQuery copy, BufferedReader input) {
        if (copy.getDirection() != CopyQuery.Direction.FROM
                || copy.getTarget() != CopyQuery.Target.STDIN) {
            throw new DieselException("COPY stream execution requires COPY FROM STDIN");
        }
        String tableName = copy.getTableName();
        Table table = getTableForQuery(tableName, null);
        if (table == null) {
            throw new TableNotFoundException(ErrorMessages.TABLE_PREFIX + tableName + ErrorMessages.DOES_NOT_EXIST);
        }
        BulkLoadOptions options = copy.getOptions().load();
        boolean deferIndexes = options.disableIndexes();
        long count = executeAtomicLoad(table, tableName, null, "COPY FROM STDIN",
                options, -1, context -> {
            if (deferIndexes) {
                table.beginBulkUpdate();
            }
            try {
                return CopyFromExecutor.loadStream(input, "stdin", copy.getOptions(), table.getColumns(),
                        BulkLoader.insertSink(table, context));
            } catch (IOException e) {
                throw new DieselException("COPY FROM STDIN failed: " + e.getMessage(), e);
            } finally {
                if (deferIndexes) {
                    table.endBulkUpdate();
                }
            }
        });
        return SQL_COPY_PREFIX + count;
    }

    /**
     * Prompt 4 #156: streams COPY TO STDOUT rows into the libpq CopyData sink.
     */
    Object exportCopyStream(CopyQuery copy, java.util.function.Consumer<String> lines) {
        if (copy.getDirection() != CopyQuery.Direction.TO
                || copy.getTarget() != CopyQuery.Target.STDOUT) {
            throw new DieselException("COPY stream export requires COPY TO STDOUT");
        }
        Table table = getTableForQuery(copy.getTableName(), null);
        if (table == null) {
            throw new TableNotFoundException(ErrorMessages.TABLE_PREFIX + copy.getTableName()
                    + ErrorMessages.DOES_NOT_EXIST);
        }
        try {
            return SQL_COPY_PREFIX + CopyToExecutor.exportStream(table, copy.getOptions(), lines);
        } catch (IOException e) {
            throw new DieselException("COPY TO STDOUT failed: " + e.getMessage(), e);
        }
    }

    /**
     * Starts a private MVCC transaction for a statement-level atomic operation
     * (BULK INSERT). Mirrors BEGIN TRANSACTION but does not change auto-commit.
     */
    private Transaction beginInternalTransaction() {
        UUID transactionId = beginTransaction(defaultIsolationLevel);
        Transaction transaction = activeTransactions.get(transactionId);
        if (isWALEnabled() && asyncWALWriter != null && transaction.getTxid() > 0) {
            try {
                asyncWALWriter.appendAsync(transaction.getTxid(), WALOpcode.BEGIN, null, null).get();
            } catch (Exception e) {
                activeTransactions.remove(transactionId);
                txStatusTracker.markAborted(transaction.getTxid());
                throw new TransactionException("BULK INSERT transaction begin failed due to WAL error: "
                        + e.getMessage());
            }
        }
        return transaction;
    }

    /** Registers a progress listener for the next BULK INSERT / COPY FROM (prompt4 #157). */
    public void setBulkProgressListener(BulkProgressReporter.Listener listener) {
        this.bulkProgressListener = listener;
    }

    public void clearBulkProgressListener() {
        this.bulkProgressListener = null;
    }

    /** BULK STATUS (prompt4 #157): last load's progress and bad-row report. */
    private Object executeBulkStatus() {
        BulkProgressReporter.Snapshot snapshot = BulkProgressReporter.last();
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("STATE", snapshot.state);
        row.put("ROWS_TOTAL", snapshot.rowsTotal);
        row.put("ROWS_LOADED", snapshot.rowsLoaded);
        row.put("ROWS_SKIPPED", BulkErrorHandler.lastSkipped());
        row.put("PROGRESS_PERCENT", snapshot.percent);
        row.put("BATCH_COMMITS", BulkBatchCommitter.lastCommitCount());
        row.put("LAST_ERROR", snapshot.lastError);
        row.put("BAD_ROWS", BulkErrorHandler.lastReport());
        return List.of(row);
    }

    /** FLUSH CACHE [table] (prompt4 #154): drops cached SELECT results, all or one table's. */
    private Object executeFlushCache(FlushCacheQuery flushQuery) {
        String tableName = flushQuery.getTableName();
        if (tableName == null) {
            int removed = queryResultCache.invalidateAll();
            return "Query result cache flushed (" + removed + " entries removed)";
        }
        int removed = queryResultCache.invalidateTable(tableName);
        return "Query result cache flushed for " + tableName + " (" + removed + " entries removed)";
    }

    private Object executeBeginTransaction(BeginTransactionQuery beginQuery, Transaction currentTransaction) {
        if (currentTransaction != null && currentTransaction.isActive()) {
            throw new TransactionException("Another transaction is already active for this client");
        }
        IsolationLevel isolationLevel = Objects.requireNonNullElse(beginQuery.getIsolationLevel(), defaultIsolationLevel);
        Transaction transaction = new Transaction(this, isolationLevel);
        UUID newTransactionId = transaction.getTransactionId();
        
        // MVCC: allocate txid and register with status tracker
        long txid = txStatusTracker.registerTransaction();
        long snapshotTxid = txid; // Snapshot of txid counter at BEGIN
        long snapshotCsn = txStatusTracker.getCurrentCommitCsn(); // Snapshot of commit CSN counter at BEGIN
        
        // Set MVCC fields using package-private setters
        transaction.setTxid(txid);
        transaction.setSnapshotTxid(snapshotTxid);
        transaction.setSnapshotCsn(snapshotCsn);
        
        // MVCC SSI: begin tracking for SERIALIZABLE transactions
        if (isolationLevel == IsolationLevel.SERIALIZABLE) {
            conflictDetector.beginTracking(txid, snapshotCsn);
        }
        
        activeTransactions.put(newTransactionId, transaction);
        for (Map.Entry<String, Table> entry : tables.entrySet()) {
            transaction.snapshotTable(entry.getKey(), entry.getValue());
        }
        // WAL: BEGIN makes the txid visible to the analysis phase (prompt4 #19).
        // Failure here aborts the BEGIN: a transaction without a begin record
        // would be indistinguishable from legacy DML-without-BEGIN on recovery.
        if (isWALEnabled() && asyncWALWriter != null && txid > 0) {
            try {
                asyncWALWriter.appendAsync(txid, WALOpcode.BEGIN, null, null).get();
            } catch (Exception e) {
                activeTransactions.remove(newTransactionId);
                txStatusTracker.markAborted(txid);
                throw new TransactionException("Transaction begin failed due to WAL error: " + e.getMessage());
            }
        }
        setAutoCommit(false);
        return ErrorMessages.TRANSACTION_STARTED + newTransactionId;
    }

    private Object executeCommit(Transaction currentTransaction, UUID transactionId) {
        if (currentTransaction == null || !currentTransaction.isActive()) {
            throw new TransactionException("No active transaction to commit");
        }
        checkCommitConflicts(currentTransaction);

        // MVCC: record the commit CSN BEFORE the table changes are published and
        // persisted so concurrent readers only ever observe fully-formed rows
        long commitCsn = 0;
        if (currentTransaction.getTxid() > 0) {
            commitCsn = txStatusTracker.markCommitted(currentTransaction.getTxid());
        }

        // Write COMMIT record to WAL if enabled
        recordWalCommit(currentTransaction, transactionId, commitCsn);
        // Synchronous replication: wait for standby acknowledgments if enabled
        awaitSyncReplication(currentTransaction, transactionId);

        tombstoneDeletedRows(currentTransaction, commitCsn);
        persistModifiedTables(currentTransaction.getModifiedTables(), true);
        sequenceManager.persistIfDirty();
        recordMaterializedViewDeltas(currentTransaction, commitCsn);
        refreshMaterializedViewsOnCommit(currentTransaction, transactionId);
        // Stamp every changed row with the commit CSN so snapshot readers can
        // tell committed-before-snapshot from committed-after (read-your-writes
        // stays intact: the owning transaction sees current values anyway).
        stampModifiedRows(currentTransaction, commitCsn);
        // Prompt4 #138: bulk (idempotent) visibility-map refresh for the rows
        // this transaction touched — COMMIT makes their pages all-committed.
        refreshVisibilityMapOnCommit(currentTransaction, commitCsn);
        // The undo log is only needed until COMMIT or ROLLBACK resolves it.
        clearUndoLogAfterCommit(currentTransaction);
        // MVCC SSI: check for rw-conflicts at commit for SERIALIZABLE transactions
        if (currentTransaction.getIsolationLevel() == IsolationLevel.SERIALIZABLE) {
            noteSsiCommit(currentTransaction, commitCsn);
        }

        // Clear savepoints (they die with the transaction)
        currentTransaction.clearSavepoints();

        currentTransaction.setInactive();
        activeTransactions.remove(transactionId);
        setAutoCommit(false);
        // Prompt4 #154: a commit publishes rows invisible to concurrent cached
        // SELECTs, so drop the result cache conservatively.
        queryResultCache.invalidateAll();
        return ErrorMessages.TRANSACTION_COMMITTED;
    }

    private void recordWalCommit(Transaction currentTransaction, UUID transactionId, long commitCsn) {
        if (!isWALEnabled() || groupCoordinator == null) {
            return;
        }
        try {
            // Serialize commit payload: txid, commitCsn, modified tables summary
            byte[] payload = serializeCommitPayload(currentTransaction, commitCsn);
            // Submit to group coordinator for durability according to policy
            CompletableFuture<WALEntry> commitFuture = groupCoordinator.submitCommit(
                currentTransaction.getTxid(), WALOpcode.COMMIT, null, payload);

            // Wait for durability (this implements the fsync policy)
            commitFuture.get(); // Blocks until durable per policy

            final long txid = currentTransaction.getTxid();
            final long finalCsn = commitCsn;
            LOGGER.debug("WAL commit recorded for txid={}, csn={}",
                txid, finalCsn);
        } catch (Exception e) {
            // WAL write failed: abort the commit (no durability = no commit)
            final long txid = currentTransaction.getTxid();
            final Exception finalE = e;
            LOGGER.error("WAL commit failed for txid={}, aborting transaction: {}", txid, finalE.getMessage());
            abortCommit(currentTransaction, transactionId);
            throw new TransactionException("Transaction commit failed due to WAL error: " + e.getMessage());
        }
    }

    private void awaitSyncReplication(Transaction currentTransaction, UUID transactionId) {
        SyncReplicationCoordinator syncCoordinator = getSyncReplicationCoordinator();
        if (syncCoordinator == null) {
            return;
        }
        long commitLsn = getLastCommitLsn(); // Get the LSN of the commit record
        if (syncCoordinator.submitCommit(currentTransaction, commitLsn)) {
            return;
        }
        // Synchronous replication failed: abort the commit
        final long txid = currentTransaction.getTxid();
        LOGGER.error("Synchronous replication failed for txid={}, aborting transaction", txid);
        abortCommit(currentTransaction, transactionId);
        throw new TransactionException("Transaction commit failed due to synchronous replication timeout");
    }

    private void abortCommit(Transaction currentTransaction, UUID transactionId) {
        // Rollback transaction state
        try {
            currentTransaction.getUndoLog().clear();
        } catch (IOException ioException) {
            LOGGER.warn("Failed to cleanup undo log during abort", ioException);
        }
        currentTransaction.setInactive();
        activeTransactions.remove(transactionId);
        setAutoCommit(false);
    }

    // Tombstone deleted rows now: MVCC deletes must not touch the physical
    // row until COMMIT (undo would be impossible afterwards), but the
    // version metadata is transient — without this tombstone the delete
    // would be lost on restart. Readers with a pre-commit snapshot still
    // see the row because isRowVisibleToReader applies the MVCC rules to
    // tombstones carrying an MVCC xmax.
    private void tombstoneDeletedRows(Transaction currentTransaction, long commitCsn) {
        for (Map.Entry<String, Set<Integer>> entry : currentTransaction.getDeletedRows().entrySet()) {
            Table table = getTableForCommit(entry.getKey(), currentTransaction);
            if (table == null) {
                continue;
            }
            for (Integer rowIndex : entry.getValue()) {
                table.markDeleted(rowIndex);
                // Resolve the row's pending delete: clear the uncommitted
                // flags (only modifiedRows were stamped before, leaving
                // deleted rows permanently "pending" — which froze compaction
                // and unique-slot recycling) and stamp the commit CSN.
                table.markRowCommitted(rowIndex, commitCsn);
            }
        }
    }

    private void stampModifiedRows(Transaction currentTransaction, long commitCsn) {
        for (Map.Entry<String, Set<Integer>> entry : currentTransaction.getModifiedRows().entrySet()) {
            Table table = getTableForCommit(entry.getKey(), currentTransaction);
            if (table == null) {
                continue;
            }
            for (Integer rowIndex : entry.getValue()) {
                table.markRowCommitted(rowIndex, commitCsn);
            }
        }
    }

    private void clearUndoLogAfterCommit(Transaction currentTransaction) {
        try {
            currentTransaction.getUndoLog().clear();
        } catch (java.io.IOException e) {
            LOGGER.warn("Failed to clean up undo log after COMMIT", e);
        }
    }

    private void noteSsiCommit(Transaction currentTransaction, long commitCsn) {
        // Build writeSet for conflict detection
        Map<String, Set<Integer>> writeSet = new HashMap<>();
        for (Map.Entry<String, Set<Integer>> entry : currentTransaction.getModifiedRows().entrySet()) {
            writeSet.put(entry.getKey(), new HashSet<>(entry.getValue()));
        }
        for (Map.Entry<String, Set<Integer>> entry : currentTransaction.getDeletedRows().entrySet()) {
            writeSet.computeIfAbsent(entry.getKey(), k -> new HashSet<>()).addAll(entry.getValue());
        }
        conflictDetector.noteCommit(
            currentTransaction.getTxid(),
            commitCsn,
            writeSet
        );
    }

    /**
     * Serializes commit payload for WAL entry.
     *
     * <p>The encoding lives in {@link diesel.wal.CommitPayload} so the ARIES
     * redo phase (prompt 4 #18) replays commits with the exact writer format.
     * The commit wall-clock time is stamped into the payload for PITR
     * (prompt 4 #43): a point-in-time restore replays exactly the commits
     * whose timestamp is at or before the restore target.
     *
     * @param transaction the committing transaction
     * @param commitCsn the commit sequence number
     * @return serialized payload bytes
     */
    private byte[] serializeCommitPayload(Transaction transaction, long commitCsn) {
        try {
            return CommitPayload.serialize(transaction.getTxid(), commitCsn,
                    transaction.getModifiedRows(), transaction.getDeletedRows(),
                    System.currentTimeMillis());
        } catch (IOException e) {
            throw new RuntimeException("Failed to serialize commit payload", e);
        }
    }

    /**
     * Resolves the live table for a commit-time row update: prefers the shared
     * table registered by the transaction (identical for MVCC paths), falling
     * back to the current registry for tables registered by name only.
     *
     * @param tableName   the table holding the changed rows
     * @param transaction the committing transaction
     * @return the table, or null when it no longer exists
     */
    private Table getTableForCommit(String tableName, Transaction transaction) {
        Table registered = transaction.getModifiedTables().get(tableName);
        if (registered != null) {
            return registered;
        }
        return getTable(tableName);
    }

    /** Prompt4 #138: refresh visibility maps for every row committed by a transaction. */
    private void refreshVisibilityMapOnCommit(Transaction transaction, long commitCsn) {
        for (Map.Entry<String, Set<Integer>> entry : transaction.getDeletedRows().entrySet()) {
            Table table = getTableForCommit(entry.getKey(), transaction);
            if (table != null) {
                table.markRowsCommitted(entry.getValue(), commitCsn);
            }
        }
        for (Map.Entry<String, Set<Integer>> entry : transaction.getModifiedRows().entrySet()) {
            Table table = getTableForCommit(entry.getKey(), transaction);
            if (table != null) {
                table.markRowsCommitted(entry.getValue(), commitCsn);
            }
        }
    }

    /** Prompt4 #138: clear pending page flags for every row an abort rolls back. */
    private void refreshVisibilityMapOnAbort(Transaction transaction) {
        for (Map.Entry<String, Set<Integer>> entry : transaction.getDeletedRows().entrySet()) {
            Table table = getTableForCommit(entry.getKey(), transaction);
            if (table != null) {
                table.markRowsAborted(entry.getValue());
            }
        }
        for (Map.Entry<String, Set<Integer>> entry : transaction.getModifiedRows().entrySet()) {
            Table table = getTableForCommit(entry.getKey(), transaction);
            if (table != null) {
                table.markRowsAborted(entry.getValue());
            }
        }
    }

    private void checkCommitConflicts(Transaction currentTransaction) {
        for (Map.Entry<String, Table> entry : currentTransaction.getModifiedTables().entrySet()) {
            String tableName = entry.getKey();
            Table modifiedTable = entry.getValue();
            if (modifiedTable != null) {
                Table sharedTable = tables.get(tableName);
                // MVCC transactions modify the shared table in place, so a
                // version change is their own doing — only a CoW copy (batch)
                // can still be compared against the BEGIN-time version.
                if (sharedTable != null && modifiedTable != sharedTable) {
                    Long snapshotVersion = currentTransaction.getSnapshotVersions().get(tableName);
                    if (snapshotVersion != null && sharedTable.getVersion() != snapshotVersion) {
                        throw new TransactionException(
                            "Write-write conflict on table " + tableName
                            + ": shared table version changed from " + snapshotVersion
                            + " to " + sharedTable.getVersion() + " since transaction began");
                    }
                }
            }
        }
    }

    private Object executeRollback(Transaction currentTransaction, UUID transactionId) {
        if (currentTransaction == null || !currentTransaction.isActive()) {
            throw new TransactionException("No active transaction to rollback");
        }
        
        // MVCC: hide the transaction's rows from every reader first, then apply
        // the undo log in reverse so the shared tables return to their
        // pre-BEGIN state (inserts removed, updates restored).
        if (currentTransaction.getTxid() > 0) {
            txStatusTracker.markAborted(currentTransaction.getTxid());
            // Prompt4 #138: cleared pending flags — the aborted rows stay
            // invisible through TxStatusTracker, so their pages are committed.
            refreshVisibilityMapOnAbort(currentTransaction);
            // WAL: ABORT removes the txid from the recovery active set so a
            // later crash does not undo an already-rolled-back transaction.
            if (isWALEnabled() && asyncWALWriter != null) {
                try {
                    asyncWALWriter.appendAsync(currentTransaction.getTxid(), WALOpcode.ABORT, null, null).get();
                } catch (Exception e) {
                    LOGGER.warn("WAL ABORT record failed (rollback continues): " + e.getMessage());
                }
            }
        }
        currentTransaction.rollback();
        
        // MVCC SSI: cleanup tracking for SERIALIZABLE transactions
        if (currentTransaction.getIsolationLevel() == IsolationLevel.SERIALIZABLE) {
            conflictDetector.noteRollback(currentTransaction.getTxid());
        }
        
        activeTransactions.remove(transactionId);
        setAutoCommit(false);
        // Prompt4 #154: rollback restores rows, invalidating any results cached
        // after the DML statements ran inside the transaction.
        queryResultCache.invalidateAll();
        return ErrorMessages.TRANSACTION_ROLLED_BACK;
    }

    /**
     * Executes SAVEPOINT name: creates a savepoint marker in the undo log.
     */
    private Object executeSavepoint(SavepointQuery savepointQuery, Transaction currentTransaction) {
        if (currentTransaction == null || !currentTransaction.isActive()) {
            throw new TransactionException("No active transaction to create savepoint");
        }
        
        String name = savepointQuery.getSavepointName().toUpperCase();
        // Create bookkeeping snapshot and savepoint
        Transaction.BookkeepingSnapshot snapshot = currentTransaction.snapshotBookkeeping();
        Savepoint savepoint = currentTransaction.getSavepointManager()
                .createSavepoint(name, snapshot.modifiedRows(), snapshot.deletedRows());
        
        // Append savepoint marker to undo log
        currentTransaction.getUndoLog().appendSavepointMarker(name);
        
        // Write WAL SAVEPOINT record
        if (isWALEnabled() && asyncWALWriter != null) {
            try {
                byte[] payload = SavepointPayload.serialize(name, savepoint.getSequence());
                asyncWALWriter.appendAsync(currentTransaction.getTxid(), WALOpcode.SAVEPOINT, null, payload).get();
            } catch (Exception e) {
                LOGGER.warn("WAL SAVEPOINT record failed: " + e.getMessage());
                // Continue: savepoint created in memory and undo log
            }
        }
        
        return ErrorMessages.SAVEPOINT_CREATED + name;
    }

    /**
     * Executes ROLLBACK TO SAVEPOINT name: rolls back to the specified savepoint.
     */
    private Object executeRollbackToSavepoint(RollbackToSavepointQuery rollbackQuery, Transaction currentTransaction) {
        if (currentTransaction == null || !currentTransaction.isActive()) {
            throw new TransactionException("No active transaction to rollback");
        }
        
        String name = rollbackQuery.getSavepointName().toUpperCase();
        NestedSavepointStack.RollbackResult result = currentTransaction.getSavepointManager()
                .rollbackToSavepoint(name);
        
        // Apply undo records to the savepoint
        try {
            int appliedCount = currentTransaction.getUndoLog()
                    .rollbackToMarker(this, name);
            LOGGER.info("Applied " + appliedCount + " undo records to rollback to savepoint: " + name);
        } catch (IOException e) {
            throw new RuntimeException("Failed to rollback to savepoint: " + name, e);
        }
        
        // Restore bookkeeping from savepoint snapshot
        currentTransaction.restoreBookkeeping(
                new Transaction.BookkeepingSnapshot(
                        result.getTarget().getModifiedSnapshot(), 
                        result.getTarget().getDeletedSnapshot()));
        // Prompt4 #154: undoing to a savepoint changes visible rows.
        queryResultCache.invalidateAll();
        
        // Write WAL RELEASE records for invalidated savepoints
        if (isWALEnabled() && asyncWALWriter != null) {
            try {
                for (Savepoint invalidated : result.getInvalidated()) {
                    byte[] payload = SavepointPayload.serialize(invalidated.getName());
                    asyncWALWriter.appendAsync(currentTransaction.getTxid(), WALOpcode.RELEASE_SAVEPOINT, null, payload).get();
                }
            } catch (Exception e) {
                LOGGER.warn("WAL RELEASE_SAVEPOINT records failed: " + e.getMessage());
                // Continue: savepoint stack updated in memory
            }
        }
        
        return ErrorMessages.SAVEPOINT_ROLLED_BACK + name;
    }

    /**
     * Executes RELEASE SAVEPOINT name: releases the savepoint and its descendants.
     */
    private Object executeReleaseSavepoint(ReleaseSavepointQuery releaseQuery, Transaction currentTransaction) {
        if (currentTransaction == null || !currentTransaction.isActive()) {
            throw new TransactionException("No active transaction to release savepoint");
        }
        
        String name = releaseQuery.getSavepointName().toUpperCase();
        List<Savepoint> released = currentTransaction.getSavepointManager().releaseSavepoint(name);
        
        // Write WAL RELEASE records
        if (isWALEnabled() && asyncWALWriter != null) {
            try {
                for (Savepoint savepoint : released) {
                    byte[] payload = SavepointPayload.serialize(savepoint.getName());
                    asyncWALWriter.appendAsync(currentTransaction.getTxid(), WALOpcode.RELEASE_SAVEPOINT, null, payload).get();
                }
            } catch (Exception e) {
                LOGGER.warn("WAL RELEASE_SAVEPOINT records failed: " + e.getMessage());
                // Continue: savepoint stack updated in memory
            }
        }
        
        return ErrorMessages.SAVEPOINT_RELEASED + name;
    }

    private Object executeBatchQuery(BatchQuery batchQuery, Transaction currentTransaction, UUID transactionId) {
        if (batchQuery.getMode() == BatchQuery.Mode.BEGIN_BATCH) {
            return executeBeginBatch(currentTransaction);
        } else {
            return executeEndBatch(currentTransaction, transactionId);
        }
    }

    private Object executeBeginBatch(Transaction currentTransaction) {
        if (currentTransaction != null && currentTransaction.isActive()) {
            throw new TransactionException("Another transaction is already active for this client");
        }
        Transaction transaction = new Transaction(this, defaultIsolationLevel);
        transaction.setBatchMode(true);
        UUID newTransactionId = transaction.getTransactionId();
        activeTransactions.put(newTransactionId, transaction);
        for (Map.Entry<String, Table> entry : tables.entrySet()) {
            transaction.snapshotTable(entry.getKey(), entry.getValue());
        }
        setAutoCommit(false);
        return "Batch started: " + newTransactionId;
    }

    private Object executeEndBatch(Transaction currentTransaction, UUID transactionId) {
        if (currentTransaction == null || !currentTransaction.isActive()) {
            throw new TransactionException("No active batch to end");
        }
        if (!currentTransaction.isBatchMode()) {
            throw new TransactionException("Current transaction is not a batch");
        }
        checkBatchWriteWriteConflicts(currentTransaction);
        flushBatchDeferredIndexes(currentTransaction, transactionId);
        persistModifiedTables(currentTransaction.getModifiedTables(), true);
        currentTransaction.setInactive();
        activeTransactions.remove(transactionId);
        setAutoCommit(false);
        return "Batch committed";
    }

    private void checkBatchWriteWriteConflicts(Transaction currentTransaction) {
        for (Map.Entry<String, Table> entry : currentTransaction.getModifiedTables().entrySet()) {
            String tableName = entry.getKey();
            Table modifiedTable = entry.getValue();
            if (modifiedTable != null) {
                Table sharedTable = tables.get(tableName);
                if (sharedTable != null) {
                    Long snapshotVersion = currentTransaction.getSnapshotVersions().get(tableName);
                    if (snapshotVersion != null && sharedTable.getVersion() != snapshotVersion) {
                        throw new TransactionException(
                            "Write-write conflict on table " + tableName
                            + ": shared table version changed from " + snapshotVersion
                            + " to " + sharedTable.getVersion() + " since batch began");
                    }
                }
            }
        }
    }

    private void flushBatchDeferredIndexes(Transaction currentTransaction, UUID transactionId) {
        currentTransaction.getModifiedTables().entrySet().stream()
                .filter(e -> e.getValue() != null)
                .forEach(entry -> {
                    try {
                        entry.getValue().flushDeferredIndexUpdates();
                    } catch (RuntimeException e) {
                        currentTransaction.setInactive();
                        activeTransactions.remove(transactionId);
                        setAutoCommit(false);
                        throw new TransactionException("Batch failed: " + e.getMessage());
                    }
                });
    }

    private Object executeCreateTable(CreateTableQuery createQuery) {
        createTable(createQuery.getTableName(), createQuery.getColumns(), createQuery.getColumnTypes(),
                createQuery.getPrimaryKeyColumn(), createQuery.getColumnCollations(),
                createQuery.getPartitionInfo(), createQuery.getForeignKeys(),
                createQuery.getCheckConstraints(), createQuery.getNotNullColumns(),
                createQuery.getDefaultExpressions(), createQuery.getNotNullConstraintNames(),
                createQuery.getDefaultConstraintNames(), createQuery.getTablespaceName());
        Table table = getTable(createQuery.getTableName());
        for (Map.Entry<String, Sequence> entry : createQuery.getSequences().entrySet()) {
            table.getSequences().put(entry.getKey(), entry.getValue());
        }
        return "Table created successfully";
    }

    /** Runs a view's defining SELECT without rewriting it back onto the view. */
    public Object executeMaterializedViewDefinitionQuery(String selectSql, UUID transactionId) {
        MV_QUERY_REWRITE_SUPPRESSED.set(Boolean.TRUE);
        try {
            return executeQuery(selectSql, transactionId);
        } finally {
            MV_QUERY_REWRITE_SUPPRESSED.set(Boolean.FALSE);
        }
    }

    private List<String> materializedViewColumns(String viewName) {
        Table table = getTable(viewName);
        return table == null ? List.of() : table.getColumns();
    }

    private boolean isMaterializedViewUsable(MaterializedViewDefinition definition) {
        return ConfigLoader.getMaterializedViewRewriteAllowStale()
                || !materializedViewDeltaJournal.hasPending(definition.getSourceTables(),
                        definition.getLastRefreshCsn());
    }

    /** Column names of an empty materialized-view SELECT, taken from its plan. */
    public List<String> inferMaterializedViewColumns(String selectSql) {
        try {
            Query<?> parsed = new QueryParser().parse(selectSql, this);
            if (parsed instanceof SelectQuery select) {
                List<String> columns = select.getColumns();
                if (!columns.isEmpty()) {
                    return new ArrayList<>(columns);
                }
            }
        } catch (RuntimeException ignored) {
            // Fall through to the generic column below.
        }
        return List.of("RESULT");
    }

    /**
     * Prompt4 #94: materializes the defining SELECT into an ordinary table and
     * records the view metadata in the catalog.
     */
    public Object createMaterializedView(CreateMaterializedViewQuery query) {
        String viewName = query.getViewName();
        if (tables.containsKey(viewName)) {
            throw new IllegalArgumentException(ErrorMessages.TABLE_PREFIX + viewName + ALREADY_EXISTS_SUFFIX);
        }
        MaterializedViewDefinition definition = new MaterializedViewDefinition(
                viewName, query.getSelectSql(), query.getPolicy(), query.getRefreshInterval());
        MaterializedViewRefresher refresher = new MaterializedViewRefresher(this);
        List<Map<String, Object>> rows = refresher.collectRows(query.getSelectSql());
        List<String> columns = refresher.inferColumns(query.getSelectSql(), rows);
        Map<String, Class<?>> types = MaterializedViewRefresher.inferTypes(rows, columns);
        createTable(viewName, columns, types, null, Map.of(), null,
                List.of(), List.of(), Set.of(), Map.of(), Map.of(), Map.of());
        CatalogSchema schema = catalog.getTableSchema(viewName);
        if (schema != null) {
            schema.setMaterializedView(true);
            schema.setMaterializedViewDefinition(query.getSelectSql());
            schema.setMaterializedViewRefreshPolicy(definition.getPolicy().name());
            schema.setMaterializedViewRefreshInterval(definition.getRefreshInterval());
            catalog.updateTableSchema(schema);
        }
        materializedViewManager.register(definition);
        long refreshCsn = materializedViewDeltaJournal.latestSeq(definition.getSourceTables());
        definition.setLastRefreshCsn(refreshCsn);
        updateMaterializedViewCursor(viewName, refreshCsn);
        if (definition.getPolicy() == RefreshPolicy.EVERY) {
            materializedViewRefreshScheduler.schedule(viewName, definition.getRefreshInterval());
        }
        replaceMaterializedViewRows(getTable(viewName), rows);
        invalidateCaches();
        return "Materialized view created successfully";
    }

    /** Prompt4 #100: registers a non-materialized view and persists its SQL in DIESEL_VIEWS. */
    public Object createView(CreateViewQuery query) {
        String viewName = query.getViewName();
        String key = ViewDefinition.key(viewName);
        for (String existing : tables.keySet()) {
            if (existing.equalsIgnoreCase(viewName)) {
                throw new IllegalArgumentException(ErrorMessages.TABLE_PREFIX + viewName + ALREADY_EXISTS_SUFFIX);
            }
        }
        ViewDefinition definition = new ViewDefinition(viewName, query.getSelectSql());
        if (viewRegistry.isView(viewName) && !query.isOrReplace()) {
            throw new IllegalArgumentException("View " + viewName + ALREADY_EXISTS_SUFFIX);
        }
        for (String source : definition.getSourceTables()) {
            if (source.equals(key) || viewDependsOn(source, key, new HashSet<>())) {
                throw new IllegalArgumentException("CREATE VIEW " + viewName + " would create a view cycle");
            }
        }
        viewRegistry.register(definition);
        persistViews();
        invalidateCaches();
        return query.isOrReplace() ? "View replaced successfully" : "View created successfully";
    }

    public Object dropView(DropViewQuery query) {
        String key = ViewDefinition.key(query.getViewName());
        if (!viewRegistry.isView(key)) {
            if (query.isIfExists()) {
                return "View does not exist: " + query.getViewName();
            }
            throw new ViewNotFoundException("View " + query.getViewName() + DOES_NOT_EXIST_SUFFIX);
        }
        viewRegistry.remove(key);
        persistViews();
        invalidateCaches();
        return "View dropped successfully";
    }

    private boolean viewDependsOn(String viewName, String target, Set<String> visiting) {
        String key = ViewDefinition.key(viewName);
        if (key.equals(target)) {
            return true;
        }
        if (!visiting.add(key)) {
            return false;
        }
        ViewDefinition definition = viewRegistry.getView(key);
        if (definition == null) {
            return false;
        }
        for (String source : definition.getSourceTables()) {
            if (viewRegistry.isView(source) && viewDependsOn(source, target, visiting)) {
                return true;
            }
        }
        return false;
    }

    private Table ensureViewsTable() {
        Table views = tables.get(ViewRegistry.VIEWS_TABLE);
        if (views == null) {
            synchronized (this) {
                views = tables.get(ViewRegistry.VIEWS_TABLE);
                if (views == null) {
                    ensureSystemTable(ViewRegistry.VIEWS_TABLE,
                            List.of(ViewRegistry.VIEW_NAME_COLUMN, ViewRegistry.VIEW_SQL_COLUMN),
                            ViewRegistry.VIEW_NAME_COLUMN);
                    views = tables.get(ViewRegistry.VIEWS_TABLE);
                }
            }
        }
        return views;
    }

    private void persistViews() {
        Table views = ensureViewsTable();
        List<Map<String, Object>> rows = new ArrayList<>();
        for (ViewDefinition definition : viewRegistry.getAllViews()) {
            Map<String, Object> row = new HashMap<>();
            row.put(ViewRegistry.VIEW_NAME_COLUMN, definition.key());
            row.put(ViewRegistry.VIEW_SQL_COLUMN, definition.persistedSelectSql());
            rows.add(row);
        }
        views.replaceRowsAtomically(rows);
        views.saveToFile(ViewRegistry.VIEWS_TABLE);
    }

    private void loadViewsFromSystemTable() {
        Table views = tables.get(ViewRegistry.VIEWS_TABLE);
        if (views == null) {
            return;
        }
        for (Map<String, Object> row : views.getLiveRows()) {
            Object name = row.get(ViewRegistry.VIEW_NAME_COLUMN);
            Object sql = row.get(ViewRegistry.VIEW_SQL_COLUMN);
            if (name instanceof String viewName && sql instanceof String selectSql
                    && !viewName.isEmpty() && !selectSql.isEmpty()) {
                viewRegistry.register(new ViewDefinition(viewName, selectSql));
            }
        }
    }

    /** Prompt4 #119: registers a row-level security policy and persists it in DIESEL_RLS_POLICIES. */
    public Object createPolicy(CreatePolicyQuery query) {
        RowLevelSecurityPolicy policy = query.getPolicy();
        if (tables.get(RowLevelSecurityPolicy.upper(policy.getTable())) == null) {
            throw new TableNotFoundException(ErrorMessages.TABLE_PREFIX + policy.getTable()
                    + ErrorMessages.DOES_NOT_EXIST);
        }
        policyRegistry.register(policy);
        persistRlsPolicies();
        invalidateCaches();
        return "Policy created successfully";
    }

    /** Prompt4 #119: enables or disables row-level security on a table. */
    public Object setTableRls(AlterTableRlsQuery query) {
        if (tables.get(RowLevelSecurityPolicy.upper(query.getTable())) == null) {
            throw new TableNotFoundException(ErrorMessages.TABLE_PREFIX + query.getTable()
                    + ErrorMessages.DOES_NOT_EXIST);
        }
        policyRegistry.setEnabled(query.getTable(), query.isEnabled());
        persistRlsEnabled();
        invalidateCaches();
        return "Table row-level security " + (query.isEnabled() ? "enabled" : "disabled");
    }

    /** Prompt4 #120: drops a policy by name on a table, regardless of its command. */
    public Object dropPolicy(DropPolicyQuery query) {
        if (tables.get(RowLevelSecurityPolicy.upper(query.getTable())) == null) {
            throw new TableNotFoundException(ErrorMessages.TABLE_PREFIX + query.getTable()
                    + ErrorMessages.DOES_NOT_EXIST);
        }
        int removed = policyRegistry.removeByName(query.getTable(), query.getName());
        persistRlsPolicies();
        invalidateCaches();
        return removed == 0 ? "Policy not found: " + query.getName()
                : "Policy dropped: " + query.getName();
    }

    private Table ensureRlsTable(String name, List<String> columns) {
        Table table = tables.get(name);
        if (table == null) {
            synchronized (this) {
                table = tables.get(name);
                if (table == null) {
                    ensureSystemTable(name, columns, PolicyRegistry.ID_COLUMN);
                    table = tables.get(name);
                }
            }
        }
        // Prompt4 #120: a database created by #119 has no KIND column; add it in
        // place so legacy permissive policies remain readable and future writes
        // (including RESTRICTIVE ones) are not silently dropped on save.
        if (PolicyRegistry.POLICIES_TABLE.equals(name)
                && table != null && !table.getColumns().contains(PolicyRegistry.KIND_COLUMN)) {
            List<String> newColumns = new ArrayList<>(table.getColumns());
            newColumns.add(PolicyRegistry.KIND_COLUMN);
            Map<String, Class<?>> newTypes = new HashMap<>(table.getColumnTypes());
            newTypes.put(PolicyRegistry.KIND_COLUMN, String.class);
            table.applySchemaChange(newColumns, newTypes, "ADD COLUMN KIND STRING");
        }
        return table;
    }

    // Prompt4 #122: databases created before column grants have a 4-column
    // DIESEL_PRIVILEGES table; add the column list in place so legacy grants
    // stay table-wide instead of being silently dropped on save.
    private void ensurePrivilegeColumnsColumn() {
        Table table = tables.get(UserStoreBackend.PRIVILEGES);
        if (table == null || table.getColumns().contains(CATALOG_COLUMNS)) {
            return;
        }
        List<String> newColumns = new ArrayList<>(table.getColumns());
        newColumns.add(CATALOG_COLUMNS);
        Map<String, Class<?>> newTypes = new HashMap<>(table.getColumnTypes());
        newTypes.put(CATALOG_COLUMNS, String.class);
        table.applySchemaChange(newColumns, newTypes, "ADD COLUMN COLUMNS STRING");
        List<Map<String, Object>> current = table.getRows();
        for (int i = 0; i < current.size(); i++) {
            Map<String, Object> row = new HashMap<>(current.get(i));
            row.put(CATALOG_COLUMNS, "");
            table.updateRowInPlace(i, row);
        }
        table.saveToFile(UserStoreBackend.PRIVILEGES);
    }

    // Prompt4 #121: databases created before BYPASSRLS have a 3-column
    // DIESEL_ROLES table; add the attribute in place so role rows stay readable.
    private void ensureRoleBypassRlsColumn() {
        Table table = tables.get(UserStoreBackend.ROLES);
        if (table == null || table.getColumns().contains(CATALOG_BYPASSRLS)) {
            return;
        }
        List<String> newColumns = new ArrayList<>(table.getColumns());
        newColumns.add(CATALOG_BYPASSRLS);
        Map<String, Class<?>> newTypes = new HashMap<>(table.getColumnTypes());
        newTypes.put(CATALOG_BYPASSRLS, String.class);
        table.applySchemaChange(newColumns, newTypes, "ADD COLUMN BYPASSRLS BOOLEAN");
        for (Map<String, Object> row : table.getRows()) {
            row.put(CATALOG_BYPASSRLS, "0");
        }
        table.saveToFile(UserStoreBackend.ROLES);
    }

    private void persistRlsPolicies() {
        Table table = ensureRlsTable(PolicyRegistry.POLICIES_TABLE,
                List.of(PolicyRegistry.ID_COLUMN, PolicyRegistry.POLICY_NAME_COLUMN,
                        PolicyRegistry.TABLE_NAME_COLUMN, PolicyRegistry.COMMAND_COLUMN,
                        PolicyRegistry.EXPRESSION_COLUMN, PolicyRegistry.KIND_COLUMN));
        List<Map<String, Object>> rows = new ArrayList<>();
        for (RowLevelSecurityPolicy policy : policyRegistry.allPolicies()) {
            Map<String, Object> row = new HashMap<>();
            row.put(PolicyRegistry.ID_COLUMN, RowLevelSecurityPolicy.upper(policy.getTable())
                    + ":" + policy.getCommand() + ":" + RowLevelSecurityPolicy.upper(policy.getName()));
            row.put(PolicyRegistry.POLICY_NAME_COLUMN, policy.getName());
            row.put(PolicyRegistry.TABLE_NAME_COLUMN, policy.getTable());
            row.put(PolicyRegistry.COMMAND_COLUMN, policy.getCommand().name());
            row.put(PolicyRegistry.EXPRESSION_COLUMN, policy.getExpression());
            row.put(PolicyRegistry.KIND_COLUMN, policy.getKind().name());
            rows.add(row);
        }
        table.replaceRowsAtomically(rows);
        table.saveToFile(PolicyRegistry.POLICIES_TABLE);
    }

    private void persistRlsEnabled() {
        Table table = ensureRlsTable(PolicyRegistry.ENABLED_TABLE,
                List.of(PolicyRegistry.ID_COLUMN, PolicyRegistry.TABLE_NAME_COLUMN));
        List<Map<String, Object>> rows = new ArrayList<>();
        for (String enabled : policyRegistry.enabledTables()) {
            Map<String, Object> row = new HashMap<>();
            row.put(PolicyRegistry.ID_COLUMN, enabled);
            row.put(PolicyRegistry.TABLE_NAME_COLUMN, enabled);
            rows.add(row);
        }
        table.replaceRowsAtomically(rows);
        table.saveToFile(PolicyRegistry.ENABLED_TABLE);
    }

    private void loadRlsFromSystemTables() {
        Table policies = tables.get(PolicyRegistry.POLICIES_TABLE);
        if (policies != null) {
            List<RowLevelSecurityPolicy> loaded = new ArrayList<>();
            for (Map<String, Object> row : policies.getLiveRows()) {
                RowLevelSecurityPolicy policy = RowLevelSecurityPolicy.fromRow(row);
                if (policy != null) {
                    loaded.add(policy);
                }
            }
            policyRegistry.loadPolicies(loaded);
            ensureRlsTable(PolicyRegistry.POLICIES_TABLE,
                    List.of(PolicyRegistry.ID_COLUMN, PolicyRegistry.POLICY_NAME_COLUMN,
                            PolicyRegistry.TABLE_NAME_COLUMN, PolicyRegistry.COMMAND_COLUMN,
                            PolicyRegistry.EXPRESSION_COLUMN, PolicyRegistry.KIND_COLUMN));
        }
        Table enabled = tables.get(PolicyRegistry.ENABLED_TABLE);
        if (enabled != null) {
            List<String> loaded = new ArrayList<>();
            for (Map<String, Object> row : enabled.getLiveRows()) {
                Object name = row.get(PolicyRegistry.TABLE_NAME_COLUMN);
                if (name instanceof String s && !s.isBlank()) {
                    loaded.add(s);
                }
            }
            policyRegistry.loadEnabled(loaded);
        }
    }

    /** Prompt 4 #108: creates a named ENUM type and persists it in DIESEL_TYPES. */
    public Object createType(CreateTypeQuery query) {
        String key = query.key();
        enumTypes.put(key, query.getLabels());
        persistTypes();
        return "Type created: " + query.getName();
    }

    private Table ensureTypesTable() {
        Table types = tables.get(EnumType.TYPES_TABLE);
        if (types == null) {
            synchronized (this) {
                types = tables.get(EnumType.TYPES_TABLE);
                if (types == null) {
                    ensureSystemTable(EnumType.TYPES_TABLE,
                            List.of(EnumType.NAME_COLUMN, EnumType.VALUES_COLUMN),
                            EnumType.NAME_COLUMN);
                    types = tables.get(EnumType.TYPES_TABLE);
                }
            }
        }
        return types;
    }

    private void persistTypes() {
        Table types = ensureTypesTable();
        List<Map<String, Object>> rows = new ArrayList<>();
        for (Map.Entry<String, List<String>> entry : enumTypes.entrySet()) {
            Map<String, Object> row = new HashMap<>();
            row.put(EnumType.NAME_COLUMN, entry.getKey());
            row.put(EnumType.VALUES_COLUMN, EnumType.render(entry.getValue()));
            rows.add(row);
        }
        types.replaceRowsAtomically(rows);
        types.saveToFile(EnumType.TYPES_TABLE);
    }

    private void loadTypesFromSystemTable() {
        Table types = tables.get(EnumType.TYPES_TABLE);
        if (types == null) {
            return;
        }
        for (Map<String, Object> row : types.getLiveRows()) {
            Object name = row.get(EnumType.NAME_COLUMN);
            Object values = row.get(EnumType.VALUES_COLUMN);
            if (name instanceof String typeName && values instanceof String definition) {
                try {
                    enumTypes.put(EnumType.key(typeName), EnumType.parseLabels(definition));
                } catch (IllegalArgumentException e) {
                    LOGGER.warn("Skipping invalid ENUM definition for {}: {}", typeName, e.getMessage());
                }
            }
        }
    }

    public Object createTablespace(CreateTablespaceQuery query) {
        if (tablespaceRegistry == null) {
            throw new IllegalStateException("Tablespace registry is not initialized");
        }
        String name = query.getName();
        String algorithm = query.isExplicitEncryption() ? query.getAlgorithm()
                : ConfigLoader.getTablespaceDefaultEncryption()
                    ? EncryptionPolicy.ALGORITHM_AES_GCM : EncryptionPolicy.ALGORITHM_NONE;
        String location = query.getLocation() != null ? query.getLocation()
                : Path.of(dataDir, "tablespaces", name).toString();
        tablespaceRegistry.createTablespace(name, Path.of(location),
                diesel.storage.tablespace.TablespaceRegistry.defaultMaxFileSizeBytes(), algorithm);
        persistEncryptionPolicies();
        return "Tablespace created: " + name;
    }

    private Table ensureEncryptionTable() {
        Table encryption = tables.get(EncryptionPolicy.TABLE);
        if (encryption == null) {
            synchronized (this) {
                encryption = tables.get(EncryptionPolicy.TABLE);
                if (encryption == null) {
                    ensureSystemTable(EncryptionPolicy.TABLE,
                            List.of(EncryptionPolicy.ID_COLUMN, EncryptionPolicy.NAME_COLUMN,
                                    EncryptionPolicy.DIRECTORY_COLUMN, EncryptionPolicy.ALGORITHM_COLUMN,
                                    EncryptionPolicy.ENABLED_COLUMN),
                            EncryptionPolicy.NAME_COLUMN);
                    encryption = tables.get(EncryptionPolicy.TABLE);
                }
            }
        }
        return encryption;
    }

    private static final String TABLE_BINDING_KIND = "TABLE_BINDING";

    private void persistEncryptionPolicies() {
        Table encryption = ensureEncryptionTable();
        List<Map<String, Object>> rows = new ArrayList<>();
        if (tablespaceRegistry != null) {
            for (EncryptionPolicy policy : tablespaceRegistry.policies()) {
                rows.add(policy.toRow());
            }
        }
        for (Table table : tables.values()) {
            if (table.getTablespaceName() != null) {
                Map<String, Object> row = new HashMap<>();
                row.put(EncryptionPolicy.ID_COLUMN, "-1");
                row.put(EncryptionPolicy.NAME_COLUMN, table.getName());
                row.put(EncryptionPolicy.DIRECTORY_COLUMN, table.getTablespaceName());
                row.put(EncryptionPolicy.ALGORITHM_COLUMN, TABLE_BINDING_KIND);
                row.put(EncryptionPolicy.ENABLED_COLUMN, "true");
                rows.add(row);
            }
        }
        encryption.replaceRowsAtomically(rows);
        encryption.saveToFile(EncryptionPolicy.TABLE);
    }

    private void loadEncryptionFromSystemTable() {
        Table encryption = tables.get(EncryptionPolicy.TABLE);
        if (encryption == null || tablespaceRegistry == null) {
            return;
        }
        List<EncryptionPolicy> policies = new ArrayList<>();
        Map<String, String> bindings = new HashMap<>();
        for (Map<String, Object> row : encryption.getLiveRows()) {
            Object algorithm = row.get(EncryptionPolicy.ALGORITHM_COLUMN);
            if (TABLE_BINDING_KIND.equals(String.valueOf(algorithm))) {
                bindings.put(String.valueOf(row.get(EncryptionPolicy.NAME_COLUMN)),
                        String.valueOf(row.get(EncryptionPolicy.DIRECTORY_COLUMN)));
                continue;
            }
            try {
                policies.add(EncryptionPolicy.fromRow(row));
            } catch (RuntimeException e) {
                LOGGER.warn("Skipping invalid encryption policy row: {}", e.getMessage());
            }
        }
        for (EncryptionPolicy policy : policies) {
            tablespaceRegistry.applyPolicy(policy);
        }
        for (Map.Entry<String, String> binding : bindings.entrySet()) {
            Table table = tables.get(binding.getKey());
            if (table != null) {
                table.setTablespaceName(binding.getValue());
            }
        }
    }

    public Object createFunction(CreateFunctionQuery query) {
        SqlFunction function = query.toFunction();
        functionRegistry.register(function);
        FunctionBodyEvaluator.invalidate();
        DefaultArgument.invalidate();
        TableReturningFunction.invalidate();
        RuntimeFunctionSelectQuery.invalidateStableResults();
        persistFunctions();
        invalidateCaches();
        return "Function created: " + function.key();
    }

    public Object dropFunction(DropFunctionQuery query) {
        SqlFunction removed = functionRegistry.remove(query.getName(), query.getParameterTypes());
        FunctionBodyEvaluator.invalidate();
        DefaultArgument.invalidate();
        TableReturningFunction.invalidate();
        RuntimeFunctionSelectQuery.invalidateStableResults();
        persistFunctions();
        invalidateCaches();
        return "Function dropped: " + removed.key();
    }

    public FunctionRegistry getFunctionRegistry() {
        return functionRegistry;
    }

    public SequenceManager getSequenceManager() {
        return sequenceManager;
    }

    Table ensureSequenceTable() {
        if (!tables.containsKey(diesel.sequence.Sequence.TABLE)) {
            ensureSystemTable(diesel.sequence.Sequence.TABLE, diesel.sequence.Sequence.COLUMNS,
                    diesel.sequence.Sequence.COL_NAME);
        }
        return tables.get(diesel.sequence.Sequence.TABLE);
    }

    public ShardMap getShardMap() {
        return shardMap;
    }

    public ShardManager getShardManager() {
        ShardManager local = shardManager;
        if (local == null) {
            synchronized (this) {
                local = shardManager;
                if (local == null) {
                    local = new ShardManager(shardMap);
                    shardManager = local;
                }
            }
        }
        return local;
    }

    public Object createShardedTable(CreateShardedTableQuery query) {
        String name = query.getTableName();
        if (tables.containsKey(name)) {
            throw new IllegalArgumentException(ErrorMessages.TABLE_PREFIX + name + ALREADY_EXISTS_SUFFIX);
        }
        CreateTableQuery base = query.getBase();
        createTable(name, base.getColumns(), base.getColumnTypes(), base.getPrimaryKeyColumn(),
                base.getColumnCollations(), null, base.getForeignKeys(), base.getCheckConstraints(),
                base.getNotNullColumns(), base.getDefaultExpressions(), base.getNotNullConstraintNames(),
                base.getDefaultConstraintNames());
        List<ShardPlacement> createdPlacements;
        try {
            getShardManager().createShardedTable(query);
            createdPlacements = shardMap.get(name).getPlacements();
        } catch (RuntimeException e) {
            dropTable(name, false);
            throw e;
        }
        for (ShardPlacement placement : createdPlacements) {
            createShardProxy(placement, base);
        }
        persistShards();
        invalidateCaches();
        return "Sharded table created: " + name + " (" + query.getShardCount() + " shards)";
    }

    private void createShardProxy(ShardPlacement placement, CreateTableQuery base) {
        if (tables.containsKey(placement.getPhysicalTable())) {
            return;
        }
        createTable(placement.getPhysicalTable(), base.getColumns(), base.getColumnTypes(),
                base.getPrimaryKeyColumn(), base.getColumnCollations(), null,
                List.of(), List.of(), base.getNotNullColumns(), base.getDefaultExpressions(),
                base.getNotNullConstraintNames(), base.getDefaultConstraintNames());
    }

    public Object dropShardedTable(String tableName) {
        if (!shardMap.isSharded(tableName)) {
            throw new IllegalArgumentException("Sharded table " + tableName + DOES_NOT_EXIST_SUFFIX);
        }
        List<ShardPlacement> placements = shardMap.get(tableName).getPlacements();
        getShardManager().dropShardedTable(tableName);
        for (ShardPlacement placement : placements) {
            if (tables.containsKey(placement.getPhysicalTable())) {
                dropTable(placement.getPhysicalTable(), false);
            }
        }
        persistShards();
        dropTable(tableName, false);
        invalidateCaches();
        return "Sharded table dropped: " + tableName;
    }

    private Object executeDistributedInsert(DistributedInsertPlanner.InsertPlan plan) {
        String gid = TwoPhaseCommitCoordinator.newGid();
        ShardManager manager = getShardManager();
        List<diesel.tx.Work> works = new ArrayList<>();
        for (DistributedInsertPlanner.InsertWork work : plan.works()) {
            works.add(new diesel.tx.Work(new diesel.sharding.ShardParticipant(manager, work.placement()),
                    work.sql()));
        }
        return getTwoPhaseCoordinator().execute(gid, works);
    }

    public Object prepareTransaction(String gid, UUID transactionId) {
        Transaction transaction = transactionId == null ? null : activeTransactions.get(transactionId);
        if (transaction == null || !transaction.isActive()) {
            throw new TransactionException("No active transaction to prepare");
        }
        if (isWALEnabled() && asyncWALWriter != null && transaction.getTxid() > 0) {
            try {
                asyncWALWriter.appendAsync(transaction.getTxid(), WALOpcode.PREPARE, null,
                        gid.getBytes(StandardCharsets.UTF_8)).get();
            } catch (Exception e) {
                throw new TransactionException("Transaction prepare failed due to WAL error: " + e.getMessage());
            }
        }
        activeTransactions.remove(transactionId);
        preparedTransactions.put(gid, new PreparedTransaction(gid, transactionId, transaction));
        return ErrorMessages.TRANSACTION_PREPARED + gid;
    }

    public Object commitPreparedTransaction(String gid) {
        PreparedTransaction prepared = preparedTransactions.remove(gid);
        if (prepared == null) {
            throw new TransactionException("No prepared transaction: " + gid);
        }
        activeTransactions.put(prepared.transactionId(), prepared.transaction());
        try {
            return executeCommit(prepared.transaction(), prepared.transactionId());
        } catch (RuntimeException e) {
            activeTransactions.remove(prepared.transactionId());
            throw e;
        }
    }

    public Object rollbackPreparedTransaction(String gid) {
        PreparedTransaction prepared = preparedTransactions.remove(gid);
        if (prepared == null) {
            throw new TransactionException("No prepared transaction: " + gid);
        }
        return executeRollback(prepared.transaction(), prepared.transactionId());
    }

    public List<String> preparedGids() {
        return List.copyOf(preparedTransactions.keySet());
    }

    public List<String> recoveredPreparedGids() {
        diesel.wal.WALManager manager = getWalManager();
        if (!isWALEnabled() || manager == null) {
            return List.of();
        }
        List<String> result = new ArrayList<>();
        try {
            for (diesel.wal.WALEntry entry : manager.readAll()) {
                if (entry.getOp() == WALOpcode.PREPARE && entry.getAfterImage() != null) {
                    result.add(new String(entry.getAfterImage(), StandardCharsets.UTF_8));
                }
            }
        } catch (java.io.IOException e) {
            LOGGER.warn("Cannot read prepared transaction ids from WAL: {}", e.getMessage());
        }
        return result;
    }

    public TwoPhaseCommitCoordinator getTwoPhaseCoordinator() {
        TwoPhaseCommitCoordinator current = twoPhaseCoordinator;
        if (current == null) {
            synchronized (this) {
                current = twoPhaseCoordinator;
                if (current == null) {
                    CoordinatorLog coordinatorLog = new CoordinatorLog(Path.of(dataDir, "2pc-coordinator.log"));
                    current = new TwoPhaseCommitCoordinator(coordinatorLog, this::resolveTwoPcParticipant);
                    twoPhaseCoordinator = current;
                }
            }
        }
        return current;
    }

    public void recoverTwoPhaseTransactions() {
        getTwoPhaseCoordinator().recover();
    }

    /** Manual DBA resolution of an in-doubt distributed transaction (prompt4 #117). */
    public String resolveTwoPcHeuristically(String gid, HeuristicDecision decision) {
        TwoPhaseCommitCoordinator coordinator = getTwoPhaseCoordinator();
        if (coordinator.log().stateOf(gid) == null) {
            throw new IllegalArgumentException("Unknown 2PC transaction: " + gid);
        }
        coordinator.resolveHeuristically(gid, decision);
        return "2PC resolved heuristically: " + gid + " -> " + decision;
    }

    private TransactionParticipant resolveTwoPcParticipant(String id) {
        ShardManager manager = getShardManager();
        for (ShardedTableDefinition definition : shardMap.all()) {
            for (ShardPlacement placement : definition.getPlacements()) {
                if (placement.getNodeId().equals(id)) {
                    return new diesel.sharding.ShardParticipant(manager, placement);
                }
            }
        }
        return null;
    }

    private void persistShards() {
        Table definitions = ensureShardSystemTable(ShardMap.DEFINITIONS_TABLE,
                List.of(COL_TABLE_NAME, COL_SHARD_KEY, COL_SHARD_COUNT, COL_TABLE_PREFIX, COL_COLUMNS_SQL, COL_NODE_SPEC,
                        BROADCAST_MODE),
                COL_TABLE_NAME);
        List<Map<String, Object>> definitionRows = new ArrayList<>();
        List<Map<String, Object>> placementRows = new ArrayList<>();
        for (ShardedTableDefinition definition : shardMap.all()) {
            Map<String, Object> row = new HashMap<>();
            row.put(COL_TABLE_NAME, definition.getTableName());
            row.put(COL_SHARD_KEY, definition.getShardKey());
            row.put(COL_SHARD_COUNT, String.valueOf(definition.getShardCount()));
            row.put(COL_TABLE_PREFIX, definition.getTablePrefix());
            row.put(COL_COLUMNS_SQL, definition.getColumnsSql());
            row.put(COL_NODE_SPEC, definition.getNodeSpec());
            row.put(BROADCAST_MODE, definition.isBroadcast() ? "true" : "false");
            definitionRows.add(row);
            for (ShardPlacement placement : definition.getPlacements()) {
                Map<String, Object> placementRow = new HashMap<>();
                placementRow.put(COL_TABLE_NAME, definition.getTableName());
                placementRow.put(COL_SHARD_ID, String.valueOf(placement.getShardId()));
                placementRow.put(COL_NODE_ID, placement.getNodeId());
                placementRow.put("HOST", placement.getHost());
                placementRow.put("PORT", String.valueOf(placement.getPort()));
                placementRow.put(CATALOG_PHYSICAL_TABLE, placement.getPhysicalTable());
                placementRows.add(placementRow);
            }
        }
        definitions.replaceRowsAtomically(definitionRows);
        definitions.saveToFile(ShardMap.DEFINITIONS_TABLE);
        Table placements = ensureShardSystemTable(ShardMap.PLACEMENTS_TABLE,
                List.of(COL_TABLE_NAME, COL_SHARD_ID, COL_NODE_ID, "HOST", "PORT", CATALOG_PHYSICAL_TABLE), CATALOG_PHYSICAL_TABLE);
        placements.replaceRowsAtomically(placementRows);
        placements.saveToFile(ShardMap.PLACEMENTS_TABLE);
    }

    private Table ensureShardSystemTable(String name, List<String> columns, String primaryKey) {
        if (tables.containsKey(name)) {
            return tables.get(name);
        }
        synchronized (this) {
            if (!tables.containsKey(name)) {
                ensureSystemTable(name, columns, primaryKey);
            }
        }
        return tables.get(name);
    }

    private void loadShardsFromSystemTable() {
        Table definitions = tables.get(ShardMap.DEFINITIONS_TABLE);
        if (definitions == null) {
            return;
        }
        shardMap.clear();
        Map<String, ShardedTableDefinition> loaded = new HashMap<>();
        loadShardDefinitions(definitions, loaded);
        Table placements = tables.get(ShardMap.PLACEMENTS_TABLE);
        if (placements != null) {
            loadShardPlacements(placements, loaded);
        }
        for (ShardedTableDefinition definition : loaded.values()) {
            if (!definition.getPlacements().isEmpty()) {
                shardMap.register(definition);
            }
        }
    }

    private void loadShardDefinitions(Table definitions, Map<String, ShardedTableDefinition> loaded) {
        for (Map<String, Object> row : definitions.getLiveRows()) {
            Object nameValue = row.get(COL_TABLE_NAME);
            Object keyValue = row.get(COL_SHARD_KEY);
            Object countValue = row.get(COL_SHARD_COUNT);
            Object columnsValue = row.get(COL_COLUMNS_SQL);
            if (!(nameValue instanceof String name) || !(keyValue instanceof String key)
                    || !(countValue instanceof String countText) || !(columnsValue instanceof String columnsSql)) {
                continue;
            }
            try {
                int count = Integer.parseInt(countText);
                boolean broadcast = Boolean.parseBoolean(String.valueOf(row.getOrDefault(BROADCAST_MODE, "false")));
                loaded.put(name.toUpperCase(Locale.ROOT), new ShardedTableDefinition(name, key, count,
                        String.valueOf(row.get(COL_TABLE_PREFIX)), columnsSql,
                        String.valueOf(row.getOrDefault(COL_NODE_SPEC, "")), broadcast));
            } catch (NumberFormatException e) {
                LOGGER.warn("Skipping invalid sharded table definition for {}: {}", name, e.getMessage());
            }
        }
    }

    private void loadShardPlacements(Table placements, Map<String, ShardedTableDefinition> loaded) {
        for (Map<String, Object> row : placements.getLiveRows()) {
            Object nameValue = row.get(COL_TABLE_NAME);
            if (!(nameValue instanceof String name)) {
                continue;
            }
            ShardedTableDefinition definition = loaded.get(name.toUpperCase(Locale.ROOT));
            if (definition == null) {
                continue;
            }
            try {
                definition.addPlacement(new ShardPlacement(
                        Integer.parseInt(String.valueOf(row.get(COL_SHARD_ID))),
                        String.valueOf(row.get(COL_NODE_ID)),
                        String.valueOf(row.get("HOST")),
                        Integer.parseInt(String.valueOf(row.get("PORT"))),
                        String.valueOf(row.get(CATALOG_PHYSICAL_TABLE))));
            } catch (NumberFormatException e) {
                LOGGER.warn("Skipping invalid shard placement for {}: {}", name, e.getMessage());
            }
        }
    }

    private Table ensureFunctionsTable() {
        Table functions = tables.get(SqlFunction.FUNCTIONS_TABLE);
        if (functions == null) {
            synchronized (this) {
                functions = tables.get(SqlFunction.FUNCTIONS_TABLE);
                if (functions == null) {
                    ensureSystemTable(SqlFunction.FUNCTIONS_TABLE,
                            List.of(SqlFunction.KEY_COLUMN, SqlFunction.PARAMS_COLUMN,
                                    SqlFunction.RETURNS_COLUMN, SqlFunction.LANGUAGE_COLUMN,
                                    SqlFunction.VOLATILITY_COLUMN, SqlFunction.BODY_COLUMN),
                            SqlFunction.KEY_COLUMN);
                    functions = tables.get(SqlFunction.FUNCTIONS_TABLE);
                }
            }
        }
        return functions;
    }

    private void persistFunctions() {
        Table functions = ensureFunctionsTable();
        List<Map<String, Object>> rows = new ArrayList<>();
        for (SqlFunction function : functionRegistry.getAllFunctions()) {
            Map<String, Object> row = new HashMap<>();
            row.put(SqlFunction.KEY_COLUMN, function.key());
            row.put(SqlFunction.PARAMS_COLUMN, function.renderParameters());
            row.put(SqlFunction.RETURNS_COLUMN, function.getReturnTypeName());
            row.put(SqlFunction.LANGUAGE_COLUMN, function.getLanguage());
            row.put(SqlFunction.VOLATILITY_COLUMN, function.getVolatility().name());
            row.put(SqlFunction.BODY_COLUMN, function.getBodySql());
            rows.add(row);
        }
        for (String dropped : functionRegistry.getDroppedNames()) {
            Map<String, Object> row = new HashMap<>();
            row.put(SqlFunction.KEY_COLUMN, SqlFunction.DROPPED_PREFIX + dropped);
            row.put(SqlFunction.PARAMS_COLUMN, "");
            row.put(SqlFunction.RETURNS_COLUMN, "");
            row.put(SqlFunction.LANGUAGE_COLUMN, "");
            row.put(SqlFunction.VOLATILITY_COLUMN, FunctionVolatility.VOLATILE.name());
            row.put(SqlFunction.BODY_COLUMN, "");
            rows.add(row);
        }
        functions.replaceRowsAtomically(rows);
        functions.saveToFile(SqlFunction.FUNCTIONS_TABLE);
    }

    private void loadFunctionsFromSystemTable() {
        Table functions = tables.get(SqlFunction.FUNCTIONS_TABLE);
        if (functions == null) {
            return;
        }
        for (Map<String, Object> row : functions.getLiveRows()) {
            loadFunctionRow(row);
        }
    }

    private void loadFunctionRow(Map<String, Object> row) {
        Object key = row.get(SqlFunction.KEY_COLUMN);
        if (key instanceof String keyText && keyText.startsWith(SqlFunction.DROPPED_PREFIX)) {
            functionRegistry.markDropped(keyText.substring(SqlFunction.DROPPED_PREFIX.length()));
            return;
        }
        Object params = row.get(SqlFunction.PARAMS_COLUMN);
        Object returns = row.get(SqlFunction.RETURNS_COLUMN);
        Object body = row.get(SqlFunction.BODY_COLUMN);
        if (!(key instanceof String keyText) || !(params instanceof String paramsText)
                || !(returns instanceof String returnsText) || !(body instanceof String bodyText)) {
            return;
        }
        int openParen = keyText.indexOf('(');
        if (openParen < 0 || keyText.startsWith("(")) {
            return;
        }
        try {
            Object volatilityValue = row.get(SqlFunction.VOLATILITY_COLUMN);
            FunctionVolatility volatility = volatilityValue instanceof String volatilityText
                    ? FunctionVolatility.parse(volatilityText) : FunctionVolatility.VOLATILE;
            functionRegistry.register(SqlFunction.fromPersisted(
                    keyText.substring(0, openParen), paramsText, returnsText,
                    String.valueOf(row.get(SqlFunction.LANGUAGE_COLUMN)), volatility, bodyText));
        } catch (IllegalArgumentException e) {
            LOGGER.warn("Skipping invalid stored function definition for {}: {}", keyText, e.getMessage());
        }
    }

    private static String enumColumnKey(String table, String column) {
        return EnumType.key(table) + "." + EnumType.key(column);
    }

    public boolean hasEnumType(String name) {
        return name != null && enumTypes.containsKey(EnumType.key(name));
    }

    public List<String> getEnumLabels(String name) {
        return enumTypes.get(EnumType.key(name));
    }

    public void registerEnumColumn(String table, String column, String enumName) {
        enumColumns.put(enumColumnKey(table, column), EnumType.key(enumName));
    }

    private String enumColumnType(String table, String column) {
        return enumColumns.get(enumColumnKey(table, column));
    }

    public String getEnumColumnType(String table, String column) {
        return enumColumnType(table, column);
    }

    public void validateEnumValue(String table, String column, Object value) {
        String enumName = enumColumnType(table, column);
        if (enumName == null || value == null) {
            return;
        }
        List<String> labels = enumTypes.get(enumName);
        if (labels != null) {
            EnumType.validate(enumName, labels, value, column);
        }
    }

    /** Prompt4 #97: registers a row-level BEFORE trigger and persists it in the catalog. */
    public Object createTrigger(CreateTriggerQuery query) {
        String tableName = query.getTableName();
        Table table = tables.get(tableName);
        if (table == null) {
            for (String candidate : tables.keySet()) {
                if (candidate.equalsIgnoreCase(tableName)) {
                    tableName = candidate;
                    table = tables.get(candidate);
                    break;
                }
            }
        }
        if (table == null) {
            throw new TableNotFoundException(ErrorMessages.TABLE_PREFIX + query.getTableName()
                    + ErrorMessages.DOES_NOT_EXIST);
        }
        String name = query.getName();
        for (Trigger existing : triggerManager.forTable(tableName)) {
            if (existing.getName().equalsIgnoreCase(name)) {
                throw new IllegalArgumentException("Trigger " + name + " already exists on table " + tableName);
            }
        }
        triggerManager.register(new Trigger(name, tableName, query.getEvents(), query.getBodySql(),
                query.getTiming(), query.getPriority(), query.getGranularity()));
        persistTriggers(tableName);
        invalidateCaches();
        return "Trigger created successfully";
    }

    /** Prompt4 #97: drops a trigger definition from the registry and the catalog. */
    public Object dropTrigger(DropTriggerQuery query) {
        Trigger removed = triggerManager.drop(query.getTableName(), query.getName(), query.isIfExists());
        if (removed == null) {
            return "Trigger dropped successfully";
        }
        persistTriggers(removed.getTableName());
        invalidateCaches();
        return "Trigger dropped successfully";
    }

    private void persistTriggers(String tableName) {
        CatalogSchema schema = catalog.getTableSchema(tableName);
        if (schema != null) {
            schema.setTriggers(triggerManager.forTable(tableName));
            catalog.updateTableSchema(schema);
        }
    }

    /** Prompt4 #94/#95: recomputes a materialized view, optionally without blocking readers. */
    public Object refreshMaterializedView(RefreshMaterializedViewQuery query) {
        return refreshMaterializedView(query, null);
    }

    private Object refreshMaterializedView(RefreshMaterializedViewQuery query, UUID transactionId) {
        String viewName = query.getViewName();
        MaterializedViewDefinition definition = materializedViewManager.getView(viewName);
        if (definition == null) {
            throw new IllegalArgumentException(viewName + " is not a materialized view");
        }
        Table table = getTable(viewName);
        if (query.isConcurrent()) {
            return refreshMaterializedViewConcurrent(definition, table, true);
        }
        List<Map<String, Object>> rows = new MaterializedViewRefresher(this)
                .collectRows(definition.getSelectSql(), transactionId);
        replaceMaterializedViewRows(table, rows);
        materializedViewManager.setLastRefreshCsn(viewName,
                materializedViewDeltaJournal.latestSeq(definition.getSourceTables()));
        return "Materialized view refreshed successfully";
    }

    private Object refreshMaterializedViewConcurrent(MaterializedViewDefinition definition,
                                                      Table table, boolean preferIncremental) {
        if (preferIncremental) {
            IncrementalRefresher incremental =
                    new IncrementalRefresher(this, materializedViewManager, materializedViewDeltaJournal);
            if (incremental.refresh(definition, table)) {
                return "Materialized view refreshed incrementally";
            }
        }
        List<Map<String, Object>> rows = new MaterializedViewRefresher(this)
                .collectRows(definition.getSelectSql());
        List<Map<String, Object>> mapped = MaterializedViewRefresher.mapToTableColumns(rows, table);
        Table shadow = table.createMvShadow(mapped);
        pauseBeforeMvSwap();
        table.adoptMvShadow(shadow);
        invalidateCaches();
        materializedViewManager.setLastRefreshCsn(definition.getViewName(),
                materializedViewDeltaJournal.latestSeq(definition.getSourceTables()));
        updateMaterializedViewCursor(definition.getViewName(), definition.getLastRefreshCsn());
        return "Materialized view refreshed successfully";
    }

    private static void pauseBeforeMvSwap() {
        String delay = System.getProperty("diesel.mv.refresh.delay.ms");
        if (delay != null) {
            try {
                Thread.sleep(Long.parseLong(delay));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /** Updates the persisted delta cursor of a materialized view. */
    public void updateMaterializedViewCursor(String viewName, long csn) {
        CatalogSchema schema = catalog.getTableSchema(viewName);
        if (schema != null) {
            schema.setMaterializedViewLastRefreshCsn(csn);
            catalog.updateTableSchema(schema);
        }
    }

    private void recordMaterializedViewDeltas(Transaction transaction, long csn) {
        List<MaterializedViewDefinition> views = materializedViewManager.getAllViews();
        if (views.isEmpty() || MV_REFRESHING.get()) {
            return;
        }
        Set<String> watched = new HashSet<>();
        for (MaterializedViewDefinition view : views) {
            watched.addAll(view.getSourceTables());
        }
        Map<String, Map<Integer, Map<String, Object>>> beforeByTable = collectBeforeRowsByTable(transaction);
        for (Map.Entry<String, Set<Integer>> entry : transaction.getModifiedRows().entrySet()) {
            recordModifiedViewRows(csn, transaction, watched, beforeByTable, entry);
        }
        for (Map.Entry<String, Set<Integer>> entry : transaction.getDeletedRows().entrySet()) {
            recordDeletedViewRows(csn, transaction, watched, entry);
        }
    }

    private Map<String, Map<Integer, Map<String, Object>>> collectBeforeRowsByTable(Transaction transaction) {
        Map<String, Map<Integer, Map<String, Object>>> beforeByTable = new HashMap<>();
        for (UndoLog.UndoRecord record : transaction.getUndoLog().snapshotRecords()) {
            if (record instanceof UndoLog.UpdateUndo update && update.getTableName() != null) {
                beforeByTable.computeIfAbsent(update.getTableName().toUpperCase(Locale.ROOT), k -> new HashMap<>())
                        .put(update.getRowIndex(), update.getOldValues());
            }
        }
        return beforeByTable;
    }

    private void recordModifiedViewRows(long csn, Transaction transaction, Set<String> watched,
                                        Map<String, Map<Integer, Map<String, Object>>> beforeByTable,
                                        Map.Entry<String, Set<Integer>> entry) {
        String tableName = entry.getKey();
        if (!watched.contains(tableName.toUpperCase(Locale.ROOT))) {
            return;
        }
        Table table = getTableForCommit(tableName, transaction);
        if (table == null) {
            return;
        }
        Map<Integer, Map<String, Object>> beforeRows =
                beforeByTable.getOrDefault(tableName.toUpperCase(Locale.ROOT), Map.of());
        for (Integer rowIndex : entry.getValue()) {
            Map<String, Object> after = rowAt(table, rowIndex);
            if (after.isEmpty()) {
                continue;
            }
            Map<String, Object> before = beforeRows.get(rowIndex);
            materializedViewDeltaJournal.append(csn, tableName,
                    before == null ? QUERY_TYPE_INSERT : QUERY_TYPE_UPDATE, rowKey(table, rowIndex, after), before, after);
        }
    }

    private void recordDeletedViewRows(long csn, Transaction transaction, Set<String> watched,
                                       Map.Entry<String, Set<Integer>> entry) {
        String tableName = entry.getKey();
        if (!watched.contains(tableName.toUpperCase(Locale.ROOT))) {
            return;
        }
        Table table = getTableForCommit(tableName, transaction);
        if (table == null) {
            return;
        }
        for (Integer rowIndex : entry.getValue()) {
            Map<String, Object> before = rowAt(table, rowIndex);
            if (before.isEmpty()) {
                continue;
            }
            materializedViewDeltaJournal.append(csn, tableName, QUERY_TYPE_DELETE,
                    rowKey(table, rowIndex, before), before, null);
        }
    }

    private static Map<String, Object> rowAt(Table table, int rowIndex) {
        List<Map<String, Object>> rows = table.rowMirror();
        if (rowIndex < 0 || rowIndex >= rows.size()) {
            return Map.of();
        }
        return rows.get(rowIndex);
    }

    private static String rowKey(Table table, int rowIndex, Map<String, Object> row) {
        String primaryKey = table.getPrimaryKeyColumn();
        if (primaryKey != null && row.get(primaryKey) != null) {
            return String.valueOf(row.get(primaryKey));
        }
        return "row:" + rowIndex;
    }

    private void recordAutoCommitDeltas(String tableName, Table table, int oldSize) {
        if (MV_REFRESHING.get() || materializedViewManager.viewsForTable(tableName).isEmpty()) {
            return;
        }
        List<Map<String, Object>> rows = table.rowMirror();
        for (int i = oldSize; i < rows.size(); i++) {
            Map<String, Object> row = rows.get(i);
            if (row != null) {
                materializedViewDeltaJournal.append(0, tableName, QUERY_TYPE_INSERT,
                        rowKey(table, i, row), null, row);
            }
        }
    }

    private void refreshMaterializedViewsOnCommit(Transaction transaction, UUID transactionId) {
        if (MV_REFRESHING.get()) {
            return;
        }
        Set<String> changed = new HashSet<>();
        changed.addAll(transaction.getModifiedRows().keySet());
        changed.addAll(transaction.getDeletedRows().keySet());
        for (MaterializedViewDefinition view : materializedViewManager.getAllViews()) {
            if (view.getPolicy() != RefreshPolicy.ON_COMMIT) {
                continue;
            }
            boolean affected = changed.stream().anyMatch(view::readsTable);
            if (!affected) {
                continue;
            }
            MV_REFRESHING.set(Boolean.TRUE);
            try {
                refreshMaterializedView(new RefreshMaterializedViewQuery(view.getViewName()), transactionId);
            } finally {
                MV_REFRESHING.set(Boolean.FALSE);
            }
        }
    }

    private void refreshMaterializedViewsAfterAutoCommit(String tableName) {
        if (MV_REFRESHING.get()) {
            return;
        }
        for (MaterializedViewDefinition view : materializedViewManager.viewsForTable(tableName)) {
            if (view.getPolicy() != RefreshPolicy.ON_COMMIT) {
                continue;
            }
            MV_REFRESHING.set(Boolean.TRUE);
            try {
                refreshMaterializedView(new RefreshMaterializedViewQuery(view.getViewName()));
            } finally {
                MV_REFRESHING.set(Boolean.FALSE);
            }
        }
    }

    /** Number of views currently registered with the periodic scheduler. */
    int scheduledMaterializedViewCount() {
        return materializedViewRefreshScheduler.size();
    }

    /** Callback used by the periodic REFRESH EVERY scheduler. */
    void refreshScheduledView(String viewName) {
        MaterializedViewDefinition definition = materializedViewManager.getView(viewName);
        if (definition == null || definition.getPolicy() != RefreshPolicy.EVERY) {
            return;
        }
        refreshMaterializedViewConcurrent(definition, getTable(viewName), true);
    }

    private void replaceMaterializedViewRows(Table table, List<Map<String, Object>> rows) {
        diesel.schema.AlterLockMode mode = diesel.schema.AlterLockMode.EXCLUSIVE;
        table.beginAlterGate(mode);
        try {
            table.getTableLock().writeLock().lock();
            try {
                table.replaceRowsAtomically(MaterializedViewRefresher.mapToTableColumns(rows, table));
                table.markAlterPersistDirty();
            } finally {
                table.getTableLock().writeLock().unlock();
            }
        } finally {
            table.endAlterGate(mode);
        }
        invalidateCaches();
    }

    private Object dispatchAlterAddForeignKey(AlterTableAddForeignKeyQuery query) {
        Table table = getTable(query.getConstraint().getChildTable());
        table.getDatabase().addForeignKey(table, query.getConstraint(), query.getConstraint().isValidated());
        return "Table altered successfully: added foreign key " + query.getConstraint().describe();
    }

    private static ForeignKeyConstraint findForeignKey(Table table, String name) {
        if (name == null) {
            return null;
        }
        for (ForeignKeyConstraint constraint : table.getForeignKeys()) {
            if (name.equalsIgnoreCase(constraint.getName())) {
                return constraint;
            }
        }
        return null;
    }

    private Object dispatchValidateConstraint(ValidateConstraintQuery query) {
        ConstraintValidationTarget target = findValidationTarget(query);
        Table child = target.child;
        ForeignKeyConstraint constraint = target.constraint;
        if (constraint.isValidated()) {
            return "Constraint is already validated: " + constraint.getName();
        }
        String key = child.getName() + "." + constraint.getName();
        if (activeConstraintValidations.containsKey(key)) {
            throw new DieselException("Constraint validation already in progress: " + key);
        }
        ConstraintValidationJob job = new ConstraintValidationJob(child, constraint);
        activeConstraintValidations.put(key, job);
        try {
            java.util.concurrent.Future<?> future = getConstraintValidationExecutor()
                    .submit(() -> finishConstraintValidation(key, job));
            constraintValidationFutures.put(key, future);
        } catch (java.util.concurrent.RejectedExecutionException e) {
            activeConstraintValidations.remove(key, job);
            throw new DieselException("Constraint validation could not be started: " + key, e);
        }
        return "Constraint validation started: " + key;
    }

    private static final class ConstraintValidationTarget {
        final Table child;
        final ForeignKeyConstraint constraint;

        ConstraintValidationTarget(Table child, ForeignKeyConstraint constraint) {
            this.child = child;
            this.constraint = constraint;
        }
    }

    private ConstraintValidationTarget findValidationTarget(ValidateConstraintQuery query) {
        if (query.getTableName() != null) {
            Table child = getTable(query.getTableName());
            ForeignKeyConstraint constraint = findForeignKey(child, query.getConstraintName());
            if (constraint == null) {
                throw new IllegalArgumentException("Foreign key constraint not found on table "
                        + child.getName() + ": " + query.getConstraintName());
            }
            return new ConstraintValidationTarget(child, constraint);
        }
        return findUniqueValidationTarget(query.getConstraintName());
    }

    private ConstraintValidationTarget findUniqueValidationTarget(String constraintName) {
        Table match = null;
        ForeignKeyConstraint found = null;
        for (Table table : tables.values()) {
            ForeignKeyConstraint candidate = findForeignKey(table, constraintName);
            if (candidate == null) {
                continue;
            }
            if (match != null) {
                throw new IllegalArgumentException("Constraint name is ambiguous; use ALTER TABLE <t> VALIDATE CONSTRAINT "
                        + constraintName);
            }
            match = table;
            found = candidate;
        }
        if (match == null) {
            throw new IllegalArgumentException("Foreign key constraint not found: " + constraintName);
        }
        return new ConstraintValidationTarget(match, found);
    }

    private void finishConstraintValidation(String key, ConstraintValidationJob job) {
        try {
            job.run();
            if (job.succeeded()) {
                publishValidatedConstraint(job);
            }
        } catch (RuntimeException e) {
            job.fail(String.valueOf(e.getMessage()));
        } finally {
            activeConstraintValidations.remove(key, job);
            constraintValidationFutures.remove(key);
            Thread.interrupted();
            recordAlterHistory(job);
        }
    }

    private void publishValidatedConstraint(ConstraintValidationJob job) {
        Table child = job.getChild();
        child.getTableLock().writeLock().lock();
        try {
            ForeignKeyConstraint validated = job.getConstraint().withValidated(true);
            if (!child.hasIndexOn(validated.getChildColumn())) {
                child.createHashIndex(validated.getChildColumn());
            }
            if (child.replaceForeignKey(job.getConstraintName(), validated)) {
                publishAlterCatalog(child.getName(), child);
            } else {
                job.fail("Foreign key constraint no longer exists: " + job.getConstraintName());
            }
        } finally {
            child.getTableLock().writeLock().unlock();
        }
    }

    private void recordAlterHistory(ConstraintValidationJob job) {
        synchronized (alterHistory) {
            alterHistory.addFirst(job.statusRow());
            while (alterHistory.size() > ALTER_HISTORY_LIMIT) {
                alterHistory.removeLast();
            }
        }
    }

    /** Cancels a running background validation when its FK is dropped (#93). */
    private void cancelConstraintValidation(String tableName, String constraintName) {
        String key = tableName + "." + constraintName;
        java.util.concurrent.Future<?> future = constraintValidationFutures.remove(key);
        if (future != null) {
            future.cancel(true);
        }
        activeConstraintValidations.remove(key);
    }

    private Object dispatchDropConstraint(DropConstraintQuery query) {
        Table table = getTable(query.getTableName());
        NamedConstraint constraint;
        List<DependencyChecker.Dependent> dependents;
        table.getTableLock().writeLock().lock();
        try {
            constraint = ConstraintRegistry.find(table, query.getConstraintName());
            if (constraint == null) {
                throw new IllegalArgumentException("Constraint not found on table "
                        + table.getName() + ": " + query.getConstraintName());
            }
            dependents = DependencyChecker.findDependents(this, table, constraint);
            if (!dependents.isEmpty() && !query.isCascade()) {
                throw new ConstraintDependencyException("Cannot drop constraint "
                        + constraint.getName() + " on table " + table.getName()
                        + ": dependent foreign key(s) " + DependencyChecker.describe(dependents)
                        + USE_CASCADE_SUFFIX);
            }
            removeDependentForeignKeys(table, dependents);
            cancelConstraintValidation(table.getName(), constraint.getName());
            ConstraintRegistry.remove(table, constraint.getName());
        } finally {
            table.getTableLock().writeLock().unlock();
        }
        publishDroppedConstraintCatalog(table, dependents);
        return "Constraint dropped successfully: " + constraint.getName();
    }

    private void removeDependentForeignKeys(Table table, List<DependencyChecker.Dependent> dependents) {
        for (DependencyChecker.Dependent dependent : dependents) {
            Table child = dependent.child();
            if (child == table) {
                cancelConstraintValidation(child.getName(), dependent.constraint().getName());
                child.removeForeignKey(dependent.constraint().getName());
            } else {
                child.getTableLock().writeLock().lock();
                try {
                    cancelConstraintValidation(child.getName(), dependent.constraint().getName());
                    child.removeForeignKey(dependent.constraint().getName());
                } finally {
                    child.getTableLock().writeLock().unlock();
                }
            }
        }
    }

    private void publishDroppedConstraintCatalog(Table table, List<DependencyChecker.Dependent> dependents) {
        publishAlterCatalog(table.getName(), table);
        table.markAlterPersistDirty();
        for (DependencyChecker.Dependent dependent : dependents) {
            Table child = dependent.child();
            if (child != table) {
                publishAlterCatalog(child.getName(), child);
                child.markAlterPersistDirty();
            }
        }
    }

    /** Single daemon worker for background FK validation (prompt4 #90). */
    private java.util.concurrent.ExecutorService getConstraintValidationExecutor() {
        java.util.concurrent.ExecutorService executor = constraintValidationExecutor;
        if (executor == null) {
            synchronized (this) {
                executor = constraintValidationExecutor;
                if (executor == null) {
                    executor = java.util.concurrent.Executors.newSingleThreadExecutor(r -> {
                        Thread t = new Thread(r, "diesel-constraint-validation");
                        t.setDaemon(true);
                        return t;
                    });
                    constraintValidationExecutor = executor;
                }
            }
        }
        return executor;
    }

    private Object executeAlterTableAddColumn(AlterTableAddColumnQuery alterQuery) {
        String tableName = alterQuery.getTableName();
        // getTable throws TableNotFoundException for unknown tables (engine-wide convention)
        Table table = getTable(tableName);
        if (activeAlters.containsKey(tableName)) {
            throw new DieselException("ALTER COPY already in progress on table " + tableName);
        }
        String addedColumn = alterQuery.getColumnName();
        String defaultExpression = alterQuery.getDefaultExpression();

        if (alterQuery.getAlgorithm() == diesel.schema.AlterAlgorithm.COPY) {
            // Register the DEFAULT before the background rewrite starts so the
            // shadow table and the final catalog publication both see it.
            if (defaultExpression != null) {
                table.setColumnDefault(addedColumn, defaultExpression);
            }
            return executeAlterTableCopy(alterQuery, table);
        }

        applyInplaceAddColumn(table, tableName, addedColumn, defaultExpression, alterQuery);

        // Backfill runs after the LOCK gates are released: updateRowInPlace()
        // waits on the writer gate and would otherwise time out. Concurrent
        // INSERTs between the swap and the backfill already apply the default
        // through InsertQuery.applyDefaults(), so no row can be missed.
        if (defaultExpression != null) {
            backfillAddedColumnDefault(table, addedColumn, alterQuery.getColumnType());
        }
        return "Table altered successfully: added column " + addedColumn;
    }

    private void applyInplaceAddColumn(Table table, String tableName, String addedColumn,
                                       String defaultExpression, AlterTableAddColumnQuery alterQuery) {
        // Prepare new schema (step 1: ADD COLUMN only)
        List<String> newColumns = new ArrayList<>(table.getColumns());
        newColumns.add(alterQuery.getColumnName());
        Map<String, Class<?>> newTypes = new HashMap<>(table.getColumnTypes());
        newTypes.put(alterQuery.getColumnName(), alterQuery.getColumnType());

        // LOCK gates (prompt4 #39): SHARED blocks writers, EXCLUSIVE also blocks
        // readers for the duration of the metadata swap (microseconds; the
        // alter.inplace.hold.ms test hook widens the window for observability).
        diesel.schema.AlterLockMode lockMode = alterQuery.getLockMode();
        table.beginAlterGate(lockMode);
        try {
            holdInplaceGateWindow();
            // Apply schema change under write lock
            table.getTableLock().writeLock().lock();
            try {
                table.applySchemaChange(newColumns, newTypes,
                    "ADD COLUMN " + addedColumn + " " + alterQuery.getColumnType().getSimpleName());

                // Register DEFAULT after the schema swap: the evaluator needs
                // the new column in the type map, and buildCatalogColumns picks
                // the expression up from the table when publishing below.
                if (defaultExpression != null) {
                    table.setColumnDefault(addedColumn, defaultExpression);
                }
                publishAlterCatalog(tableName, table);
                invalidateCaches();
            } finally {
                table.getTableLock().writeLock().unlock();
            }
        } finally {
            table.endAlterGate(lockMode);
        }
    }

    /**
     * Backfills existing rows of an ALTER TABLE ... ADD COLUMN ... DEFAULT
     * (prompt4 #148). Tombstoned rows are skipped; live rows that already carry
     * the column (e.g. a concurrent INSERT) keep their value. No-default ADD
     * COLUMN stays metadata-only, preserving the INPLACE <100 ms contract.
     */
    private void backfillAddedColumnDefault(Table table, String column, Class<?> columnType) {
        table.withWriteLock(() -> {
            String currentUser = CurrentUserContext.currentUser();
            int rowCount = table.getRawRowCount();
            for (int i = 0; i < rowCount; i++) {
                if (table.isDeleted(i)) {
                    continue;
                }
                Map<String, Object> row = table.readPhysicalRow(i);
                if (row == null || rowHasColumn(row, column)) {
                    continue;
                }
                Object value = DefaultExpressionEvaluator.evaluateForColumn(
                        table, column, row, currentUser, columnType);
                row.put(column, value);
                table.updateRowInPlace(i, row);
            }
            table.markAlterPersistDirty();
        });
    }

    private static boolean rowHasColumn(Map<String, Object> row, String column) {
        for (String key : row.keySet()) {
            if (key.equalsIgnoreCase(column)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Test hook (prompt4 #39): when the {@code alter.inplace.hold.ms} system
     * property is set, an INPLACE ALTER holds its LOCK gates that long before
     * the swap - tests observe writer/reader blocking deterministically.
     * Default 0 (no delay).
     */
    private static void holdInplaceGateWindow() {
        int holdMs = Integer.getInteger("alter.inplace.hold.ms", 0);
        if (holdMs > 0) {
            try {
                Thread.sleep(holdMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new DieselException("ALTER interrupted while holding LOCK gates");
            }
        }
    }

    /**
     * Starts a background ALGORITHM=COPY rewrite of the table (prompt4 #38).
     * The statement returns as soon as the journal is attached and the
     * baseline captured; poll {@code ALTER STATUS} for completion.
     */
    private Object executeAlterTableCopy(AlterTableAddColumnQuery alterQuery, Table table) {
        String tableName = alterQuery.getTableName();
        List<String> newColumns = new ArrayList<>(table.getColumns());
        newColumns.add(alterQuery.getColumnName());
        Map<String, Class<?>> newTypes = new HashMap<>(table.getColumnTypes());
        newTypes.put(alterQuery.getColumnName(), alterQuery.getColumnType());

        AlterTableCopyAlgorithm algorithm = new AlterTableCopyAlgorithm(this, table, newColumns, newTypes,
                "ADD COLUMN " + alterQuery.getColumnName() + " " + alterQuery.getColumnType().getSimpleName());
        activeAlters.put(tableName, algorithm);
        try {
            algorithm.start(getAlterCopyExecutor());
        } catch (RuntimeException e) {
            activeAlters.remove(tableName, algorithm);
            throw e;
        }
        return "Table alter (ALGORITHM=COPY) started: adding column "
                + alterQuery.getColumnName() + " to " + tableName;
    }

    /**
     * Executes {@code ALTER TABLE ... DROP COLUMN} (prompt4 #39, R3-010 step 3).
     *
     * <p>INPLACE (the default for DROP): metadata swap under LOCK gates - the
     * column leaves the schema immediately, its keys stay in row maps until a
     * background strip (compact). COPY: background rewrite via
     * {@link AlterTableCopyAlgorithm} with key stripping and index removal at
     * swap time. Requested INPLACE for an indexed column falls back to COPY
     * with a warning (task 5 of the prompt).
     */
    private Object executeAlterTableDropColumn(AlterTableDropColumnQuery query) {
        String tableName = query.getTableName();
        // getTable throws TableNotFoundException for unknown tables (engine-wide convention)
        Table table = getTable(tableName);
        if (activeAlters.containsKey(tableName)) {
            throw new DieselException("ALTER COPY already in progress on table " + tableName);
        }

        List<String> currentColumns = table.getColumns();
        String column = currentColumns.stream()
                .filter(c -> c.equalsIgnoreCase(query.getColumnName()))
                .findFirst()
                .orElseThrow(() -> new ColumnNotFoundException(
                        ErrorMessages.COLUMN_PREFIX + query.getColumnName() + ErrorMessages.DOES_NOT_EXIST));
        validateDroppableColumn(table, column);

        List<ColumnDependencyChecker.ColumnDependent> dependents =
                ColumnDependencyChecker.findDependents(this, table, column, viewRegistry.getAllViews());
        if (!dependents.isEmpty() && !query.isCascade()) {
            throw new ConstraintDependencyException("Cannot drop column " + column + " on table "
                    + tableName + ": dependent objects "
                    + ColumnDependencyChecker.describe(dependents) + USE_CASCADE_SUFFIX);
        }
        if (!dependents.isEmpty()) {
            dropColumnDependents(table, dependents);
        }

        List<String> newColumns = new ArrayList<>(currentColumns);
        newColumns.removeIf(c -> c.equalsIgnoreCase(column));
        Map<String, Class<?>> newTypes = new HashMap<>(table.getColumnTypes());
        newTypes.remove(column);

        boolean fallback = false;
        if (query.getAlgorithm() == diesel.schema.AlterAlgorithm.INPLACE
                && table.hasIndexOnColumn(column)) {
            // INPLACE never rewrites rows, so an index on the removed column
            // could not be rebuilt or kept valid - fall back to COPY (task 5).
            fallback = true;
            LOGGER.warn(
                    "ALGORITHM=INPLACE not supported for indexed column {} on {};"
                    + " falling back to ALGORITHM=COPY",
                    column, tableName);
        }

        if (query.getAlgorithm() == diesel.schema.AlterAlgorithm.COPY || fallback) {
            Object started = executeAlterTableCopyDrop(table, query, column, newColumns, newTypes);
            if (fallback) {
                return "Warning: ALGORITHM=INPLACE is not supported for indexed column "
                        + column + "; fell back to ALGORITHM=COPY. " + started;
            }
            return started;
        }

        applyInplaceDropColumn(table, tableName, column, query.getLockMode(), newColumns, newTypes);
        scheduleDropColumnStrip(table);
        return "Table altered successfully: dropped column " + column;
    }

    private void validateDroppableColumn(Table table, String column) {
        String pk = table.getPrimaryKeyColumn();
        if (pk != null && pk.equalsIgnoreCase(column)) {
            throw new DieselException("Primary key column cannot be dropped: " + column);
        }
        if (table.hasClusteredIndex() && table.getClusteredIndexColumn() != null
                && table.getClusteredIndexColumn().equalsIgnoreCase(column)) {
            throw new DieselException("Clustered index column cannot be dropped: " + column);
        }
    }

    private void applyInplaceDropColumn(Table table, String tableName, String column,
                                        diesel.schema.AlterLockMode lockMode,
                                        List<String> newColumns, Map<String, Class<?>> newTypes) {
        // INPLACE path: metadata swap under LOCK gates (microsecond window),
        // then the physical strip runs on the background alter executor.
        table.beginAlterGate(lockMode);
        try {
            holdInplaceGateWindow();
            table.getTableLock().writeLock().lock();
            try {
                table.applySchemaChange(newColumns, newTypes, "DROP COLUMN " + column);
                publishAlterCatalog(tableName, table);
                invalidateCaches();
                table.markAlterPersistDirty();
            } finally {
                table.getTableLock().writeLock().unlock();
            }
        } finally {
            table.endAlterGate(lockMode);
        }
    }

    /**
     * Removes objects that reference a column being dropped with CASCADE (prompt4 #149).
     * Runs before the COPY rewrite / INPLACE metadata swap so neither the shadow
     * table nor the catalog republishes the removed constraints.
     */
    private void dropColumnDependents(Table table,
                                      List<ColumnDependencyChecker.ColumnDependent> dependents) {
        List<Table> affected = new ArrayList<>();
        List<String> droppedViews = new ArrayList<>();
        for (ColumnDependencyChecker.ColumnDependent dependent : dependents) {
            Table owner = dependent.ownerTable() == null
                    ? table : getTable(dependent.ownerTable());
            if (dependent.kind() == ColumnDependencyChecker.Kind.VIEW) {
                droppedViews.add(dependent.name());
            } else {
                dropColumnConstraint(owner, dependent, affected);
            }
        }
        if (!droppedViews.isEmpty()) {
            for (String view : droppedViews) {
                viewRegistry.remove(view);
            }
            persistViews();
        }
        for (Table owner : affected) {
            publishAlterCatalog(owner.getName(), owner);
            owner.markAlterPersistDirty();
        }
        invalidateCaches();
    }

    private void dropColumnConstraint(Table owner, ColumnDependencyChecker.ColumnDependent dependent,
                                      List<Table> affected) {
        if (owner == null) {
            return;
        }
        owner.getTableLock().writeLock().lock();
        try {
            cancelConstraintValidation(owner.getName(), dependent.name());
            if (dependent.kind() == ColumnDependencyChecker.Kind.CHECK) {
                ConstraintRegistry.remove(owner, dependent.name());
            } else {
                owner.removeForeignKey(dependent.name());
            }
        } finally {
            owner.getTableLock().writeLock().unlock();
        }
        if (!affected.contains(owner)) {
            affected.add(owner);
        }
    }

    /**
     * Executes {@code ALTER TABLE ... EXCHANGE PARTITION ... WITH TABLE ...}
     * (prompt4 #65).
     */
    private Object executeExchangePartition(AlterTableExchangePartitionQuery query) {
        PartitionExchange.ExchangeResult result = exchangePartition(
                query.getTableName(), query.getPartitionName(), query.getOtherTableName());
        return "Partition " + result.partitionName() + " of table " + result.parentTable()
                + " exchanged with table " + result.otherTable() + " (" + result.rowsToOther()
                + " rows out, " + result.rowsToParent() + " rows in)";
    }

    /**
     * Exchanges one partition's rows with another table's rows atomically.
     *
     * @param parentTableName the partitioned table
     * @param partitionName   the partition to exchange
     * @param otherTableName  the table that supplies the replacement rows
     * @return details of the performed swap
     */
    public PartitionExchange.ExchangeResult exchangePartition(String parentTableName,
                                                              String partitionName,
                                                              String otherTableName) {
        return PartitionExchange.exchange(this, parentTableName, partitionName, otherTableName);
    }

    /**
     * Attaches a two-level (level-2) partitioning scheme to an existing
     * level-1 partition (prompt4 #65). LIST schemes take one value list per
     * subpartition; HASH schemes take the total number of subpartitions.
     *
     * @param parentTableName the partitioned table name
     * @param partitionName   the level-1 partition to subdivide
     * @param type            LIST or HASH
     * @param column          the level-2 partitioning column
     * @param listValues      one value list per LIST subpartition, or null
     * @param hashPartitions  number of HASH subpartitions, or null
     * @return the registered scheme
     */
    public Subpartition createSubpartition(String parentTableName, String partitionName,
                                           PartitionManager.PartitionType type, String column,
                                           List<List<Object>> listValues, Integer hashPartitions) {
        Table parent = getTable(parentTableName);
        PartitionManager manager = parent.getPartitionManager();
        if (manager == null || !parent.isPartitioned()) {
            throw new IllegalArgumentException("Table " + parentTableName + " is not partitioned");
        }
        if (manager.findPartitionByName(partitionName) == null) {
            throw new IllegalArgumentException("Partition " + partitionName
                    + " does not exist in table " + parentTableName);
        }

        Subpartition sub = buildSubpartition(manager, parent, partitionName, type,
                column, listValues, hashPartitions);
        invalidateCaches();
        return sub;
    }

    private static final class SubpartitionParts {
        final List<PartitionManager.Partition> parts = new ArrayList<>();
        PartitionManager.Partition defaultPart;
    }

    private Subpartition buildSubpartition(PartitionManager manager, Table parent, String partitionName,
                                           PartitionManager.PartitionType type, String column,
                                           List<List<Object>> listValues, Integer hashPartitions) {
        SubpartitionParts built;
        if (type == PartitionManager.PartitionType.LIST) {
            built = buildListSubpartitions(parent, partitionName, listValues);
        } else if (type == PartitionManager.PartitionType.HASH) {
            built = buildHashSubpartitions(parent, partitionName, hashPartitions);
        } else {
            throw new IllegalArgumentException("Subpartition type must be LIST or HASH: " + type);
        }
        Subpartition sub = new Subpartition(
                partitionName + "_" + type.name().toLowerCase(java.util.Locale.ROOT),
                partitionName, type, column, built.parts, built.defaultPart);
        manager.addSubpartition(sub);
        return sub;
    }

    private SubpartitionParts buildListSubpartitions(Table parent, String partitionName,
                                                     List<List<Object>> listValues) {
        if (listValues == null || listValues.isEmpty()) {
            throw new IllegalArgumentException("LIST subpartitioning requires value lists");
        }
        SubpartitionParts built = new SubpartitionParts();
        for (int i = 0; i < listValues.size(); i++) {
            List<Object> values = listValues.get(i);
            ListPartition part = new ListPartition(partitionName + "_sub_" + i, parent, values);
            if (containsNull(values)) {
                built.defaultPart = part;
            } else {
                built.parts.add(part);
            }
        }
        return built;
    }

    private SubpartitionParts buildHashSubpartitions(Table parent, String partitionName,
                                                     Integer hashPartitions) {
        int total = hashPartitions == null ? 4 : hashPartitions;
        if (total <= 0) {
            throw new IllegalArgumentException("HASH subpartition count must be positive");
        }
        SubpartitionParts built = new SubpartitionParts();
        for (int i = 0; i < total; i++) {
            built.parts.add(new HashPartition(partitionName + "_sub_" + i, parent, i, total));
        }
        return built;
    }

    private static boolean containsNull(List<?> values) {
        if (values == null) {
            return false;
        }
        for (Object value : values) {
            if (value == null) {
                return true;
            }
        }
        return false;
    }

    /**
     * Starts the background ALGORITHM=COPY rewrite for a DROP COLUMN
     * (prompt4 #39): the shadow strips the column's keys, the column's indexes
     * are removed at swap time (so a rollback restores everything untouched).
     */
    private Object executeAlterTableCopyDrop(Table table, AlterTableDropColumnQuery query,
                                             String column, List<String> newColumns,
                                             Map<String, Class<?>> newTypes) {
        String tableName = query.getTableName();
        AlterTableCopyAlgorithm algorithm = new AlterTableCopyAlgorithm(this, table, newColumns, newTypes,
                "DROP COLUMN " + column, column);
        activeAlters.put(tableName, algorithm);
        try {
            algorithm.start(getAlterCopyExecutor());
        } catch (RuntimeException e) {
            activeAlters.remove(tableName, algorithm);
            throw e;
        }
        return "Table alter (ALGORITHM=COPY) started: dropping column "
                + column + " from " + tableName;
    }

    /**
     * Schedules the physical strip of dropped-column keys after an INPLACE
     * DROP COLUMN (prompt4 #39). compact() skips (deferring to vacuum) while
     * MVCC/tombstones are in flight; a shutdown executor just leaves the strip
     * to the next vacuum pass or saveToFile compaction.
     */
    private void scheduleDropColumnStrip(Table table) {
        try {
            getAlterCopyExecutor().submit(() -> {
                try {
                    table.compact();
                } catch (RuntimeException e) {
                    LOGGER.warn(
                            "Background DROP COLUMN strip failed for table {}; vacuum will retry",
                            table.getName(), e);
                }
            });
        } catch (java.util.concurrent.RejectedExecutionException e) {
            LOGGER.debug(
                    "DROP COLUMN strip not scheduled (executor shut down): {}", table.getName());
        }
    }

    /** Single daemon worker for background online-ALTER copies. */
    private java.util.concurrent.ExecutorService getAlterCopyExecutor() {
        java.util.concurrent.ExecutorService executor = alterCopyExecutor;
        if (executor == null) {
            synchronized (this) {
                executor = alterCopyExecutor;
                if (executor == null) {
                    executor = java.util.concurrent.Executors.newSingleThreadExecutor(r -> {
                        Thread t = new Thread(r, "diesel-alter-copy");
                        t.setDaemon(true);
                        return t;
                    });
                    alterCopyExecutor = executor;
                }
            }
        }
        return executor;
    }

    /**
     * Publishes the table's current schema version to the system catalog
     * (shared by the step-1 metadata-only path and the ALGORITHM=COPY
     * finalize). Caller must hold the table write lock.
     */
    /** Builds catalog column metadata from live table state (prompt4 #93). */
    private List<CatalogSchema.ColumnSchema> buildCatalogColumns(Table table) {
        List<CatalogSchema.ColumnSchema> columnSchemas = new ArrayList<>();
        Map<String, String> notNullNames = table.getNotNullConstraintNames();
        Map<String, String> defaultNames = table.getDefaultConstraintNames();
        Set<String> notNullColumns = table.getNotNullColumns();
        for (String column : table.getColumns()) {
            Class<?> type = table.getColumnTypes().get(column);
            columnSchemas.add(new CatalogSchema.ColumnSchema(
                    column,
                    catalogColumnType(table, column, type),
                    !notNullColumns.contains(column),
                    column.equals(table.getPrimaryKeyColumn()),
                    table.getDefaultExpression(column),
                    notNullNames.get(column),
                    defaultNames.get(column)
            ));
        }
        return columnSchemas;
    }

    private String catalogColumnType(Table table, String column, Class<?> type) {
        if (type == null) {
            return Object.class.getSimpleName();
        }
        if (type == diesel.types.JsonbType.class) {
            return diesel.SqlKeywords.TYPE_JSONB;
        }
        if (type == diesel.types.ArrayType.class) {
            return diesel.SqlKeywords.TYPE_ARRAY;
        }
        if (type == EnumType.class) {
            return Optional.ofNullable(enumColumnType(table.getName(), column))
                    .orElse(SqlKeywords.TYPE_STRING);
        }
        if (type == diesel.types.IntervalType.class) {
            return SqlKeywords.TYPE_INTERVAL;
        }
        if (type == diesel.types.InetType.class) {
            return SqlKeywords.TYPE_INET;
        }
        if (type == diesel.types.CidrType.class) {
            return SqlKeywords.TYPE_CIDR;
        }
        if (type == diesel.types.BitType.class) {
            return SqlKeywords.TYPE_BIT;
        }
        if (type == diesel.types.BitVaryingType.class) {
            return SqlKeywords.TYPE_BIT_VARYING;
        }
        return type.getSimpleName();
    }

    private void preserveMaterializedViewMetadata(String tableName, CatalogSchema schema) {
        CatalogSchema existing = catalog.getTableSchema(tableName);
        if (existing != null && existing.isMaterializedView()) {
            schema.setMaterializedView(true);
            schema.setMaterializedViewDefinition(existing.getMaterializedViewDefinition());
            schema.setMaterializedViewRefreshPolicy(existing.getMaterializedViewRefreshPolicy());
            schema.setMaterializedViewRefreshInterval(existing.getMaterializedViewRefreshInterval());
            schema.setMaterializedViewLastRefreshCsn(existing.getMaterializedViewLastRefreshCsn());
        }
    }

    void publishAlterCatalog(String tableName, Table table) {
        CatalogSchema catalogSchema = new CatalogSchema(
                tableName,
                buildCatalogColumns(table),
                table.getPrimaryKeyColumn(),
                table.getStorageType(),
                new ArrayList<>(table.getSequences().keySet()),
                new ArrayList<>()
        );
        catalogSchema.setSchemaVersion(table.getSchemaVersions().currentVersion());
        catalogSchema.setForeignKeys(table.getForeignKeys());
        catalogSchema.setCheckConstraints(table.getCheckConstraints());
        catalogSchema.setTriggers(triggerManager.forTable(tableName));
        preserveMaterializedViewMetadata(tableName, catalogSchema);
        getCatalog().updateTableSchema(catalogSchema);
        // DDL contract: cached plans against the old schema are stale
        invalidateCaches();
    }

    /**
     * Bookkeeping when a background ALTER COPY reaches a terminal state:
     * removes the entry from the active map and pushes its final
     * {@code ALTER STATUS} row onto the bounded history.
     */
    void onAlterFinished(AlterTableCopyAlgorithm algorithm) {
        activeAlters.remove(algorithm.getTableName(), algorithm);
        Map<String, Object> row = algorithm.statusRow();
        synchronized (alterHistory) {
            alterHistory.addFirst(row);
            while (alterHistory.size() > ALTER_HISTORY_LIMIT) {
                alterHistory.removeLast();
            }
        }
    }

    /** True while an ALGORITHM=COPY rewrite is running (or finalizing) on the table. */
    boolean isAlterCopyActive(String tableName) {
        return activeAlters.containsKey(tableName);
    }

    /**
     * {@code ALTER STATUS}: one row per online ALTER - active copies first,
     * then the recent history (newest first).
     */
    List<Map<String, Object>> executeAlterStatus() {
        List<Map<String, Object>> rows = new ArrayList<>();
        for (ConstraintValidationJob job : activeConstraintValidations.values()) {
            rows.add(job.statusRow());
        }
        for (AlterTableCopyAlgorithm algorithm : activeAlters.values()) {
            rows.add(algorithm.statusRow());
        }
        synchronized (alterHistory) {
            rows.addAll(alterHistory);
        }
        return rows;
    }

    /**
     * Requests cancellation of a running ALTER COPY (rollback semantics: the
     * old schema and data stay authoritative). Returns false when no copy is
     * active for the table.
     */
    public boolean cancelAlter(String tableName) {
        AlterTableCopyAlgorithm algorithm = activeAlters.get(tableName);
        if (algorithm == null) {
            return false;
        }
        algorithm.requestCancel();
        return true;
    }

    /**
     * Returns the RBAC user store, creating the four {@code DIESEL_*} system
     * tables on first use (prompt4 #30). Lazy so non-security workloads never
     * pay for it.
     */
    UserStore getUserStore() {
        UserStore local = userStore;
        if (local != null) {
            return local;
        }
        synchronized (this) {
            if (userStore == null) {
                ensureSystemTables();
                ensurePrivilegeColumnsColumn();
                int iterations = ConfigLoader.getInt("security.pbkdf2.iterations",
                        PasswordHasher.DEFAULT_ITERATIONS);
                userStore = new UserStore(new SystemTableBackend(), new PasswordHasher(iterations));
                userStore.ensureAdminPrivileges();
            }
            return userStore;
        }
    }

    public Table ensureStatsTable() {
        Table stats = tables.get(StatisticsCollector.STATS_TABLE);
        if (stats == null) {
            synchronized (this) {
                stats = tables.get(StatisticsCollector.STATS_TABLE);
                if (stats == null) {
                    ensureSystemTable(StatisticsCollector.STATS_TABLE,
                            StatisticsCollector.STATS_COLUMNS, null);
                    stats = tables.get(StatisticsCollector.STATS_TABLE);
                }
            }
        }
        return stats;
    }

    public Table ensureStatsHistoryTable() {
        Table history = tables.get(RuntimeStatisticsCollector.HISTORY_TABLE);
        if (history == null) {
            synchronized (this) {
                history = tables.get(RuntimeStatisticsCollector.HISTORY_TABLE);
                if (history == null) {
                    ensureSystemTable(RuntimeStatisticsCollector.HISTORY_TABLE,
                            RuntimeStatisticsCollector.HISTORY_COLUMNS, null);
                    history = tables.get(RuntimeStatisticsCollector.HISTORY_TABLE);
                }
            }
        }
        return history;
    }

    /** Persistent cardinality feedback for the CBO (prompt4 #131). */
    public PlanFeedbackStore getPlanFeedbackStore() {
        return planFeedbackStore;
    }

    /** Worker count for the parallel scan (prompt4 #132); default from config. */
    public int getMaxParallelWorkers() {
        return maxParallelWorkers;
    }

    public Table ensurePlanFeedbackTable() {
        Table feedback = tables.get(PlanFeedback.TABLE);
        if (feedback == null) {
            synchronized (this) {
                feedback = tables.get(PlanFeedback.TABLE);
                if (feedback == null) {
                    ensureSystemTable(PlanFeedback.TABLE, PlanFeedback.COLUMNS, null);
                    feedback = tables.get(PlanFeedback.TABLE);
                }
            }
        }
        return feedback;
    }

    private void loadPlanFeedbackFromSystemTable() {
        Table table = tables.get(PlanFeedback.TABLE);
        if (table == null) {
            return;
        }
        List<PlanFeedback> loaded = new ArrayList<>();
        for (Map<String, Object> row : table.getLiveRows()) {
            PlanFeedback feedback = PlanFeedback.fromRow(row);
            if (feedback != null) {
                loaded.add(feedback);
            }
        }
        planFeedbackStore.loadFrom(loaded);
    }

    private void ensureSystemTables() {
        ensureSystemTable(UserStoreBackend.USERS,
                List.of("ID", "NAME", "PASSWORD_HASH", COL_CREATED_AT), "ID");
        ensureSystemTable(UserStoreBackend.ROLES,
                List.of("ID", "NAME", COL_CREATED_AT, CATALOG_BYPASSRLS), "ID");
        ensureRoleBypassRlsColumn();
        ensureSystemTable(UserStoreBackend.USER_ROLES,
                List.of("ID", "USER_ID", "ROLE_ID"), "ID");
        ensureSystemTable(UserStoreBackend.PRIVILEGES,
                List.of("ID", "ROLE_ID", "ACTION", COL_TABLE_NAME, CATALOG_COLUMNS), "ID");
    }

    private void ensureSystemTable(String name, List<String> columns, String primaryKey) {
        if (tables.containsKey(name)) {
            return;
        }
        Map<String, Class<?>> types = new HashMap<>();
        for (String column : columns) {
            types.put(column, String.class);
        }
        createTable(name, columns, types, primaryKey);
        LOGGER.info("Created system table {}", name);
    }

    /**
     * Returns the SNI tenant store, creating the {@code DIESEL_TENANTS}
     * system table on first use (prompt4 #36). Lazy so deployments without
     * multi-tenant TLS never pay for it.
     */
    TenantStore getTenantStore() {
        TenantStore local = tenantStore;
        if (local != null) {
            return local;
        }
        synchronized (this) {
            if (tenantStore == null) {
                ensureSystemTable(TenantStoreBackend.TENANTS,
                        List.of("ID", "NAME", "SNI_HOSTNAME", "KEYSTORE_PATH",
                                "KEYSTORE_PASSWORD", COL_CREATED_AT), "ID");
                tenantStore = new TenantStore(new TenantTableBackend());
            }
            return tenantStore;
        }
    }

    /** Replication slot registry — lazy initialization (prompt4 #59). */
    private ReplicationSlotRegistry getReplicationSlotRegistry() {
        synchronized (this) {
            if (replicationSlotRegistry == null) {
                ensureSystemTable(REPLICATION_SLOTS_TABLE,
                        List.of("ID", COL_SLOT_NAME, COL_CONFIRMED_FLUSH_LSN, COL_RESTART_LSN, COL_CREATED_AT), "ID");
                replicationSlotRegistry = new ReplicationSlotRegistry();
                // Load existing slots from the system table
                loadReplicationSlots();
            }
            return replicationSlotRegistry;
        }
    }

    public ReplicationRegistry getReplicationRegistry() {
        synchronized (this) {
            if (replicationRegistry == null) {
                ensureSystemTable(REPLICATION_REGISTRY_TABLE,
                        List.of("ID", "TYPE", "NAME", COL_PUBLICATION_NAME, "MASTER_HOST", "MASTER_PORT", "CONFLICT_RESOLUTION", "ENABLED", COL_CREATED_AT), "ID");
                replicationRegistry = new ReplicationRegistry();
                // Load existing publications and subscriptions from the system table
                loadReplicationRegistry();
            }
            return replicationRegistry;
        }
    }

    /** Load existing replication slots from the system table (prompt4 #59). */
    private void loadReplicationSlots() {
        Table slotsTable = getTable(REPLICATION_SLOTS_TABLE);
        if (slotsTable != null) {
            LOGGER.debug("DEBUG: Loading {} replication slots from table", slotsTable.getRows().size());
            for (Map<String, Object> row : slotsTable.getRows()) {
                String slotName = (String) row.get(COL_SLOT_NAME);
                String confirmedFlushLsnStr = (String) row.get(COL_CONFIRMED_FLUSH_LSN);
                String restartLsnStr = (String) row.get(COL_RESTART_LSN);
                LOGGER.debug("DEBUG: Loading slot {} with confirmedFlushLsn={}, restartLsn={}", slotName, confirmedFlushLsnStr, restartLsnStr);
                
                long confirmedFlushLsn = Long.parseLong(confirmedFlushLsnStr);
                long restartLsn = Long.parseLong(restartLsnStr);
                
                ReplicationSlot slot = new ReplicationSlot(slotName, restartLsn);
                slot.setConfirmedFlushLsn(confirmedFlushLsn);
                getReplicationSlotRegistry().createSlot(slotName, restartLsn);
                getReplicationSlotRegistry().updateConfirmedFlushLsn(slotName, confirmedFlushLsn);
                LOGGER.debug("DEBUG: Loaded slot {} with confirmedFlushLsn={}", slotName, confirmedFlushLsn);
            }
        }
    }

    /** Load existing publications and subscriptions from the system table (prompt4 #61). */
    private void loadReplicationRegistry() {
        Table registryTable = getTable(REPLICATION_REGISTRY_TABLE);
        if (registryTable != null) {
            LOGGER.debug("DEBUG: Loading {} replication registry entries from table", registryTable.getRows().size());
            for (Map<String, Object> row : registryTable.getRows()) {
                loadReplicationRegistryRow(row);
            }
        }
    }

    private void loadReplicationRegistryRow(Map<String, Object> row) {
        String type = (String) row.get("TYPE");
        String name = (String) row.get("NAME");
        String conflictResolution = (String) row.get("CONFLICT_RESOLUTION");
        Boolean enabled = (Boolean) row.get("ENABLED");
        if (enabled == null) {
            enabled = true;
        }
        LOGGER.debug("DEBUG: Loading replication registry entry: type={}, name={}, conflictResolution={}, enabled={}", type, name, conflictResolution, enabled);
        if ("PUBLICATION".equals(type)) {
            loadPublicationRegistryEntry(name, conflictResolution, (String) row.get(COL_PUBLICATION_NAME));
        } else if ("SUBSCRIPTION".equals(type)) {
            loadSubscriptionRegistryEntry(name, conflictResolution, enabled, row);
        }
    }

    private void loadPublicationRegistryEntry(String publicationName, String conflictResolution,
                                              String tablesStr) {
        Publication.ConflictResolutionStrategy strategy =
                Publication.ConflictResolutionStrategy.valueOf(conflictResolution.toUpperCase());
        Publication publication;
        if (tablesStr != null && !tablesStr.trim().isEmpty()) {
            String[] tableNames = tablesStr.split(",");
            Set<String> tables = new HashSet<>();
            for (String tableName : tableNames) {
                tables.add(tableName.trim());
            }
            publication = new Publication(publicationName, tables, strategy);
        } else {
            publication = new Publication(publicationName, strategy);
        }
        getReplicationRegistry().createPublication(publication);
        LOGGER.debug("DEBUG: Loaded publication {}", publicationName);
    }

    private void loadSubscriptionRegistryEntry(String subscriptionName, String conflictResolution,
                                               Boolean enabled, Map<String, Object> row) {
        String publicationName = (String) row.get(COL_PUBLICATION_NAME);
        String masterHost = (String) row.get("MASTER_HOST");
        int masterPort = Integer.parseInt((String) row.get("MASTER_PORT"));
        Subscription.ConflictResolutionStrategy strategy =
                Subscription.ConflictResolutionStrategy.valueOf(conflictResolution.toUpperCase());
        Subscription subscription = new Subscription(subscriptionName, publicationName,
                masterHost, masterPort, strategy, enabled);
        getReplicationRegistry().createSubscription(subscription);
        LOGGER.debug("DEBUG: Loaded subscription {}", subscriptionName);
    }

    /** CREATE TENANT — stores the SNI→keystore mapping (prompt4 #36). */
    String executeCreateTenant(CreateTenantQuery query) {
        getTenantStore().createTenant(query.getTenantName(), query.getSniHostname(),
                query.getKeystorePath(), query.getKeystorePassword());
        return "Tenant created: " + query.getTenantName();
    }

    /** DROP TENANT — removes the mapping (prompt4 #36). */
    String executeDropTenant(DropTenantQuery query) {
        getTenantStore().dropTenant(query.getTenantName());
        return "Tenant dropped: " + query.getTenantName();
    }

    /** CREATE USER — hashes the password and stores the account (prompt4 #30). */
    String executeCreateUser(CreateUserQuery query) {
        getUserStore().createUser(query.getUserName(), query.getPassword());
        return "User created: " + query.getUserName();
    }

    /** CREATE ROLE — stores the role (prompt4 #30). */
    String executeCreateRole(CreateRoleQuery query) {
        getUserStore().createRole(query.getRoleName(), query.isBypassRls());
        return "Role created: " + query.getRoleName();
    }

    /** DROP USER — removes the account and its memberships (prompt4 #144). */
    String executeDropUser(DropUserQuery query) {
        getUserStore().deleteUser(query.getUserName());
        return "User dropped: " + query.getUserName();
    }

    /** DROP ROLE — removes the role, memberships and privileges (prompt4 #144). */
    String executeDropRole(DropRoleQuery query) {
        getUserStore().deleteRole(query.getRoleName());
        return "Role dropped: " + query.getRoleName();
    }

    /** ALTER ROLE — toggles the BYPASSRLS attribute (prompt4 #121). */
    String executeAlterRole(AlterRoleQuery query) {
        getUserStore().setRoleBypassRls(query.getRoleName(), query.isBypassRls());
        return "Role altered: " + query.getRoleName();
    }

    /** GRANT role TO user — links the two (prompt4 #30). */
    String executeGrantRole(GrantRoleQuery query) {
        getUserStore().grantRoleToUser(query.getUserName(), query.getRoleName());
        return "Role granted: " + query.getRoleName() + " -> " + query.getUserName();
    }

    /** ALTER USER — replaces the password hash and clears a forced change (prompt4 #31). */
    String executeAlterUser(AlterUserQuery query) {
        getUserStore().updatePassword(query.getUserName(), query.getPassword());
        return "Password changed: " + query.getUserName();
    }

    /** CREATE REPLICATION SLOT — creates a replication slot (prompt4 #59). */
    String executeCreateReplicationSlot(CreateReplicationSlotQuery query) {
        ReplicationSlotRegistry registry = getReplicationSlotRegistry();
        long currentLsn = getCurrentWALLSN();
        registry.createSlot(query.getSlotName(), currentLsn);
        
        // Persist the slot to the system table
        Table slotsTable = getTable(REPLICATION_SLOTS_TABLE);
        if (slotsTable != null) {
            Map<String, Object> slotRow = new HashMap<>();
            slotRow.put(COL_SLOT_NAME, query.getSlotName());
            slotRow.put(COL_CONFIRMED_FLUSH_LSN, currentLsn);
            slotRow.put(COL_RESTART_LSN, currentLsn);
            slotRow.put(COL_CREATED_AT, System.currentTimeMillis());
            slotsTable.addRow(slotRow);
        }
        
        return "Replication slot created: " + query.getSlotName();
    }

    /** DROP REPLICATION SLOT — removes a replication slot (prompt4 #59). */
    String executeDropReplicationSlot(DropReplicationSlotQuery query) {
        ReplicationSlotRegistry registry = getReplicationSlotRegistry();
        boolean dropped = registry.dropSlot(query.getSlotName());
        
        if (dropped) {
            // Remove from the system table
            Table slotsTable = getTable(REPLICATION_SLOTS_TABLE);
            if (slotsTable != null) {
                List<Map<String, Object>> current = slotsTable.getRows();
                for (int i = 0; i < current.size(); i++) {
                    if (Objects.equals(query.getSlotName(), current.get(i).get(COL_SLOT_NAME))) {
                        slotsTable.removeRow(i);
                        slotsTable.saveToFile(REPLICATION_SLOTS_TABLE);
                        return "Replication slot dropped: " + query.getSlotName();
                    }
                }
                }
                return "Replication slot not found: " + query.getSlotName();
            } else {
            return "Replication slot not found: " + query.getSlotName();
        }
    }

    /** GRANT privilege TO role — grants one or more privileges (prompt4 #32). */
    public String executeGrantPrivilege(GrantPrivilegeQuery query) {
        for (Privilege.Action action : query.getActions()) {
            getUserStore().grantPrivilege(query.getRoleName(), action, query.getTableName());
        }
        return "Privilege granted: " + String.join(", ", actionNames(query.getActions())) + 
               " on " + (query.getTableName().isEmpty() ? "database" : query.getTableName()) + 
               " -> " + query.getRoleName();
    }

    /** REVOKE privilege FROM role — revokes one or more privileges (prompt4 #32). */
    public String executeRevokePrivilege(RevokePrivilegeQuery query) {
        for (Privilege.Action action : query.getActions()) {
            getUserStore().revokePrivilege(query.getRoleName(), action, query.getTableName());
        }
        return "Privilege revoked: " + String.join(", ", actionNames(query.getActions())) + 
               " on " + (query.getTableName().isEmpty() ? "database" : query.getTableName()) + 
               " -> " + query.getRoleName();
    }

    /** GRANT SELECT|UPDATE (columns) ON table TO role (prompt4 #122). */
    public String executeColumnGrant(ColumnGrantQuery query) {
        getUserStore().grantPrivilege(query.getRoleName(), query.getAction(), query.getTableName(),
                query.getColumns());
        getAuthorizer().invalidateAll();
        return "Privilege granted: " + query.getAction() + " (" + String.join(", ", query.getColumns())
                + ") on " + query.getTableName() + " -> " + query.getRoleName();
    }

    /** REVOKE SELECT|UPDATE (columns) ON table FROM role (prompt4 #122). */
    public String executeColumnRevoke(ColumnRevokeQuery query) {
        getUserStore().revokePrivilege(query.getRoleName(), query.getAction(), query.getTableName(),
                query.getColumns());
        getAuthorizer().invalidateAll();
        return "Privilege revoked: " + query.getAction() + " (" + String.join(", ", query.getColumns())
                + ") on " + query.getTableName() + " -> " + query.getRoleName();
    }

    /** CREATE MASKING POLICY (prompt4 #122): register, persist and evict plans. */
    public Object createMaskingPolicy(CreateMaskingPolicyQuery query) {
        MaskingPolicy policy = query.getPolicy();
        if (tables.get(MaskingPolicy.upper(policy.getTable())) == null) {
            throw new TableNotFoundException(ErrorMessages.TABLE_PREFIX + policy.getTable()
                    + ErrorMessages.DOES_NOT_EXIST);
        }
        maskingPolicyRegistry.register(policy);
        persistMaskingPolicies();
        invalidateCaches();
        return "Masking policy created: " + policy.getName();
    }

    private void persistMaskingPolicies() {
        Table table = ensureRlsTable(MaskingPolicy.POLICIES_TABLE,
                List.of(MaskingPolicy.ID_COLUMN, MaskingPolicy.POLICY_NAME_COLUMN,
                        MaskingPolicy.TABLE_NAME_COLUMN, MaskingPolicy.COLUMN_NAME_COLUMN,
                        MaskingPolicy.EXPRESSION_COLUMN));
        List<Map<String, Object>> rows = new ArrayList<>();
        for (MaskingPolicy policy : maskingPolicyRegistry.allPolicies()) {
            rows.add(policy.toRow());
        }
        table.replaceRowsAtomically(rows);
        table.saveToFile(MaskingPolicy.POLICIES_TABLE);
    }

    private void loadMaskingPoliciesFromSystemTable() {
        Table table = tables.get(MaskingPolicy.POLICIES_TABLE);
        if (table == null) {
            return;
        }
        List<MaskingPolicy> loaded = new ArrayList<>();
        for (Map<String, Object> row : table.getLiveRows()) {
            MaskingPolicy policy = MaskingPolicy.fromRow(row);
            if (policy != null) {
                loaded.add(policy);
            }
        }
        maskingPolicyRegistry.loadPolicies(loaded);
    }

    private static List<String> actionNames(List<Privilege.Action> actions) {
        List<String> names = new ArrayList<>(actions.size());
        for (Privilege.Action action : actions) {
            names.add(action.name());
        }
        return names;
    }

    /**
     * Returns the authorizer for privilege checking (prompt4 #32). Lazy so
     * non-security workloads never pay for it.
     */
    Authorizer getAuthorizer() {
        Authorizer local = authorizer;
        if (local != null) {
            return local;
        }
        synchronized (this) {
            if (authorizer == null) {
                authorizer = new Authorizer(getUserStore());
            }
            return authorizer;
        }
    }

    /**
     * Returns the SQL audit logger (prompt4 #33), or {@code null} when
     * {@code audit.enabled} is false (the default). Lazy so development
     * workloads pay nothing: the hot path is a single volatile read.
     * On first use with auditing enabled the {@code DIESEL_AUDIT_LOG}
     * system table is created.
     */
    AuditLogger getAuditLogger() {
        if (auditInitDone) {
            return auditLogger;
        }
        synchronized (this) {
            if (!auditInitDone) {
                AuditLogger created = AuditLogger.create(new AuditTableBackend(),
                        Path.of(dataDir, "audit-archive"));
                if (created.isEnabled()) {
                    ensureSystemTable(AuditBackend.AUDIT,
                            List.of("ID", "EVENT_TIME", "USER_NAME", "SOURCE_IP",
                                    "QUERY", "STATUS", "DURATION_MS"),
                            "ID");
                    auditLogger = created;
                }
                auditInitDone = true;
            }
            return auditLogger;
        }
    }

    /** Bridges AuditLogger onto the DIESEL_AUDIT_LOG table (prompt4 #33). */
    private final class AuditTableBackend implements AuditBackend {
        @Override
        public List<Map<String, Object>> readAll() {
            return getTable(AUDIT).getRows();
        }

        @Override
        public void appendRow(Map<String, Object> row) {
            Table table = getTable(AUDIT);
            table.addRow(row);
            table.saveToFile(AUDIT);
        }

        @Override
        public void appendBatch(List<Map<String, Object>> rows) {
            Table table = getTable(AUDIT);
            for (Map<String, Object> row : rows) {
                table.addRow(row);
            }
            table.saveToFile(AUDIT);
        }

        @Override
        public void deleteRows(List<String> ids) {
            Table table = getTable(AUDIT);
            List<Map<String, Object>> current = table.getRows();
            for (int i = current.size() - 1; i >= 0; i--) {
                if (ids.contains(String.valueOf(current.get(i).get("ID")))) {
                    table.removeRow(i);
                }
            }
            table.saveToFile(AUDIT);
        }
    }

    /** Bridges UserStore onto the DIESEL_* system tables (prompt4 #30). */
    private final class SystemTableBackend implements UserStoreBackend {
        @Override
        public List<Map<String, Object>> readAll(String tableName) {
            return getTable(tableName).getRows();
        }

        @Override
        public void appendRow(String tableName, Map<String, Object> row) {
            Table table = getTable(tableName);
            table.addRow(row);
            table.saveToFile(tableName);
        }

        @Override
        public void updateRow(String tableName, Map<String, Object> row) {
            Table table = getTable(tableName);
            Object id = row.get("ID");
            List<Map<String, Object>> current = table.getRows();
            for (int i = 0; i < current.size(); i++) {
                if (Objects.equals(id, current.get(i).get("ID"))) {
                    table.updateRowInPlace(i, row);
                    table.saveToFile(tableName);
                    return;
                }
            }
            throw new IllegalStateException(NO_ROW_WITH_ID_PREFIX + id + " in " + tableName);
        }

        @Override
        public void deleteRow(String tableName, String id) {
            Table table = getTable(tableName);
            List<Map<String, Object>> current = table.getRows();
            for (int i = 0; i < current.size(); i++) {
                if (Objects.equals(id, current.get(i).get("ID"))) {
                    table.removeRow(i);
                    table.saveToFile(tableName);
                    return;
                }
            }
            throw new IllegalStateException(NO_ROW_WITH_ID_PREFIX + id + " in " + tableName);
        }
    }

    /** Bridges TenantStore onto the DIESEL_TENANTS system table (prompt4 #36). */
    private final class TenantTableBackend implements TenantStoreBackend {
        @Override
        public List<Map<String, Object>> readAll() {
            return getTable(TENANTS).getRows();
        }

        @Override
        public void appendRow(Map<String, Object> row) {
            Table table = getTable(TENANTS);
            table.addRow(row);
            table.saveToFile(TENANTS);
        }

        @Override
        public void deleteRow(String id) {
            Table table = getTable(TENANTS);
            List<Map<String, Object>> current = table.getRows();
            for (int i = 0; i < current.size(); i++) {
                if (Objects.equals(id, current.get(i).get("ID"))) {
                    table.removeRow(i);
                    table.saveToFile(TENANTS);
                    return;
                }
            }
            throw new IllegalStateException(NO_ROW_WITH_ID_PREFIX + id + " in " + TENANTS);
        }
    }

    private Object executeCreateIndex(CreateIndexQueryBase indexQuery, Transaction currentTransaction) {
        Table table = getTable(indexQuery.getTableName());
        indexQuery.execute(table);
        invalidateCaches();
        if (currentTransaction != null && currentTransaction.isActive()) {
            currentTransaction.updateTable(indexQuery.getTableName(), table);
        }
        return indexDescription(indexQuery) + " created successfully on "
                + indexQuery.getTableName() + "." + indexQuery.getColumnName();
    }

    /**
     * Executes DROP INDEX (prompt4 #150): removes the index from the in-memory
     * structure, its definition/catalog metadata and the persisted table file,
     * and registers an undo record so ROLLBACK restores it.
     */
    Object dropIndex(DropIndexQuery query, Transaction currentTransaction) {
        String indexName = query.getIndexName();
        String tableName = query.getTableName();

        if (tableName == null) {
            tableName = resolveIndexTableForDrop(indexName, query.isIfExists());
            if (tableName == null) {
                return INDEX_NAME_PREFIX + indexName + SKIP_DROP_SUFFIX;
            }
        }

        Table table = getTable(tableName);
        if (table == null) {
            throw new TableNotFoundException(
                    ErrorMessages.TABLE_PREFIX + tableName + ErrorMessages.DOES_NOT_EXIST);
        }

        IndexDropState state;
        table.getTableLock().writeLock().lock();
        try {
            state = resolveAndDropIndex(table, indexName, tableName, query.isIfExists());
            if (state == null) {
                return INDEX_NAME_PREFIX + indexName + SKIP_DROP_SUFFIX;
            }
        } finally {
            table.getTableLock().writeLock().unlock();
        }
        String resolvedKey = state.resolvedKey;

        if (currentTransaction != null && currentTransaction.isActive()) {
            currentTransaction.getUndoLog().addUndoRecord(
                    new UndoLog.DropIndexUndo(table.getName(), state.snapshot));
            currentTransaction.updateTable(tableName, table);
        }

        finalizeDropIndex(tableName, indexName, resolvedKey, currentTransaction, table);
        invalidateCaches();
        return INDEX_NAME_PREFIX + indexName + "' dropped successfully from " + tableName;
    }

    private static final class IndexDropState {
        final String resolvedKey;
        final Table.IndexStateSnapshot snapshot;

        IndexDropState(String resolvedKey, Table.IndexStateSnapshot snapshot) {
            this.resolvedKey = resolvedKey;
            this.snapshot = snapshot;
        }
    }

    private String resolveIndexTableForDrop(String indexName, boolean ifExists) {
        List<String> matches = findTablesWithIndex(indexName);
        if (matches.isEmpty()) {
            if (ifExists) {
                return null;
            }
            throw new IllegalArgumentException(INDEX_NAME_PREFIX + indexName + "' not found");
        }
        if (matches.size() > 1) {
            throw new IllegalArgumentException(INDEX_NAME_PREFIX + indexName
                    + "' exists on multiple tables (" + matches + "); use DROP INDEX "
                    + indexName + " ON <table>");
        }
        return matches.get(0);
    }

    private IndexDropState resolveAndDropIndex(Table table, String indexName,
                                               String tableName, boolean ifExists) {
        String resolvedKey = table.resolveIndexName(indexName);
        if (resolvedKey == null) {
            if (ifExists) {
                return null;
            }
            throw new IllegalArgumentException(
                    INDEX_NAME_PREFIX + indexName + "' not found on table " + tableName);
        }
        Table.IndexStateSnapshot snapshot = table.captureIndexState();
        table.dropIndexByName(indexName);
        return new IndexDropState(resolvedKey, snapshot);
    }

    private List<String> findTablesWithIndex(String indexName) {
        List<String> matches = new ArrayList<>();
        for (Table candidate : getTables()) {
            if (candidate.hasIndexNamed(indexName)) {
                matches.add(candidate.getName());
            }
        }
        return matches;
    }

    private void finalizeDropIndex(String tableName, String indexName, String resolvedKey,
                                   Transaction currentTransaction, Table table) {
        CatalogTable catalog = getCatalog();
        if (catalog != null) {
            catalog.dropIndex(tableName, indexName);
            if (!indexName.equalsIgnoreCase(resolvedKey)) {
                catalog.dropIndex(tableName, resolvedKey);
            }
        }
        // Inside a transaction the commit path persists the modified table;
        // writing here would make a rolled-back DROP durable on disk.
        if (currentTransaction == null || !currentTransaction.isActive()) {
            table.saveToFile(tableName);
            table.saveToSerializedFile(tableName);
        }
    }

    Object dropSequence(DropSequenceQuery query, Transaction currentTransaction) {
        String name = query.getName();
        if (!sequenceManager.hasSequence(name)) {
            if (query.isIfExists()) {
                return SEQUENCE_NAME_PREFIX + name + SKIP_DROP_SUFFIX;
            }
            throw new IllegalArgumentException(SEQUENCE_NAME_PREFIX + name + "' not found");
        }

        List<SequenceDependent> dependents = collectSequenceDependents(name);
        if (!dependents.isEmpty() && !query.isCascade()) {
            throw new ConstraintDependencyException("Cannot drop sequence " + name
                    + ": dependent objects " + SequenceDependencyChecker.describe(dependents)
                    + USE_CASCADE_SUFFIX);
        }

        SequenceManager.Snapshot snapshot = sequenceManager.capture(name);
        boolean inTransaction = currentTransaction != null && currentTransaction.isActive();
        if (inTransaction) {
            currentTransaction.getUndoLog().addUndoRecord(
                    new UndoLog.DropSequenceUndo(name, snapshot, dependents));
        }
        if (query.isCascade()) {
            removeSequenceDefaults(dependents, inTransaction, currentTransaction);
        }
        sequenceManager.drop(name, !inTransaction);
        invalidateCaches();
        return SEQUENCE_NAME_PREFIX + name + "' dropped successfully";
    }

    private List<SequenceDependent> collectSequenceDependents(String name) {
        List<SequenceDependent> candidates = new ArrayList<>();
        for (Table candidate : getTables()) {
            for (Map.Entry<String, String> entry : candidate.getColumnDefaults().entrySet()) {
                candidates.add(new SequenceDependent(candidate.getName(), entry.getKey(), entry.getValue()));
            }
        }
        return SequenceDependencyChecker.collectDependents(candidates, name);
    }

    private void removeSequenceDefaults(List<SequenceDependent> dependents,
                                        boolean inTransaction, Transaction currentTransaction) {
        for (SequenceDependent dependent : dependents) {
            Table table = getTable(dependent.tableName());
            if (table == null) {
                continue;
            }
            table.setColumnDefault(dependent.column(), null);
            publishAlterCatalog(dependent.tableName(), table);
            if (inTransaction) {
                table.markAlterPersistDirty();
                currentTransaction.registerModifiedTable(dependent.tableName(), table);
            } else {
                table.saveToFile(dependent.tableName());
                table.saveToSerializedFile(dependent.tableName());
            }
        }
    }

    void restoreDroppedSequence(UndoLog.DropSequenceUndo undo) {
        sequenceManager.restore(undo.getSnapshot());
        for (SequenceDependent dependent : undo.getRemovedDefaults()) {
            Table table = getTable(dependent.tableName());
            if (table == null) {
                continue;
            }
            table.setColumnDefault(dependent.column(), dependent.expression());
            publishAlterCatalog(dependent.tableName(), table);
            table.markAlterPersistDirty();
            table.saveToFile(dependent.tableName());
            table.saveToSerializedFile(dependent.tableName());
        }
        invalidateCaches();
    }

    Object truncateTables(TruncateTableQuery query, Transaction currentTransaction) {
        List<Table> tables = new ArrayList<>();
        for (String tableName : query.getTableNames()) {
            Table table = getTable(tableName);
            if (table == null) {
                throw new TableNotFoundException(
                        ErrorMessages.TABLE_PREFIX + tableName + ErrorMessages.DOES_NOT_EXIST);
            }
            tables.add(table);
        }

        boolean inTransaction = currentTransaction != null && currentTransaction.isActive();
        long txid = inTransaction ? currentTransaction.getTxid() : 0L;
        List<String> truncated = new ArrayList<>();
        for (Table table : tables) {
            Table.TruncateSnapshot snapshot = table.fastTruncate(inTransaction);
            if (inTransaction) {
                currentTransaction.getUndoLog().addUndoRecord(
                        new UndoLog.TruncateUndo(table.getName(), snapshot));
                currentTransaction.registerModifiedTable(table.getName(), table);
                appendTruncateWal(txid, table.getName(), snapshot);
            } else {
                table.saveToFile(table.getName());
                table.saveToSerializedFile(table.getName());
            }
            truncated.add(table.getName());
        }
        invalidateCaches();
        return "Table(s) truncated successfully: " + String.join(", ", truncated);
    }

    private void appendTruncateWal(long txid, String tableName, Table.TruncateSnapshot snapshot) {
        WALWriter writer = walWriter;
        if (writer == null || walConfig == null || !walConfig.isEnabled() || txid <= 0) {
            return;
        }
        try {
            byte[] payload = TruncatePayload.serialize(tableName, snapshot.getRows(),
                    snapshot.getSequenceValues());
            writer.append(txid, WALOpcode.TRUNCATE, null, payload);
        } catch (IOException | RuntimeException e) {
            LOGGER.warn("WAL TRUNCATE append failed (statement continues): " + e.getMessage());
        }
    }

    Object executeCreateExpressionIndex(CreateExpressionIndexQuery indexQuery, Transaction currentTransaction) {
        Table table = getTable(indexQuery.getTableName());
        table.createExpressionIndex(indexQuery.getFunction(), indexQuery.getSourceColumn());
        table.saveToFile(indexQuery.getTableName());
        invalidateCaches();
        if (currentTransaction != null && currentTransaction.isActive()) {
            currentTransaction.updateTable(indexQuery.getTableName(), table);
        }
        return "B-tree index created successfully on " + indexQuery.getTableName() + "."
                + FunctionInliningRewriter.expressionKey(indexQuery.getFunction().getName(),
                indexQuery.getSourceColumn());
    }

    private Object executeCreateCompositeIndex(CreateCompositeIndexQuery indexQuery, Transaction currentTransaction) {
        Table table = getTable(indexQuery.getTableName());
        indexQuery.execute(table);
        invalidateCaches();
        if (currentTransaction != null && currentTransaction.isActive()) {
            currentTransaction.updateTable(indexQuery.getTableName(), table);
        }
        return "Composite index created successfully on " + indexQuery.getTableName() + "." + String.join("+", indexQuery.getColumnNames());
    }

    private Object executeCreateCoveringIndex(CreateCoveringIndexQuery indexQuery, Transaction currentTransaction) {
        Table table = getTable(indexQuery.getTableName());
        indexQuery.execute(table);
        invalidateCaches();
        if (currentTransaction != null && currentTransaction.isActive()) {
            currentTransaction.updateTable(indexQuery.getTableName(), table);
        }
        return "Covering index created successfully on " + indexQuery.getTableName() + "." + indexQuery.getIndexColumn();
    }

    private String indexDescription(CreateIndexQueryBase indexQuery) {
        if (indexQuery instanceof CreateIndexQuery) {
            return "B-tree index";
        }
        if (indexQuery instanceof CreateHashIndexQuery) {
            return "Hash index";
        }
        if (indexQuery instanceof CreateBitmapIndexQuery) {
            return "Bitmap index";
        }
        if (indexQuery instanceof CreateUniqueIndexQuery) {
            return "Unique index";
        }
        if (indexQuery instanceof CreateUniqueClusteredIndexQuery) {
            return "Unique clustered index";
        }
        if (indexQuery instanceof CreateFtsIndexQuery) {
            return "Full-text index";
        }
        if (indexQuery instanceof CreateGinIndexQuery) {
            return "GIN index";
        }
        throw new IllegalArgumentException("Unsupported index query type: " + indexQuery.getClass().getSimpleName());
    }

    private Object explainTablelessSelect(String plan, Query<List<Map<String, Object>>> query,
                                          long txid, boolean analyze) {
        if (!analyze) {
            return plan;
        }
        long start = System.nanoTime();
        List<Map<String, Object>> rows = query.execute(this, txid);
        return plan + "\nActual metrics (ANALYZE):\n"
                + "  rows: " + rows.size() + "\n"
                + "  elapsed: " + ((System.nanoTime() - start) / 1_000_000) + " ms\n";
    }

    /**
     * Executes an EXPLAIN statement: resolves the table the inner statement
     * operates on (a derived-table virtual table when the inner SELECT scans
     * one) and delegates to {@link ExplainQuery#execute}, which renders the
     * plan tree and, for EXPLAIN ANALYZE, runs the statement and appends the
     * actual metrics. ANALYZE runs the statement against the resolved table
     * directly, so the in-memory mutation is not persisted.
     */
    private Object executeExplain(ExplainQuery explainQuery, Transaction currentTransaction) {
        Query<?> inner = explainQuery.getInnerQuery();
        if (inner instanceof ConstantSelectQuery constantSelect) {
            return explainTablelessSelect(constantSelect.describePlan(), constantSelect,
                    -1L, explainQuery.isAnalyze());
        }
        if (inner instanceof RuntimeFunctionSelectQuery functionSelect) {
            long txid = currentTransaction == null ? -1L : currentTransaction.getTxid();
            return explainTablelessSelect(functionSelect.describePlan(), functionSelect,
                    txid, explainQuery.isAnalyze());
        }
        if (inner instanceof CteQuery cte) {
            CteRegistry.push(cte.getRegistry());
            try {
                Object plan = executeExplain(new ExplainQuery(cte.getInner(), explainQuery.isAnalyze(),
                        explainQuery.isVerbose(), cte.getInnerSql()), currentTransaction);
                return plan + "\nCTE materialization decisions:\n" + cte.getRegistry().describeDecisions();
            } finally {
                CteRegistry.pop();
            }
        }
        PlanCacheKey explainPlanKey = prepareExplainPlanCache(explainQuery, inner);
        Table table = resolveExplainTable(explainQuery, inner, currentTransaction);
        Object result = explainQuery.execute(table);
        if (explainPlanKey != null && inner instanceof SelectQuery select) {
            PlanDecision decision = select.getPlanDecision();
            if (decision != null) {
                planCache.put(explainPlanKey, decision, select.getLastPlanNanos());
            }
        }
        return result;
    }

    private PlanCacheKey prepareExplainPlanCache(ExplainQuery explainQuery, Query<?> inner) {
        if (!CboSettings.enabled() || !(inner instanceof SelectQuery select)) {
            return null;
        }
        try {
            QueryCache.NormalizedSql normalized = QueryCache.normalize(explainQuery.getInnerSql());
            PlanCacheKey explainPlanKey = PlanCacheKey.of(normalized.key, normalized.literals,
                    StatisticsCollector.currentVersion());
            select.setPlanCacheKey(explainPlanKey);
            select.setCachedPlan(planCache.get(explainPlanKey));
            return explainPlanKey;
        } catch (IllegalArgumentException ignored) {
            return null;
        }
    }

    private Table resolveExplainTable(ExplainQuery explainQuery, Query<?> inner,
                                      Transaction currentTransaction) {
        if (inner instanceof SelectQuery sq && sq.getDerivedMainTable() != null) {
            return sq.getDerivedMainTable();
        }
        String tableName = extractTableName(explainQuery.getInnerSql());
        Table table = getTableForQuery(tableName, currentTransaction);
        if (table == null) {
            throw new TableNotFoundException(ErrorMessages.TABLE_PREFIX + tableName + ErrorMessages.DOES_NOT_EXIST);
        }
        return table;
    }

    /**
     * Executes an {@code ANALYZE TABLE} statement: forces a synchronous
     * recalculation of the table's statistics and returns the status message.
     *
     * @param analyzeQuery the parsed ANALYZE TABLE query
     * @return the status message describing the fresh statistics
     */
    private Object executeAnalyzeTable(AnalyzeTableQuery analyzeQuery) {
        Table table = getTable(analyzeQuery.getTableName());
        Object result = analyzeQuery.execute(table);
        invalidateCaches();
        return result;
    }

    /**
     * Executes a {@code VACUUM} statement: reclaims dead row versions on the
     * named table (or on every registered table for a bare {@code VACUUM})
     * and invalidates the query-plan cache, since physical row positions and
     * indexes may have changed.
     *
     * @param vacuumQuery the parsed VACUUM query
     * @return the status message describing the reclaimed tuples
     */
    private Object executeVacuum(VacuumQuery vacuumQuery) {
        String tableName = vacuumQuery.getTableName();
        String result = tableName == null
                ? vacuumManager.vacuumAll()
                : vacuumManager.vacuumTable(getTable(tableName));
        invalidateCaches();
        return result;
    }

    /**
     * Executes a SHOW TABLES statement and returns the list of table names.
     */
    private Object executeShowTables(ShowTablesQuery showTablesQuery) {
        return showTablesQuery.execute(this, -1);
    }

    /**
     * Executes a SHOW CREATE TABLE statement and returns the DDL.
     */
    private Object executeShowCreateTable(ShowCreateTableQuery showCreateTableQuery) {
        return showCreateTableQuery.execute(this, -1);
    }

    /**
     * Executes a SHOW CREATE INDEXES statement and returns the index DDL.
     */
    private Object executeShowCreateIndexes(ShowCreateIndexesQuery showCreateIndexesQuery) {
        return showCreateIndexesQuery.execute(this, -1);
    }

    /**
     * Executes queries that operate on table data (INSERT/UPDATE/DELETE/SELECT),
     * applying the transaction view, auto-commit DML and persistence rules.
     */
    private Object executeDataQuery(Query<?> parsedQuery, String query, Transaction currentTransaction) {
        if (parsedQuery instanceof CteQuery cte) {
            return executeCteQuery(cte, currentTransaction);
        }
        if (parsedQuery instanceof SetOperationQuery setOperation) {
            Long branchMaxRows = setOperation.isMaxResultRowsOverridden() ? setOperation.getMaxResultRows() : null;
            return setOperation.execute(
                    branchSql -> executeSetOperationBranchIterator(branchSql, currentTransaction, null, branchMaxRows),
                    branchMaxRows == null ? SelectQuery.getMaxResultRows() : branchMaxRows);
        }
        DataQueryTarget target = resolveDataQueryTarget(parsedQuery, query, currentTransaction);
        String tableName = target.tableName;
        Table table = target.table;

        boolean isDml = parsedQuery instanceof InsertQuery
                || parsedQuery instanceof UpdateQuery
                || parsedQuery instanceof DeleteQuery;

        if (isDml) {
            return executeDmlQuery(parsedQuery, table, tableName, currentTransaction);
        }
        return parsedQuery.execute(table);
    }

    private static final class DataQueryTarget {
        final Table table;
        final String tableName;

        DataQueryTarget(Table table, String tableName) {
            this.table = table;
            this.tableName = tableName;
        }
    }

    private DataQueryTarget resolveDataQueryTarget(Query<?> parsedQuery, String query,
                                                   Transaction currentTransaction) {
        if (parsedQuery instanceof SelectQuery sq && sq.getDerivedMainTable() != null) {
            return new DataQueryTarget(sq.getDerivedMainTable(), null);
        }
        String tableName = parsedQuery instanceof SelectQuery select
                ? select.getTableName() : extractTableName(query);
        Table table = getTableForQuery(tableName, currentTransaction);
        if (table == null) {
            throw new TableNotFoundException(ErrorMessages.TABLE_PREFIX + tableName + ErrorMessages.DOES_NOT_EXIST);
        }
        return new DataQueryTarget(table, tableName);
    }

    /**
     * Prompt4 #76: activates the CTE scope for the whole statement (including
     * nested subqueries and INSERT ... SELECT) and executes the unwrapped query.
     */
    private Object executeCteQuery(CteQuery cte, Transaction currentTransaction) {
        CteRegistry.push(cte.getRegistry());
        try {
            return executeDataQuery(cte.getInner(), cte.getInnerSql(), currentTransaction);
        } finally {
            CteRegistry.pop();
        }
    }

    Object executeCteTerm(String sql) {
        return dispatch(parse(sql), sql, null, null);
    }

    private Iterator<Map<String, Object>> executeSetOperationBranchIterator(String branchSql,
                                                                             Transaction currentTransaction,
                                                                             UUID transactionId, Long maxRowsHint) {
        Query<?> branch = parse(branchSql);
        if (branch instanceof SelectQuery select && maxRowsHint != null) {
            select.setPerQueryMaxRows(maxRowsHint);
        }
        if (branch instanceof SelectQuery select && select.getDerivedMainTable() == null) {
            String tableName = extractTableName(branchSql);
            Table table = getTableForQuery(tableName, currentTransaction);
            if (table == null) {
                throw new TableNotFoundException(ErrorMessages.TABLE_PREFIX + tableName + ErrorMessages.DOES_NOT_EXIST);
            }
            return select.executeAsIterator(table);
        }
        if (branch instanceof SelectQuery select) {
            return select.executeAsIterator(select.getDerivedMainTable());
        }
        Object result = dispatch(branch, branchSql, currentTransaction, transactionId);
        if (result instanceof List<?> rows) {
            @SuppressWarnings(UNCHECKED_MODE)
            List<Map<String, Object>> castRows = (List<Map<String, Object>>) rows;
            return castRows.iterator();
        }
        throw new IllegalArgumentException("Set operation branch must produce rows: " + branchSql);
    }

    private Object executeDmlQuery(Query<?> parsedQuery, Table table, String tableName, Transaction currentTransaction) {
        // Prompt4 #154: DML changes table rows, so cached SELECT results that
        // depend on this table become stale immediately (conservative: also on
        // a later rollback, which only costs an extra miss).
        queryResultCache.invalidateTable(tableName);
        try {
            Object dmlResult;
            if (autoCommit && (currentTransaction == null || !currentTransaction.isActive())) {
                dmlResult = executeAutoCommitDml(parsedQuery, table, tableName);
            } else if (currentTransaction != null && currentTransaction.isActive()) {
                dmlResult = executeTransactionDml(parsedQuery, table, tableName, currentTransaction);
            } else {
                dmlResult = parsedQuery.execute(table);
                Table.flushPendingPersistsForDataDir(this.dataDir);
                table.saveToFile(tableName);
            }
            StatisticsCollector.noteRowsChanged(table, affectedRows(parsedQuery));
            StatisticsCollector.maybeAutoAnalyze(this, table);
            return dmlResult;
        } finally {
            // Invalidate again after the mutation: a SELECT that overlapped the
            // DML could have read old rows after the pre-invalidation and stored
            // them with the still-current cache version. The second invalidation
            // rejects such a late put and removes any entry that already landed.
            queryResultCache.invalidateTable(tableName);
        }
    }

    private static long affectedRows(Query<?> parsedQuery) {
        if (parsedQuery instanceof InsertQuery insert) {
            return insert.getLastAffectedRows();
        }
        if (parsedQuery instanceof UpdateQuery update) {
            return update.getLastAffectedRows();
        }
        if (parsedQuery instanceof DeleteQuery delete) {
            return delete.getLastAffectedRows();
        }
        return 0;
    }

    private Object executeAutoCommitDml(Query<?> parsedQuery, Table table, String tableName) {
        Transaction implicitTransaction = new Transaction(this, defaultIsolationLevel);
        int oldSize = table.rowMirror().size();
        try {
            Object implicitResult = parsedQuery.execute(table);
            implicitTransaction.registerModifiedTable(tableName, table);
            persistModifiedTables(implicitTransaction.getModifiedTables(), false);
            recordAutoCommitDeltas(tableName, table, oldSize);
            refreshMaterializedViewsAfterAutoCommit(tableName);
            return implicitResult;
        } finally {
            implicitTransaction.setInactive();
        }
    }

    private Object executeTransactionDml(Query<?> parsedQuery, Table table, String tableName, Transaction currentTransaction) {
        if (currentTransaction.isBatchMode()) {
            // Batch keeps copy-on-write: the DML runs against the transaction's
            // private copy, published wholesale at END BATCH. An online ALTER
            // COPY would swap the shared table underneath that publish, so the
            // batch is rejected until the copy finishes.
            if (activeAlters.containsKey(tableName)) {
                throw new DieselException("ALTER COPY is in progress on table " + tableName
                        + ": batch operations are blocked until the copy finishes");
            }
            if (!currentTransaction.getModifiedTables().containsKey(tableName)) {
                currentTransaction.updateTable(tableName, table);
            }
            Table batchCopy = currentTransaction.getModifiedTables().get(tableName);
            return parsedQuery.execute(batchCopy);
        }
        // MVCC (prompt4.md #4): INSERT/UPDATE/DELETE all mutate the shared table
        // in place with undo logging. Pending changes stay invisible to other
        // transactions through RowVersionMeta / TxStatusTracker; optimistic
        // write-write conflicts throw at the writer instead of at COMMIT.
        if (!currentTransaction.getModifiedTables().containsKey(tableName)) {
            currentTransaction.registerModifiedTable(tableName, table);
        }
        return parsedQuery.execute(table);
    }

    /**
     * Publishes transaction-modified tables back into the shared table map and
     * writes them to disk. A null value means the table was dropped in the
     * transaction. Auto-commit DML persists only the CSV, while an explicit
     * COMMIT also writes the serialized table file.
     */
    private void persistModifiedTables(Map<String, Table> modifiedTables, boolean writeSerialized) {
        for (Map.Entry<String, Table> entry : modifiedTables.entrySet()) {
            String tableName = entry.getKey();
            Table modifiedTable = entry.getValue();
            if (modifiedTable != null) {
                tables.put(tableName, modifiedTable);
                if (writeSerialized) {
                    modifiedTable.saveToFile(tableName);
                    modifiedTable.saveToSerializedFile(tableName);
                } else {
                    // Auto-commit: use coalesced persistence (write-behind)
                    modifiedTable.saveToFileDebounced(tableName);
                }
            } else {
                tables.remove(tableName);
                deleteTableFiles(tableName);
            }
        }
    }

    /**
     * Returns the table a query operates on, honoring the caller's transaction:
     * an active transaction first sees its own modified copy, then the copies of
     * other READ_UNCOMMITTED transactions, and finally its BEGIN-time snapshot.
     */
    private Table getTableForQuery(String tableName, Transaction currentTransaction) {
        Table cteTable = CteRegistry.resolveTable(tableName);
        if (cteTable != null) {
            return cteTable;
        }
        if (currentTransaction != null && currentTransaction.isActive()) {
            Table modifiedTable = currentTransaction.getModifiedTables().get(tableName);
            if (modifiedTable != null) {
                return modifiedTable;
            }
            if (currentTransaction.getIsolationLevel() == IsolationLevel.READ_UNCOMMITTED) {
                Table dirtyRead = findTableInOtherTransactions(tableName, currentTransaction);
                if (dirtyRead != null) {
                    return dirtyRead;
                }
            }
            return currentTransaction.getOriginalTables().get(tableName);
        }
        return tables.get(tableName);
    }

    private Table findTableInOtherTransactions(String tableName, Transaction currentTransaction) {
        for (Transaction otherTransaction : activeTransactions.values()) {
            if (otherTransaction != currentTransaction && otherTransaction.isActive()) {
                Table otherModifiedTable = otherTransaction.getModifiedTables().get(tableName);
                if (otherModifiedTable != null) {
                    return otherModifiedTable;
                }
            }
        }
        return null;
    }

    private static final Pattern CREATE_TRIGGER_TARGET = Pattern.compile(
            "^CREATE\\s+TRIGGER\\s+(\"[^\"]*\"|[A-Z_]\\w*)\\s+(?:BEFORE|AFTER)\\s+"
                    + "((?:INSERT|UPDATE|DELETE)(?:\\s+OR\\s+(?:INSERT|UPDATE|DELETE))*)\\s+ON\\s+"
                    + "(\"[^\"]*\"|[A-Z_]\\w*)", Pattern.CASE_INSENSITIVE);
    private static final Pattern DROP_TRIGGER_TARGET = Pattern.compile(
            "^DROP\\s+TRIGGER\\s+(?:IF\\s+EXISTS\\s+)?(\"[^\"]*\"|[A-Z_]\\w*)"
                    + "(?:\\s+ON\\s+(\"[^\"]*\"|[A-Z_]\\w*))?$", Pattern.CASE_INSENSITIVE);

    private static String unquoteTriggerName(String name) {
        return name.length() > 1 && name.startsWith("\"") && name.endsWith("\"")
                ? name.substring(1, name.length() - 1) : name;
    }

    /** Extracts the name of the table a query operates on from the normalized query text. */
    private String extractTableName(String query) {
        // Prompt 38 (java:S2259): toUpperCasePreservingQuotedIdentifiers can
        // return null; wrap in Optional to avoid NPE.
        String normalized = Optional.ofNullable(
                QueryParser.toUpperCasePreservingQuotedIdentifiers(query.trim())).orElse("");
        return extractTableFromDmlKeywords(normalized);
    }

    private String extractTableFromDmlKeywords(String normalized) {
        if (normalized.startsWith(SqlKeywords.SELECT)) {
            return extractTableFromSelect(normalized);
        }
        if (normalized.startsWith(SqlKeywords.INSERT_INTO)) {
            return extractTableFromInsert(normalized);
        }
        if (normalized.startsWith(SqlKeywords.UPDATE)) {
            return extractTableFromUpdate(normalized);
        }
        if (normalized.startsWith(SqlKeywords.DELETE_FROM)) {
            return extractTableFromDelete(normalized);
        }
        return extractTableFromViewKeywords(normalized);
    }

    private String extractTableFromViewKeywords(String normalized) {
        if (normalized.startsWith(SqlKeywords.CREATE_OR_REPLACE_VIEW)) {
            return extractMaterializedViewName(normalized, SqlKeywords.CREATE_OR_REPLACE_VIEW);
        }
        if (normalized.startsWith(SqlKeywords.CREATE_VIEW)) {
            return extractMaterializedViewName(normalized, SqlKeywords.CREATE_VIEW);
        }
        if (normalized.startsWith(SqlKeywords.CREATE_MATERIALIZED_VIEW)) {
            return extractMaterializedViewName(normalized, SqlKeywords.CREATE_MATERIALIZED_VIEW);
        }
        if (normalized.startsWith(SqlKeywords.REFRESH_MATERIALIZED_VIEW)) {
            return extractMaterializedViewName(normalized, SqlKeywords.REFRESH_MATERIALIZED_VIEW);
        }
        if (normalized.startsWith(SqlKeywords.CREATE_TRIGGER)) {
            Matcher matcher = CREATE_TRIGGER_TARGET.matcher(normalized);
            return matcher.find() ? unquoteTriggerName(matcher.group(3)) : null;
        }
        if (normalized.startsWith(SqlKeywords.DROP_TRIGGER)) {
            Matcher matcher = DROP_TRIGGER_TARGET.matcher(normalized);
            return matcher.find() && matcher.group(2) != null
                    ? unquoteTriggerName(matcher.group(2)) : null;
        }
        return extractTableFromPolicyKeywords(normalized);
    }

    private String extractTableFromPolicyKeywords(String normalized) {
        if (normalized.startsWith(SqlKeywords.CREATE_SHARDED_TABLE)) {
            Matcher matcher = Pattern.compile("(?i)^CREATE\\s+SHARDED\\s+TABLE\\s+(\"[^\"]*\"|[A-Z_]\\w*)")
                    .matcher(normalized);
            return matcher.find() ? firstIdentifier(matcher.group(1)) : null;
        }
        if (normalized.startsWith(SqlKeywords.DROP_SHARDED_TABLE)) {
            String rest = normalized.substring(SqlKeywords.DROP_SHARDED_TABLE.length()).trim();
            if (rest.matches(IF_EXISTS_ANY_PATTERN)) {
                rest = rest.replaceFirst(IF_EXISTS_PREFIX_PATTERN, "").trim();
            }
            return firstIdentifier(rest.split("\\s+")[0]);
        }
        if (normalized.startsWith(SqlKeywords.CREATE_POLICY)) {
            Matcher matcher = Pattern.compile(
                    "^CREATE\\s+POLICY\\s+(?:\"[^\"]*\"|[A-Z_]\\w*)\\s+ON\\s+(\"[^\"]*\"|[A-Z_]\\w*)",
                    Pattern.CASE_INSENSITIVE).matcher(normalized);
            return matcher.find() ? firstIdentifier(matcher.group(1)) : null;
        }
        return extractTableFromRlsKeywords(normalized);
    }

    private String extractTableFromRlsKeywords(String normalized) {
        if (normalized.startsWith(SqlKeywords.CREATE_MASKING_POLICY)) {
            Matcher matcher = Pattern.compile(
                    "^CREATE\\s+MASKING\\s+POLICY\\s+(?:\"[^\"]*\"|[A-Z_]\\w*)\\s+ON\\s+(\"[^\"]*\"|[A-Z_]\\w*)",
                    Pattern.CASE_INSENSITIVE).matcher(normalized);
            return matcher.find() ? firstIdentifier(matcher.group(1)) : null;
        }
        if (normalized.startsWith(SqlKeywords.DROP_POLICY)) {
            Matcher matcher = Pattern.compile(
                    "^DROP\\s+POLICY\\s+(?:\"[^\"]*\"|[A-Z_]\\w*)\\s+ON\\s+(\"[^\"]*\"|[A-Z_]\\w*)",
                    Pattern.CASE_INSENSITIVE).matcher(normalized);
            return matcher.find() ? firstIdentifier(matcher.group(1)) : null;
        }
        if (normalized.startsWith(SqlKeywords.ALTER_TABLE)
                && normalized.contains(SqlKeywords.ROW_LEVEL_SECURITY)) {
            Matcher matcher = Pattern.compile(
                    "^ALTER\\s+TABLE\\s+(\"[^\"]*\"|[A-Z_]\\w*)\\s+(?:ENABLE|DISABLE)\\s+ROW\\s+LEVEL\\s+SECURITY",
                    Pattern.CASE_INSENSITIVE).matcher(normalized);
            return matcher.find() ? firstIdentifier(matcher.group(1)) : null;
        }
        return extractTableFromDdlKeywords(normalized);
    }

    private String extractTableFromDdlKeywords(String normalized) {
        if (normalized.startsWith(SqlKeywords.CREATE_TABLE)) {
            return extractTableFromCreateTable(normalized);
        }
        if (normalized.startsWith(SqlKeywords.DROP_TABLE)) {
            return extractTableFromDropTable(normalized);
        }
        if (normalized.startsWith(SqlKeywords.TRUNCATE_TABLE)) {
            String rest = normalized.substring(SqlKeywords.TRUNCATE_TABLE.length()).trim();
            return firstIdentifier(rest.split("\\s*,\\s*")[0].trim());
        }
        if (normalized.startsWith(SqlKeywords.DROP_INDEX)) {
            return extractTableFromDropIndex(normalized);
        }
        if (normalized.startsWith(SqlKeywords.DROP_VIEW)) {
            String rest = normalized.substring(SqlKeywords.DROP_VIEW.length()).trim();
            if (rest.matches(IF_EXISTS_ANY_PATTERN)) {
                rest = rest.replaceFirst(IF_EXISTS_PREFIX_PATTERN, "").trim();
            }
            return firstIdentifier(rest.split("\\s+")[0]);
        }
        return extractTableFromSystemKeywords(normalized);
    }

    private String extractTableFromSystemKeywords(String normalized) {
        if (normalized.startsWith(SqlKeywords.CREATE_INDEX) || normalized.startsWith(SqlKeywords.CREATE_HASH_INDEX)
                || normalized.startsWith(SqlKeywords.CREATE_UNIQUE_INDEX)                 || normalized.startsWith(SqlKeywords.CREATE_UNIQUE_CLUSTERED_INDEX)
                || normalized.startsWith(SqlKeywords.CREATE_FTS_INDEX)
                || normalized.startsWith(SqlKeywords.CREATE_GIN_INDEX)) {
            return extractTableFromCreateIndex(normalized);
        }
        if (normalized.startsWith(SqlKeywords.ALTER_USER)) {
            // ALTER USER doesn't operate on a regular table, it's a system operation
            return "DIESEL_USERS";
        }
        if (normalized.startsWith(SqlKeywords.GRANT)) {
            // GRANT doesn't operate on a regular table, it's a system operation
            return "DIESEL_PRIVILEGES";
        }
        if (normalized.startsWith(SqlKeywords.SHOW_TABLES)) {
            // SHOW TABLES doesn't operate on a specific table, it's a system operation
            return "DIESEL_TABLES";
        }
        if (normalized.startsWith(SqlKeywords.SHOW_CREATE_TABLE)) {
            return extractTableFromShowCreateTable(normalized);
        }
        if (normalized.startsWith(SqlKeywords.SHOW_CREATE_INDEXES)) {
            return extractTableFromShowCreateIndexes(normalized);
        }
        throw new IllegalArgumentException("Cannot extract table name from query: unsupported query type");
    }

    private String extractMaterializedViewName(String normalized, String keyword) {
        String rest = normalized.substring(keyword.length()).trim();
        if (rest.startsWith("\"")) {
            int end = rest.indexOf('"', 1);
            if (end < 0) {
                return null;
            }
            String quoted = rest.substring(0, end + 1);
            String name = QueryParser.unquoteIdentifier(quoted);
            return name == null || name.isEmpty() ? null : name;
        }
        int end = 0;
        while (end < rest.length()) {
            char c = rest.charAt(end);
            if (!(Character.isLetterOrDigit(c) || c == '_' || c == '$')) {
                break;
            }
            end++;
        }
        return end > 0 ? rest.substring(0, end) : null;
    }

    private String extractTableFromShowCreateTable(String normalized) {
        String rest = normalized.substring(SqlKeywords.SHOW_CREATE_TABLE.length()).trim();
        if (rest.endsWith(";")) {
            rest = rest.substring(0, rest.length() - 1).trim();
        }
        return firstIdentifier(rest.split("\\s+")[0]);
    }

    private String extractTableFromShowCreateIndexes(String normalized) {
        String rest = normalized.substring(SqlKeywords.SHOW_CREATE_INDEXES.length()).trim();
        if (rest.endsWith(";")) {
            rest = rest.substring(0, rest.length() - 1).trim();
        }
        return firstIdentifier(rest.split("\\s+")[0]);
    }

    private String extractTableFromSelect(String normalized) {
        String[] parts = normalized.split(ErrorMessages.FROM_PATTERN, 2);
        if (parts.length < 2) {
            throw new IllegalArgumentException("Cannot extract table name from query: invalid SELECT format");
        }
        return firstIdentifier(parts[1].split("(?i)(INNER JOIN|WHERE)\\s")[0].trim().split("\\s+")[0]);
    }

    private String extractTableFromInsert(String normalized) {
        String[] parts = normalized.split("(?i)INSERT INTO\\s+", 2);
        if (parts.length < 2) {
            throw new IllegalArgumentException("Cannot extract table name from query: invalid INSERT format");
        }
        return firstIdentifier(parts[1].split("\\s+|\\(")[0]);
    }

    private String extractTableFromUpdate(String normalized) {
        String[] parts = normalized.split("(?i)UPDATE\\s+", 2);
        if (parts.length < 2) {
            throw new IllegalArgumentException("Cannot extract table name from query: invalid UPDATE format");
        }
        return firstIdentifier(parts[1].split("\\s+")[0]);
    }

    private String extractTableFromDelete(String normalized) {
        String[] parts = normalized.split(ErrorMessages.FROM_PATTERN, 2);
        if (parts.length < 2) {
            throw new IllegalArgumentException("Cannot extract table name from query: invalid DELETE format");
        }
        return firstIdentifier(parts[1].split("(?i)WHERE\\s*", 2)[0]);
    }

    private String extractTableFromCreateTable(String normalized) {
        String[] parts = normalized.split("(?i)CREATE TABLE\\s+", 2);
        if (parts.length < 2) {
            throw new IllegalArgumentException("Cannot extract table name from query: invalid CREATE TABLE format");
        }
        return firstIdentifier(parts[1].split("\\s+")[0]);
    }

    private String extractTableFromDropTable(String normalized) {
        String[] parts = normalized.split("(?i)DROP TABLE\\s+", 2);
        if (parts.length < 2) {
            throw new IllegalArgumentException("Cannot extract table name from query: invalid DROP TABLE format");
        }
        String remainder = parts[1].trim();
        if (remainder.matches(IF_EXISTS_ANY_PATTERN)) {
            remainder = remainder.replaceFirst(IF_EXISTS_PREFIX_PATTERN, "");
        }
        String token = remainder.split("\\s+")[0];
        if (token.endsWith(";")) {
            token = token.substring(0, token.length() - 1);
        }
        return firstIdentifier(token);
    }

    private String extractTableFromCreateIndex(String normalized) {
        String[] parts = normalized.split("(?i)ON\\s+", 2);
        if (parts.length < 2) {
            throw new IllegalArgumentException("Cannot extract table name from query: invalid CREATE INDEX format");
        }
        return firstIdentifier(parts[1].split("\\s+")[0]);
    }

    /** Returns the ON-table of a DROP INDEX statement, or null for the schema-level form. */
    private String extractTableFromDropIndex(String normalized) {
        String[] parts = normalized.split("(?i)\\bON\\s+", 2);
        if (parts.length < 2) {
            return null;
        }
        return firstIdentifier(parts[1].split("\\s+")[0]);
    }

    /**
     * Extracts all table names referenced in a query (simplified implementation).
     * For parallel execution detection, we identify the main tables involved.
     * 
     * @param query the SQL query
     * @return set of table names referenced in the query
     */
    private Set<String> extractAllTableNames(String query) {
        Set<String> tables = new HashSet<>();
        // Prompt 38 (java:S2259): toUpperCasePreservingQuotedIdentifiers can
        // return null; wrap in Optional to avoid NPE.
        String normalized = Optional.ofNullable(
                QueryParser.toUpperCasePreservingQuotedIdentifiers(query.trim())).orElse("");
        
        if (normalized.startsWith(SqlKeywords.SELECT)) {
            extractSelectTables(normalized, tables);
        } else if (normalized.startsWith(SqlKeywords.INSERT_INTO)) {
            extractInsertTables(normalized, tables);
        } else if (normalized.startsWith(SqlKeywords.UPDATE)) {
            extractUpdateTables(normalized, tables);
        } else if (normalized.startsWith(SqlKeywords.DELETE_FROM)) {
            extractDeleteTables(normalized, tables);
        } else if (normalized.startsWith(SqlKeywords.CREATE_TABLE)) {
            extractCreateTableTables(normalized, tables);
        } else if (normalized.startsWith(SqlKeywords.CREATE_INDEX) || 
                 normalized.startsWith(SqlKeywords.CREATE_HASH_INDEX) ||
                 normalized.startsWith(SqlKeywords.CREATE_UNIQUE_INDEX) ||
                  normalized.startsWith(SqlKeywords.CREATE_UNIQUE_CLUSTERED_INDEX) ||
                  normalized.startsWith(SqlKeywords.CREATE_FTS_INDEX) ||
                  normalized.startsWith(SqlKeywords.CREATE_GIN_INDEX)) {
             extractCreateIndexTables(normalized, tables);
        } else {
            fallbackSingleTableExtraction(query, tables);
        }
        
        return tables;
    }

    private void fallbackSingleTableExtraction(String query, Set<String> tables) {
        try {
            String singleTable = extractTableName(query);
            if (singleTable != null && !singleTable.isEmpty()) {
                tables.add(singleTable);
            }
        } catch (Exception e) {
            LOGGER.trace("Fallback table extraction failed", e);
        }
    }

    private void extractSelectTables(String normalized, Set<String> tables) {
        String[] fromParts = normalized.split(ErrorMessages.FROM_PATTERN, 2);
        if (fromParts.length < 2) {
            return;
        }
        String afterFrom = fromParts[1];
        String[] joinSplit = afterFrom.split("(?i)(CROSS APPLY|OUTER APPLY|CROSS JOIN LATERAL|INNER JOIN LATERAL|JOIN LATERAL|LEFT OUTER JOIN|RIGHT OUTER JOIN|FULL OUTER JOIN|INNER JOIN|LEFT JOIN|RIGHT JOIN|FULL JOIN|CROSS JOIN|WHERE)\\s+", 2);
        String firstTablePart = joinSplit[0].trim();
        if (!firstTablePart.isEmpty()) {
            String firstTable = firstIdentifier(firstTablePart.split("\\s+")[0]);
            tables.add(firstTable);
        }
        if (joinSplit.length > 1) {
            extractJoinTables(afterFrom, tables);
        }
    }

    private static final Set<String> JOIN_MODIFIERS =
            Set.of("JOIN", "INNER", "LEFT", "RIGHT", "FULL", "OUTER", "CROSS", "LATERAL", "APPLY");

    private void extractJoinTables(String remaining, Set<String> tables) {
        int pos = 0;
        while ((pos = remaining.toUpperCase(Locale.ROOT).indexOf(" JOIN", pos)) != -1) {
            int joinStart = skipPreJoinWhitespace(remaining, pos);
            joinStart = skipJoinModifiers(remaining, joinStart);
            pos = readAndAddJoinTable(remaining, joinStart, tables);
        }
    }

    private int skipPreJoinWhitespace(String remaining, int pos) {
        int joinStart = pos;
        while (joinStart > 0 && !Character.isWhitespace(remaining.charAt(joinStart - 1))) {
            joinStart--;
        }
        return joinStart;
    }

    private int skipJoinModifiers(String remaining, int joinStart) {
        while (true) {
            int tokenEnd = joinStart;
            while (tokenEnd < remaining.length() && !Character.isWhitespace(remaining.charAt(tokenEnd))) {
                tokenEnd++;
            }
            String token = remaining.substring(joinStart, tokenEnd).toUpperCase(Locale.ROOT);
            if (!JOIN_MODIFIERS.contains(token)) {
                return joinStart;
            }
            joinStart = tokenEnd;
            while (joinStart < remaining.length() && Character.isWhitespace(remaining.charAt(joinStart))) {
                joinStart++;
            }
        }
    }

    private int readAndAddJoinTable(String remaining, int joinStart, Set<String> tables) {
        int tableEnd = joinStart;
        while (tableEnd < remaining.length() &&
               !Character.isWhitespace(remaining.charAt(tableEnd)) &&
               remaining.charAt(tableEnd) != '(' &&
               remaining.charAt(tableEnd) != ')') {
            tableEnd++;
        }
        String tableName = remaining.substring(joinStart, tableEnd).trim();
        if (!tableName.isEmpty()) {
            tables.add(firstIdentifier(tableName.split("\\s+")[0]));
        }
        return tableEnd;
    }

    private void extractInsertTables(String normalized, Set<String> tables) {
        String[] parts = normalized.split("(?i)INSERT INTO\\s+", 2);
        if (parts.length >= 2) {
            String tablePart = parts[1].split("\\s+|\\(")[0];
            tables.add(firstIdentifier(tablePart));
        }
    }

    private void extractUpdateTables(String normalized, Set<String> tables) {
        String[] parts = normalized.split("(?i)UPDATE\\s+", 2);
        if (parts.length >= 2) {
            String tablePart = parts[1].split("\\s+")[0];
            tables.add(firstIdentifier(tablePart));
        }
    }

    private void extractDeleteTables(String normalized, Set<String> tables) {
        String[] parts = normalized.split(ErrorMessages.FROM_PATTERN, 2);
        if (parts.length >= 2) {
            String tablePart = parts[1].split("(?i)WHERE\\s*", 2)[0].trim();
            tables.add(firstIdentifier(tablePart.split("\\s+")[0]));
        }
    }

    private void extractCreateTableTables(String normalized, Set<String> tables) {
        String[] parts = normalized.split("(?i)CREATE TABLE\\s+", 2);
        if (parts.length >= 2) {
            String tablePart = parts[1].split("\\s+")[0];
            tables.add(firstIdentifier(tablePart));
        }
    }

    private void extractCreateIndexTables(String normalized, Set<String> tables) {
        String[] parts = normalized.split("(?i)ON\\s+", 2);
        if (parts.length >= 2) {
            String tablePart = parts[1].split("\\s+")[0];
            // Remove potential parentheses or other modifiers
            tablePart = tablePart.split("[\\(\\)]")[0];
            tables.add(firstIdentifier(tablePart));
        }
    }

    /**
     * Executes a batch of queries, running independent queries in parallel.
     * Queries are considered independent if they don't share any tables.
     * 
     * @param queries       the list of SQL queries to execute
     * @param transactionId the caller's transaction id, or null for auto-commit
     * @return list of query results in the same order as input queries
     */
    public List<Object> executeBatch(List<String> queries, UUID transactionId) {
        if (queries == null || queries.isEmpty()) {
            return Collections.emptyList();
        }
        if (queries.size() == 1) {
            return Collections.singletonList(executeQuery(queries.get(0), transactionId));
        }
        if (transactionId != null && isInTransaction(transactionId)) {
            return executeBatchSequential(queries, transactionId);
        }
        return executeBatchParallel(queries, transactionId);
    }

    private List<Object> executeBatchSequential(List<String> queries, UUID transactionId) {
        List<Object> results = new ArrayList<>(queries.size());
        for (String query : queries) {
            results.add(executeQuery(query, transactionId));
        }
        return results;
    }

    private List<Object> executeBatchParallel(List<String> queries, UUID transactionId) {
        List<Set<String>> queryTables = new ArrayList<>(queries.size());
        for (String query : queries) {
            queryTables.add(extractAllTableNames(query));
        }
        boolean[] dependencies = buildDependencyGraph(queries.size(), queryTables);
        List<List<Integer>> batches = groupIntoBatches(queries.size(), dependencies);

        List<Object> results = new ArrayList<>(Collections.nCopies(queries.size(), null));
        executeBatchesInParallel(queries, transactionId, batches, results);

        for (Object result : results) {
            if (result instanceof Exception e) {
                throw new QuerySyntaxException("", e.getMessage());
            }
        }

        @SuppressWarnings(UNCHECKED_MODE)
        List<Object> typedResults = (List<Object>) results;
        return typedResults;
    }

    private boolean[] buildDependencyGraph(int size, List<Set<String>> queryTables) {
        boolean[] dependencies = new boolean[size * size];
        for (int i = 0; i < size; i++) {
            for (int j = i + 1; j < size; j++) {
                if (shareTables(queryTables.get(i), queryTables.get(j))) {
                    dependencies[i * size + j] = true;
                    dependencies[j * size + i] = true;
                }
            }
        }
        return dependencies;
    }

    private boolean shareTables(Set<String> tables1, Set<String> tables2) {
        for (String table : tables1) {
            if (tables2.contains(table)) {
                return true;
            }
        }
        return false;
    }

    private List<List<Integer>> groupIntoBatches(int size, boolean[] dependencies) {
        List<List<Integer>> batches = new ArrayList<>();
        boolean[] assigned = new boolean[size];
        
        IntStream.range(0, size).filter(i -> !assigned[i]).forEach(i -> {
            List<Integer> currentBatch = new ArrayList<>();
            currentBatch.add(i);
            assigned[i] = true;
            for (int j = i + 1; j < size; j++) {
                if (assigned[j]) continue;
                if (canJoinBatch(currentBatch, j, size, dependencies)) {
                    currentBatch.add(j);
                    assigned[j] = true;
                }
            }
            batches.add(currentBatch);
        });
        return batches;
    }

    private boolean canJoinBatch(List<Integer> currentBatch, int j, int size, boolean[] dependencies) {
        for (Integer batchQueryIdx : currentBatch) {
            if (dependencies[batchQueryIdx * size + j]) {
                return false;
            }
        }
        return true;
    }

    private void executeBatchesInParallel(List<String> queries, UUID transactionId,
                                          List<List<Integer>> batches, List<Object> results) {
        int width = batches.stream().mapToInt(List::size).max().orElse(1);
        try (ExecutorService executor = Executors.newFixedThreadPool(
                Math.max(1, Math.min(width, Runtime.getRuntime().availableProcessors())))) {
            executeBatchQueries(batches, queries, results, executor, transactionId);
        }
    }

    private String firstIdentifier(String token) {
        String tableName = QueryParser.unquoteIdentifier(token.trim());
        if (tableName.isEmpty()) {
            throw new IllegalArgumentException("Cannot extract table name from query: table name missing");
        }
        return tableName;
    }

    /**
     * Returns the table registered under the given name.
     *
     * @param tableName the table name
     * @return the registered table
     * @throws IllegalArgumentException if no such table exists
     */
    /** Row-level BEFORE trigger registry (prompt4 #97). */
    public TriggerManager getTriggerManager() {
        return triggerManager;
    }

    public Table getTable(String tableName) {
        Table table = findTable(tableName);
        if (table == null) {
            throw new TableNotFoundException(ErrorMessages.TABLE_PREFIX + tableName + ErrorMessages.DOES_NOT_EXIST);
        }
        return table;
    }

    /**
     * Invalidates cached query plans after a metadata/data swap performed by
     * {@link diesel.partition.PartitionExchange}. Called from package
     * {@code diesel.partition}, hence public.
     */
    public void invalidateQueryCache() {
        invalidateCaches();
    }

    /**
     * Returns the primary key column of a table (case-insensitive lookup),
     * or null when the table does not exist or has no primary key.
     * Used by the replication apply pipeline for the REPLACE conflict
     * strategy (prompt4 #61).
     *
     * @param tableName table name (any case)
     * @return the primary key column, or null
     */
    public String getPrimaryKeyColumn(String tableName) {
        Table table = findTable(tableName);
        if (table == null) {
            table = findTable(tableName.toUpperCase(java.util.Locale.ROOT));
        }
        return table != null ? table.getPrimaryKeyColumn() : null;
    }

    /**
     * Package-private: returns the table if present, or null.
     * Used by recovery sinks to skip unknown tables with warnings instead of throwing.
     *
     * @param tableName the table name
     * @return the registered table, or null if not found
     */
    public Table findTable(String tableName) {
        Table cteTable = CteRegistry.resolveTable(tableName);
        return cteTable != null ? cteTable : tables.get(tableName);
    }

    /**
     * Removes the table and its CSV and serialized files from disk. Active
     * transactions are notified so their snapshots no longer reference the
     * dropped table.
     *
     * @param tableName the table name
     * @throws IllegalArgumentException if no such table exists
     */
    public void dropTable(String tableName) {
        dropTable(tableName, false);
    }

    public void dropTable(String tableName, boolean cascade) {
        if (tableName != null && tableName.toUpperCase(Locale.ROOT).startsWith("DIESEL_")) {
            throw new IllegalArgumentException(
                    "Cannot drop system table " + tableName + ": the diesel_ prefix is reserved");
        }
        Set<ViewDefinition> dependentViews = new ViewDependencyChecker(viewRegistry).findDependents(tableName);
        if (!dependentViews.isEmpty() && !cascade) {
            String names = dependentViews.stream().map(ViewDefinition::getViewName)
                    .collect(java.util.stream.Collectors.joining(", "));
            throw new ViewDependencyException("Cannot drop table " + tableName + ": dependent view(s) "
                    + names + "; use CASCADE to drop them as well");
        }
        if (activeAlters.containsKey(tableName)) {
            throw new DieselException(
                    "Cannot drop table " + tableName + ": ALTER COPY is in progress (cancel it first)");
        }
        Table removedTable = tables.remove(tableName);
        if (removedTable == null) {
            throw new TableNotFoundException(ErrorMessages.TABLE_PREFIX + tableName + ErrorMessages.DOES_NOT_EXIST);
        }
        if (!dependentViews.isEmpty()) {
            for (ViewDefinition definition : dependentViews) {
                viewRegistry.remove(definition.getViewName());
            }
            persistViews();
        }
        materializedViewManager.remove(tableName);
        materializedViewRefreshScheduler.unschedule(tableName);
        triggerManager.clearTable(tableName);
        dropTableSecurityMetadata(tableName);
        invalidateCaches();
        // A write-behind persist may still be in flight on the shared
        // diesel-persist-flusher daemon when the table is removed from the
        // registry. Wait for it (its write lock) before deleting the files so no
        // <table>.table.tmp rename can land after the deletion and race JUnit's
        // @TempDir cleanup (DirectoryNotEmpty / NoSuchFile).
        removedTable.getTableLock().writeLock().lock();
        try {
            // Intentionally empty: acquiring the lock waits for any in-flight save.
        } finally {
            removedTable.getTableLock().writeLock().unlock();
        }
        deleteTableFiles(tableName);
        for (Transaction transaction : activeTransactions.values()) {
            if (transaction.isActive()) {
                transaction.updateTable(tableName, null);
            }
        }
        
        // Update catalog
        try {
            catalog.dropTableSchema(tableName);
        } catch (IllegalStateException e) {
            LOGGER.warn("Failed to update catalog for dropped table " + tableName, e);
        }
    }

    private void dropTableSecurityMetadata(String tableName) {
        if (policyRegistry.hasTable(tableName)) {
            policyRegistry.dropTable(tableName);
            persistRlsPolicies();
            persistRlsEnabled();
        }
        if (maskingPolicyRegistry.hasTable(tableName)) {
            maskingPolicyRegistry.dropTable(tableName);
            persistMaskingPolicies();
        }
    }

    /**
     * Loads the catalog from page 0.
     * This should be called before loadTablesFromDisk.
     */
    public void loadCatalog() {
        // The catalog will be loaded when setCatalogPageManager is called
        LOGGER.info("Catalog loaded from page 0");
    }

    /**
     * Writes every registered table to disk as a serialized {@code .table}
     * file in the data directory.
     *
     * @see Table#saveToSerializedFile
     */
    public void saveTablesToDisk() {
        Table.flushPendingPersistsForDataDir(this.dataDir);

        File dir = new File(dataDir);
        if (!dir.exists()) {
            dir.mkdirs();
        }
        for (Map.Entry<String, Table> entry : tables.entrySet()) {
            entry.getValue().saveToSerializedFile(entry.getKey());
        }
        // Empty registry (e.g. tests that drop tables before close) is normal -
        // keep it at FINE so INFO only shows real saves.
        if (tables.isEmpty()) {
            LOGGER.debug("Saved 0 tables to disk (registry empty)");
        } else {
            LOGGER.info("Saved {} tables to disk", tables.size());
        }

        // Wait for any in-flight persist to complete (e.g., from PersistFlusher daemon)
        // to prevent @TempDir deletion races
        awaitPersistIdle();
    }

    /**
     * Bulk-load rows from a CSV file directly into the table, bypassing the
     * SQL parser (TESTS-9). Format: header row with column names in schema
     * case, then one row per line, no quoting. Used by tests for fast fixture
     * setup.
     *
     * <p>Because the CSV carries explicit values for sequence-based primary
     * key columns, the table's sequences are afterwards seeded to at least
     * {@code maxLoaded + increment}, so subsequent SQL INSERTs continue past
     * the loaded rows instead of colliding with them.
     */
    void bulkLoadCSV(String tableName, Path csvPath) throws IOException {
        Table table = getTable(tableName);
        Map<String, Long> maxBySequenceColumn = new HashMap<>();
        try (BufferedReader reader = Files.newBufferedReader(csvPath, StandardCharsets.UTF_8)) {
            String header = reader.readLine();
            if (header == null) {
                throw new IOException("Fixture file is empty: " + csvPath);
            }
            String[] cols = header.split(",", -1);
            int rowNum = 0;
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isEmpty()) {
                    continue;
                }
                String[] values = line.split(",", -1);
                table.insertFromCsv(cols, values, rowNum);
                for (int c = 0; c < cols.length && c < values.length; c++) {
                    if (table.getSequences().containsKey(cols[c])) {
                        maxBySequenceColumn.merge(cols[c], Long.parseLong(values[c]), Math::max);
                    }
                }
                rowNum++;
            }
        }
        seedSequenceColumns(table, maxBySequenceColumn);
        table.rebuildAllIndexes();
        queryResultCache.invalidateTable(tableName);
    }

    private void seedSequenceColumns(Table table, Map<String, Long> maxBySequenceColumn) {
        for (Map.Entry<String, Sequence> e : table.getSequences().entrySet()) {
            Long max = maxBySequenceColumn.get(e.getKey());
            if (max != null) {
                // seedAtLeast(max + increment) leaves the NEXT nextValue() at
                // max + increment; seeding with the raw max would re-issue it.
                e.getValue().seedAtLeast(max + e.getValue().getIncrement());
            }
        }
    }

    @SuppressWarnings(UNCHECKED_MODE)
    private static List<Map<String, Object>> cachedRowMaps(Object result) {
        return (List<Map<String, Object>>) result;
    }

    /**
     * Waits for all pending persists to complete; ensures no persist is in-flight.
     */
    private void awaitPersistIdle() {
        for (Table table : tables.values()) {
            // Acquire and release write lock to wait for any in-flight saveToFile
            table.getTableLock().writeLock().lock();
            try {
                // Hold briefly to let any in-flight save complete
            } finally {
                table.getTableLock().writeLock().unlock();
            }
        }
    }

    /**
     * Loads every {@code .table} file found in the data directory back into
     * the shared table map, skipping corrupt files with a warning.
     *
     * @see Table#loadFromFile
     */
    public void loadTablesFromDisk() {
        // Before any disk read, flush pending writes for read-your-writes guarantee
        Table.flushPendingPersistsForDataDir(this.dataDir);

        File dir = new File(dataDir);
        File[] files = dir.listFiles((d, name) -> name.endsWith(ErrorMessages.TABLE_EXTENSION));
        if (files == null) {
            return;
        }
        for (File file : files) {
            String tableName = file.getName().substring(0,
                    file.getName().length() - ErrorMessages.TABLE_EXTENSION.length());
            try {
                loadTableFile(file, tableName);
            } catch (Exception e) {
                LOGGER.warn("Failed to load table {} from disk, skipping: {}",
                        tableName, e.getMessage());
            }
        }
        finishLoadTablesFromDisk();
    }

    private void loadTableFile(File file, String tableName) {
        Table table = Table.loadFromFile(this, tableName);
        if (table == null) {
            return;
        }
        Table existing = tables.get(tableName);
        if (existing != null && table.getSequences().isEmpty() && !existing.getSequences().isEmpty()) {
            table.getSequences().putAll(existing.getSequences());
            LOGGER.debug("Preserved {} sequences from in-memory table {}",
                    existing.getSequences().size(), tableName);
        }
        tables.put(tableName, table);
        LOGGER.info("Loaded table {} from disk with {} rows",
                tableName, table.getLiveRowCount());
        restoreCatalogSchemaVersion(tableName, table);
    }

    // Restore schema version from catalog if available
    private void restoreCatalogSchemaVersion(String tableName, Table table) {
        if (catalog == null) {
            return;
        }
        long catalogVersion = catalog.getSchemaVersion(tableName);
        if (catalogVersion > 1) { // 1 is default for tables without version
            // Create a new version in the table's registry based on the catalog version
            // This preserves the current table structure but marks it as restored from catalog
            table.getSchemaVersions().createNewVersion(
                table.getColumns(),
                table.getColumnTypes(),
                "Restored from catalog version " + catalogVersion
            );
            LOGGER.debug("Restored schema version {} for table {}", catalogVersion, tableName);
        }
    }

    private void finishLoadTablesFromDisk() {
        loadEncryptionFromSystemTable();
        loadTypesFromSystemTable();
        loadFunctionsFromSystemTable();
        restoreCatalogMetadata();
        loadViewsFromSystemTable();
        loadRlsFromSystemTables();
        loadMaskingPoliciesFromSystemTable();
        loadPlanFeedbackFromSystemTable();
        sequenceManager.loadFromSystemTable();
        loadShardsFromSystemTable();
        try {
            recoverTwoPhaseTransactions();
        } catch (RuntimeException e) {
            LOGGER.warn("2PC coordinator recovery failed: {}", e.getMessage());
        }
        invalidateCaches();
    }

    private void restoreCatalogMetadata() {
        if (catalog == null) {
            return;
        }
        for (CatalogSchema schema : catalog.getAllSchemas()) {
            restoreEnumColumns(schema);
            restoreMaterializedView(schema);
            for (CatalogSchema.TriggerSchema triggerSchema : schema.getTriggers()) {
                triggerManager.register(triggerSchema.toTrigger(schema.getTableName()));
            }
        }
    }

    private void restoreEnumColumns(CatalogSchema schema) {
        for (CatalogSchema.ColumnSchema column : schema.getColumns()) {
            if (column.getType() != null && hasEnumType(column.getType())) {
                registerEnumColumn(schema.getTableName(), column.getName(), column.getType());
            }
        }
    }

    private void restoreMaterializedView(CatalogSchema schema) {
        if (!schema.isMaterializedView() || schema.getMaterializedViewDefinition() == null) {
            return;
        }
        MaterializedViewDefinition definition = new MaterializedViewDefinition(
                schema.getTableName(), schema.getMaterializedViewDefinition(),
                RefreshPolicy.fromCatalog(schema.getMaterializedViewRefreshPolicy()),
                schema.getMaterializedViewRefreshInterval());
        definition.setLastRefreshCsn(schema.getMaterializedViewLastRefreshCsn());
        materializedViewManager.register(definition);
        if (definition.getPolicy() == RefreshPolicy.EVERY
                && definition.getRefreshInterval() != null) {
            materializedViewRefreshScheduler.schedule(
                    definition.getViewName(), definition.getRefreshInterval());
        }
    }

    private void deleteTableFiles(String tableName) {
        Table.flushPendingPersistsForDataDir(this.dataDir);

        String[] suffixes = {
                ".csv", ".csv.zst", ".csv.lz4", ".csv.snappy",
                ".tsv", ".tsv.zst", ".tsv.lz4", ".tsv.snappy",
                ".jsonl", ".jsonl.zst", ".jsonl.lz4", ".jsonl.snappy",
                ".idx", ".idx.tmp",
                ".avro", ".avro.tmp", ".avro.bak", ".asi",
                ErrorMessages.TABLE_EXTENSION
        };
        for (String extension : suffixes) {
            try {
                Files.deleteIfExists(Path.of(dataDir, tableName + extension));
            } catch (IOException e) {
                LOGGER.warn("Failed to delete {} file for table {}: {}",
                        extension, tableName, e.getMessage());
            }
        }
        // Sweep any leftover atomic-write temp siblings (<table>.*.tmp) so an
        // interrupted/racing rewrite cannot leave the data directory dirty and
        // break @TempDir cleanup with DirectoryNotEmpty / NoSuchFile.
        File[] leftovers = new File(dataDir).listFiles((d, n) ->
                n.startsWith(tableName + ".") && n.endsWith(".tmp"));
        if (leftovers != null) {
            for (File leftover : leftovers) {
                try {
                    Files.deleteIfExists(leftover.toPath());
                } catch (IOException e) {
                    LOGGER.warn("Failed to delete temp file {} for table {}: {}",
                            leftover.getName(), tableName, e.getMessage());
                }
            }
        }
    }

    /**
     * Returns whether the given transaction id refers to an active transaction.
     *
     * @param transactionId the transaction to check
     * @return true when the transaction exists and is still active
     */
    public boolean isInTransaction(UUID transactionId) {
        Transaction transaction = activeTransactions.get(transactionId);
        return transaction != null && transaction.isActive();
    }

    /**
     * Returns the number of currently registered (active) transactions —
     * used by the physical base backup to wait for a quiesced state
     * (prompt4 #58).
     *
     * @return the active transaction count
     */
    public int getActiveTransactionCount() {
        return activeTransactions.size();
    }

    /**
     * Enables or disables hot-standby mode (prompt4 #58): while enabled every
     * query reaching {@link #executeQueryInternal} is screened by
     * {@code HotStandbyHandler} and non-read statements are rejected.
     *
     * @param hotStandbyMode true to serve read-only traffic
     */
    public void setHotStandbyMode(boolean hotStandbyMode) {
        this.hotStandbyMode = hotStandbyMode;
    }

    /**
     * Returns whether this database is a hot-standby replica.
     *
     * @return true when writes are rejected
     */
    public boolean isHotStandbyMode() {
        return hotStandbyMode;
    }

    /**
     * Returns the current auto-commit flag. When it is true, INSERT/UPDATE/
     * DELETE statements outside a transaction are persisted immediately.
     *
     * @return the auto-commit flag
     */
    public boolean isAutoCommit() {
        return autoCommit;
    }

    /**
     * Sets the auto-commit flag.
     *
     * @param autoCommit true to persist DML immediately, false to require an
     *                   explicit transaction
     */
    public void setAutoCommit(boolean autoCommit) {
        this.autoCommit = autoCommit;
    }

    /**
     * Starts a new transaction at the given isolation level, snapshotting every
     * registered table as the transaction's BEGIN-time view.
     *
     * @param isolationLevel the isolation level for the new transaction
     * @return the id of the started transaction
     * @see Transaction
     */
    public UUID beginTransaction(IsolationLevel isolationLevel) {
        // MVCC: allocate txid and register with status tracker
        long txid = txStatusTracker.registerTransaction();
        long snapshotTxid = txid; // Snapshot of txid counter at BEGIN
        long snapshotCsn = txStatusTracker.getCurrentCommitCsn(); // Snapshot of commit CSN counter at BEGIN
        
        Transaction transaction = new Transaction(this, isolationLevel);
        UUID transactionId = transaction.getTransactionId();
        
        // Set MVCC fields using package-private setters
        transaction.setTxid(txid);
        transaction.setSnapshotTxid(snapshotTxid);
        transaction.setSnapshotCsn(snapshotCsn);
        
        // MVCC SSI: begin tracking for SERIALIZABLE transactions
        if (isolationLevel == IsolationLevel.SERIALIZABLE) {
            conflictDetector.beginTracking(txid, snapshotCsn);
        }
        
        activeTransactions.put(transactionId, transaction);
        for (Map.Entry<String, Table> entry : tables.entrySet()) {
            transaction.snapshotTable(entry.getKey(), entry.getValue());
        }
        return transactionId;
    }

    /**
     * Whether {@link #close()} has started. Background persistence must stop
     * writing to this database's data directory once this is true, otherwise a
     * flush can land while JUnit is deleting a {@code @TempDir}.
     */
    boolean isClosed() {
        return closed;
    }

    /**
     * Flushes all pending writes and closes the database.
     * Equivalent to {@code saveTablesToDisk()}. Also stops the auto-vacuum
     * daemon and unregisters its JMX MBean.
     */
    public void close() {
        closed = true;
        planFeedbackStore.flush(this);
        ShardManager localShardManager = shardManager;
        if (localShardManager != null) {
            localShardManager.close();
        }
        TwoPhaseCommitCoordinator localCoordinator = twoPhaseCoordinator;
        if (localCoordinator != null) {
            localCoordinator.log().close();
        }
        shutdownAlterAndValidationExecutors();

        // Stop the SQL audit consumer first (prompt4 #33): its final drain
        // appends any queued records to DIESEL_AUDIT_LOG before the tables
        // themselves are persisted below.
        AuditLogger audit = auditLogger;
        if (audit != null) {
            audit.close();
        }

        // Stop page scrubber first
        stopPageScrubber();
        // Stop page flusher (final flush)
        stopPageFlusher();

        // Stop TDE key rotation before the page manager it rewrites is closed (#124)
        KeyRotationManager rotation = keyRotationManager;
        if (rotation != null) {
            rotation.close();
            keyRotationManager = null;
        }

        // Close WAL subsystem to ensure all commits are flushed
        closeWalSubsystem(5);

        vacuumManager.stop();
        materializedViewRefreshScheduler.stop();
        closeTablespaceRegistryQuietly("");
        saveTablesToDisk();

        // Close catalog page manager if available
        if (catalog != null) {
            catalog.close();
        }
    }

    private void shutdownAlterAndValidationExecutors() {
        // Cancel any online ALTER COPY first (prompt4 #38): rollback semantics
        // leave the tables in their pre-ALTER state, so the final persist below
        // writes the old schema/data.
        java.util.concurrent.ExecutorService alters = alterCopyExecutor;
        if (alters != null) {
            for (AlterTableCopyAlgorithm algorithm : activeAlters.values()) {
                algorithm.requestCancel();
            }
            shutdownExecutor(alters, "ALTER COPY workers", "ALTER COPY");
            activeAlters.clear();
        }
        java.util.concurrent.ExecutorService validations = constraintValidationExecutor;
        if (validations != null) {
            shutdownExecutor(validations, "Constraint validation workers", "Constraint validation");
            activeConstraintValidations.clear();
        }
    }

    private void shutdownExecutor(java.util.concurrent.ExecutorService executor,
                                  String warnLabel, String logPrefix) {
        executor.shutdownNow();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                LOGGER.warn("{} did not terminate within 5s", warnLabel);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void closeWalSubsystem(int timeoutSeconds) {
        if (recoveryManager != null) {
            recoveryManager.close();
        }
        closeAsyncWalWriter("");
        shutdownWalScheduler(timeoutSeconds);
    }

    private void shutdownWalScheduler(int timeoutSeconds) {
        if (walScheduler == null) {
            return;
        }
        walScheduler.shutdown();
        try {
            if (!walScheduler.awaitTermination(timeoutSeconds, TimeUnit.SECONDS)) {
                walScheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            walScheduler.shutdownNow();
        }
    }

    private void closeAsyncWalWriter(String context) {
        if (asyncWALWriter == null) {
            return;
        }
        try {
            asyncWALWriter.close();
        } catch (IOException e) {
            LOGGER.warn("Failed to close WAL writer" + context + ": " + e.getMessage(), e);
        }
    }

    private void closeTablespaceRegistryQuietly(String context) {
        if (tablespaceRegistry == null) {
            return;
        }
        try {
            tablespaceRegistry.flush();
            tablespaceRegistry.close();
        } catch (IOException e) {
            LOGGER.warn("Failed to close tablespace registry" + context + ": " + e.getMessage(), e);
        }
        tablespaceRegistry = null;
    }

    /**
     * Crash-simulation close for recovery tests (prompt4 #19): drains and
     * closes the WAL writer (every queued append becomes durable, mirroring a
     * kill after the log writes completed) and discards unflushed page frames,
     * but does <b>not</b> persist tables, stop vacuum, or run any clean
     * shutdown bookkeeping. The successor {@code Database} instance sees
     * exactly what reached the disk before the simulated crash. Mirrors
     * {@code PageManager.closeDiscardingDirty}.
     */
    void closeForCrashSimulation() {
        // Stop page flusher without final flush (crash simulation expects dirty pages)
        stopPageFlusherWithoutFinalFlush();
        KeyRotationManager rotation = keyRotationManager;
        if (rotation != null) {
            rotation.close();
            keyRotationManager = null;
        }

        if (recoveryManager != null) {
            recoveryManager.close();
        }
        // Drain queued DML appends first: shutdown() lets submitted tasks
        // reach the WAL writer, then the writer itself is flushed and closed.
        shutdownWalScheduler(10);
        closeAsyncWalWriter(" during crash simulation");
        closeTablespaceRegistryQuietly(" during crash simulation");
        if (pageManager != null) {
            try {
                pageManager.closeDiscardingDirty();
            } catch (IOException e) {
                LOGGER.warn("Failed to close page manager during crash simulation: " + e.getMessage(), e);
            }
        }
    }
    
    /**
     * Executes dependency waves sequentially, and the independent queries
     * inside one wave in parallel. Queries in different waves share a table,
     * so running the waves concurrently would race on that table's rows.
     */
    private void executeBatchQueries(List<List<Integer>> batches, List<String> queries,
                                   List<Object> results, ExecutorService executor, UUID transactionId) {
        try {
            for (List<Integer> batch : batches) {
                executeBatchWave(batch, queries, results, executor, transactionId);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new QuerySyntaxException("", "Batch query execution interrupted");
        } catch (ExecutionException e) {
            throw new QuerySyntaxException("", "Error executing batch queries");
        } finally {
            executor.shutdownNow();
        }
    }

    private void executeBatchWave(List<Integer> batch, List<String> queries,
                                  List<Object> results, ExecutorService executor,
                                  UUID transactionId) throws InterruptedException, ExecutionException {
        List<Future<?>> futures = new ArrayList<>(batch.size());
        for (Integer queryIdx : batch) {
            futures.add(executor.submit(() -> {
                Object result = executeBatchQuery(queries.get(queryIdx), transactionId);
                results.set(queryIdx, result);
            }));
        }
        for (Future<?> future : futures) {
            future.get();
        }
    }
    
    /**
     * Executes a single query in a batch, handling exceptions.
     */
    private Object executeBatchQuery(String query, UUID transactionId) {
        try {
            return executeQuery(query, transactionId);
        } catch (Exception e) {
            // Store the exception as the result for this query
            return e;
        }
    }
    
    /**
     * Returns the MVCC transaction status tracker.
     */
    public TxStatusTracker getTxStatusTracker() {
        return txStatusTracker;
    }

    /**
     * Returns this database's vacuum manager (prompt4.md step 3), which
     * reclaims dead row versions on demand and via its auto-vacuum schedule.
     *
     * @return the vacuum manager, never null
     */
    public VacuumManager getVacuumManager() {
        return vacuumManager;
    }

    /**
     * Returns this database's SERIALIZABLE SSI conflict detector (prompt4.md #5),
     * which tracks read/write sets for SERIALIZABLE transactions and detects
     * write-write and read-write conflicts.
     *
     * @return the conflict detector, never null
     */
    public ConflictDetector getConflictDetector() {
        return conflictDetector;
    }

    /** Wires the configured policy and the wound-holder callback into the SSI detector. */
    private void configureDeadlockPrevention() {
        conflictDetector.setPreventionPolicy(lockPreventionPolicy);
        conflictDetector.setHolderAborter(this::abortHolderByTxid);
    }

    /** Returns the active deadlock prevention policy, or null for detection-based handling. */
    public DeadlockPreventionPolicy getLockPreventionPolicy() {
        return lockPreventionPolicy;
    }

    /** Replaces the prevention policy at runtime; null restores detection-based handling. */
    public void setLockPreventionPolicy(DeadlockPreventionPolicy policy) {
        this.lockPreventionPolicy = policy;
        conflictDetector.setPreventionPolicy(policy);
    }

    /**
     * Wound-wait hook: rolls back the transaction holding a conflicting row so
     * the (older) requester can proceed. Returns false when no active holder
     * exists, in which case the detector falls back to aborting the requester.
     */
    boolean abortHolderByTxid(long holderTxid) {
        if (holderTxid <= 0) {
            return false;
        }
        Transaction holder = findActiveHolder(holderTxid);
        if (holder == null) {
            return false;
        }
        try {
            txStatusTracker.markAborted(holderTxid);
            refreshVisibilityMapOnAbort(holder);
            appendWalAbort(holderTxid);
            holder.rollback();
            if (holder.getIsolationLevel() == IsolationLevel.SERIALIZABLE) {
                conflictDetector.noteRollback(holderTxid);
            }
            return true;
        } catch (RuntimeException e) {
            LOGGER.warn("Could not wound holder transaction " + holderTxid + ": " + e.getMessage());
            return false;
        }
    }

    private Transaction findActiveHolder(long holderTxid) {
        for (Transaction candidate : activeTransactions.values()) {
            if (candidate.getTxid() == holderTxid && candidate.isActive()) {
                return candidate;
            }
        }
        return null;
    }

    private void appendWalAbort(long holderTxid) {
        if (!isWALEnabled() || asyncWALWriter == null) {
            return;
        }
        try {
            asyncWALWriter.appendAsync(holderTxid, WALOpcode.ABORT, null, null).get();
        } catch (Exception e) {
            LOGGER.warn("WAL ABORT record failed (wound holder rollback continues): " + e.getMessage());
        }
    }

    /**
     * Returns a live view of the registered tables, used by
     * {@link VacuumManager#vacuumAll()}.
     *
     * @return the registered tables
     */
    Collection<Table> getTables() {
        return tables.values();
    }

    /**
     * Computes the vacuum horizon: the minimum snapshot CSN of every active
     * non-batch transaction, or {@link Long#MAX_VALUE} when none is active. A
     * row whose deleting transaction committed at or below this CSN is
     * invisible to all current and future readers and may be reclaimed.
     *
     * <p>Commit CSNs (not transaction ids) are used because commit order does
     * not follow txid order: a transaction with a higher txid may commit first
     * and receive the lower CSN.
     *
     * @return the vacuum horizon CSN
     */
    long computeVacuumHorizonCsn() {
        long horizon = Long.MAX_VALUE;
        for (Transaction transaction : activeTransactions.values()) {
            if (transaction.isActive() && !transaction.isBatchMode()) {
                horizon = Math.min(horizon, transaction.getSnapshotCsn());
            }
        }
        return horizon;
    }

    /**
     * Returns the current transaction (MVCC support).
     */
    public Transaction getCurrentTransaction() {
        if (activeTransactions.size() == 1) {
            return activeTransactions.values().iterator().next();
        }
        return null;
    }

/**
      * Returns the current transaction id (MVCC support).
      */
    public long getCurrentTxid() {
        Transaction current = getCurrentTransaction();
        return current != null ? current.getTxid() : -1;
    }

    /**
     * Creates a replication slot (prompt4 #59).
     * 
     * @param slotName the name of the slot
     * @param initialLsn the initial LSN for the slot
     */
    public void createReplicationSlot(String slotName, long initialLsn) {
        getReplicationSlotRegistry().createSlot(slotName, initialLsn);
        
        // Save the slot to the database for persistence
        Table slotsTable = getTable(REPLICATION_SLOTS_TABLE);
        if (slotsTable != null) {
            Map<String, Object> row = new HashMap<>();
            row.put("ID", slotName); // Use slot name as ID
            row.put(COL_SLOT_NAME, slotName);
            row.put(COL_CONFIRMED_FLUSH_LSN, String.valueOf(initialLsn));
            row.put(COL_RESTART_LSN, String.valueOf(initialLsn));
            row.put(COL_CREATED_AT, String.valueOf(System.currentTimeMillis()));
            slotsTable.addRow(row);
            slotsTable.saveToFile(REPLICATION_SLOTS_TABLE);
        }
    }

    /**
     * Drops a replication slot (prompt4 #59).
     * 
     * @param slotName the name of the slot
     * @return true if the slot was dropped, false if not found
     */
    public boolean dropReplicationSlot(String slotName) {
        boolean dropped = getReplicationSlotRegistry().dropSlot(slotName);
        
        // Remove the slot from the database table for persistence
        if (dropped) {
            Table slotsTable = getTable(REPLICATION_SLOTS_TABLE);
            if (slotsTable != null) {
                List<Map<String, Object>> rows = slotsTable.getRows();
                for (int i = 0; i < rows.size(); i++) {
                    if (Objects.equals(slotName, rows.get(i).get(COL_SLOT_NAME))) {
                        rows.remove(i);
                        slotsTable.saveToFile(REPLICATION_SLOTS_TABLE);
                        break;
                    }
                }
            }
        }
        
        return dropped;
    }

    /**
     * Gets a replication slot by name (prompt4 #59).
     * 
     * @param slotName the name of the slot
     * @return the replication slot, or null if not found
     */
    public ReplicationSlot getReplicationSlot(String slotName) {
        return getReplicationSlotRegistry().getSlot(slotName);
    }

    /**
     * Gets all replication slots (prompt4 #59).
     * 
     * @return map of all replication slots
     */
    public Map<String, ReplicationSlot> getAllReplicationSlots() {
        return getReplicationSlotRegistry().getAllSlots();
    }

    /**
     * Updates the confirmed flush LSN for a replication slot (prompt4 #59).
     * 
     * @param slotName the name of the slot
     * @param lsn the new confirmed LSN
     * @return true if updated successfully, false if slot not found
     */
    public boolean updateReplicationSlotConfirmedFlushLsn(String slotName, long lsn) {
        boolean updated = getReplicationSlotRegistry().updateConfirmedFlushLsn(slotName, lsn);
        
        // Save the updated value to the database for persistence
        if (updated) {
            Table slotsTable = getTable(REPLICATION_SLOTS_TABLE);
            if (slotsTable != null) {
                List<Map<String, Object>> rows = slotsTable.getRows();
                for (int i = 0; i < rows.size(); i++) {
                    Map<String, Object> row = rows.get(i);
                    if (Objects.equals(slotName, row.get(COL_SLOT_NAME))) {
                        row.put(COL_CONFIRMED_FLUSH_LSN, String.valueOf(lsn));
                        
                        // Update the storage directly to ensure the change is persisted
                        if (slotsTable.getStorage() != null) {
                            slotsTable.getStorage().update(i, row);
                            
                            // Update the Table's rows to match the storage
                            List<Map<String, Object>> tableRows = slotsTable.getRows();
                            tableRows.set(i, row);
                        }
                        
                        // Reload the table from storage to ensure rows are in sync
                        slotsTable.reloadFromStorage();
                        
                        // Save both the binary and CSV files
                        slotsTable.saveToSerializedFile(REPLICATION_SLOTS_TABLE);
                        
                        // Explicitly save the CSV file
                        slotsTable.saveToFile(REPLICATION_SLOTS_TABLE);
                        break;
                    }
                }
                // Save all tables to disk to ensure consistency
                saveTablesToDisk();
            }
        }
        
        return updated;
    }

    /**
     * Gets the minimum LSN that all replication slots have confirmed (prompt4 #59).
     * This is the safe LSN for WAL segment deletion.
     * 
     * @return the minimum confirmed LSN, or -1 if no slots exist
     */
    public long getMinimumConfirmedReplicationLsn() {
        return getReplicationSlotRegistry().getMinimumConfirmedLsn();
    }

    /**
     * Checks if any replication slot prevents WAL segments from being deleted
     * up to the given LSN (prompt4 #59).
     * 
     * @param lsn the LSN to check
     * @return true if any slot needs WAL segments beyond this LSN, false otherwise
     */
    public boolean replicationSlotsNeedWALSegmentsBeyond(long lsn) {
        return getReplicationSlotRegistry().needsWALSegmentsBeyond(lsn);
    }

/**
      * Gets the current WAL end LSN (prompt4 #59).
      * 
      * @return the current WAL end LSN
      */
    public long getCurrentWALLSN() {
        if (walWriter != null) {
            return walWriter.getManager().getLastLsn();
        }
        return 0;
    }

    /**
      * Starts a replication apply pipeline for a subscription (prompt4 #61).
      * 
      * @param subscriptionName Name of the subscription to start replicating
      * @param masterWalManager WAL manager of the master database
      * @throws IllegalStateException if subscription doesn't exist or pipeline is already running
      */
    public void startReplicationPipeline(String subscriptionName, WALManager masterWalManager) {
        Subscription subscription = getReplicationRegistry().getSubscription(subscriptionName);
        if (subscription == null) {
            throw new IllegalStateException("Subscription '" + subscriptionName + "' does not exist");
        }
        
        if (replicationPipelines.containsKey(subscriptionName)) {
            throw new IllegalStateException("Replication pipeline already running for subscription: " + subscriptionName);
        }
        
        ReplicationApplyPipeline pipeline = new ReplicationApplyPipeline(this, masterWalManager, subscription);
        replicationPipelines.put(subscriptionName, pipeline);
        pipeline.start();
        
        LOGGER.info("Started replication pipeline for subscription: {}", subscriptionName);
    }
    
    /**
      * Stops a replication apply pipeline for a subscription (prompt4 #61).
      * 
      * @param subscriptionName Name of the subscription to stop replicating
      * @throws IllegalStateException if subscription doesn't exist or pipeline is not running
      */
    public void stopReplicationPipeline(String subscriptionName) {
        ReplicationApplyPipeline pipeline = replicationPipelines.remove(subscriptionName);
        if (pipeline == null) {
            throw new IllegalStateException("No replication pipeline running for subscription: " + subscriptionName);
        }
        
        pipeline.stop();
        LOGGER.info("Stopped replication pipeline for subscription: {}", subscriptionName);
    }
    
    /**
      * Gets all active replication pipelines (prompt4 #61).
      * 
      * @return map of subscription names to active pipelines
      */
    public Map<String, ReplicationApplyPipeline> getReplicationPipelines() {
        return new ConcurrentHashMap<>(replicationPipelines);
    }
    
    /**
      * Checks if a replication pipeline is running for a subscription (prompt4 #61).
      * 
      * @param subscriptionName Name of the subscription to check
      * @return true if pipeline is running, false otherwise
      */
    public boolean isReplicationPipelineRunning(String subscriptionName) {
        ReplicationApplyPipeline pipeline = replicationPipelines.get(subscriptionName);
        return pipeline != null && pipeline.isRunning();
    }
    
/**
       * Gets the logical replication registry (prompt4 #61).
       * 
       * @return the logical replication registry
       */
    public ReplicationRegistry getLogicalReplicationRegistry() {
        return getReplicationRegistry();
    }
    
    /**
     * Executes a CREATE PUBLICATION query (prompt4 #61).
     * 
     * @param query the CREATE PUBLICATION query
     * @return success message
     */
    private Object executeCreatePublication(CreatePublicationQuery query) {
        ReplicationRegistry registry = getReplicationRegistry();
        Publication publication = query.getPublication();
        
        // Create the publication in the registry
        registry.createPublication(publication);
        
        // Save to persistent storage
        Table registryTable = getTable(REPLICATION_REGISTRY_TABLE);
        if (registryTable != null) {
            registryTable.saveToFile(REPLICATION_REGISTRY_TABLE);
        }
        
        return "Publication created successfully: " + publication.getName();
    }
    
    /**
     * Executes a DROP PUBLICATION query (prompt4 #61).
     * 
     * @param query the DROP PUBLICATION query
     * @return success message
     */
    private Object executeDropPublication(DropPublicationQuery query) {
        ReplicationRegistry registry = getReplicationRegistry();
        String publicationName = query.getPublicationName();
        
        // Drop the publication from the registry
        registry.dropPublication(publicationName);
        
        // Save to persistent storage
        Table registryTable = getTable(REPLICATION_REGISTRY_TABLE);
        if (registryTable != null) {
            registryTable.saveToFile(REPLICATION_REGISTRY_TABLE);
        }
        
        return "Publication dropped successfully: " + publicationName;
    }
    
    /**
     * Executes a CREATE SUBSCRIPTION query (prompt4 #61).
     * 
     * @param query the CREATE SUBSCRIPTION query
     * @return success message
     */
    private Object executeCreateSubscription(CreateSubscriptionQuery query) {
        ReplicationRegistry registry = getReplicationRegistry();
        
        // Create the subscription in the registry
        registry.createSubscription(new Subscription(
            query.getName(), 
            query.getPublicationName(), 
            query.getMasterHost(), 
            query.getMasterPort(),
            query.getConflictResolution(),
            true
        ));
        
        // Save to persistent storage
        Table registryTable = getTable(REPLICATION_REGISTRY_TABLE);
        if (registryTable != null) {
            registryTable.saveToFile(REPLICATION_REGISTRY_TABLE);
        }
        
        return "Subscription created successfully: " + query.getName();
    }
    
    /**
     * Executes a DROP SUBSCRIPTION query (prompt4 #61).
     * 
     * @param query the DROP SUBSCRIPTION query
     * @return success message
     */
    private Object executeDropSubscription(DropSubscriptionQuery query) {
        ReplicationRegistry registry = getReplicationRegistry();
        String subscriptionName = query.getSubscriptionName();
        
        // Stop any running replication pipeline for this subscription
        if (replicationPipelines.containsKey(subscriptionName)) {
            stopReplicationPipeline(subscriptionName);
        }
        
        // Drop the subscription from the registry
        registry.dropSubscription(subscriptionName);
        
        // Save to persistent storage
        Table registryTable = getTable(REPLICATION_REGISTRY_TABLE);
        if (registryTable != null) {
            registryTable.saveToFile(REPLICATION_REGISTRY_TABLE);
        }
        
        return "Subscription dropped successfully: " + subscriptionName;
    }
    
    // Partitioning support
    
    /**
     * Creates a partition for a partitioned table.
     * 
     * @param parentTableName the name of the parent partitioned table
     * @param partitionName the name of the partition to create
     * @param partitionValues the values for this partition (for LIST partitioning)
     * @param minValue the minimum value for this partition (for RANGE partitioning)
     * @param maxValue the maximum value for this partition (for RANGE partitioning)
     * @param partitionNumber the partition number (for HASH partitioning)
     * @param isDefault true if this is the default partition
     * @throws IllegalArgumentException if the parent table doesn't exist or is not partitioned
     */
    public void createPartition(String parentTableName, String partitionName, 
                               List<Object> partitionValues, Object minValue, Object maxValue,
                               Integer partitionNumber, boolean isDefault) {
        Table parentTable;
        try {
            parentTable = getTable(parentTableName);
        } catch (TableNotFoundException e) {
            throw new IllegalArgumentException("Parent table " + parentTableName + DOES_NOT_EXIST_SUFFIX, e);
        }
        
        if (!parentTable.isPartitioned()) {
            throw new IllegalArgumentException("Table " + parentTableName + " is not partitioned");
        }

        // Create a new table for this partition
        String partitionTableName = parentTableName + "_" + partitionName;
        List<String> columns = parentTable.getColumns();
        Map<String, Class<?>> columnTypes = parentTable.getColumnTypes();
        String primaryKeyColumn = parentTable.getPrimaryKeyColumn();

        createTable(partitionTableName, columns, columnTypes, primaryKeyColumn);

        PartitionManager.PartitionType partitionType =
            PartitionManager.PartitionType.valueOf(parentTable.getPartitionType().toUpperCase());
        PartitionCreationSpec spec = new PartitionCreationSpec(parentTable, partitionName,
                partitionTableName, partitionType, columnTypes, partitionValues,
                minValue, maxValue, partitionNumber, isDefault);
        PartitionManager.Partition partition = buildRequestedPartition(spec);
        registerRequestedPartition(parentTable, parentTableName, partitionType, partition, isDefault);

        LOGGER.info("Created partition {} for table {} with values {}", partitionName, parentTableName,
                   partitionValues != null ? partitionValues : (minValue + " - " + maxValue));
    }

    private static final class PartitionCreationSpec {
        final Table parentTable;
        final String partitionName;
        final String partitionTableName;
        final PartitionManager.PartitionType partitionType;
        final Map<String, Class<?>> columnTypes;
        final List<Object> partitionValues;
        final Object minValue;
        final Object maxValue;
        final Integer partitionNumber;
        final boolean isDefault;

        PartitionCreationSpec(Table parentTable, String partitionName, String partitionTableName,
                              PartitionManager.PartitionType partitionType,
                              Map<String, Class<?>> columnTypes, List<Object> partitionValues,
                              Object minValue, Object maxValue, Integer partitionNumber,
                              boolean isDefault) {
            this.parentTable = parentTable;
            this.partitionName = partitionName;
            this.partitionTableName = partitionTableName;
            this.partitionType = partitionType;
            this.columnTypes = columnTypes;
            this.partitionValues = partitionValues;
            this.minValue = minValue;
            this.maxValue = maxValue;
            this.partitionNumber = partitionNumber;
            this.isDefault = isDefault;
        }
    }

    private PartitionManager.Partition buildRequestedPartition(PartitionCreationSpec spec) {
        return switch (spec.partitionType) {
            case RANGE -> buildRangePartition(spec);
            case LIST -> buildListPartition(spec);
            case HASH -> buildHashPartition(spec);
            default -> throw new IllegalArgumentException("Unsupported partition type: " + spec.partitionType);
        };
    }

    private PartitionManager.Partition buildRangePartition(PartitionCreationSpec spec) {
        if (spec.minValue == null || spec.maxValue == null) {
            throw new IllegalArgumentException("Range partition requires both minValue and maxValue");
        }
        // Find a suitable comparator for the partition column
        Comparable<Object> comparator = createComparator(spec.parentTable.getPartitionColumn(), spec.columnTypes);
        return new RangePartition(spec.partitionName, getTable(spec.partitionTableName),
                spec.minValue, spec.maxValue, comparator);
    }

    private PartitionManager.Partition buildListPartition(PartitionCreationSpec spec) {
        if (spec.partitionValues == null || spec.partitionValues.isEmpty()) {
            if (spec.isDefault) {
                // For default partitions, create a partition that accepts any value
                return new ListPartition(spec.partitionName, getTable(spec.partitionTableName), null);
            }
            throw new IllegalArgumentException("List partition requires partition values");
        }
        return new ListPartition(spec.partitionName, getTable(spec.partitionTableName), spec.partitionValues);
    }

    private PartitionManager.Partition buildHashPartition(PartitionCreationSpec spec) {
        if (spec.partitionNumber == null) {
            throw new IllegalArgumentException("Hash partition requires partitionNumber");
        }
        int totalPartitions = estimateTotalPartitions(spec.parentTable);
        return new HashPartition(spec.partitionName, getTable(spec.partitionTableName),
                spec.partitionNumber, totalPartitions);
    }

    private void registerRequestedPartition(Table parentTable, String parentTableName,
                                            PartitionManager.PartitionType partitionType,
                                            PartitionManager.Partition partition, boolean isDefault) {
        // Set up the partition manager if it doesn't exist
        if (parentTable.getPartitionManager() == null) {
            List<PartitionManager.Partition> partitions = new ArrayList<>();
            if (!isDefault) {
                partitions.add(partition);
            }
            PartitionManager.Partition defaultPartition = isDefault ? partition : null;
            PartitionManager partitionManager = new PartitionManager(
                this, parentTableName, partitionType, parentTable.getPartitionColumn(),
                partitions, defaultPartition);
            parentTable.setPartitionManager(partitionManager);
            return;
        }
        // Add partition to existing manager
        PartitionManager partitionManager = parentTable.getPartitionManager();
        if (isDefault) {
            replaceExistingDefaultPartition(partitionManager, partition);
        }
        partitionManager.addPartition(partition);
    }

    private void replaceExistingDefaultPartition(PartitionManager partitionManager,
                                                 PartitionManager.Partition partition) {
        // For default partitions, replace the existing default partition
        // Create a new list without the existing default partition
        List<PartitionManager.Partition> newPartitions = new ArrayList<>();
        for (PartitionManager.Partition p : partitionManager.getPartitions()) {
            if (partitionManager.getDefaultPartition() == null ||
                !partitionManager.getDefaultPartition().getName().equals(p.getName())) {
                newPartitions.add(p);
            }
        }
        partitionManager.setDefaultPartition(partition);
        partitionManager.setPartitions(newPartitions);
    }
    
    /**
     * Creates a default partition for a partitioned table.
     * 
     * @param parentTableName the name of the parent partitioned table
     * @param partitionName the name of the default partition
     * @throws IllegalArgumentException if the parent table doesn't exist or is not partitioned
     */
    public void createDefaultPartition(String parentTableName, String partitionName) {
        createPartition(parentTableName, partitionName, null, null, null, null, true);
    }
    
    /**
     * Estimates the total number of partitions for a hash partitioned table.
     * This is a heuristic - in production, this would be configurable.
     */
    private int estimateTotalPartitions(Table parentTable) {
        // For now, assume 4 partitions for hash partitioning
        // This could be made configurable based on table size
        return 4;
    }
    
    /**
     * Creates a comparator for the given column type.
     */
    @SuppressWarnings(UNCHECKED_MODE)
    private Comparable<Object> createComparator(String columnName, Map<String, Class<?>> columnTypes) {
        Class<?> columnType = columnTypes.get(columnName);
        if (columnType == null) {
            throw new IllegalArgumentException("Column " + columnName + " not found");
        }
        
        // Create a comparator based on the column type
        if (INTEGER_COLUMN_TYPES.contains(columnType)) {
            return (Comparable<Object>) value -> ((Number) value).intValue();
        }
        if (FLOATING_COLUMN_TYPES.contains(columnType)) {
            return (Comparable<Object>) value -> (int) ((Number) value).doubleValue();
        }
        if (columnType == BigDecimal.class) {
            return (Comparable<Object>) value -> ((BigDecimal) value).compareTo(BigDecimal.ZERO);
        }
        if (columnType == String.class) {
            return (Comparable<Object>) value -> ((String) value).compareTo("");
        }
        if (columnType == LocalDate.class) {
            return (Comparable<Object>) value -> ((LocalDate) value).compareTo(LocalDate.now());
        }
        if (columnType == LocalDateTime.class) {
            return (Comparable<Object>) value -> ((LocalDateTime) value).compareTo(LocalDateTime.now());
        }
        throw new UnsupportedOperationException("Unsupported column type for partitioning: " + columnType.getSimpleName());
    }

    private static final Set<Class<?>> INTEGER_COLUMN_TYPES =
            Set.of(Long.class, Integer.class, Short.class, Byte.class);
    private static final Set<Class<?>> FLOATING_COLUMN_TYPES =
            Set.of(Double.class, Float.class);
    
    /**
     * Helper method to compare two objects of the same type.
     */
    private static int compareObjects(Object obj1, Object obj2) {
        if (obj1 == null && obj2 == null) {
            return 0;
        }
        if (obj1 == null) {
            return -1;
        }
        if (obj2 == null) {
            return 1;
        }
        return compareSameTypeObjects(obj1, obj2);
    }

    private static int compareSameTypeObjects(Object obj1, Object obj2) {
        if (obj1 instanceof Number && obj2 instanceof Number) {
            return Double.compare(((Number) obj1).doubleValue(), ((Number) obj2).doubleValue());
        }
        if (obj1 instanceof String && obj2 instanceof String) {
            return ((String) obj1).compareTo((String) obj2);
        }
        if (obj1 instanceof LocalDate && obj2 instanceof LocalDate) {
            return ((LocalDate) obj1).compareTo((LocalDate) obj2);
        }
        if (obj1 instanceof LocalDateTime && obj2 instanceof LocalDateTime) {
            return ((LocalDateTime) obj1).compareTo((LocalDateTime) obj2);
        }
        if (obj1 instanceof Integer && obj2 instanceof Integer) {
            return ((Integer) obj1).compareTo((Integer) obj2);
        }
        if (obj1 instanceof Long && obj2 instanceof Long) {
            return ((Long) obj1).compareTo((Long) obj2);
        }
        throw new IllegalArgumentException("Cannot compare objects of different types: " +
            obj1.getClass() + " and " + obj2.getClass());
    }
}