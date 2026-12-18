package diesel;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import diesel.bulk.BulkLoadOptions;
import diesel.bulk.CopyOptions;
import diesel.constraint.AlterTableAddCheckConstraintQuery;
import diesel.constraint.AlterTableAddForeignKeyQuery;
import diesel.constraint.CheckConstraint;
import diesel.fts.FtsPredicate;
import diesel.fts.Highlighter;
import diesel.fts.Language;
import diesel.fts.TsQuery;
import diesel.fts.TsQueryParser;
import diesel.array.ArraySql;
import diesel.jsonb.JsonbPredicate;
import diesel.jsonb.JsonbProjection;
import diesel.jsonb.JsonbSetExpression;
import diesel.jsonb.JsonbSql;
import diesel.types.JsonbType;
import diesel.types.UuidType;
import diesel.types.ArrayType;
import diesel.types.EnumType;
import diesel.types.IntervalType;
import diesel.types.BitType;
import diesel.types.BitVaryingType;
import diesel.types.CidrType;
import diesel.types.InetType;
import diesel.types.TypeOperatorSql;
import diesel.expression.sql.SqlMarker;
import diesel.expression.sql.SqlMarkerContext;
import diesel.constraint.ConstraintNames;
import diesel.constraint.DropConstraintQuery;
import diesel.constraint.ForeignKeyConstraint;
import diesel.constraint.ValidateConstraintQuery;
import diesel.materializedview.CreateMaterializedViewQuery;
import diesel.materializedview.RefreshMaterializedViewQuery;
import diesel.trigger.CreateTriggerQuery;
import diesel.trigger.DropTriggerQuery;
import diesel.security.column.ColumnGrantQuery;
import diesel.security.column.ColumnRevokeQuery;
import diesel.security.column.CreateMaskingPolicyQuery;
import diesel.security.column.MaskingPolicy;
import diesel.security.rls.AlterTableRlsQuery;
import diesel.security.rls.CreatePolicyQuery;
import diesel.security.rls.DropPolicyQuery;
import diesel.security.rls.RowLevelSecurityPolicy;
import diesel.security.tde.EncryptionPolicy;
import diesel.function.CreateFunctionQuery;
import diesel.function.DefaultArgument;
import diesel.function.DropFunctionQuery;
import diesel.function.FunctionCall;
import diesel.function.FunctionInliningRewriter;
import diesel.function.FunctionNotFoundException;
import diesel.function.FunctionRegistry;
import diesel.function.FunctionTypes;
import diesel.function.FunctionVolatility;
import diesel.function.NamedArgument;
import diesel.function.RuntimeFunctionSelectQuery;
import diesel.function.SqlFunction;
import diesel.function.TableReturningFunction;
import diesel.view.CreateViewQuery;
import diesel.view.DropViewQuery;
import diesel.trigger.Trigger;
import diesel.materializedview.RefreshInterval;
import diesel.materializedview.RefreshPolicy;
import diesel.expression.Expression;
import diesel.expression.ExpressionParser;
import diesel.cte.CommonTableExpression;
import diesel.cte.CteRegistry;
import diesel.cte.MaterializationHint;
import diesel.optimizer.CteMaterializationPlanner;
import diesel.sequence.SequenceFunctionSelectQuery;
import diesel.window.WindowFrameSpec;
import diesel.setop.SetOperationParser;
import diesel.setop.SetOperationQuery;
import diesel.CreateTableQuery;
import diesel.partition.PartitionManager;
import diesel.PartitionInfo;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import javax.annotation.Nullable;
import javax.annotation.Nonnull;
import diesel.security.Privilege;
import diesel.tx.HeuristicDecision;
    import diesel.replication.Publication;
    import diesel.replication.Subscription;
    import diesel.storage.RowStorage;

/**
 * Parser that turns a SQL string into a {@link Query} execution object.
 *
 * <p>The parser normalizes the input (uppercasing keywords while preserving
 * quoted identifiers), strips surrounding parentheses, and dispatches on the
 * leading statement keyword: SELECT, INSERT, UPDATE, DELETE, CREATE TABLE,
 * CREATE INDEX variants, BEGIN/COMMIT/ROLLBACK TRANSACTION, SET AUTOCOMMIT and
 * SET TRANSACTION ISOLATION LEVEL. Complex SELECTs are further decomposed by
 * the lexer-based {@link #parse} path, and queries containing subqueries are
 * delegated to {@link SubqueryParser}.
 *
 * <p>Example:
 * <pre>{@code
 * Query<?> query = new QueryParser().parse("SELECT ID FROM USERS WHERE NAME = 'Alice'", database);
 * Object result = query.execute(database.getTable("USERS"));
 * }</pre>
 *
 * @see Query
 * @see SubqueryParser
 * @see Database
 */
class QueryParser {
    private static final Logger LOGGER = LoggerFactory.getLogger(QueryParser.class);
    private Database currentDatabase;
    static final DateTimeFormatter DATETIME_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    static final DateTimeFormatter DATETIME_MS_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");
    private static final String UUID_PATTERN = "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}";
    private static final String QUOTED_IDENTIFIER_PATTERN = "\"[^\"]*\"";
    private static final Pattern CTE_START_PATTERN = Pattern.compile(
            "^WITH\\s+(?:RECURSIVE\\s+)?(?:\"[^\"]*\"|[A-Za-z_]\\w*)\\s+AS\\s*(?:(?:NOT\\s+)?MATERIALIZED\\s*)?\\(",
            Pattern.CASE_INSENSITIVE);
    private static final String SIMPLE_IDENTIFIER_PATTERN = "[a-zA-Z_]\\w*";
    private static final String IDENTIFIER_PATTERN = "(?:" + QUOTED_IDENTIFIER_PATTERN + "|" + SIMPLE_IDENTIFIER_PATTERN + ")";
    private static final String QUALIFIED_IDENTIFIER_PATTERN = IDENTIFIER_PATTERN + "(?:\\." + IDENTIFIER_PATTERN + ")*+";
    private static final Pattern CREATE_TRIGGER_PATTERN = Pattern.compile(
            "^CREATE\\s+TRIGGER\\s+(" + IDENTIFIER_PATTERN + ")\\s+(BEFORE|AFTER)\\s+"
                    + "((?:INSERT|UPDATE|DELETE)(?:\\s+OR\\s+(?:INSERT|UPDATE|DELETE))*)\\s+ON\\s+"
                    + "(" + IDENTIFIER_PATTERN + ")\\s+FOR\\s+EACH\\s+(ROW|STATEMENT)"
                    + "(?:\\s+PRIORITY\\s+(\\d+))?\\s+EXECUTE\\s+(.+?)\\s*;?\\s*$",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    private static final Pattern TRIGGER_EVENT_SEPARATOR = Pattern.compile("(?i)\\s+OR\\s+");
    private static final Pattern TRIGGER_ROW_REFERENCE = Pattern.compile("(?i)\\b(?:OLD|NEW)\\.");
    private static final Pattern DROP_TRIGGER_PATTERN = Pattern.compile(
            "^DROP\\s+TRIGGER\\s+(?:IF\\s+EXISTS\\s+)?(" + IDENTIFIER_PATTERN + ")"
                    + "(?:\\s+ON\\s+(" + IDENTIFIER_PATTERN + "))?\\s*;?\\s*$",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    private static final Pattern BULK_INSERT_PATTERN = Pattern.compile(
            "^" + SqlKeywords.BULK + "\\s+" + SqlKeywords.INSERT + "\\s+(?:INTO\\s+)?("
                    + IDENTIFIER_PATTERN + ")\\s+FROM\\s+'((?:''|[^'])*)'"
                    + "\\s*(?:WITH\\s*\\((.*)\\))?\\s*;?\\s*$",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    private static final Pattern BULK_STATUS_PATTERN = Pattern.compile(
            "^" + SqlKeywords.BULK + "\\s+" + SqlKeywords.STATUS + "\\s*;?\\s*$",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern COPY_PATTERN = Pattern.compile(
            "^" + SqlKeywords.COPY + "\\s+(" + IDENTIFIER_PATTERN + ")\\s+(FROM|TO)\\s+"
                    + "(STDIN|STDOUT|'(?:''|[^'])*')\\s*(?:WITH\\s*\\((.*)\\))?\\s*;?\\s*$",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

    // Precompiled patterns (hoisted from per-call sites to cut parse overhead).
    private static final Pattern SET_AUTOCOMMIT_PATTERN = Pattern.compile("^SET\\s+(?:SESSION\\s+)?AUTOCOMMIT\\s*(?:=\\s*|\\s+)(ON|OFF|TRUE|FALSE|1|0)\\s*;?$");
    private static final Pattern QUOTED_IDENTIFIER_REGEX = Pattern.compile(QUOTED_IDENTIFIER_PATTERN);
    private static final Pattern MAIN_QUOTED_STRING_PATTERN = Pattern.compile("(?i)'[^'\\\\]*+(?:\\\\.[^'\\\\]*+)*+'", Pattern.DOTALL);
    private static final Pattern OPEN_PAREN_REGEX = Pattern.compile("\\(");
    private static final Pattern CLOSE_PAREN_REGEX = Pattern.compile("\\)");
    private static final Pattern FROM_KEYWORD_PATTERN = Pattern.compile("(?i)\\bFROM\\b");
    private static final Pattern WORD_TOKEN_PATTERN = Pattern.compile("[^()\\s]+");
    private static final Pattern SELECT_AGG_PATTERN = Pattern.compile(
            ErrorMessages.CASE_INSENSITIVE_START_PATTERN + "COUNT|MIN|MAX|AVG|SUM)\\s*+\\(\\s*+(\\*|(?:DISTINCT\\s++)?" + QUALIFIED_IDENTIFIER_PATTERN + "|\\([^()]*+\\))\\s*+\\)(?:\\s++(?:AS\\s++)?(" + IDENTIFIER_PATTERN + "))?$");
    private static final Pattern SELECT_WINDOW_PATTERN = Pattern.compile(
            "(?i)^\\s*(ROW_NUMBER|RANK|DENSE_RANK|NTILE|LAG|LEAD|FIRST_VALUE|LAST_VALUE|NTH_VALUE|SUM|AVG|COUNT|MIN|MAX)\\s*\\(([^()]*)\\)\\s+OVER\\s*\\((.*)\\)\\s*(?:AS\\s+(" + IDENTIFIER_PATTERN + "))?\\s*;?\\s*$",
            Pattern.DOTALL);
    private static final Pattern WINDOW_PARTITION_PATTERN = Pattern.compile("(?i)^\\s*PARTITION\\s+BY\\s+(.+)$", Pattern.DOTALL);
    private static final Pattern SELECT_COLUMN_PATTERN = Pattern.compile(ErrorMessages.CASE_INSENSITIVE_START_PATTERN + "" + QUALIFIED_IDENTIFIER_PATTERN + ")(?:\\s+(?:AS\\s+)?(" + IDENTIFIER_PATTERN + "))?$");
    private static final Pattern SELECT_SNIPPET_PATTERN = Pattern.compile(
            "(?i)^\\s*SNIPPET\\s*\\(\\s*(" + QUALIFIED_IDENTIFIER_PATTERN + ")\\s*,\\s*'((?:''|[^'])*)'"
                    + "(?:\\s*,\\s*(?:MAX_LENGTH\\s*=\\s*)?(\\d+))?\\s*\\)\\s*(?:AS\\s+(" + IDENTIFIER_PATTERN + "))?\\s*$");
    private static final Pattern SELECT_RELEVANCE_PATTERN = Pattern.compile(
            "(?i)^\\s*RELEVANCE\\s*(?:AS\\s+(" + IDENTIFIER_PATTERN + "))?\\s*$");
    private static final Pattern SELECT_SUBQUERY_PATTERN = Pattern.compile("(?i)^\\(\\s*SELECT\\s+[^()]*+\\)\\s*(?:AS\\s+(" + IDENTIFIER_PATTERN + "))?\\s*$");
    private static final Pattern JOIN_CLAUSE_PATTERN = Pattern.compile("(?i)\\s*(CROSS\\s+APPLY|OUTER\\s+APPLY|CROSS\\s+JOIN\\s+LATERAL|INNER\\s+JOIN\\s+LATERAL|JOIN\\s+LATERAL|JOIN|INNER JOIN|LEFT JOIN|RIGHT JOIN|FULL JOIN|CROSS JOIN|(?:LEFT|RIGHT)\\s+(?:INNER|OUTER)\\s+JOIN|FULL\\s+OUTER\\s+JOIN)\\s+");
    private static final Pattern TABLE_CLAUSE_TRUNCATOR_PATTERN = Pattern.compile("(?i)\\b(?:WHERE|GROUP\\s+BY|ORDER\\s+BY|LIMIT|OFFSET|HAVING)\\b");
    private static final Pattern JOIN_PART_CLAUSE_PATTERN = Pattern.compile("(?i)\\s+(WHERE|LIMIT|OFFSET|ORDER BY|GROUP BY|$)\\b");
    private static final Pattern ORDER_BY_LIMIT_PATTERN = Pattern.compile("(?i)\\s*(?:LIMIT\\s+\\d+(?:\\s+OFFSET\\s+\\d+)?|OFFSET\\s+\\d+)\\s*$", Pattern.DOTALL);
    private static final Pattern LIMIT_VALUE_PATTERN = Pattern.compile("^\\s*(\\d+)\\s*(?:(?:\\s+OFFSET\\s+\\d+)|(?:\\s*;\\s*)?\\s*$)");
    private static final Pattern OFFSET_TAIL_PATTERN = Pattern.compile("(?i)\\s+OFFSET\\s+(\\d+)");
    private static final Pattern OFFSET_VALUE_PATTERN = Pattern.compile("^\\s*(\\d+)\\s*(?:(?:\\s*;\\s*)?\\s*$)");
    private static final Pattern ON_CONFLICT_CLAUSE_PATTERN = Pattern.compile(
            "(?is)^ON\\s+CONFLICT(?:\\s*\\(\\s*([^)]+?)\\s*\\)|\\s+ON\\s+CONSTRAINT\\s+([\\w\"]+))?\\s+DO\\s+(.+)$");
    private static final Pattern DO_UPDATE_SET_PATTERN = Pattern.compile("(?is)^UPDATE\\s+SET\\s+(.+)$");
    // RBAC DDL (prompt4 #30): identifiers/password taken from the ORIGINAL text
    // Comma-separated list of privilege actions (SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, ALTER, ADMIN)
    private static final String PRIVILEGE_ACTIONS_PATTERN = 
            "(?:SELECT|INSERT|UPDATE|DELETE|CREATE|DROP|ALTER|ADMIN)(?:\\s*,\\s*(?:SELECT|INSERT|UPDATE|DELETE|CREATE|DROP|ALTER|ADMIN))*";
    private static final Pattern CREATE_USER_PATTERN = Pattern.compile(
            "(?i)^CREATE\\s+USER\\s+(" + IDENTIFIER_PATTERN + ")\\s+PASSWORD\\s+'([^']*)'\\s*;?\\s*$");
    private static final Pattern CREATE_ROLE_PATTERN = Pattern.compile(
            "(?i)^CREATE\\s+ROLE\\s+(" + IDENTIFIER_PATTERN + ")"
            + "(?:\\s+(?:WITH\\s+)?(BYPASSRLS))?\\s*;?\\s*$");
    private static final Pattern DROP_USER_PATTERN = Pattern.compile(
            "(?i)^DROP\\s+USER\\s+(" + IDENTIFIER_PATTERN + ")\\s*;?\\s*$");
    private static final Pattern DROP_ROLE_PATTERN = Pattern.compile(
            "(?i)^DROP\\s+ROLE\\s+(" + IDENTIFIER_PATTERN + ")\\s*;?\\s*$");
    private static final Pattern ALTER_ROLE_PATTERN = Pattern.compile(
            "(?i)^ALTER\\s+ROLE\\s+(" + IDENTIFIER_PATTERN + ")"
            + "\\s+(?:WITH\\s+)?(BYPASSRLS|NOBYPASSRLS)\\s*;?\\s*$");
    private static final Pattern SET_ROLE_PATTERN = Pattern.compile(
            "(?i)^SET\\s+(?:SESSION\\s+)?ROLE\\s+(" + IDENTIFIER_PATTERN + "|NONE)\\s*;?\\s*$");
    private static final Pattern SET_TENANT_PATTERN = Pattern.compile(
            "(?i)^SET\\s+(?:SESSION\\s+)?TENANT_ID\\s*(?:=|\\s)\\s*'([^']*)'\\s*;?\\s*$");
    private static final Pattern RESET_TENANT_PATTERN = Pattern.compile(
            "(?i)^RESET\\s+(?:SESSION\\s+)?TENANT_ID\\s*;?\\s*$");
    private static final Pattern SET_MAX_PARALLEL_WORKERS_PATTERN = Pattern.compile(
            "^" + SqlKeywords.SET + "\\s+(?:SESSION\\s+)?"
                    + SqlKeywords.MAX_PARALLEL_WORKERS + "\\s*(?:=|\\s)\\s*(\\d+)\\s*;?\\s*$");
    private static final Pattern RESET_MAX_PARALLEL_WORKERS_PATTERN = Pattern.compile(
            "^" + SqlKeywords.RESET + "\\s+(?:SESSION\\s+)?"
                    + SqlKeywords.MAX_PARALLEL_WORKERS + "\\s*;?\\s*$");
    private static final Pattern CURRENT_TENANT_CONSTANT_SELECT = Pattern.compile(
            "(?i)^SELECT\\s+CURRENT_TENANT\\s*(?:\\(\\s*\\))?"
            + "(?:\\s+AS\\s+(" + IDENTIFIER_PATTERN + "))?\\s*;?\\s*$");
    // Tenant DDL (prompt4 #36): CREATE TENANT <name> SNI '<host>' KEYSTORE '<path>' [PASSWORD '<pw>']
    private static final Pattern CREATE_TENANT_PATTERN = Pattern.compile(
            "(?i)^CREATE\\s+TENANT\\s+(" + IDENTIFIER_PATTERN + ")\\s+"
            + "SNI\\s+'([^']*)'\\s+KEYSTORE\\s+'([^']*)'"
            + "(?:\\s+PASSWORD\\s+'([^']*)')?\\s*;?\\s*$");
    private static final Pattern DROP_TENANT_PATTERN = Pattern.compile(
            "(?i)^DROP\\s+TENANT\\s+(" + IDENTIFIER_PATTERN + ")\\s*;?\\s*$");
    
    // Replication slot DDL (prompt4 #59): CREATE REPLICATION SLOT <name>
    private static final Pattern CREATE_REPLICATION_SLOT_PATTERN = Pattern.compile(
            "(?i)^CREATE\\s+REPLICATION\\s+SLOT\\s+(" + IDENTIFIER_PATTERN + ")\\s*;?\\s*$");
    private static final Pattern DROP_REPLICATION_SLOT_PATTERN = Pattern.compile(
            "(?i)^DROP\\s+REPLICATION\\s+SLOT\\s+(" + IDENTIFIER_PATTERN + ")\\s*;?\\s*$");
    
    // Logical replication DDL (prompt4 #61): CREATE/DROP PUBLICATION/SUBSCRIPTION
    private static final Pattern CREATE_PUBLICATION_PATTERN = Pattern.compile(
            "(?i)^CREATE\\s+PUBLICATION\\s+(" + IDENTIFIER_PATTERN + ")\\s+(?:FOR\\s+TABLE\\s+((?:[a-zA-Z_][a-zA-Z0-9_]*\\s*,\\s*)*[a-zA-Z_][a-zA-Z0-9_]*))?\\s*(?:WITH\\s+\\(\\s*conflict_resolution\\s*=\\s*(error|skip|replace)\\s*\\))?\\s*;?\\s*$");
    private static final Pattern CREATE_SUBSCRIPTION_PATTERN = Pattern.compile(
            "(?i)^CREATE\\s+SUBSCRIPTION\\s+(" + IDENTIFIER_PATTERN + ")\\s+TO\\s+PUBLICATION\\s+(" + IDENTIFIER_PATTERN + ")\\s+CONNECTION\\s+\\'([^\\']+)\\'\\s*(?:WITH\\s+\\(\\s*conflict_resolution\\s*=\\s*(error|skip|replace)\\s*\\))?\\s*;?\\s*$");
    private static final Pattern DROP_PUBLICATION_PATTERN = Pattern.compile(
            "(?i)^DROP\\s+PUBLICATION\\s+(" + IDENTIFIER_PATTERN + ")\\s*;?\\s*$");
    private static final Pattern DROP_SUBSCRIPTION_PATTERN = Pattern.compile(
            "(?i)^DROP\\s+SUBSCRIPTION\\s+(" + IDENTIFIER_PATTERN + ")\\s*;?\\s*$");
    
    // Partition syntax patterns
    private static final Pattern PARTITION_BY_PATTERN = Pattern.compile(
            "(?i)PARTITION\\s+BY\\s+(RANGE|LIST|HASH)\\s*\\(\\s*(" + IDENTIFIER_PATTERN + ")\\s*\\)");
    private static final Pattern PARTITION_OF_PATTERN = Pattern.compile(
            "(?i)\\bPARTITION\\s+OF\\s+(" + IDENTIFIER_PATTERN + ")\\s+FOR\\s+VALUES\\s+(RANGE|LIST|HASH)\\s*\\(([^)]+)\\)\\s*$");
    private static final Pattern PARTITION_DEFAULT_PATTERN = Pattern.compile(
            "(?i)\\bPARTITION\\s+OF\\s+(" + IDENTIFIER_PATTERN + ")\\s+DEFAULT\\s*$");
    private static final Pattern CREATE_PARTITIONED_TABLE_PATTERN = Pattern.compile(
            "CREATE\\s+TABLE\\s+(" + IDENTIFIER_PATTERN + ")\\s*\\((?:[^()]|\\([^()]*\\))*\\)\\s*PARTITION\\s+BY\\s+(RANGE|LIST|HASH)\\s*\\(\\s*(" + IDENTIFIER_PATTERN + ")\\s*\\)", Pattern.CASE_INSENSITIVE);
    private static final Pattern PARTITION_DEFINITION_PATTERN = Pattern.compile(
            "(?i)PARTITION\\s+(" + IDENTIFIER_PATTERN + ")\\s+VALUES\\s+(LESS\\s+THAN\\s*\\(([^)]*)\\)|IN\\s*\\(([^)]*)\\))");
    private static final Pattern PARTITION_MAXVALUE_PATTERN = Pattern.compile(
            "(?i)VALUES\\s+LESS\\s+THAN\\s*\\(MAXVALUE\\)");
    private static final Pattern HASH_PARTITION_PATTERN = Pattern.compile(
            "(?i)PARTITION\\s+BY\\s+HASH\\s*\\(\\s*(" + IDENTIFIER_PATTERN + ")\\s*\\)\\s+PARTITIONS\\s+(\\d+)");
    private static final Pattern CREATE_SHARDED_TABLE_PATTERN = Pattern.compile(
            "(?i)^CREATE\\s+SHARDED\\s+TABLE\\s+(" + IDENTIFIER_PATTERN + ")\\s*\\(");
    private static final Pattern DROP_SHARDED_TABLE_PATTERN = Pattern.compile(
            "(?i)^DROP\\s+SHARDED\\s+TABLE\\s+(?:IF\\s+EXISTS\\s+)?(" + IDENTIFIER_PATTERN + ")\\s*;?\\s*$");
    // Prompt4 #150: DROP INDEX <name> [ON <table>] — the schema-level form
    // omits ON and resolves the index across the registered tables.
    private static final Pattern DROP_INDEX_PATTERN = Pattern.compile(
            "(?i)^DROP\\s+INDEX\\s+(?:IF\\s+EXISTS\\s+)?(" + IDENTIFIER_PATTERN + ")"
                    + "(?:\\s+ON\\s+(" + IDENTIFIER_PATTERN + "))?\\s*;?\\s*$");
    private static final Pattern DROP_SEQUENCE_PATTERN = Pattern.compile(
            "(?i)^DROP\\s+SEQUENCE\\s+(?:IF\\s+EXISTS\\s+)?(" + IDENTIFIER_PATTERN + ")"
                    + "(?:\\s+(CASCADE))?\\s*;?\\s*$");
    private static final Pattern TRUNCATE_TABLE_PATTERN = Pattern.compile(
            "(?i)^TRUNCATE\\s+TABLE\\s+((?:" + IDENTIFIER_PATTERN + "\\s*,\\s*)*"
                    + IDENTIFIER_PATTERN + ")\\s*;?\\s*$");
    private static final Pattern CREATE_SEQUENCE_PATTERN = Pattern.compile(
            "(?i)^CREATE\\s+SEQUENCE\\s+(" + IDENTIFIER_PATTERN + ")\\s*([^;]*)\\s*;?\\s*$");
    private static final Pattern SEQ_START_PATTERN = Pattern.compile("(?i)\\bSTART\\s+(?:WITH\\s+)?(-?\\d+)");
    private static final Pattern SEQ_INCREMENT_PATTERN = Pattern.compile("(?i)\\bINCREMENT\\s+(?:BY\\s+)?(-?\\d+)");
    private static final Pattern SEQ_MIN_PATTERN = Pattern.compile("(?i)\\bMINVALUE\\s+(-?\\d+)");
    private static final Pattern SEQ_MAX_PATTERN = Pattern.compile("(?i)\\bMAXVALUE\\s+(-?\\d+)");
    private static final Pattern SEQ_CACHE_PATTERN = Pattern.compile("(?i)\\bCACHE\\s+(\\d+)");
    private static final Pattern SEQ_NO_CYCLE_PATTERN = Pattern.compile("(?i)\\bNO\\s+CYCLE\\b");
    private static final Pattern SEQ_CYCLE_PATTERN = Pattern.compile("(?i)\\bCYCLE\\b");
    private static final String SEQUENCE_ARG = "(?:'(?:''|[^'])*'|\"[^\"]*\"|[A-Za-z_]\\w*)";
    private static final Pattern SEQUENCE_FUNCTION_SELECT_PATTERN = Pattern.compile(
            "(?is)^SELECT\\s+(NEXTVAL|CURRVAL)\\s*\\(\\s*(" + SEQUENCE_ARG
                    + ")\\s*\\)\\s*(?:AS\\s+([\"]?[\\w]+[\"]?))?\\s*;?\\s*$");
    private static final Pattern SEQUENCE_VALUE_CALL = Pattern.compile(
            "(?is)^\\s*(NEXTVAL|CURRVAL)\\s*\\(\\s*(" + SEQUENCE_ARG + ")\\s*\\)\\s*$");
    private static final Pattern HEURISTIC_RESOLUTION_PATTERN = Pattern.compile(
            "(?i)^\\s*HEURISTIC\\s+(COMMIT|ABORT)\\s+'((?:''|[^'])*)'\\s*;?\\s*$");
    
    // Prompt4 #122: accept the acceptance-criteria form SELECT (col1, col2) FROM t
    // as a synonym for the ordinary comma-separated projection list.
    private static final Pattern PARENTHESIZED_SELECT_LIST = Pattern.compile(
            "(?is)^(\\s*SELECT\\s+)\\(\\s*([A-Za-z_][\\w\\s,.]*?)\\)\\s+(FROM\\b.*)$");
    private static final Pattern GRANT_COLUMN_PRIVILEGE_PATTERN = Pattern.compile(
            "(?i)^GRANT\\s+(SELECT|UPDATE)\\s*\\((?<columns>[^()]+)\\)\\s+ON\\s+(?<table>"
            + IDENTIFIER_PATTERN + ")\\s+TO\\s+(?<role>" + IDENTIFIER_PATTERN + ")\\s*;?\\s*$");
    private static final Pattern REVOKE_COLUMN_PRIVILEGE_PATTERN = Pattern.compile(
            "(?i)^REVOKE\\s+(SELECT|UPDATE)\\s*\\((?<columns>[^()]+)\\)\\s+ON\\s+(?<table>"
            + IDENTIFIER_PATTERN + ")\\s+FROM\\s+(?<role>" + IDENTIFIER_PATTERN + ")\\s*;?\\s*$");
    private static final Pattern CREATE_MASKING_POLICY_PATTERN = Pattern.compile(
            "(?is)^CREATE\\s+MASKING\\s+POLICY\\s+(?<name>\"[^\"]*\"|[A-Za-z_]\\w*)"
            + "\\s+ON\\s+(?<table>\"[^\"]*\"|[A-Za-z_]\\w*)"
            + "\\s+COLUMN\\s+(?<column>\"[^\"]*\"|[A-Za-z_]\\w*)"
            + "\\s+USING\\s*\\((?<expression>.*)\\)\\s*;?\\s*$");

    private static final Pattern GRANT_PRIVILEGE_PATTERN = Pattern.compile(
            "(?i)^GRANT\\s+(" + PRIVILEGE_ACTIONS_PATTERN + ")\\s+(?:ON\\s+(" + IDENTIFIER_PATTERN + ")\\s+)?TO\\s+(" + IDENTIFIER_PATTERN + ")\\s*;?\\s*$");
    private static final Pattern REVOKE_PRIVILEGE_PATTERN = Pattern.compile(
            "(?i)^REVOKE\\s+(" + PRIVILEGE_ACTIONS_PATTERN + ")\\s+(?:ON\\s+(" + IDENTIFIER_PATTERN + ")\\s+)?FROM\\s+(" + IDENTIFIER_PATTERN + ")\\s*;?\\s*$");
    private static final Pattern GRANT_ROLE_PATTERN = Pattern.compile(
            "(?i)^GRANT\\s+(" + IDENTIFIER_PATTERN + ")\\s+TO\\s+(" + IDENTIFIER_PATTERN + ")\\s*;?\\s*$");
    private static final Pattern ALTER_USER_PATTERN = Pattern.compile(
            "(?i)^ALTER\\s+USER\\s+(" + IDENTIFIER_PATTERN + ")\\s+PASSWORD\\s+'([^']*)'\\s*;?\\s*$");
    private static final Map<String, Pattern> CLAUSE_SCAN_PATTERN_CACHE = new ConcurrentHashMap<>();
    private static final Pattern CLAUSE_QUOTED_STRING_PATTERN = Pattern.compile("'([^'\\\\]*+(?:\\\\.[^'\\\\]*+)*+)'");
    private static final Pattern ON_KEYWORD_PATTERN = Pattern.compile("(?i)\\bON\\b");
    private static final Pattern ORDER_BY_ITEM_PATTERN = Pattern.compile("(?i)^\\s*(" + QUALIFIED_IDENTIFIER_PATTERN + ")\\s*(ASC|DESC)?\\s*$");
    private static final Pattern GROUP_BY_COLUMN_PATTERN = Pattern.compile(ErrorMessages.CASE_INSENSITIVE_START_PATTERN + "" + QUALIFIED_IDENTIFIER_PATTERN + "|\\(\\s*+SELECT\\s++[^()]*+\\))$", Pattern.DOTALL);
    private static final Pattern CLAUSE_BOUNDARY_PATTERN = Pattern.compile("(?i)\\b(WHERE|LIMIT|OFFSET|ORDER BY|GROUP BY)\\b");
    private static final Pattern FTS_MATCH_PATTERN = Pattern.compile(
            "(?i)\\bMATCH\\s*\\(\\s*([\\w.\"]+)\\s*\\)\\s*AGAINST\\s*\\(\\s*'((?:''|[^'])*)'\\s*\\)");
    private static final Pattern FTS_OPERATOR_PATTERN = Pattern.compile(
            "(?i)(?<![\\w.\"])([\\w.\"]+)\\s*@@\\s*'((?:''|[^'])*)'");
    private static final Pattern UUID_CONSTANT_SELECT = Pattern.compile(
            "(?i)^SELECT\\s+(GEN_RANDOM_UUID_V7|GEN_RANDOM_UUID|UUIDV7)\\s*\\(\\s*\\)\\s*(?:AS\\s+([\"]?[\\w]+[\"]?))?\\s*$");
    private static final Pattern UUID_FUNCTION_CALL = Pattern.compile(
            "(?i)^(GEN_RANDOM_UUID_V7|GEN_RANDOM_UUID|UUIDV7)\\s*\\(\\s*\\)$");
    private static final Pattern POSTFIX_CAST = Pattern.compile(
            "(?s)^\\s*('(?:''|\\\\.|[^'\\\\])*+'|[^:\\s]+)\\s*::\\s*([\\w\\[\\]]+)\\s*$");
    private static final Pattern WHERE_CAST_PATTERN = Pattern.compile(
            "('(?:''|[^'])*+')\\s*::\\s*([\\w\\[\\]]+)");
    private static final Pattern ARRAY_CONSTANT_SELECT = Pattern.compile(
            "(?is)^SELECT\\s*('(?:''|\\\\.|[^'\\\\])*+')\\s*::\\s*([\\w\\[\\]]+)\\s*(?:AS\\s+([\"]?[\\w]+[\"]?))?\\s*$");
    private static final Pattern CREATE_TYPE_PATTERN = Pattern.compile(
            "(?is)^CREATE\\s+TYPE\\s+(" + IDENTIFIER_PATTERN + ")\\s+AS\\s+ENUM\\s*\\((.*)\\)\\s*;?\\s*$");
    private static final Pattern CREATE_TABLESPACE_PATTERN = Pattern.compile(
            "(?is)^CREATE\\s+TABLESPACE\\s+(" + IDENTIFIER_PATTERN + ")"
                    + "(?:\\s+LOCATION\\s*=\\s*('(?:''|[^'])*+'|[^\\s]+))?"
                    + "(?:\\s+ENCRYPTION\\s*=\\s*('(?:''|[^'])*+'|[\\w-]+))?\\s*;?\\s*$");
    private static final Pattern TABLESPACE_CLAUSE_PATTERN = Pattern.compile(
            "(?i)\\bTABLESPACE\\s+(" + IDENTIFIER_PATTERN + ")");
    private static final Pattern CREATE_FUNCTION_PATTERN = Pattern.compile(
            "(?is)^CREATE\\s+FUNCTION\\s+(" + IDENTIFIER_PATTERN + ")\\s*\\(([^)]*)\\)\\s+RETURNS\\s+"
                    + "(TABLE\\s*\\([^)]*\\)|[\\w\\[\\]]+)"
                    + "(?:\\s+(?:LANGUAGE\\s+[\\w]+|IMMUTABLE|STABLE|VOLATILE))*"
                    + "\\s+AS\\s+\\$\\$(.*?)\\$\\$\\s*;?\\s*$");
    private static final Pattern FUNCTION_VOLATILITY = Pattern.compile(
            "(?i)\\b(IMMUTABLE|STABLE|VOLATILE)\\b");
    private static final Pattern EXPRESSION_INDEX_CALL = Pattern.compile(
            "(?is)^([A-Za-z_]\\w*)\\s*\\(\\s*([A-Za-z_]\\w*)\\s*\\)$");
    private static final Pattern DROP_FUNCTION_PATTERN = Pattern.compile(
            "(?is)^DROP\\s+FUNCTION\\s+(?:IF\\s+EXISTS\\s+)?(" + IDENTIFIER_PATTERN + ")\\s*\\(([^)]*)\\)\\s*;?\\s*$");
    private static final Pattern FUNCTION_ARGUMENT_PATTERN = Pattern.compile(
            "(?i)^\\s*(?:(\"[^\"]*\"|[A-Za-z_]\\w*)\\s+)?([\\w\\[\\]]+)\\s*$");
    private static final Pattern INTERVAL_EXPRESSION_SELECT = Pattern.compile(
            "(?is)^SELECT\\s+"
                    + "(?:INTERVAL\\s+'(?<interval>(?:''|[^'])*)'"
                    + "(?:\\s*\\*\\s*(?<factor>\\d+))?"
                    + "|(?<leftFactor>\\d+)\\s*\\*\\s*INTERVAL\\s+'(?<leftInterval>(?:''|[^'])*)'"
                    + "|TIMESTAMP\\s+'(?<timestamp>(?:''|[^'])*)'\\s*(?<timeOp>[+-])\\s*INTERVAL\\s+'(?<timeInterval>(?:''|[^'])*)'"
                    + "|INTERVAL\\s+'(?<intervalFirst>(?:''|[^'])*)'\\s*\\+\\s*TIMESTAMP\\s+'(?<timestampLast>(?:''|[^'])*)'"
                    + ")\\s*(?:AS\\s+(?<alias>[\"]?[\\w]+[\"]?))?\\s*;?\\s*$");
    private static final Pattern INET_OPERATION_SELECT = TypeOperatorSql.INET_SCALAR;
    private static final Pattern BIT_OPERATION_SELECT = TypeOperatorSql.BIT_SCALAR;
    private static final Pattern BIT_NOT_SELECT = TypeOperatorSql.BIT_NOT_SCALAR;
    private static final Pattern BIT_WIDTH = Pattern.compile("(?i)\\b(BIT_VARYING|BIT(?:\\s+VARYING)?|VARBIT)\\s*\\(\\s*(\\d+)\\s*\\)");
    private static final Pattern FUNCTION_CONSTANT_SELECT = Pattern.compile(
            "(?is)^SELECT\\s+([A-Za-z_]\\w*)\\s*\\(([^()]*)\\)\\s*(?:AS\\s+([\"]?[\\w]+[\"]?))?\\s*;?\\s*$");
    private static final Pattern SELECT_FUNCTION_CALL_PATTERN = Pattern.compile(
            "(?is)^\\s*([A-Za-z_]\\w*)\\s*\\(([^()]*)\\)\\s*(?:AS\\s+([\"]?[\\w]+[\"]?))?\\s*$");
    private static final Pattern WHERE_FUNCTION_PREDICATE = Pattern.compile(
            "(?is)(?:\\b(AND|OR)\\s+)?([A-Za-z_]\\w*)\\s*\\(([^()]*)\\)\\s*(=|<>|!=|>=|<=|<|>)\\s*"
                    + "('(?:''|[^'])*+'|[-+]?\\d+(?:\\.\\d+)?|TRUE|FALSE|NULL)");
    private static final Pattern FUNCTION_ARGUMENT_IDENTIFIER = Pattern.compile(
            "(?i)^\\s*(?:\"[^\"]*\"|[A-Za-z_]\\w*)(?:\\.(?:\"[^\"]*\"|[A-Za-z_]\\w*))*\\s*$");
    private static final Pattern FUNCTION_DEFAULT_CLAUSE = Pattern.compile("(?i)\\bDEFAULT\\b");
    private static final Pattern TABLE_RETURN_CLAUSE = Pattern.compile("(?is)^TABLE\\s*\\((.*)\\)\\s*$");
    private static final Pattern FROM_FUNCTION_PATTERN = Pattern.compile(
            "(?is)^\\s*(\"[^\"]*\"|[A-Za-z_]\\w*)\\s*\\(([^()]*)\\)\\s*"
                    + "(?:(?:AS\\s+)?(\"[^\"]*\"|[A-Za-z_]\\w*))?\\s*$");

    private static final List<Map.Entry<String, Pattern>> TOKEN_PATTERNS = List.of(
            Map.entry(SubqueryConstants.TOKEN_QUOTED_STRING, Pattern.compile("'(?:''|\\\\.|[^'\\\\])*+'")),
            Map.entry(MessageConstants.TOKEN_LIKE_CONDITION,
                    Pattern.compile("(?i)" + QUALIFIED_IDENTIFIER_PATTERN + "\\s*(?:NOT\\s+)?LIKE\\s*'(?:''|\\\\.|[^'\\\\])*+'")),
            Map.entry("SubQuery",
                    Pattern.compile(ErrorMessages.CASE_INSENSITIVE_GROUP_PATTERN + "" + QUALIFIED_IDENTIFIER_PATTERN + ")\\s*(NOT\\s*)?IN\\s*\\(\\s*SELECT\\s+[^)]+\\)")),
            Map.entry("In Condition",
                    Pattern.compile(ErrorMessages.CASE_INSENSITIVE_GROUP_PATTERN + "" + QUALIFIED_IDENTIFIER_PATTERN + ")\\s*(NOT\\s*)?IN\\s*\\([^)]+\\)")),
            Map.entry("Null Condition",
                    Pattern.compile(ErrorMessages.CASE_INSENSITIVE_GROUP_PATTERN + "" + QUALIFIED_IDENTIFIER_PATTERN + ")\\s*IS\\s*(NOT\\s+)?NULL\\b")),
            Map.entry("Comparison String Condition",
                    Pattern.compile(ErrorMessages.CASE_INSENSITIVE_GROUP_PATTERN + "" + QUALIFIED_IDENTIFIER_PATTERN + ")\\s*(=|>|<|>=|<=|!=|<>)\\s*('(?:''|\\\\.|[^'\\\\])*+')")),
            Map.entry("Comparison Number Condition",
                    Pattern.compile(ErrorMessages.CASE_INSENSITIVE_GROUP_PATTERN + "" + QUALIFIED_IDENTIFIER_PATTERN + ")\\s*(=|>|<|>=|<=|!=|<>)\\s*(\\d+(?:\\.\\d+)?)")),
            Map.entry("Comparison Column Condition",
                    Pattern.compile(ErrorMessages.CASE_INSENSITIVE_GROUP_PATTERN + "" + QUALIFIED_IDENTIFIER_PATTERN + ")\\s*+(=|>|<|>=|<=|!=|<>)\\s*+(" + QUALIFIED_IDENTIFIER_PATTERN + ")")),
            Map.entry(MessageConstants.TOKEN_LOGICAL_OPERATOR, Pattern.compile("(?i)\\b(AND|OR)\\b")),
            Map.entry("NOT Keyword", Pattern.compile("(?i)\\bNOT\\b")),
            Map.entry("Invalid Token",
                    Pattern.compile("(?i)(?!" + QUALIFIED_IDENTIFIER_PATTERN + "\\s*+(?:=|>|<|>=|<=|!=|<>)\\s*+)(?!" + QUALIFIED_IDENTIFIER_PATTERN + "\\s*+(?:NOT\\s++)?(?:LIKE|IN|IS)\\b)(?!'(?:''|\\\\.|[^'\\\\])*+')(?!" + QUOTED_IDENTIFIER_PATTERN + ")[^\\s()'\"]++"))
    );
    private static final Pattern LIKE_TOKEN_PATTERN = Pattern.compile(ErrorMessages.CASE_INSENSITIVE_GROUP_PATTERN + "" + QUALIFIED_IDENTIFIER_PATTERN + ")\\s*(NOT\\s*)?LIKE\\s*('(?:''|\\\\.|[^'\\\\])*+')");
    private static final Pattern NEXT_TOKEN_PATTERN = Pattern.compile(
            "(?s)(?:'(?:''|\\\\.|[^'\\\\])*+'|"
                    + "\\((?:[^()']++|'(?:''|\\\\.|[^'\\\\])*+')*+\\)|"
                    + "[^\\s()']++)");
    private static final Pattern CONDITION_LIKE_PATTERN = Pattern.compile(ErrorMessages.CASE_INSENSITIVE_START_PATTERN + "" + QUALIFIED_IDENTIFIER_PATTERN + ")\\s*(LIKE|NOT LIKE)\\s*('(?:''|[^'])*+')");
    private static final Pattern IN_CONDITION_PATTERN = Pattern.compile(ErrorMessages.CASE_INSENSITIVE_START_PATTERN + "" + QUALIFIED_IDENTIFIER_PATTERN + ")\\s+(NOT\\s+)?IN\\s*\\(([^)]*+)\\)$");
    private static final Pattern IS_NULL_CONDITION_PATTERN = Pattern.compile(ErrorMessages.CASE_INSENSITIVE_START_PATTERN + "" + QUALIFIED_IDENTIFIER_PATTERN + ")\\s+IS\\s+(NOT\\s+)?NULL\\b");
    private static final Pattern SUBQUERY_COMPARISON_PATTERN = Pattern.compile(
            ErrorMessages.CASE_INSENSITIVE_START_PATTERN + "" + QUALIFIED_IDENTIFIER_PATTERN + ")\\s*+(=|!=|<>|>=|<=|<|>|LIKE|NOT LIKE)\\s*+\\((SELECT\\s++[^)]*+)\\)$",
            Pattern.DOTALL);
    private static final Pattern RIGHT_PART_COLUMN_PATTERN = Pattern.compile("(?i)^" + QUALIFIED_IDENTIFIER_PATTERN + "$");
    private static final Pattern RIGHT_PART_CLAUSE_PATTERN = Pattern.compile(
            "\\b(WHERE|LIMIT|OFFSET|ORDER BY|GROUP BY|AND|OR)\\b",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern HAVING_AGGREGATE_PATTERN = Pattern.compile(ErrorMessages.CASE_INSENSITIVE_START_PATTERN + "COUNT|MIN|MAX|AVG|SUM)\\s*+\\(\\s*+(" + QUALIFIED_IDENTIFIER_PATTERN + "|\\*|\\([^()]*+\\))\\s*+\\)(?:\\s++AS\\s++(" + IDENTIFIER_PATTERN + "))?$");
    private static final Pattern SUBQUERY_LOOKAHEAD_PATTERN = Pattern.compile("\\s*\\(\\s*SELECT\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern SUBQUERY_STRUCTURE_PATTERN = Pattern.compile(
            "\\s*\\(\\s*SELECT\\s+[^()]*+\\s+FROM\\s+[^()]*+\\s*\\)",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

    private static final String[] COMPARISON_OPERATORS = {"!=", "<>", ">=", "<=", "=", "<", ">", "\\bLIKE\\b", "\\bNOT LIKE\\b"};
    private static final Pattern[] COMPARISON_OPERATOR_PATTERNS = compileComparisonOperatorPatterns(COMPARISON_OPERATORS);
    private static final String[] HAVING_OPERATORS = {"=", "!=", "<>", ">=", "<=", "<", ">"};
    private static final Pattern[] HAVING_OPERATOR_PATTERNS = compileHavingOperatorPatterns(HAVING_OPERATORS);

    private static Pattern[] compileComparisonOperatorPatterns(String[] operators) {
        Pattern[] result = new Pattern[operators.length];
        for (int j = 0; j < operators.length; j++) {
            String op = operators[j];
            String patternStr = op.startsWith("\\b") ? "\\b" + op.substring(2, op.length() - 2) + "\\b" : Pattern.quote(op);
            result[j] = Pattern.compile("(?i)" + patternStr + "(?=\\s|$|[^\\s])");
        }
        return result;
    }

    private static Pattern[] compileHavingOperatorPatterns(String[] operators) {
        Pattern[] result = new Pattern[operators.length];
        for (int j = 0; j < operators.length; j++) {
            result[j] = Pattern.compile("(?i)\\s+" + Pattern.quote(operators[j]) + "\\s+");
        }
        return result;
    }

    enum Operator {
        EQUALS, NOT_EQUALS, LESS_THAN, GREATER_THAN, LESS_THAN_OR_EQUALS, GREATER_THAN_OR_EQUALS,
        IN, LIKE, NOT_LIKE, IS_NULL, IS_NOT_NULL
    }

    enum JoinType {
        INNER, LEFT_INNER, RIGHT_INNER, LEFT_OUTER, RIGHT_OUTER, FULL_OUTER, CROSS, LATERAL,
        CROSS_APPLY, OUTER_APPLY
    }

    static boolean isCorrelatedSubqueryJoin(JoinType joinType) {
        return joinType == JoinType.LATERAL || joinType == JoinType.CROSS_APPLY
                || joinType == JoinType.OUTER_APPLY;
    }

    // Вспомогательный класс для токенов
    enum TokenType {
        CONDITION,
        LOGICAL_OPERATOR
    }

    static class SubQuery {
        Query<?> query;
        String alias;

        SubQuery(Query<?> query, String alias) {
            Objects.requireNonNull(query, "SubQuery query must not be null");
            this.query = query;
            this.alias = alias;
        }

        @Override
        public String toString() {
            return "(" + query.toString() + ")" + (alias != null ? MessageConstants.SQL_AS_SPACED + alias : "");
        }
    }

    static class Condition {
        String column;
        Object value;
        String rightColumn;
        List<Object> inValues;
        Set<Object> inValueSet;
        SubQuery subQuery;
        Operator operator;
        String conjunction;
        boolean not;
        List<Condition> subConditions;

        Condition(String column, Object value, Operator operator, String conjunction, boolean not) {
            Objects.requireNonNull(column, ErrorMessages.CONDITION_COLUMN_NULL_MSG);
            Objects.requireNonNull(operator, ErrorMessages.CONDITION_OPERATOR_NULL_MSG);
            this.column = column;
            this.value = value;
            this.rightColumn = null;
            this.inValues = null;
            this.inValueSet = null;
            this.subQuery = null;
            this.operator = operator;
            this.conjunction = conjunction;
            this.not = not;
            this.subConditions = null;
        }

        Condition(String column, List<Object> inValues, String conjunction, boolean not) {
            Objects.requireNonNull(column, ErrorMessages.CONDITION_COLUMN_NULL_MSG);
            this.column = column;
            this.value = null;
            this.rightColumn = null;
            this.inValues = inValues;
            this.inValueSet = inValues == null ? null : new HashSet<>(inValues);
            this.subQuery = null;
            this.operator = Operator.IN;
            this.conjunction = conjunction;
            this.not = not;
            this.subConditions = null;
        }

        Condition(List<Condition> subConditions, String conjunction, boolean not) {
            this.column = null;
            this.value = null;
            this.rightColumn = null;
            this.inValues = null;
            this.inValueSet = null;
            this.subQuery = null;
            this.operator = null;
            this.conjunction = conjunction;
            this.not = not;
            this.subConditions = subConditions;
        }

        Condition(String column, String rightColumn, Operator operator, String conjunction, boolean not) {
            Objects.requireNonNull(column, ErrorMessages.CONDITION_COLUMN_NULL_MSG);
            this.column = column;
            this.value = null;
            this.rightColumn = rightColumn;
            this.inValues = null;
            this.inValueSet = null;
            this.subQuery = null;
            this.operator = operator;
            this.conjunction = conjunction;
            this.not = not;
            this.subConditions = null;
        }

        Condition(String column, Operator operator, String conjunction, boolean not) {
            Objects.requireNonNull(column, ErrorMessages.CONDITION_COLUMN_NULL_MSG);
            Objects.requireNonNull(operator, ErrorMessages.CONDITION_OPERATOR_NULL_MSG);
            this.column = column;
            this.value = null;
            this.rightColumn = null;
            this.inValues = null;
            this.inValueSet = null;
            this.subQuery = null;
            this.operator = operator;
            this.conjunction = conjunction;
            this.not = not;
            this.subConditions = null;
        }

        Condition(String column, SubQuery subQuery, Operator operator, String conjunction, boolean not) {
            Objects.requireNonNull(column, ErrorMessages.CONDITION_COLUMN_NULL_MSG);
            Objects.requireNonNull(subQuery, ErrorMessages.CONDITION_SUBQUERY_NULL_MSG);
            this.column = column;
            this.value = null;
            this.rightColumn = null;
            this.inValues = null;
            this.inValueSet = null;
            this.subQuery = subQuery;
            this.operator = operator;
            this.conjunction = conjunction;
            this.not = not;
            this.subConditions = null;
        }

        Condition(String column, SubQuery subQuery, String conjunction, boolean not) {
            Objects.requireNonNull(column, ErrorMessages.CONDITION_COLUMN_NULL_MSG);
            Objects.requireNonNull(subQuery, ErrorMessages.CONDITION_SUBQUERY_NULL_MSG);
            this.column = column;
            this.value = null;
            this.rightColumn = null;
            this.inValues = null;
            this.inValueSet = null;
            this.subQuery = subQuery;
            this.operator = Operator.IN;
            this.conjunction = conjunction;
            this.not = not;
            this.subConditions = null;
        }

        boolean isGrouped() {
            return subConditions != null;
        }

        boolean isInOperator() {
            return operator == Operator.IN;
        }

        boolean isColumnComparison() {
            return rightColumn != null;
        }

        boolean isNullOperator() {
            return operator == Operator.IS_NULL || operator == Operator.IS_NOT_NULL;
        }

        boolean isSubQueryCondition() {
            return subQuery != null;
        }

        @Override
        public String toString() {
            if (isGrouped()) return formatGroupedConditionString();
            if (isInOperator()) return formatInConditionString();
            if (isColumnComparison()) return formatColumnComparisonString();
            if (isNullOperator()) return formatNullConditionString();
            if (isSubQueryCondition()) return formatSubQueryConditionString();
            return formatDefaultConditionString();
        }

        private String formatGroupedConditionString() {
            String subCondStr = subConditions.stream()
                    .map(Condition::toString)
                    .collect(Collectors.joining(" "));
            return notPrefix() + "(" + subCondStr + ")" + conjunctionSuffix();
        }

        private String formatInConditionString() {
            if (subQuery != null) {
                return notPrefix() + column + MessageConstants.SQL_IN_SPACED + subQuery.toString() + conjunctionSuffix();
            }
            String valuesStr = inValues.stream()
                    .map(v -> v == null ? SqlKeywords.NULL : v instanceof String ? "'" + v + "'" : v.toString())
                    .collect(Collectors.joining(", "));
            return notPrefix() + column + MessageConstants.SQL_IN_SPACED + "(" + valuesStr + ")" + conjunctionSuffix();
        }

        private String formatColumnComparisonString() {
            return notPrefix() + column + " " + resolveOperatorString() + " " + rightColumn + conjunctionSuffix();
        }

        private String formatNullConditionString() {
            String operatorStr = operator == Operator.IS_NULL ? SqlKeywords.IS_NULL : SqlKeywords.IS_NOT_NULL;
            return notPrefix() + column + " " + operatorStr + conjunctionSuffix();
        }

        private String formatSubQueryConditionString() {
            return notPrefix() + column + " " + resolveOperatorString() + " " + subQuery.toString() + conjunctionSuffix();
        }

        private String formatDefaultConditionString() {
            return notPrefix() + column + " " + resolveOperatorString() + " " +
                    (value instanceof String ? "'" + value + "'" : value) + conjunctionSuffix();
        }

        private String resolveOperatorString() {
            return switch (operator) {
                case LIKE -> SqlKeywords.LIKE;
                case NOT_LIKE -> SqlKeywords.NOT_LIKE;
                default -> operator.toString();
            };
        }

        private String notPrefix() {
            return not ? "NOT " : "";
        }

        private String conjunctionSuffix() {
            return conjunction != null ? " " + conjunction : "";
        }
    }

    static class JoinInfo {
        String tableName;
        String alias;
        String leftColumn;
        String rightColumn;
        String originalTable;
        JoinType joinType;
        List<Condition> onConditions;
        String lateralSubQuery;

        JoinInfo(String originalTable, String tableName, String alias, String leftColumn, String rightColumn, JoinType joinType) {
            this(originalTable, tableName, alias, leftColumn, rightColumn, joinType, new ArrayList<>(), null);
        }

        JoinInfo(String originalTable, String tableName, String alias, String leftColumn, String rightColumn, JoinType joinType, List<Condition> onConditions) {
            this(originalTable, tableName, alias, leftColumn, rightColumn, joinType, onConditions, null);
        }

        JoinInfo(String originalTable, String tableName, String alias, String leftColumn, String rightColumn, JoinType joinType, List<Condition> onConditions, String lateralSubQuery) {
            Objects.requireNonNull(tableName, "JoinInfo tableName must not be null");
            Objects.requireNonNull(joinType, "JoinInfo joinType must not be null");
            Objects.requireNonNull(onConditions, "JoinInfo onConditions must not be null");
            this.originalTable = originalTable;
            this.tableName = tableName;
            this.alias = alias;
            this.leftColumn = leftColumn;
            this.rightColumn = rightColumn;
            this.joinType = joinType;
            this.onConditions = onConditions;
            this.lateralSubQuery = lateralSubQuery;
        }

        @Override
        public String toString() {
            return "JoinInfo{originalTable=" + originalTable + ", table=" + tableName +
                    ", alias=" + alias + ", leftColumn=" + leftColumn + ", rightColumn=" + rightColumn +
                    ", joinType=" + joinType + ", onConditions=" + onConditions +
                    (lateralSubQuery == null ? "" : ", lateralSubQuery=" + lateralSubQuery) + "}";
        }
    }

    static class OrderByInfo {
        String column;
        boolean ascending;

        OrderByInfo(String column, boolean ascending) {
            Objects.requireNonNull(column, "OrderByInfo column must not be null");
            this.column = column;
            this.ascending = ascending;
        }

        @Override
        public String toString() {
            return column + (ascending ? " ASC" : " DESC");
        }
    }

    static class AggregateFunction {
        String functionName;
        String column;
        SubQuery subQuery;
        String alias;
        boolean distinct;

        AggregateFunction(String functionName, String column, String alias) {
            this(functionName, column, alias, false);
        }

        AggregateFunction(String functionName, String column, String alias, boolean distinct) {
            Objects.requireNonNull(functionName, "AggregateFunction name must not be null");
            this.functionName = functionName.toUpperCase();
            this.column = column;
            this.subQuery = null;
            this.alias = alias;
            this.distinct = distinct;
        }

        AggregateFunction(String functionName, SubQuery subQuery, String alias) {
            Objects.requireNonNull(functionName, "AggregateFunction name must not be null");
            this.functionName = functionName.toUpperCase();
            this.column = null;
            this.subQuery = subQuery;
            this.alias = alias;
            this.distinct = false;
        }

        @Override
        public String toString() {
            StringBuilder sb = new StringBuilder();
            sb.append(functionName).append("(");
            if (distinct) {
                sb.append("DISTINCT ");
            }
            sb.append(resolveColumnRef(column, subQuery));
            sb.append(")");
            if (alias != null) {
                sb.append(MessageConstants.SQL_AS_SPACED).append(alias);
            }
            return sb.toString();
        }

        private String resolveColumnRef(String column, SubQuery subQuery) {
            if (column != null) return column;
            return subQuery != null ? subQuery.toString() : "*";
        }
    }

    static class WindowFunctionCall {
        final String functionName;
        final int argument;
        final String valueColumn;
        final int offset;
        final Object defaultValue;
        final List<String> partitionColumns;
        final List<OrderByInfo> orderBy;
        final WindowFrameSpec frame;
        final String alias;
        final String canonicalKey;

        WindowFunctionCall(String functionName, int argument, String valueColumn, int offset,
                           Object defaultValue, List<String> partitionColumns, List<OrderByInfo> orderBy,
                           WindowFrameSpec frame, String alias, String canonicalKey) {
            this.functionName = Objects.requireNonNull(functionName, "WindowFunctionCall name must not be null");
            this.argument = argument;
            this.valueColumn = valueColumn;
            this.offset = offset;
            this.defaultValue = defaultValue;
            this.partitionColumns = List.copyOf(partitionColumns);
            this.orderBy = List.copyOf(orderBy);
            this.frame = Objects.requireNonNull(frame, "WindowFunctionCall frame must not be null");
            this.alias = alias;
            this.canonicalKey = Objects.requireNonNull(canonicalKey, "WindowFunctionCall key must not be null");
        }

        String outputKey() {
            return alias != null ? alias : canonicalKey;
        }

        @Override
        public String toString() {
            return alias != null ? canonicalKey + " AS " + alias : canonicalKey;
        }
    }

    static class HavingCondition {
        AggregateFunction aggregate;
        Operator operator;
        Object value;
        String conjunction;
        boolean not;
        List<HavingCondition> subConditions;

        HavingCondition(AggregateFunction aggregate, Operator operator, Object value, String conjunction, boolean not) {
            Objects.requireNonNull(aggregate, "HavingCondition aggregate must not be null");
            Objects.requireNonNull(operator, "HavingCondition operator must not be null");
            this.aggregate = aggregate;
            this.operator = operator;
            this.value = value;
            this.conjunction = conjunction;
            this.not = not;
            this.subConditions = null;
        }

        HavingCondition(List<HavingCondition> subConditions, String conjunction, boolean not) {
            this.aggregate = null;
            this.operator = null;
            this.value = null;
            this.conjunction = conjunction;
            this.not = not;
            this.subConditions = subConditions;
        }

        boolean isGrouped() {
            return subConditions != null;
        }

        @Override
        public String toString() {
            if (isGrouped()) {
                String subCondStr = subConditions.stream()
                        .map(HavingCondition::toString)
                        .collect(Collectors.joining(" "));
                return (not ? "NOT " : "") + "(" + subCondStr + ")" + (conjunction != null ? " " + conjunction : "");
            }
            String operatorStr = switch (operator) {
                case EQUALS -> "=";
                case NOT_EQUALS -> "!=";
                case LESS_THAN -> "<";
                case GREATER_THAN -> ">";
                case LESS_THAN_OR_EQUALS -> "<=";
                case GREATER_THAN_OR_EQUALS -> ">=";
                default -> operator.toString();
            };
            return (not ? "NOT " : "") + aggregate.toString() + " " + operatorStr + " " +
                    (value instanceof String ? "'" + value + "'" : value) +
                    (conjunction != null ? " " + conjunction : "");
        }
    }


    // Вспомогательный класс для хранения результатов парсинга элементов SELECT
    /**
     * Holds the parsed items of a SELECT clause: plain columns, aggregate
     * functions, scalar subqueries and their aliases.
     */
    public static class SelectItems {
        List<String> columns;
        List<AggregateFunction> aggregates;
        List<SubQuery> subQueries;
        List<WindowFunctionCall> windowFunctions;
        List<SnippetFunction> snippets;
        List<JsonbProjection> jsonbProjections;
        List<FunctionCall> functionCalls;
        Map<String, String> columnAliases;
        List<SqlMarker> sqlMarkers;

        SelectItems(List<String> columns, List<AggregateFunction> aggregates, List<SubQuery> subQueries,
                    List<WindowFunctionCall> windowFunctions, List<SnippetFunction> snippets,
                    List<JsonbProjection> jsonbProjections, List<FunctionCall> functionCalls,
                    Map<String, String> columnAliases, List<SqlMarker> sqlMarkers) {
            Objects.requireNonNull(columns, "SelectItems columns must not be null");
            Objects.requireNonNull(aggregates, "SelectItems aggregates must not be null");
            Objects.requireNonNull(subQueries, "SelectItems subQueries must not be null");
            Objects.requireNonNull(windowFunctions, "SelectItems windowFunctions must not be null");
            Objects.requireNonNull(snippets, "SelectItems snippets must not be null");
            Objects.requireNonNull(jsonbProjections, "SelectItems jsonbProjections must not be null");
            Objects.requireNonNull(functionCalls, "SelectItems functionCalls must not be null");
            Objects.requireNonNull(columnAliases, "SelectItems columnAliases must not be null");
            Objects.requireNonNull(sqlMarkers, "SelectItems sqlMarkers must not be null");
            this.sqlMarkers = sqlMarkers;
            this.columns = columns;
            this.aggregates = aggregates;
            this.subQueries = subQueries;
            this.windowFunctions = windowFunctions;
            this.snippets = snippets;
            this.jsonbProjections = jsonbProjections;
            this.functionCalls = functionCalls;
            this.columnAliases = columnAliases;
        }
    }

    record SnippetFunction(String column, String terms, int maxLength, String resultKey) {
    }

    // Вспомогательный класс для хранения результатов парсинга таблиц и соединений
    /**
     * Holds the parsed FROM clause of a SELECT: the main table, its alias,
     * the list of joins, and the combined column types of all involved tables.
     */
    public static class TableJoins {
        String tableName;
        String tableAlias;
        List<JoinInfo> joins;
        Map<String, String> tableAliases;
        Map<String, Class<?>> combinedColumnTypes;
        Table derivedMainTable;

        TableJoins(String tableName, String tableAlias, List<JoinInfo> joins, Map<String, String> tableAliases,
                   Map<String, Class<?>> combinedColumnTypes) {
            this(tableName, tableAlias, joins, tableAliases, combinedColumnTypes, null);
        }

        TableJoins(String tableName, String tableAlias, List<JoinInfo> joins, Map<String, String> tableAliases,
                   Map<String, Class<?>> combinedColumnTypes, Table derivedMainTable) {
            this.tableName = tableName;
            this.tableAlias = tableAlias;
            this.joins = joins;
            this.tableAliases = tableAliases;
            this.combinedColumnTypes = combinedColumnTypes;
            this.derivedMainTable = derivedMainTable;
        }
    }

    // Вспомогательный класс для хранения дополнительных клауз
    /**
     * Holds the trailing clauses of a SELECT: WHERE conditions, GROUP BY
     * columns, HAVING conditions, ORDER BY list, LIMIT/OFFSET and subquery
     * GROUP BY expressions.
     */
    public static class AdditionalClauses {
        List<Condition> conditions;
        List<String> groupBy;
        List<HavingCondition> havingConditions;
        List<OrderByInfo> orderBy;
        Integer limit;
        Integer offset;
        Map<String, String> groupBySubQueries;
        List<FtsPredicate> ftsPredicates = List.of();
        List<JsonbPredicate> jsonbPredicates = List.of();
        List<FunctionCall> functionCalls = List.of();

        AdditionalClauses(List<Condition> conditions, List<String> groupBy, List<HavingCondition> havingConditions,
                          List<OrderByInfo> orderBy, Integer limit, Integer offset) {
            this(conditions, groupBy, havingConditions, orderBy, limit, offset, new HashMap<>());
        }

        AdditionalClauses(List<Condition> conditions, List<String> groupBy, List<HavingCondition> havingConditions,
                          List<OrderByInfo> orderBy, Integer limit, Integer offset, Map<String, String> groupBySubQueries) {
            this.conditions = conditions;
            this.groupBy = groupBy;
            this.havingConditions = havingConditions;
            this.orderBy = orderBy;
            this.limit = limit;
            this.offset = offset;
            this.groupBySubQueries = groupBySubQueries != null ? groupBySubQueries : new HashMap<>();
        }

        void setFtsPredicates(List<FtsPredicate> ftsPredicates) {
            this.ftsPredicates = ftsPredicates != null ? List.copyOf(ftsPredicates) : List.of();
        }

        void setJsonbPredicates(List<JsonbPredicate> jsonbPredicates) {
            this.jsonbPredicates = jsonbPredicates != null ? List.copyOf(jsonbPredicates) : List.of();
        }

        void setFunctionCalls(List<FunctionCall> functionCalls) {
            this.functionCalls = functionCalls != null ? List.copyOf(functionCalls) : List.of();
        }
    }

    static class OperatorInfo {
        String operator;
        int index;
        int endIndex;

        OperatorInfo(String operator, int index, int endIndex) {
            Objects.requireNonNull(operator, "OperatorInfo operator must not be null");
            this.operator = operator;
            this.index = index;
            this.endIndex = endIndex;
        }
    }

    /**
     * A single lexer token: either a {@link TokenType#CONDITION} or a
     * {@link TokenType#LOGICAL_OPERATOR} with its text value.
     */
    public static class Token {
        final TokenType type;
        final String value;

        Token(TokenType type, String value) {
            Objects.requireNonNull(type, "Token type must not be null");
            Objects.requireNonNull(value, "Token value must not be null");
            this.type = type;
            this.value = value;
        }

        @Override
        public String toString() {
            return "Token{type=" + type + ", value='" + value + "'}'}";
        }
    }

    /**
     * Converts a SQL LIKE pattern into an anchored regular expression.
     * {@code %} becomes {@code .*} and {@code _} becomes {@code .}, while
     * every regex metacharacter in the pattern is escaped.
     *
     * @param pattern the LIKE pattern, e.g. {@code %er500}
     * @return the anchored regex, e.g. {@code ^.*er500$}
     * @throws IllegalArgumentException if the pattern is null or empty
     */
    public static String convertLikePatternToRegex(String pattern) {
        if (pattern == null || pattern.isEmpty()) {
            throw new IllegalArgumentException("LIKE pattern cannot be null or empty");
        }

        StringBuilder escapedPattern = new StringBuilder();
        for (char c : pattern.toCharArray()) {
            if (".^$*+?()[{\\|".indexOf(c) >= 0) {
                escapedPattern.append('\\').append(c);
            } else {
                escapedPattern.append(c);
            }
        }

        String regex = escapedPattern.toString()
                .replaceAll("%+", "%")
                .replace("%", ".*")
                .replace("_", ".");

        return "^" + regex + "$";
    }

    private static String extractSequenceDef(String input) {
        int start = input.indexOf("SEQUENCE(");
        if (start < 0) return "";
        int end = input.indexOf(')', start + 9);
        if (end < 0) return "";
        return input.substring(start + 9, end).trim();
    }

    /**
     * Strategy for recognizing and parsing one SQL statement type in the
     * {@link #parse(String, Database)} dispatch. Replaces the long if/else chain
     * (java:S3776 cognitive complexity) with one object per statement type,
     * preserving the exact precedence the legacy chain used.
     */
    private interface QueryParseStrategy {
        boolean matches(String normalized);
        Query<?> parse(String normalized, String original, Database database);
    }

    private final List<QueryParseStrategy> parseStrategies = buildParseStrategies();

    private List<QueryParseStrategy> buildParseStrategies() {
        List<QueryParseStrategy> strategies = new ArrayList<>();
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.EXPLAIN);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseExplainQuery(o, d);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.DELETE_FROM);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseDeleteQuery(n, o, d);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_USER);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateUserQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_ROLE);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateRoleQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.DROP_USER);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseDropUserQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.DROP_ROLE);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseDropRoleQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.ALTER_ROLE);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseAlterRoleQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_TENANT);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateTenantQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.DROP_TENANT);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseDropTenantQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_POLICY);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreatePolicyQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.DROP_POLICY);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseDropPolicyQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_MASKING_POLICY);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateMaskingPolicyQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_REPLICATION_SLOT);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateReplicationSlotQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.DROP_REPLICATION_SLOT);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseDropReplicationSlotQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_PUBLICATION);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreatePublicationQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_SUBSCRIPTION);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateSubscriptionQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.DROP_PUBLICATION);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseDropPublicationQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.DROP_SUBSCRIPTION);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseDropSubscriptionQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.GRANT + " ");
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseGrantQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.REVOKE + " ");
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseRevokePrivilegeQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.ALTER_USER);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseAlterUserQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.ALTER_STATUS);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseAlterStatusQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.VALIDATE_CONSTRAINT);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseValidateConstraintQuery(n);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.ALTER_TABLE);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseAlterTableStatement(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.SELECT);
            }
            @Override
            public Query<?> parse(String n, String o, Database d) {
                return parseSelectQuery(o, d);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.INSERT_INTO);
            }
            @Override
            public Query<?> parse(String n, String o, Database d) {
                return parseInsertQuery(n, o, d);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.UPDATE);
            }
            @Override
            public Query<?> parse(String n, String o, Database d) {
                return parseUpdateQuery(n, o, d);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.DELETE_FROM);
            }
            @Override
            public Query<?> parse(String n, String o, Database d) {
                return parseDeleteQuery(n, o, d);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_SHARDED_TABLE);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateShardedTableQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.DROP_SHARDED_TABLE);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseDropShardedTableQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_TABLESPACE);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateTablespaceQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_TABLE);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateTableQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_TYPE);
            }
            @Override
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateTypeQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_FUNCTION);
            }
            @Override
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateFunctionQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_MATERIALIZED_VIEW);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateMaterializedViewQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_OR_REPLACE_VIEW)
                        || n.startsWith(SqlKeywords.CREATE_VIEW);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateViewQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.DROP_VIEW);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseDropViewQuery(n);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.DROP_FUNCTION);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseDropFunctionQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_TRIGGER);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateTriggerQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.DROP_TRIGGER);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseDropTriggerQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.REFRESH_MATERIALIZED_VIEW);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseRefreshMaterializedViewQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_UNIQUE_CLUSTERED_INDEX);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateUniqueDurableClusteredIndexQuery(n);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_UNIQUE_INDEX);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateUniqueIndexQuery(n);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_HASH_INDEX);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateHashIndexQuery(n);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_FTS_INDEX);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateFtsIndexQuery(n);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_GIN_INDEX);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateGinIndexQuery(n);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_BITMAP_INDEX);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateBitmapIndexQuery(n);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_INDEX);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateIndexQuery(n, d);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.equals(SqlKeywords.BEGIN) || n.equals(SqlKeywords.BEGIN_TRANSACTION)
                        || n.equals(SqlKeywords.START_TRANSACTION)
                        || n.startsWith(SqlKeywords.BEGIN_TRANSACTION_ISOLATION_LEVEL)
                        || n.startsWith(SqlKeywords.START_TRANSACTION_ISOLATION_LEVEL);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                IsolationLevel isolationLevel = null;
                if (n.contains(SqlKeywords.ISOLATION_LEVEL_READ_UNCOMMITTED)) {
                    isolationLevel = IsolationLevel.READ_UNCOMMITTED;
                } else if (n.contains(SqlKeywords.ISOLATION_LEVEL_READ_COMMITTED)) {
                    isolationLevel = IsolationLevel.READ_COMMITTED;
                } else if (n.contains(SqlKeywords.ISOLATION_LEVEL_REPEATABLE_READ)) {
                    isolationLevel = IsolationLevel.REPEATABLE_READ;
                } else if (n.contains(SqlKeywords.ISOLATION_LEVEL_SERIALIZABLE)) {
                    isolationLevel = IsolationLevel.SERIALIZABLE;
                }
                return new BeginTransactionQuery(isolationLevel);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.PREPARE_TRANSACTION);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return new PrepareTransactionQuery(parseTwoPcGid(o));
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.COMMIT_PREPARED);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return new CommitPreparedTransactionQuery(parseTwoPcGid(o));
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.ROLLBACK_PREPARED);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return new RollbackPreparedTransactionQuery(parseTwoPcGid(o));
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.HEURISTIC);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseHeuristicResolutionQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.equals(SqlKeywords.COMMIT_TRANSACTION) || n.equals(SqlKeywords.COMMIT);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return new CommitTransactionQuery();
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.equals(SqlKeywords.ROLLBACK_TRANSACTION) || n.equals(SqlKeywords.ROLLBACK);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return new RollbackTransactionQuery();
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.equals(SqlKeywords.BEGIN_BATCH);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return new BatchQuery(BatchQuery.Mode.BEGIN_BATCH);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.equals(SqlKeywords.END_BATCH);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return new BatchQuery(BatchQuery.Mode.END_BATCH);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.SET);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                Query<String> setAutoCommitQuery = parseSetAutoCommitQuery(n);
                if (setAutoCommitQuery != null) {
                    return setAutoCommitQuery;
                } else if (SET_MAX_PARALLEL_WORKERS_PATTERN.matcher(n).matches()) {
                    return parseSetMaxParallelWorkersQuery(n);
                } else if (SET_ROLE_PATTERN.matcher(n).matches()) {
                    return parseSetRoleQuery(o);
                } else if (SET_TENANT_PATTERN.matcher(n).matches()) {
                    return parseSetTenantQuery(o);
                } else if (n.equals(SqlKeywords.SET_TRANSACTION_ISOLATION_LEVEL_READ_UNCOMMITTED)) {
                    return new SetIsolationLevelQuery(IsolationLevel.READ_UNCOMMITTED);
                } else if (n.equals(SqlKeywords.SET_TRANSACTION_ISOLATION_LEVEL_READ_COMMITTED)) {
                    return new SetIsolationLevelQuery(IsolationLevel.READ_COMMITTED);
                } else if (n.equals(SqlKeywords.SET_TRANSACTION_ISOLATION_LEVEL_REPEATABLE_READ)) {
                    return new SetIsolationLevelQuery(IsolationLevel.REPEATABLE_READ);
                } else if (n.equals(SqlKeywords.SET_TRANSACTION_ISOLATION_LEVEL_SERIALIZABLE)) {
                    return new SetIsolationLevelQuery(IsolationLevel.SERIALIZABLE);
                }
                throw new IllegalArgumentException("Unsupported query type");
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.equals(SqlKeywords.RESET_ROLE) || n.startsWith("RESET TENANT_ID")
                        || n.startsWith("RESET SESSION TENANT_ID")
                        || n.equals(SqlKeywords.RESET_PLAN_FEEDBACK)
                        || n.equals(SqlKeywords.RESET_MAX_PARALLEL_WORKERS)
                        || RESET_MAX_PARALLEL_WORKERS_PATTERN.matcher(n).matches();
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                if (n.equals(SqlKeywords.RESET_ROLE)) {
                    return new SetRoleQuery(null);
                }
                if (n.equals(SqlKeywords.RESET_PLAN_FEEDBACK)) {
                    return new ResetPlanFeedbackQuery();
                }
                if (RESET_MAX_PARALLEL_WORKERS_PATTERN.matcher(n).matches()) {
                    return parseSetMaxParallelWorkersQuery(n);
                }
                return parseSetTenantQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.ANALYZE);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseAnalyzeTableQuery(n);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.VACUUM);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseVacuumQuery(n);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.FLUSH);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseFlushCacheQuery(n);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.BULK);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                if (BULK_STATUS_PATTERN.matcher(n.trim()).matches()) {
                    return new BulkStatusQuery();
                }
                return parseBulkInsertQuery(n);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.COPY);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCopyQuery(n);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.DROP_INDEX);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseDropIndexQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.DROP_SEQUENCE);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseDropSequenceQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.DROP_TABLE);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseDropTableQuery(n);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.TRUNCATE_TABLE);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseTruncateTableQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.CREATE_SEQUENCE);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseCreateSequenceQuery(o);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.SHOW_TABLES);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return new ShowTablesQuery();
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.SHOW_CREATE_TABLE);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseShowCreateTableQuery(n, d);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.SHOW_CREATE_INDEXES);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseShowCreateIndexesQuery(n, d);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.SAVEPOINT);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseSavepointQuery(o, d);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.ROLLBACK_TO_SAVEPOINT);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseRollbackToSavepointQuery(o, d);
            }
        });
        strategies.add(new QueryParseStrategy() {
            @Override
            public boolean matches(String n) {
                return n.startsWith(SqlKeywords.RELEASE_SAVEPOINT);
            }
            @Override
            @SuppressWarnings("unused")
            public Query<?> parse(String n, String o, Database d) {
                return parseReleaseSavepointQuery(o, d);
            }
        });
        return strategies;
    }

    /**
     * Parses a SQL query into an executable {@link Query} object bound to the
     * given database. The database is used to resolve table metadata while
     * parsing and when executing joins.
     *
     * @param query    the SQL query to parse
     * @param database the database the query will run against
     * @return the parsed query object
     * @throws IllegalArgumentException if the query is null, empty or unsupported
     */
    public Query<?> parse(@Nonnull String query, @Nonnull Database database) {
        Objects.requireNonNull(database, "Database must not be null");
        currentDatabase = database;
        if (query == null) {
            throw new IllegalArgumentException(ErrorMessages.QUERY_NULL);
        }
        // Prompt4 #122: normalize SELECT (col1, col2) FROM t to the ordinary
        // projection list before lexing/parsing.
        Matcher selectList = PARENTHESIZED_SELECT_LIST.matcher(query.trim());
        if (selectList.matches()) {
            query = selectList.group(1) + selectList.group(2) + " " + selectList.group(3);
        }
        String leading = toUpperCasePreservingQuotedIdentifiers(query.trim());
        boolean materializedViewStatement = leading != null
                && (leading.startsWith(SqlKeywords.CREATE_MATERIALIZED_VIEW)
                    || leading.startsWith(SqlKeywords.REFRESH_MATERIALIZED_VIEW)
                    || leading.startsWith(SqlKeywords.CREATE_VIEW)
                    || leading.startsWith(SqlKeywords.CREATE_OR_REPLACE_VIEW)
                    || leading.startsWith(SqlKeywords.CREATE_TRIGGER)
                    || leading.startsWith(SqlKeywords.DROP_TRIGGER)
                    || leading.startsWith(SqlKeywords.CREATE_TYPE)
                    || leading.startsWith(SqlKeywords.CREATE_FUNCTION)
                    || leading.startsWith(SqlKeywords.CREATE_POLICY)
                    || leading.startsWith(SqlKeywords.DROP_POLICY)
                    || leading.startsWith(SqlKeywords.CREATE_MASKING_POLICY)
                    || leading.startsWith(SqlKeywords.CREATE_TABLESPACE));
        if (!materializedViewStatement && SetOperationParser.containsSetOperation(query)) {
            return SetOperationQuery.create(SetOperationParser.parse(query));
        }
        try {
            // Normalize and remove surrounding parentheses
            String normalized = leading;
            // Prompt 37 (java:S2259): toUpperCasePreservingQuotedIdentifiers
            // returns null for null input; guard against that.
            if (normalized == null) {
                throw new QueryParseException("Failed to normalize query");
            }
            while (normalized.startsWith("(") && normalized.endsWith(")")) {
                // Prompt 38 (java:S2259): toUpperCasePreservingQuotedIdentifiers can
                // return null; wrap in Optional to avoid NPE on next iteration.
                normalized = Optional.ofNullable(
                        toUpperCasePreservingQuotedIdentifiers(normalized.substring(1, normalized.length() - 1).trim()))
                        .orElse(normalized);
            }
            LOGGER.debug("Normalized query: {}", normalized);
            if (CTE_START_PATTERN.matcher(normalized).find()) {
                return parseWithQuery(query, database);
            }
            Query<?> lexerResult = parseWithLexer(query, normalized, database);
            if (lexerResult != null) {
                return lexerResult;
            }
            for (QueryParseStrategy strategy : parseStrategies) {
                if (strategy.matches(normalized)) {
                    return strategy.parse(normalized, query, database);
                }
            }
            throw new IllegalArgumentException("Unsupported query type");
        } catch (IllegalArgumentException e) {
            LOGGER.error("Failed to parse query: {}, Error: {}", query, e.getMessage());
            throw e;
        }
    }

    /**
     * Builds the query AST using {@link SqlLexer} for tokenization.
     * The statement keyword is recognized case-insensitively (SqlLexer uppercases
     * all keywords) and the query is dispatched to the appropriate builder for
     * SELECT, INSERT, UPDATE and DELETE. Returns {@code null} for statements that
     * are not handled here so that the caller can fall back to the legacy parser.
     */
    private Query<?> parseWithLexer(String originalQuery, String normalizedQuery, Database database) {
        if (normalizedQuery.startsWith(SqlKeywords.COPY)) {
            return null; // COPY option literals are parsed by the dedicated strategy
        }
        try {
            SqlLexer lexer = new SqlLexer();
            List<SqlLexer.Token> tokens = lexer.tokenize(originalQuery);
            String statementType = null;
            for (SqlLexer.Token token : tokens) {
                if (token.type != SqlLexer.TokenType.PUNCTUATION || !token.value.equals("(")) {
                    statementType = token.type == SqlLexer.TokenType.KEYWORD ? token.value.toUpperCase() : null;
                    break;
                }
            }
            if (statementType == null) {
                return null;
            }
            switch (statementType) {
                case SqlKeywords.SELECT:
                    return parseSelectQuery(originalQuery, database);
                case SqlKeywords.INSERT:
                    return parseInsertQuery(normalizedQuery, originalQuery, database);
                case SqlKeywords.UPDATE:
                    return parseUpdateQuery(normalizedQuery, originalQuery, database);
                case SqlKeywords.DELETE:
                    return parseDeleteQuery(normalizedQuery, originalQuery, database);
                default:
                    return null;
            }
        } catch (IllegalArgumentException e) {
            LOGGER.warn("Lexer-based parsing failed for query: {}, Error: {}", originalQuery, e.getMessage());
            return null;
        }
    }

    /**
     * Prompt4 #76: parses a leading WITH clause into a scope-chained registry of
     * non-recursive CTEs and parses the remaining statement with the ordinary
     * pipeline. The registry is installed while parsing so FROM/JOIN resolution
     * can materialize CTEs on demand, and is carried by {@link CteQuery} into
     * execution.
     */
    private Query<?> parseWithQuery(String original, Database database) {
        String sql = original.trim();
        if (sql.endsWith(";")) {
            sql = sql.substring(0, sql.length() - 1).trim();
        }
        int pos = SqlKeywords.WITH.length();
        pos = skipWhitespace(sql, pos);
        boolean recursive = false;
        if (sql.regionMatches(true, pos, SqlKeywords.RECURSIVE, 0, SqlKeywords.RECURSIVE.length())) {
            int after = pos + SqlKeywords.RECURSIVE.length();
            if (after >= sql.length() || Character.isWhitespace(sql.charAt(after))) {
                recursive = true;
                pos = skipWhitespace(sql, after);
            }
        }

        Function<String, List<Map<String, Object>>> termExecutor = termSql -> {
            Object termResult = database.executeCteTerm(termSql);
            if (!(termResult instanceof List<?> raw)) {
                throw new IllegalArgumentException("CTE term must return a row set: " + termSql);
            }
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> rows = (List<Map<String, Object>>) raw;
            return rows;
        };

        CteRegistry active = CteRegistry.current();
        CteRegistry registry = active == null ? new CteRegistry() : active.child();
        while (true) {
            pos = skipWhitespace(sql, pos);
            int nameStart = pos;
            if (pos >= sql.length()) {
                throw new IllegalArgumentException("Expected CTE name after WITH");
            }
            if (sql.charAt(pos) == '"') {
                pos++;
                while (pos < sql.length() && sql.charAt(pos) != '"') {
                    pos++;
                }
                if (pos >= sql.length()) {
                    throw new IllegalArgumentException("Unterminated quoted CTE name");
                }
                pos++;
            } else {
                while (pos < sql.length()
                        && (Character.isLetterOrDigit(sql.charAt(pos)) || sql.charAt(pos) == '_')) {
                    pos++;
                }
            }
            if (pos == nameStart) {
                throw new IllegalArgumentException("Expected CTE name after WITH");
            }
            String name = unquoteIdentifier(sql.substring(nameStart, pos));
            pos = skipWhitespace(sql, pos);
            if (!sql.regionMatches(true, pos, SqlKeywords.AS, 0, SqlKeywords.AS.length())) {
                throw new IllegalArgumentException("Expected AS after CTE name: " + name);
            }
            pos = skipWhitespace(sql, pos + SqlKeywords.AS.length());
            
            // Parse MATERIALIZED/NOT_MATERIALIZED hint
            MaterializationHint hint = MaterializationHint.AUTO;
            if (pos < sql.length()) {
                int hintStart = pos;
                // Check for NOT MATERIALIZED (must be together)
                if (sql.regionMatches(true, pos, SqlKeywords.NOT, 0, SqlKeywords.NOT.length())) {
                    int afterNot = pos + SqlKeywords.NOT.length();
                    if (afterNot < sql.length() && Character.isWhitespace(sql.charAt(afterNot))) {
                        pos = skipWhitespace(sql, afterNot);
                        if (sql.regionMatches(true, pos, SqlKeywords.MATERIALIZED, 0, SqlKeywords.MATERIALIZED.length())) {
                            hint = MaterializationHint.NOT_MATERIALIZED;
                            pos = skipWhitespace(sql, pos + SqlKeywords.MATERIALIZED.length());
                        }
                    }
                } 
                // Check for MATERIALIZED alone
                else if (sql.regionMatches(true, pos, SqlKeywords.MATERIALIZED, 0, SqlKeywords.MATERIALIZED.length())) {
                    hint = MaterializationHint.MATERIALIZED;
                    pos = skipWhitespace(sql, pos + SqlKeywords.MATERIALIZED.length());
                }
            }
            
            if (pos >= sql.length() || sql.charAt(pos) != '(') {
                throw new IllegalArgumentException("Expected ( after AS in CTE: " + name);
            }
            int close = findMatchingParenthesis(sql, pos);
            String cteSql = sql.substring(pos + 1, close).trim();
            String cteHead = cteSql.toUpperCase(java.util.Locale.ROOT);
            if (!cteHead.startsWith(SqlKeywords.SELECT) && !CTE_START_PATTERN.matcher(cteHead).find()) {
                throw new IllegalArgumentException("CTE body must be a SELECT: " + name);
            }
            if (recursive && hint == MaterializationHint.NOT_MATERIALIZED) {
                throw new IllegalArgumentException(
                        "NOT MATERIALIZED cannot be used with recursive CTE: " + name);
            }
            // Create CTE with hint
            CommonTableExpression expression = new CommonTableExpression(name, cteSql, database, recursive, termExecutor, hint);
            registry.register(expression);
            pos = skipWhitespace(sql, close + 1);
            if (pos < sql.length() && sql.charAt(pos) == ',') {
                pos++;
                continue;
            }
            break;
        }

        String mainSql = sql.substring(pos).trim();
        if (mainSql.isEmpty()) {
            throw new IllegalArgumentException("WITH clause must be followed by a statement");
        }

        // Make CBO decisions for all CTEs
        for (CommonTableExpression expression : registry.definitions()) {
            int references = CteMaterializationPlanner.countReferences(mainSql, expression.getName());
            Table sourceTable = CteMaterializationPlanner.extractSourceTable(expression.getSql(), database);
            CteMaterializationPlanner.Decision decision = CteMaterializationPlanner.decide(
                expression.getHint(),
                expression.isRecursive(),
                references,
                sourceTable,
                Collections.emptyList()
            );
            expression.setDecision(decision);
        }
        CteRegistry.push(registry);
        try {
            SubqueryParser subqueryParser = new SubqueryParser();
            Query<?> inner = SetOperationParser.containsSetOperation(mainSql)
                    ? parse(mainSql, database)
                    : subqueryParser.containsSubquery(mainSql)
                            ? subqueryParser.parse(mainSql, database)
                            : parse(mainSql, database);
            return new CteQuery(inner, mainSql, registry);
        } finally {
            CteRegistry.pop();
        }
    }

    private static int skipWhitespace(String sql, int pos) {
        while (pos < sql.length() && Character.isWhitespace(sql.charAt(pos))) {
            pos++;
        }
        return pos;
    }

    /**
     * Returns whether the query is an EXPLAIN statement (case-insensitive).
     * {@link Database#parse} uses this to route EXPLAIN to {@link QueryParser}
     * even when the inner statement contains subqueries, so that SubqueryParser
     * does not mistake the inner {@code (SELECT ...)} for its own input.
     *
     * @param query the SQL query to inspect
     * @return true when the query starts with the EXPLAIN keyword
     */
    static boolean isExplainQuery(@Nonnull String query) {
        // Prompt 22 (java:S2259): a null query has no EXPLAIN prefix.
        if (query == null) {
            return false;
        }
        return Optional.ofNullable(toUpperCasePreservingQuotedIdentifiers(query.trim()))
                .orElse("").startsWith(SqlKeywords.EXPLAIN);
    }

    /**
     * Parses an EXPLAIN statement: strips the EXPLAIN (and optional ANALYZE)
     * keyword, parses the inner SELECT / INSERT / UPDATE / DELETE statement
     * with the full pipeline (subqueries included) and wraps it into an
     * {@link ExplainQuery}. EXPLAIN supports only data statements, so DDL and
     * transaction commands are rejected.
     */
    private Query<?> parseExplainQuery(String original, Database database) {
        String rest = stripLeadingKeyword(original, SqlKeywords.EXPLAIN);
        boolean analyze = false;
        boolean verbose = false;
        for (int i = 0; i < 2; i++) {
            String upper = rest.toUpperCase();
            if (!analyze && upper.startsWith(SqlKeywords.ANALYZE)) {
                analyze = true;
                rest = stripLeadingKeyword(rest, SqlKeywords.ANALYZE);
            } else if (!verbose && upper.startsWith("VERBOSE")) {
                verbose = true;
                rest = stripLeadingKeyword(rest, "VERBOSE");
            } else {
                break;
            }
        }
        String inner = rest.trim();
        String innerNormalized = toUpperCasePreservingQuotedIdentifiers(inner);
        // Prompt 37 (java:S2259): toUpperCasePreservingQuotedIdentifiers
        // returns null for null input; guard against that.
        if (innerNormalized == null) {
            throw new QueryParseException("Failed to normalize EXPLAIN inner query");
        }
        if (!(innerNormalized.startsWith(SqlKeywords.SELECT) || innerNormalized.startsWith(SqlKeywords.INSERT)
                || innerNormalized.startsWith(SqlKeywords.UPDATE) || innerNormalized.startsWith(SqlKeywords.DELETE)
                || innerNormalized.startsWith(SqlKeywords.WITH))) {
            throw new IllegalArgumentException("EXPLAIN supports only SELECT, INSERT, UPDATE, DELETE and WITH statements");
        }
        SubqueryParser subqueryParser = new SubqueryParser();
        Query<?> innerQuery = subqueryParser.containsSubquery(inner)
                ? subqueryParser.parse(inner, database)
                : new QueryParser().parse(inner, database);
        return new ExplainQuery(innerQuery, analyze, verbose, inner);
    }

    private String stripLeadingKeyword(String text, String keyword) {
        String trimmed = text.trim();
        if (trimmed.toUpperCase().startsWith(keyword)) {
            return trimmed.substring(keyword.length()).trim();
        }
        return trimmed;
    }

    /**
     * Parses a {@code DROP TABLE <name>} statement (prompt4 #32: the RBAC
     * tests drop tables through SQL). Returns a {@link DropTableQuery}.
     *
     * @param normalized the uppercased (identifier-preserving) statement text
     * @return the parsed drop-table query
     * @throws IllegalArgumentException when the table name is missing
     */
    private Query<?> parseDropTableQuery(String normalized) {
        String rest = stripLeadingKeyword(normalized, SqlKeywords.DROP_TABLE).trim();
        if (rest.endsWith(";")) {
            rest = rest.substring(0, rest.length() - 1).trim();
        }
        if (rest.matches("(?i)^IF\\s+EXISTS\\b.*")) {
            rest = rest.replaceFirst("(?i)^IF\\s+EXISTS\\s+", "").trim();
        }
        if (rest.isEmpty()) {
            throw new IllegalArgumentException("DROP TABLE requires a table name");
        }
        String tableName = rest.split("\\s+")[0];
        boolean cascade = Pattern.compile("(?i)\\bCASCADE\\b")
                .matcher(rest.substring(tableName.length())).find();
        return new DropTableQuery(unquoteIdentifier(tableName), cascade);
    }

    private Query<?> parseDropViewQuery(String normalized) {
        String rest = stripLeadingKeyword(normalized, SqlKeywords.DROP_VIEW).trim();
        if (rest.endsWith(";")) {
            rest = rest.substring(0, rest.length() - 1).trim();
        }
        boolean ifExists = false;
        if (rest.matches("(?i)^IF\\s+EXISTS\\b.*")) {
            ifExists = true;
            rest = rest.replaceFirst("(?i)^IF\\s+EXISTS\\s+", "").trim();
        }
        if (rest.isEmpty()) {
            throw new IllegalArgumentException("DROP VIEW requires a view name");
        }
        String viewName = rest.split("\\s+")[0];
        String tail = rest.substring(viewName.length()).trim();
        if (!tail.isEmpty() && !tail.equalsIgnoreCase("CASCADE") && !tail.equalsIgnoreCase("RESTRICT")) {
            throw new IllegalArgumentException("Invalid DROP VIEW query: " + normalized);
        }
        return new DropViewQuery(unquoteIdentifier(viewName), ifExists);
    }

    /**
     * Parses {@code DROP INDEX <name> [ON <table>]} (prompt4 #150). The table
     * is optional: without it the engine searches every registered table.
     *
     * @param original the original (non-normalized) statement text
     * @return the parsed drop-index query
     * @throws SyntaxErrorException when the statement does not match the grammar
     */
    private Query<?> parseDropIndexQuery(String original) {
        Matcher matcher = DROP_INDEX_PATTERN.matcher(stripTrailingSemicolon(original.trim()));
        if (!matcher.matches()) {
            throw new SyntaxErrorException("Invalid DROP INDEX syntax: expected DROP INDEX <name> [ON <table>]");
        }
        String indexName = unquoteIdentifier(matcher.group(1));
        String tableName = matcher.group(2) == null ? null : unquoteIdentifier(matcher.group(2));
        boolean ifExists = original.toUpperCase(Locale.ROOT).matches(
                "(?s)^DROP\\s+INDEX\\s+IF\\s+EXISTS\\s+.*$");
        return new DropIndexQuery(indexName, tableName, ifExists);
    }

    private Query<?> parseDropSequenceQuery(String original) {
        String sql = stripTrailingSemicolon(original.trim());
        Matcher matcher = DROP_SEQUENCE_PATTERN.matcher(sql);
        if (!matcher.matches()) {
            throw new SyntaxErrorException(
                    "Invalid DROP SEQUENCE syntax: expected DROP SEQUENCE [IF EXISTS] <name> [CASCADE]");
        }
        String name = unquoteIdentifier(matcher.group(1));
        boolean ifExists = original.toUpperCase(Locale.ROOT).matches(
                "(?s)^DROP\\s+SEQUENCE\\s+IF\\s+EXISTS\\s+.*$");
        boolean cascade = matcher.group(2) != null;
        return new DropSequenceQuery(name, ifExists, cascade);
    }

    private Query<?> parseTruncateTableQuery(String original) {
        Matcher matcher = TRUNCATE_TABLE_PATTERN.matcher(stripTrailingSemicolon(original.trim()));
        if (!matcher.matches()) {
            throw new SyntaxErrorException(
                    "Invalid TRUNCATE TABLE syntax: expected TRUNCATE TABLE <table>[, <table>...]");
        }
        String[] parts = matcher.group(1).split("\\s*,\\s*");
        List<String> tableNames = new ArrayList<>();
        for (String part : parts) {
            tableNames.add(unquoteIdentifier(part.trim()));
        }
        return new TruncateTableQuery(tableNames);
    }

    private Query<?> parseCreateSequenceQuery(String original) {
        String sql = stripTrailingSemicolon(original.trim());
        Matcher matcher = CREATE_SEQUENCE_PATTERN.matcher(sql);
        if (!matcher.matches()) {
            throw new SyntaxErrorException(
                    "Invalid CREATE SEQUENCE syntax: expected CREATE SEQUENCE <name> "
                            + "[START WITH n] [INCREMENT BY m] [MINVALUE n] [MAXVALUE n] "
                            + "[CYCLE | NO CYCLE] [CACHE n]");
        }
        String name = unquoteIdentifier(matcher.group(1).trim());
        String tail = matcher.group(2) == null ? "" : matcher.group(2);
        long start = 1;
        long increment = 1;
        long min = Long.MIN_VALUE;
        long max = Long.MAX_VALUE;
        int cache = 1;
        Matcher startMatcher = SEQ_START_PATTERN.matcher(tail);
        if (startMatcher.find()) {
            start = Long.parseLong(startMatcher.group(1));
        }
        Matcher incrementMatcher = SEQ_INCREMENT_PATTERN.matcher(tail);
        if (incrementMatcher.find()) {
            increment = Long.parseLong(incrementMatcher.group(1));
        }
        Matcher minMatcher = SEQ_MIN_PATTERN.matcher(tail);
        if (minMatcher.find()) {
            min = Long.parseLong(minMatcher.group(1));
        }
        Matcher maxMatcher = SEQ_MAX_PATTERN.matcher(tail);
        if (maxMatcher.find()) {
            max = Long.parseLong(maxMatcher.group(1));
        }
        Matcher cacheMatcher = SEQ_CACHE_PATTERN.matcher(tail);
        if (cacheMatcher.find()) {
            cache = Integer.parseInt(cacheMatcher.group(1));
        }
        boolean cycle = !SEQ_NO_CYCLE_PATTERN.matcher(tail).find() && SEQ_CYCLE_PATTERN.matcher(tail).find();
        return new CreateSequenceQuery(name, start, increment, min, max, cycle, cache);
    }

    /**
     * Parses the {@code SET AUTOCOMMIT = {ON|OFF}} command (optionally with the
     * {@code SESSION} keyword, e.g. {@code SET SESSION AUTOCOMMIT = OFF}) and
     * returns a {@link SetAutoCommitQuery} that changes the session's
     * auto-commit mode. Returns {@code null} if the query is not a SET
     * AUTOCOMMIT command.
     */
    private Query<String> parseSetAutoCommitQuery(String normalized) {
        Matcher matcher = SET_AUTOCOMMIT_PATTERN.matcher(normalized);
        if (!matcher.matches()) {
            return null;
        }
        String value = matcher.group(1);
        return new SetAutoCommitQuery(value.equals(SqlKeywords.ON) || value.equals(SqlKeywords.TRUE) || value.equals("1"));
    }

    /**
     * Parses an {@code ANALYZE TABLE <name>} statement (case-insensitive) into
     * an {@link AnalyzeTableQuery} that forces a synchronous statistics
     * recalculation. A trailing semicolon is tolerated; anything other than a
     * single table name is rejected with a descriptive error.
     *
     * @param normalized the uppercased query text
     * @return the parsed analyze query
     * @throws IllegalArgumentException on malformed ANALYZE TABLE input
     */
    private Query<?> parseAnalyzeTableQuery(String normalized) {
        String rest = normalized.substring(SqlKeywords.ANALYZE.length()).trim();
        String upper = rest.toUpperCase();
        if (upper.equals(SqlKeywords.TABLE)) {
            throw new IllegalArgumentException("Invalid ANALYZE TABLE syntax: expected 'ANALYZE TABLE <table name>'");
        }
        if (upper.startsWith(SqlKeywords.TABLE + " ")) {
            rest = rest.substring(SqlKeywords.TABLE.length()).trim();
        }
        String tableName = rest;
        if (tableName.endsWith(";")) {
            tableName = tableName.substring(0, tableName.length() - 1).trim();
        }
        if (tableName.isEmpty() || CharOps.containsWhitespace(tableName) || tableName.contains("(")) {
            throw new IllegalArgumentException("Invalid ANALYZE TABLE syntax: expected 'ANALYZE TABLE <table name>'");
        }
        return new AnalyzeTableQuery(tableName.toUpperCase());
    }

    /**
     * Parses a {@code SHOW TABLES} statement and returns a {@link ShowTablesQuery}.
     */
    private Query<?> parseShowTablesQuery(String normalized) {
        if (!normalized.equals(SqlKeywords.SHOW_TABLES)) {
            throw new IllegalArgumentException("Invalid SHOW TABLES syntax");
        }
        return new ShowTablesQuery();
    }

    /**
     * Parses a {@code SHOW CREATE TABLE <table>} statement and returns a {@link ShowCreateTableQuery}.
     */
    private Query<?> parseShowCreateTableQuery(String normalized, Database database) {
        String rest = normalized.substring(SqlKeywords.SHOW_CREATE_TABLE.length()).trim();
        if (rest.endsWith(";")) {
            rest = rest.substring(0, rest.length() - 1).trim();
        }
        if (rest.isEmpty()) {
            throw new IllegalArgumentException("SHOW CREATE TABLE requires a table name");
        }
        String tableName = rest.split("\\s+")[0];
        return new ShowCreateTableQuery(unquoteIdentifier(tableName));
    }

    /**
     * Parses a {@code SHOW CREATE INDEXES <table>} statement and returns a {@link ShowCreateIndexesQuery}.
     */
    private Query<?> parseShowCreateIndexesQuery(String normalized, Database database) {
        String rest = normalized.substring(SqlKeywords.SHOW_CREATE_INDEXES.length()).trim();
        if (rest.endsWith(";")) {
            rest = rest.substring(0, rest.length() - 1).trim();
        }
        if (rest.isEmpty()) {
            throw new IllegalArgumentException("SHOW CREATE INDEXES requires a table name");
        }
        String tableName = rest.split("\\s+")[0];
        return new ShowCreateIndexesQuery(unquoteIdentifier(tableName));
    }

    /**
     * Parses a {@code VACUUM} statement (case-insensitive) into a
     * {@link VacuumQuery}. Accepted forms: bare {@code VACUUM} (all tables),
     * {@code VACUUM <name>} and {@code VACUUM TABLE <name>}. A trailing
     * semicolon is tolerated; any other malformed remainder is rejected with
     * a descriptive error.
     *
     * @param normalized the uppercased query text
     * @return the parsed vacuum query
     * @throws IllegalArgumentException on malformed VACUUM input
     */
    private Query<?> parseVacuumQuery(String normalized) {
        String rest = normalized.substring(SqlKeywords.VACUUM.length()).trim();
        if (rest.endsWith(";")) {
            rest = rest.substring(0, rest.length() - 1).trim();
        }
        if (rest.isEmpty()) {
            return new VacuumQuery(null);
        }
        if (rest.startsWith(SqlKeywords.TABLE)) {
            rest = rest.substring(SqlKeywords.TABLE.length()).trim();
        }
        if (rest.isEmpty() || CharOps.containsWhitespace(rest) || rest.contains("(")) {
            throw new IllegalArgumentException(
                    "Invalid VACUUM syntax: expected 'VACUUM [TABLE <table name>]'");
        }
        return new VacuumQuery(rest.toUpperCase());
    }

    /**
     * Parses a {@code BULK INSERT [INTO] table FROM 'file'} statement
     * (prompt4 #155). The file extension decides the reader format; the
     * normalized text preserves single-quoted path case and backslashes.
     */
    private Query<?> parseBulkInsertQuery(String normalized) {
        Matcher matcher = BULK_INSERT_PATTERN.matcher(normalized.trim());
        if (!matcher.matches()) {
            throw new IllegalArgumentException(
                    "Invalid BULK INSERT syntax: expected BULK INSERT [INTO] table FROM 'file'");
        }
        String rawIdentifier = matcher.group(1);
        String tableName = unquoteIdentifier(rawIdentifier);
        if (!rawIdentifier.startsWith("\"")) {
            tableName = tableName.toUpperCase(java.util.Locale.ROOT);
        }
        String filePath = matcher.group(2).replace("''", "'");
        BulkLoadOptions options = BulkLoadOptions.defaults();
        String optionText = matcher.group(3);
        if (optionText != null && !optionText.trim().isEmpty()) {
            for (String part : splitCopyOptionList(optionText)) {
                if (part.isEmpty()) {
                    continue;
                }
                String[] keyValue = splitOption(part);
                options = applyBulkLoadOption(options, keyValue[0], keyValue[1]);
            }
        }
        return new BulkInsertQuery(tableName, filePath, options);
    }

    /**
     * Parses a PostgreSQL-compatible {@code COPY} statement (prompt4 #156).
     * Single-quoted option values keep their case and backslashes through
     * {@link #toUpperCasePreservingQuotedIdentifiers}.
     */
    private Query<?> parseCopyQuery(String normalized) {
        Matcher matcher = COPY_PATTERN.matcher(normalized.trim());
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Invalid COPY syntax: expected COPY table { FROM | TO } "
                    + "{'file' | STDIN | STDOUT} [WITH (FORMAT csv|text, HEADER true, DELIMITER 'x', "
                    + "NULL 'x', QUOTE 'x', ESCAPE 'x')]");
        }
        String rawIdentifier = matcher.group(1);
        String tableName = unquoteIdentifier(rawIdentifier);
        if (!rawIdentifier.startsWith("\"")) {
            tableName = tableName.toUpperCase(java.util.Locale.ROOT);
        }
        CopyQuery.Direction direction = "FROM".equalsIgnoreCase(matcher.group(2))
                ? CopyQuery.Direction.FROM : CopyQuery.Direction.TO;
        String targetToken = matcher.group(3);
        CopyQuery.Target target;
        String filePath = null;
        if (targetToken.equalsIgnoreCase("STDIN")) {
            target = CopyQuery.Target.STDIN;
        } else if (targetToken.equalsIgnoreCase("STDOUT")) {
            target = CopyQuery.Target.STDOUT;
        } else {
            target = CopyQuery.Target.FILE;
            filePath = targetToken.substring(1, targetToken.length() - 1).replace("''", "'");
        }
        if ((direction == CopyQuery.Direction.FROM && target == CopyQuery.Target.STDOUT)
                || (direction == CopyQuery.Direction.TO && target == CopyQuery.Target.STDIN)) {
            throw new IllegalArgumentException(
                    "Invalid COPY syntax: FROM requires a file or STDIN, TO requires a file or STDOUT");
        }
        return new CopyQuery(tableName, direction, target, filePath,
                parseCopyOptions(matcher.group(4), direction == CopyQuery.Direction.FROM));
    }

    /** Parses the optional WITH (key value, ...) list of a COPY statement. */
    private static CopyOptions parseCopyOptions(String text, boolean load) {
        CopyOptions options = CopyOptions.defaultsFor(CopyOptions.Format.TEXT);
        if (text == null || text.trim().isEmpty()) {
            return options;
        }
        for (String part : splitCopyOptionList(text)) {
            if (part.isEmpty()) {
                continue;
            }
            String[] keyValue = splitOption(part);
            String key = keyValue[0];
            String value = keyValue[1];
            switch (key) {
                case "FORMAT" -> options = CopyOptions.defaultsFor(parseCopyFormat(value))
                        .withLoad(options.load());
                case "HEADER" -> options = options.withHeader(parseCopyBoolean(value, key));
                case "DELIMITER" -> options = options.withDelimiter(parseCopyChar(value, key));
                case "NULL" -> options = options.withNullString(unquoteCopyValue(value));
                case "QUOTE" -> options = options.withQuote(parseCopyChar(value, key));
                case "ESCAPE" -> options = options.withEscape(parseCopyChar(value, key));
                default -> {
                    if (!load) {
                        throw new IllegalArgumentException("Unsupported COPY option: " + key);
                    }
                    options = options.withLoad(applyBulkLoadOption(options.load(), key, value,
                            "Unsupported COPY option: "));
                }
            }
        }
        return options;
    }

    /** Splits one WITH option into an uppercased key and its trimmed value. */
    private static String[] splitOption(String part) {
        int split = 0;
        while (split < part.length() && !Character.isWhitespace(part.charAt(split))
                && part.charAt(split) != '=') {
            split++;
        }
        String key = part.substring(0, split).toUpperCase(java.util.Locale.ROOT);
        int valueStart = split;
        while (valueStart < part.length() && Character.isWhitespace(part.charAt(valueStart))) {
            valueStart++;
        }
        if (valueStart < part.length() && part.charAt(valueStart) == '=') {
            valueStart++;
            while (valueStart < part.length() && Character.isWhitespace(part.charAt(valueStart))) {
                valueStart++;
            }
        }
        return new String[]{key, part.substring(valueStart).trim()};
    }

    /**
     * Applies one prompt4 #157 load option. Accepts both spaced SQL forms and
     * underscore aliases: {@code BATCH SIZE 10000}, {@code ON ERROR = continue},
     * {@code DISABLE INDEXES}, {@code INDEXES = deferred}, {@code PROGRESS true}.
     */
    private static BulkLoadOptions applyBulkLoadOption(BulkLoadOptions options, String key, String value) {
        return applyBulkLoadOption(options, key, value, "Unsupported bulk load option: ");
    }

    private static BulkLoadOptions applyBulkLoadOption(BulkLoadOptions options, String key, String value,
                                                       String unsupportedPrefix) {
        switch (key) {
            case "BATCH", "BATCH_SIZE", "BATCHSIZE" -> {
                String text = value.trim();
                if (text.toUpperCase(java.util.Locale.ROOT).startsWith(SqlKeywords.SIZE)) {
                    text = text.substring(SqlKeywords.SIZE.length()).trim();
                }
                int size;
                try {
                    size = Integer.parseInt(text);
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("Invalid BATCH SIZE value: " + value);
                }
                if (size <= 0) {
                    throw new IllegalArgumentException("BATCH SIZE must be positive: " + value);
                }
                return options.withBatchSize(size);
            }
            case "ON", "ON_ERROR", "ONERROR" -> {
                String text = value.trim().toUpperCase(java.util.Locale.ROOT);
                if (key.equals("ON")) {
                    if (!text.startsWith(SqlKeywords.ERROR)) {
                        throw new IllegalArgumentException("Unsupported bulk load option: ON " + value);
                    }
                    text = text.substring(SqlKeywords.ERROR.length()).trim();
                }
                int equals = text.indexOf('=');
                if (equals >= 0) {
                    text = text.substring(equals + 1).trim();
                }
                return options.withOnError(BulkLoadOptions.parseOnError(text));
            }
            case "DISABLE", "DISABLE_INDEXES", "DISABLEINDEXES" -> {
                if (key.equals("DISABLE") && !value.trim().equalsIgnoreCase(SqlKeywords.INDEXES)) {
                    throw new IllegalArgumentException("Unsupported bulk load option: DISABLE " + value);
                }
                return options.withDisableIndexes(value.isEmpty()
                        || value.trim().equalsIgnoreCase(SqlKeywords.INDEXES)
                        || parseCopyBoolean(value, key));
            }
            case SqlKeywords.INDEXES -> {
                String text = value.trim().toUpperCase(java.util.Locale.ROOT);
                return switch (text) {
                    case "DEFERRED", "DISABLED" -> options.withDisableIndexes(true);
                    case "IMMEDIATE", "ON" -> options.withDisableIndexes(false);
                    default -> throw new IllegalArgumentException("Invalid INDEXES value: " + value);
                };
            }
            case SqlKeywords.PROGRESS -> {
                return options.withProgress(parseCopyBoolean(value, key));
            }
            default -> throw new IllegalArgumentException(unsupportedPrefix + key);
        }
    }

    private static CopyOptions.Format parseCopyFormat(String value) {
        String format = unquoteCopyValue(value).toUpperCase(java.util.Locale.ROOT);
        return switch (format) {
            case "CSV" -> CopyOptions.Format.CSV;
            case "TEXT" -> CopyOptions.Format.TEXT;
            default -> throw new IllegalArgumentException("Unsupported COPY FORMAT: " + value);
        };
    }

    private static boolean parseCopyBoolean(String value, String key) {
        if (value.isEmpty() || value.equalsIgnoreCase("TRUE") || value.equals("1")) {
            return true;
        }
        if (value.equalsIgnoreCase("FALSE") || value.equals("0")) {
            return false;
        }
        throw new IllegalArgumentException("Invalid boolean value for COPY option " + key + ": " + value);
    }

    private static char parseCopyChar(String value, String key) {
        String decoded = decodeCopyEscapes(unquoteCopyValue(value));
        if (decoded.length() != 1) {
            throw new IllegalArgumentException("COPY option " + key + " requires exactly one character: " + value);
        }
        return decoded.charAt(0);
    }

    private static String unquoteCopyValue(String value) {
        String trimmed = value.trim();
        if (trimmed.length() >= 2 && trimmed.charAt(0) == '\'' && trimmed.charAt(trimmed.length() - 1) == '\'') {
            return trimmed.substring(1, trimmed.length() - 1).replace("''", "'");
        }
        return trimmed;
    }

    /** Decodes the common backslash escapes used inside quoted COPY option values. */
    private static String decodeCopyEscapes(String value) {
        StringBuilder result = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == '\\' && i + 1 < value.length()) {
                char next = value.charAt(i + 1);
                switch (next) {
                    case 't' -> { result.append('\t'); i++; }
                    case 'n' -> { result.append('\n'); i++; }
                    case 'r' -> { result.append('\r'); i++; }
                    default -> result.append(c);
                }
            } else {
                result.append(c);
            }
        }
        return result.toString();
    }

    /** Splits a COPY option list on commas that are not inside single quotes. */
    private static List<String> splitCopyOptionList(String text) {
        List<String> parts = new ArrayList<>();
        StringBuilder part = new StringBuilder();
        boolean inQuotes = false;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '\'' && inQuotes && i + 1 < text.length() && text.charAt(i + 1) == '\'') {
                part.append("''");
                i++;
                continue;
            }
            if (c == '\'') {
                inQuotes = !inQuotes;
            }
            if (c == ',' && !inQuotes) {
                parts.add(part.toString().trim());
                part.setLength(0);
            } else {
                part.append(c);
            }
        }
        parts.add(part.toString().trim());
        return parts;
    }

    /**
     * Parses a {@code FLUSH CACHE} statement (prompt4 #154). Accepted forms:
     * bare {@code FLUSH CACHE} (flush the whole result cache),
     * {@code FLUSH CACHE <name>} and {@code FLUSH CACHE TABLE <name>} (flush
     * only entries depending on that table). A trailing semicolon is tolerated.
     *
     * @param normalized the uppercased query text
     * @return the parsed FLUSH CACHE query
     * @throws IllegalArgumentException on malformed input
     */
    private Query<?> parseFlushCacheQuery(String normalized) {
        String rest = normalized.substring(SqlKeywords.FLUSH.length()).trim();
        if (!rest.startsWith(SqlKeywords.CACHE)) {
            throw new IllegalArgumentException("Invalid FLUSH syntax: expected 'FLUSH CACHE [<table name>]'");
        }
        rest = rest.substring(SqlKeywords.CACHE.length()).trim();
        if (rest.endsWith(";")) {
            rest = rest.substring(0, rest.length() - 1).trim();
        }
        if (rest.isEmpty()) {
            return new FlushCacheQuery(null);
        }
        if (rest.startsWith(SqlKeywords.TABLE)) {
            rest = rest.substring(SqlKeywords.TABLE.length()).trim();
        }
        if (rest.isEmpty() || CharOps.containsWhitespace(rest) || rest.contains("(")) {
            throw new IllegalArgumentException(
                    "Invalid FLUSH CACHE syntax: expected 'FLUSH CACHE [<table name>]'");
        }
        return new FlushCacheQuery(unquoteIdentifier(rest).toUpperCase(java.util.Locale.ROOT));
    }

    /**
     * Parses {@code CREATE USER <name> PASSWORD '<password>'} (prompt4 #30).
     * Name and password are taken from the original text so their case is
     * preserved; the normalized form has already been uppercased.
     */
    private Query<?> parseCreateUserQuery(String original) {
        Matcher m = CREATE_USER_PATTERN.matcher(original.trim());
        if (!m.matches()) {
            throw new SyntaxErrorException(
                    "Invalid CREATE USER syntax: expected CREATE USER <name> PASSWORD '<password>'");
        }
        return new CreateUserQuery(unquoteIdentifier(m.group(1)), m.group(2));
    }

    /** Parses {@code CREATE ROLE <name> [WITH] [BYPASSRLS]} (prompt4 #30/#121). */
    private Query<?> parseCreateRoleQuery(String original) {
        Matcher m = CREATE_ROLE_PATTERN.matcher(original.trim());
        if (!m.matches()) {
            throw new SyntaxErrorException(
                    "Invalid CREATE ROLE syntax: expected CREATE ROLE <name> [WITH] [BYPASSRLS]");
        }
        return new CreateRoleQuery(unquoteIdentifier(m.group(1)), m.group(2) != null);
    }

    /** Parses {@code DROP USER <name>} (prompt4 #144). */
    private Query<?> parseDropUserQuery(String original) {
        Matcher m = DROP_USER_PATTERN.matcher(original.trim());
        if (!m.matches()) {
            throw new SyntaxErrorException("Invalid DROP USER syntax: expected DROP USER <name>");
        }
        return new DropUserQuery(unquoteIdentifier(m.group(1)));
    }

    /** Parses {@code DROP ROLE <name>} (prompt4 #144). */
    private Query<?> parseDropRoleQuery(String original) {
        Matcher m = DROP_ROLE_PATTERN.matcher(original.trim());
        if (!m.matches()) {
            throw new SyntaxErrorException("Invalid DROP ROLE syntax: expected DROP ROLE <name>");
        }
        return new DropRoleQuery(unquoteIdentifier(m.group(1)));
    }

    /** Parses {@code ALTER ROLE <name> [WITH] BYPASSRLS|NOBYPASSRLS} (prompt4 #121). */
    private Query<?> parseAlterRoleQuery(String original) {
        Matcher m = ALTER_ROLE_PATTERN.matcher(original.trim());
        if (!m.matches()) {
            throw new SyntaxErrorException("Invalid ALTER ROLE syntax: expected "
                    + "ALTER ROLE <name> [WITH] BYPASSRLS|NOBYPASSRLS");
        }
        return new AlterRoleQuery(unquoteIdentifier(m.group(1)), "BYPASSRLS".equalsIgnoreCase(m.group(2)));
    }

    /** Parses {@code SET ROLE <name>} / {@code SET ROLE NONE} / {@code RESET ROLE}. */
    private Query<?> parseSetRoleQuery(String original) {
        Matcher m = SET_ROLE_PATTERN.matcher(original.trim());
        if (!m.matches()) {
            throw new SyntaxErrorException("Invalid SET ROLE syntax: expected SET ROLE <name>|NONE");
        }
        String name = unquoteIdentifier(m.group(1));
        return new SetRoleQuery("NONE".equalsIgnoreCase(name) ? null : name);
    }

    /** Parses {@code SET [SESSION] TENANT_ID = '<name>'} / {@code RESET TENANT_ID}. */
    private Query<?> parseSetTenantQuery(String original) {
        String sql = original.trim();
        Matcher reset = RESET_TENANT_PATTERN.matcher(sql);
        if (reset.matches()) {
            return new SetTenantQuery(null);
        }
        Matcher set = SET_TENANT_PATTERN.matcher(sql);
        if (set.matches()) {
            return new SetTenantQuery(set.group(1));
        }
        throw new SyntaxErrorException(
                "Invalid SET TENANT_ID syntax: expected SET TENANT_ID = '<name>'");
    }

    /** Parses {@code SET max_parallel_workers = N} / {@code RESET max_parallel_workers} (prompt4 #132). */
    private Query<?> parseSetMaxParallelWorkersQuery(String normalized) {
        String sql = normalized.trim();
        Matcher reset = RESET_MAX_PARALLEL_WORKERS_PATTERN.matcher(sql);
        if (reset.matches()) {
            return new SetMaxParallelWorkersQuery(null);
        }
        Matcher set = SET_MAX_PARALLEL_WORKERS_PATTERN.matcher(sql);
        if (set.matches()) {
            try {
                int workers = Integer.parseInt(set.group(1));
                if (workers > 0) {
                    return new SetMaxParallelWorkersQuery(workers);
                }
            } catch (NumberFormatException ignored) {
                // falls through to the syntax error below
            }
        }
        throw new SyntaxErrorException(
                "Invalid SET max_parallel_workers syntax: expected a positive integer");
    }

    /**
     * Parses {@code CREATE TENANT <name> SNI '<host>' KEYSTORE '<path>'
     * [PASSWORD '<password>']} (prompt4 #36). Names/paths are taken from the
     * original text so their case is preserved; the normalized form has
     * already been uppercased.
     */
    private Query<?> parseCreateTenantQuery(String original) {
        Matcher m = CREATE_TENANT_PATTERN.matcher(original.trim());
        if (!m.matches()) {
            throw new SyntaxErrorException("Invalid CREATE TENANT syntax: expected "
                    + "CREATE TENANT <name> SNI '<hostname>' KEYSTORE '<path>' [PASSWORD '<password>']");
        }
        String password = m.group(4) == null ? "" : m.group(4);
        return new CreateTenantQuery(unquoteIdentifier(m.group(1)), m.group(2), m.group(3), password);
    }

    /** Parses {@code DROP TENANT <name>} (prompt4 #36). */
    private Query<?> parseDropTenantQuery(String original) {
        Matcher m = DROP_TENANT_PATTERN.matcher(original.trim());
        if (!m.matches()) {
            throw new SyntaxErrorException("Invalid DROP TENANT syntax: expected DROP TENANT <name>");
        }
        return new DropTenantQuery(unquoteIdentifier(m.group(1)));
    }

    /** Parses {@code CREATE REPLICATION SLOT <name>} (prompt4 #59). */
    private Query<?> parseCreateReplicationSlotQuery(String original) {
        Matcher m = CREATE_REPLICATION_SLOT_PATTERN.matcher(original.trim());
        if (!m.matches()) {
            throw new SyntaxErrorException("Invalid CREATE REPLICATION SLOT syntax: expected CREATE REPLICATION SLOT <name>");
        }
        return new CreateReplicationSlotQuery(unquoteIdentifier(m.group(1)));
    }

    /** Parses {@code DROP REPLICATION SLOT <name>} (prompt4 #59). */
    private Query<?> parseDropReplicationSlotQuery(String original) {
        Matcher m = DROP_REPLICATION_SLOT_PATTERN.matcher(original.trim());
        if (!m.matches()) {
            throw new SyntaxErrorException("Invalid DROP REPLICATION SLOT syntax: expected DROP REPLICATION SLOT <name>");
        }
        return new DropReplicationSlotQuery(unquoteIdentifier(m.group(1)));
    }

    /** Parses {@code CREATE PUBLICATION <name> [FOR TABLE table1, table2] [WITH (conflict_resolution = error|skip|replace)]} (prompt4 #61). */
    private Query<?> parseCreatePublicationQuery(String original) {
        Matcher m = CREATE_PUBLICATION_PATTERN.matcher(original.trim());
        if (!m.matches()) {
            throw new SyntaxErrorException("Invalid CREATE PUBLICATION syntax: expected CREATE PUBLICATION <name> [FOR TABLE table1, table2] [WITH (conflict_resolution = error|skip|replace)]");
        }
        
        String name = unquoteIdentifier(m.group(1));
        String tablesPart = m.group(2);
        String conflictResolution = m.group(3);
        
        Set<String> tables = new HashSet<>();
        if (tablesPart != null && !tablesPart.trim().isEmpty()) {
            String[] tableNames = tablesPart.split("\\s*,\\s*");
            for (String tableName : tableNames) {
                tables.add(unquoteIdentifier(tableName.trim()));
            }
        }
        
        Publication.ConflictResolutionStrategy strategy = Publication.ConflictResolutionStrategy.ERROR;
        if (conflictResolution != null) {
            strategy = Publication.ConflictResolutionStrategy.valueOf(conflictResolution.toUpperCase());
        }
        
        Publication publication;
        if (tables.isEmpty()) {
            publication = new Publication(name, strategy);
        } else {
            publication = new Publication(name, tables, strategy);
        }
        
        return new CreatePublicationQuery(publication);
    }

    /** Parses {@code CREATE SUBSCRIPTION <name> TO PUBLICATION <pub_name> CONNECTION '<host:port>' [WITH (conflict_resolution = error|skip|replace)]} (prompt4 #61). */
    private Query<?> parseCreateSubscriptionQuery(String original) {
        Matcher m = CREATE_SUBSCRIPTION_PATTERN.matcher(original.trim());
        if (!m.matches()) {
            throw new SyntaxErrorException("Invalid CREATE SUBSCRIPTION syntax: expected CREATE SUBSCRIPTION <name> TO PUBLICATION <pub_name> CONNECTION '<host:port>' [WITH (conflict_resolution = error|skip|replace)]");
        }
        
        String name = unquoteIdentifier(m.group(1));
        String publicationName = unquoteIdentifier(m.group(2));
        String connection = m.group(3);
        String conflictResolution = m.group(4);
        
        // Parse connection string (format: host:port)
        String[] parts = connection.split(":");
        if (parts.length != 2) {
            throw new SyntaxErrorException("Invalid connection format: expected 'host:port'");
        }
        String host = parts[0].trim();
        int port;
        try {
            port = Integer.parseInt(parts[1].trim());
        } catch (NumberFormatException e) {
            throw new SyntaxErrorException("Invalid port number: " + parts[1].trim());
        }
        
        Subscription.ConflictResolutionStrategy strategy = Subscription.ConflictResolutionStrategy.ERROR;
        if (conflictResolution != null) {
            strategy = Subscription.ConflictResolutionStrategy.valueOf(conflictResolution.toUpperCase());
        }
        
        return new CreateSubscriptionQuery(name, publicationName, host, port, strategy);
    }

    /** Parses {@code DROP PUBLICATION <name>} (prompt4 #61). */
    private Query<?> parseDropPublicationQuery(String original) {
        Matcher m = DROP_PUBLICATION_PATTERN.matcher(original.trim());
        if (!m.matches()) {
            throw new SyntaxErrorException("Invalid DROP PUBLICATION syntax: expected DROP PUBLICATION <name>");
        }
        return new DropPublicationQuery(unquoteIdentifier(m.group(1)));
    }

    /** Parses {@code DROP SUBSCRIPTION <name>} (prompt4 #61). */
    private Query<?> parseDropSubscriptionQuery(String original) {
        Matcher m = DROP_SUBSCRIPTION_PATTERN.matcher(original.trim());
        if (!m.matches()) {
            throw new SyntaxErrorException("Invalid DROP SUBSCRIPTION syntax: expected DROP SUBSCRIPTION <name>");
        }
        return new DropSubscriptionQuery(unquoteIdentifier(m.group(1)));
    }

    /** Parses {@code GRANT <role> TO <user>} (prompt4 #30). */
    private Query<?> parseGrantRoleQuery(String original) {
        Matcher m = GRANT_ROLE_PATTERN.matcher(original.trim());
        if (!m.matches()) {
            throw new SyntaxErrorException("Invalid GRANT syntax: expected GRANT <role> TO <user>");
        }
        return new GrantRoleQuery(unquoteIdentifier(m.group(1)), unquoteIdentifier(m.group(2)));
    }

    /** Parses {@code GRANT <action>[, ...] [ON <table>] TO <role>} (prompt4 #32). */
    private Query<?> parseGrantQuery(String original) {
        // Prompt4 #122: column-scoped grants carry a parenthesized column list.
        Matcher columnMatcher = GRANT_COLUMN_PRIVILEGE_PATTERN.matcher(original.trim());
        if (columnMatcher.matches()) {
            String actionName = columnMatcher.group(1).toUpperCase(Locale.ROOT);
            return new ColumnGrantQuery(unquoteIdentifier(columnMatcher.group("role")),
                    Privilege.Action.valueOf(actionName),
                    unquoteIdentifier(columnMatcher.group("table")),
                    parseColumnList(columnMatcher.group("columns")));
        }
        // Try privilege grant first (has ON clause or starts with action keyword)
        Matcher m = GRANT_PRIVILEGE_PATTERN.matcher(original.trim());
        if (m.matches()) {
            String actionsStr = m.group(1);
            String tableName = m.group(2);
            String roleName = m.group(3);
            
            // Parse the full comma-separated action list
            List<Privilege.Action> actions = new ArrayList<>();
            for (String actionName : actionsStr.split("\\s*,\\s*")) {
                actions.add(Privilege.Action.valueOf(actionName.trim().toUpperCase(Locale.ROOT)));
            }
            return new GrantPrivilegeQuery(unquoteIdentifier(roleName), actions, 
                    tableName != null ? unquoteIdentifier(tableName) : "");
        }
        
        // Fall back to role grant
        return parseGrantRoleQuery(original);
    }

    /** Parses {@code REVOKE <action>[, ...] [ON <table>] FROM <role>} (prompt4 #32). */
    private Query<?> parseRevokePrivilegeQuery(String original) {
        // Prompt4 #122: column-scoped revocation mirrors the GRANT form.
        Matcher columnMatcher = REVOKE_COLUMN_PRIVILEGE_PATTERN.matcher(original.trim());
        if (columnMatcher.matches()) {
            String actionName = columnMatcher.group(1).toUpperCase(Locale.ROOT);
            return new ColumnRevokeQuery(unquoteIdentifier(columnMatcher.group("role")),
                    Privilege.Action.valueOf(actionName),
                    unquoteIdentifier(columnMatcher.group("table")),
                    parseColumnList(columnMatcher.group("columns")));
        }
        Matcher m = REVOKE_PRIVILEGE_PATTERN.matcher(original.trim());
        if (!m.matches()) {
            throw new SyntaxErrorException("Invalid REVOKE syntax: expected REVOKE <action>[, ...] [ON <table>] FROM <role>");
        }
        String actionsStr = m.group(1);
        String tableName = m.group(2);
        String roleName = m.group(3);
        
        // Parse the full comma-separated action list
        List<Privilege.Action> actions = new ArrayList<>();
        for (String actionName : actionsStr.split("\\s*,\\s*")) {
            actions.add(Privilege.Action.valueOf(actionName.trim().toUpperCase(Locale.ROOT)));
        }
        return new RevokePrivilegeQuery(unquoteIdentifier(roleName), actions, 
                tableName != null ? unquoteIdentifier(tableName) : "");
    }

    /** Parses {@code ALTER USER <name> PASSWORD '<password>'} (prompt4 #31). */
    private Query<?> parseAlterUserQuery(String original) {
        Matcher m = ALTER_USER_PATTERN.matcher(original.trim());
        if (!m.matches()) {
            throw new SyntaxErrorException(
                    "Invalid ALTER USER syntax: expected ALTER USER <name> PASSWORD '<password>'");
        }
        return new AlterUserQuery(unquoteIdentifier(m.group(1)), m.group(2));
    }

    /** Parses {@code ALTER STATUS} (prompt4 #38): copy progress of online ALTERs. */
    private Query<?> parseAlterStatusQuery(String original) {
        String cleaned = original.trim().replaceAll(";\\s*$", "");
        if (!cleaned.matches("(?i)ALTER\\s+STATUS")) {
            throw new SyntaxErrorException(
                    "Invalid ALTER STATUS syntax: expected ALTER STATUS");
        }
        return new AlterStatusQuery();
    }

    private Query<?> parseValidateConstraintQuery(String normalized) {
        Matcher matcher = VALIDATE_CONSTRAINT_PATTERN.matcher(normalized.trim());
        if (!matcher.matches()) {
            throw new SyntaxErrorException(
                    "Invalid VALIDATE CONSTRAINT syntax: expected VALIDATE CONSTRAINT <name>");
        }
        return new ValidateConstraintQuery(null, unquoteIdentifier(matcher.group("name")));
    }

    /**
     * Dispatcher for {@code ALTER TABLE} (prompt4 #39): routes to the ADD COLUMN
     * or DROP COLUMN parser based on the action keyword.
     */
    private Query<?> parseAlterTableStatement(String original) {
        String cleaned = original.trim().replaceAll(";\\s*$", "");
        java.util.regex.Matcher rls = ALTER_RLS_PATTERN.matcher(cleaned);
        if (rls.matches()) {
            return new AlterTableRlsQuery(unquoteIdentifier(rls.group("table")),
                    rls.group("action").equalsIgnoreCase("ENABLE"));
        }
        java.util.regex.Matcher validate = ALTER_VALIDATE_CONSTRAINT_PATTERN.matcher(cleaned);
        if (validate.matches()) {
            return new ValidateConstraintQuery(unquoteIdentifier(validate.group("table")),
                    unquoteIdentifier(validate.group("name")));
        }
        java.util.regex.Matcher dropConstraint = ALTER_DROP_CONSTRAINT_PATTERN.matcher(cleaned);
        if (dropConstraint.matches()) {
            String behavior = dropConstraint.group("behavior");
            boolean cascade = behavior != null && behavior.equalsIgnoreCase("CASCADE");
            return new DropConstraintQuery(unquoteIdentifier(dropConstraint.group("table")),
                    unquoteIdentifier(dropConstraint.group("name")), cascade);
        }
        java.util.regex.Matcher foreignKey = ALTER_ADD_FOREIGN_KEY_PATTERN.matcher(cleaned);
        if (foreignKey.matches()) {
            String tableName = unquoteIdentifier(foreignKey.group("table"));
            return new AlterTableAddForeignKeyQuery(
                    buildForeignKey(foreignKey.group("name"), tableName, foreignKey));
        }
        java.util.regex.Matcher check = ALTER_ADD_CHECK_PATTERN.matcher(cleaned);
        if (check.matches()) {
            String tableName = unquoteIdentifier(check.group("table"));
            return new AlterTableAddCheckConstraintQuery(new CheckConstraint(
                    check.group("name"), tableName, check.group("expr")));
        }
        java.util.regex.Matcher exchange = ALTER_EXCHANGE_PATTERN.matcher(cleaned);
        if (exchange.matches()) {
            return buildAlterExchangePartitionQuery(exchange);
        }
        java.util.regex.Matcher drop = ALTER_DROP_PATTERN.matcher(cleaned);
        if (drop.matches()) {
            return buildAlterDropColumnQuery(drop);
        }
        java.util.regex.Matcher add = ALTER_ADD_PATTERN.matcher(cleaned);
        if (add.matches()) {
            return buildAlterAddColumnQuery(add);
        }
        throw new SyntaxErrorException(
                "Invalid ALTER TABLE syntax: expected ALTER TABLE <t> ADD COLUMN <c> <type>"
                + " [DEFAULT <expression>] [ALGORITHM=COPY|INPLACE] [, LOCK=NONE|SHARED|EXCLUSIVE]"
                + " or ALTER TABLE <t> DROP COLUMN <c> [CASCADE|RESTRICT]"
                + " [ALGORITHM=COPY|INPLACE] [, LOCK=NONE|SHARED|EXCLUSIVE]"
                + " or ALTER TABLE <t> EXCHANGE PARTITION <p> WITH TABLE <other>"
                    + " or ALTER TABLE <t> ADD [CONSTRAINT <name>] FOREIGN KEY ... [NOT VALID]"
                    + " or ALTER TABLE <t> ADD [CONSTRAINT <name>] CHECK (<condition>)"
                    + " or ALTER TABLE <t> VALIDATE CONSTRAINT <name>"
                 + " or ALTER TABLE <t> DROP CONSTRAINT <name> [CASCADE|RESTRICT]"
                 + " or ALTER TABLE <t> ENABLE|DISABLE ROW LEVEL SECURITY");
    }

    private static final java.util.regex.Pattern ALTER_RLS_PATTERN = java.util.regex.Pattern.compile(
            "^ALTER\\s+TABLE\\s+(?<table>\"[^\"]*\"|[A-Za-z_]\\w*)"
            + "\\s+(?<action>ENABLE|DISABLE)\\s+ROW\\s+LEVEL\\s+SECURITY\\s*$",
            java.util.regex.Pattern.CASE_INSENSITIVE);

    /**
     * ADD COLUMN grammar (prompt4 #39): action clause plus an optional tail of
     * {@code KEY=VALUE} options (ALGORITHM=, LOCK=) separated by commas and/or
     * spaces in any order. Possessive quantifiers avoid catastrophic
     * backtracking (S5998).
     */
    private static final java.util.regex.Pattern ALTER_ADD_PATTERN = java.util.regex.Pattern.compile(
            "^ALTER\\s+TABLE\\s+(?<table>[^\\s,]+)\\s+ADD\\s+COLUMN\\s+(?<column>[^\\s,]+)"
            + "\\s+(?<type>[A-Za-z_]+)(?<opts>.*)$",
            java.util.regex.Pattern.CASE_INSENSITIVE);

    /** DROP COLUMN grammar (#39; CASCADE/RESTRICT since #149) plus optional KEY=VALUE options. */
    private static final java.util.regex.Pattern ALTER_DROP_PATTERN = java.util.regex.Pattern.compile(
            "^ALTER\\s+TABLE\\s+(?<table>[^\\s,]+)\\s+DROP\\s+COLUMN\\s+(?<column>[^\\s,]+)"
            + "(?:\\s+(?<behavior>CASCADE|RESTRICT))?(?<opts>.*)$",
            java.util.regex.Pattern.CASE_INSENSITIVE);

    /** Trailing CASCADE/RESTRICT after the ALGORITHM/LOCK options is also accepted. */
    private static final java.util.regex.Pattern ALTER_COLUMN_BEHAVIOR_TAIL_PATTERN =
            java.util.regex.Pattern.compile("\\s+(CASCADE|RESTRICT)\\s*$",
                    java.util.regex.Pattern.CASE_INSENSITIVE);

    /**
     * EXCHANGE PARTITION grammar (prompt4 #65): metadata/data swap between a
     * partition of the target table and a whole external table.
     */
    private static final java.util.regex.Pattern ALTER_EXCHANGE_PATTERN = java.util.regex.Pattern.compile(
            "^ALTER\\s+TABLE\\s+(?<table>[^\\s,]+)\\s+EXCHANGE\\s+PARTITION\\s+(?<partition>[^\\s,]+)"
            + "\\s+WITH\\s+TABLE\\s+(?<other>[^\\s,]+)\\s*;?\\s*$",
            java.util.regex.Pattern.CASE_INSENSITIVE);

    private static final Pattern ALTER_VALIDATE_CONSTRAINT_PATTERN = Pattern.compile(
            "^ALTER\\s+TABLE\\s+(?<table>[^\\s,]+)\\s+VALIDATE\\s+CONSTRAINT\\s+(?<name>[\\w\"]+)\\s*;?\\s*$",
            Pattern.CASE_INSENSITIVE);

    private static final Pattern ALTER_DROP_CONSTRAINT_PATTERN = Pattern.compile(
            "^ALTER\\s+TABLE\\s+(?<table>[^\\s,]+)\\s+DROP\\s+CONSTRAINT\\s+(?<name>[\\w\"]+)"
            + "(?:\\s+(?<behavior>CASCADE|RESTRICT))?\\s*;?\\s*$",
            Pattern.CASE_INSENSITIVE);

    private static final Pattern VALIDATE_CONSTRAINT_PATTERN = Pattern.compile(
            "^VALIDATE\\s+CONSTRAINT\\s+(?<name>[\\w\"]+)\\s*;?\\s*$", Pattern.CASE_INSENSITIVE);

    private static final Pattern ALTER_ADD_FOREIGN_KEY_PATTERN = Pattern.compile(
            "^ALTER\\s+TABLE\\s+(?<table>[^\\s,]+)\\s+ADD\\s+(?:CONSTRAINT\\s+(?<name>[\\w\"]+)\\s+)?"
            + "FOREIGN\\s+KEY\\s*\\(\\s*(?<column>[^)\\s,]+)\\s*\\)\\s*REFERENCES\\s+(?<parent>[\\w\"]+)\\s*"
            + "\\(\\s*(?<parentColumn>[^)\\s,]+)\\s*\\)(?<actions>.*)$",
            Pattern.CASE_INSENSITIVE);

    private static final Pattern ALTER_ADD_CHECK_PATTERN = Pattern.compile(
            "^ALTER\\s+TABLE\\s+(?<table>[^\\s,]+)\\s+ADD\\s+(?:CONSTRAINT\\s+(?<name>[\\w\"]+)\\s+)?"
            + "CHECK\\s*\\((?<expr>.*)\\)\\s*;?\\s*$",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

    private static final Pattern FOREIGN_KEY_DEFINITION_PATTERN = Pattern.compile(
            "(?:CONSTRAINT\\s+(?<name>[\\w\"]+)\\s+)?FOREIGN\\s+KEY\\s*\\(\\s*(?<column>[^)]+)\\s*\\)"
            + "\\s*REFERENCES\\s+(?<parent>[\\w\"]+)\\s*\\(\\s*(?<parentColumn>[^)]+)\\s*\\)(?<actions>[^,]*)",
            Pattern.CASE_INSENSITIVE);

    private static final Pattern REFERENTIAL_ACTION_PATTERN = Pattern.compile(
            "ON\\s+(?<kind>DELETE|UPDATE)\\s+(?<action>NO\\s+ACTION|RESTRICT|CASCADE|SET\\s+NULL)",
            Pattern.CASE_INSENSITIVE);

    private static final Pattern NOT_VALID_PATTERN = Pattern.compile("\\bNOT\\s+VALID\\b",
            Pattern.CASE_INSENSITIVE);

    private static ForeignKeyConstraint.ReferentialAction[] parseReferentialActions(String actions) {
        ForeignKeyConstraint.ReferentialAction delete = ForeignKeyConstraint.ReferentialAction.RESTRICT;
        ForeignKeyConstraint.ReferentialAction update = ForeignKeyConstraint.ReferentialAction.NO_ACTION;
        if (actions == null || actions.isBlank()) {
            return new ForeignKeyConstraint.ReferentialAction[]{delete, update};
        }
        String trimmed = NOT_VALID_PATTERN.matcher(actions.trim()).replaceAll("");
        Matcher matcher = REFERENTIAL_ACTION_PATTERN.matcher(trimmed);
        while (matcher.find()) {
            String token = matcher.group("action").toUpperCase(Locale.ROOT).replaceAll("\\s+", "_");
            ForeignKeyConstraint.ReferentialAction action =
                    ForeignKeyConstraint.ReferentialAction.valueOf(token);
            if (matcher.group("kind").equalsIgnoreCase("DELETE")) {
                delete = action;
            } else {
                update = action;
            }
        }
        String leftover = matcher.replaceAll("").replaceAll("[\\s,]+", "");
        if (!leftover.isEmpty()) {
            throw new SyntaxErrorException("Invalid foreign key action: " + actions);
        }
        return new ForeignKeyConstraint.ReferentialAction[]{delete, update};
    }

    private static ForeignKeyConstraint buildForeignKey(String name, String table, Matcher matcher) {
        String column = unquoteIdentifier(matcher.group("column").trim());
        String parentColumn = unquoteIdentifier(matcher.group("parentColumn").trim());
        if (column.contains(",") || parentColumn.contains(",")) {
            throw new SyntaxErrorException("Composite foreign keys are not supported yet (prompt4 #88)");
        }
        String actionText = matcher.group("actions");
        ForeignKeyConstraint.ReferentialAction[] actions = parseReferentialActions(actionText);
        boolean notValid = actionText != null && NOT_VALID_PATTERN.matcher(actionText).find();
        return new ForeignKeyConstraint(
                name, table, column, unquoteIdentifier(matcher.group("parent")), parentColumn,
                actions[0], actions[1], !notValid);
    }

    /** One {@code KEY=VALUE} ALTER option token. */
    private static final java.util.regex.Pattern ALTER_OPTION_PATTERN = java.util.regex.Pattern.compile(
            "^(?<key>[A-Za-z_]+)\\s*=\\s*(?<val>[A-Za-z_]+)$",
            java.util.regex.Pattern.CASE_INSENSITIVE);

    /** Parsed ALTER option tokens (null when the clause was absent). */
    private record AlterOptions(String algoToken, String lockToken) {}

    /** Terminator for a DEFAULT expression inside ALTER ... ADD COLUMN. */
    private static final java.util.regex.Pattern ALTER_DEFAULT_TERMINATOR_PATTERN =
            java.util.regex.Pattern.compile("^(?:ALGORITHM|LOCK)\\s*=",
                    java.util.regex.Pattern.CASE_INSENSITIVE);

    /** DEFAULT expression and the ALTER option tokens left after removing it. */
    private record AlterDefaultClause(String expression, String remainingOpts) {}

    /**
     * Splits a trailing {@code DEFAULT <expression>} clause off the ALTER
     * options tail (prompt4 #148). Quoted strings and nested parentheses are
     * respected; ALGORITHM=/LOCK= tokens terminate the expression.
     */
    private AlterDefaultClause extractAlterDefault(String opts, String sql) {
        java.util.regex.Matcher matcher = DEFAULT_OPTION_PATTERN.matcher(opts);
        if (!matcher.find() || !isOutsideQuotes(opts, matcher.start())) {
            return new AlterDefaultClause(null, opts);
        }
        int start = matcher.end();
        int end = opts.length();
        boolean singleQuote = false;
        boolean doubleQuote = false;
        int depth = 0;
        for (int i = start; i < opts.length(); i++) {
            char current = opts.charAt(i);
            if (current == '\\' && singleQuote && i + 1 < opts.length()) {
                i++;
                continue;
            }
            if (current == '\'') {
                if (singleQuote && i + 1 < opts.length() && opts.charAt(i + 1) == '\'') {
                    i++;
                } else {
                    singleQuote = !singleQuote;
                }
                continue;
            }
            if (current == '"') {
                doubleQuote = !doubleQuote;
                continue;
            }
            if (singleQuote || doubleQuote) {
                continue;
            }
            if (current == '(') {
                depth++;
            } else if (current == ')') {
                depth = Math.max(0, depth - 1);
            } else if (depth == 0 && Character.isWhitespace(current)
                    && ALTER_DEFAULT_TERMINATOR_PATTERN.matcher(opts.substring(i + 1).stripLeading()).find()) {
                end = i;
                break;
            }
        }
        String expression = opts.substring(start, end).trim();
        if (expression.isEmpty()) {
            throw new SyntaxErrorException("Empty DEFAULT expression in " + sql);
        }
        if (DEFAULT_SUBQUERY_PATTERN.matcher(expression).find()) {
            throw new SyntaxErrorException("Subqueries are not supported in DEFAULT expressions: " + sql);
        }
        return new AlterDefaultClause(expression,
                opts.substring(0, matcher.start()) + opts.substring(end));
    }

    /**
     * Parses the trailing option tokens of an ALTER TABLE statement: each token
     * must be {@code ALGORITHM=value} or {@code LOCK=value}; duplicates and
     * unknown keys are rejected.
     */
    private static AlterOptions parseAlterOptions(String opts) {
        String algo = null;
        String lock = null;
        String stripped = opts.replaceAll("[\\s,]+", " ").trim();
        if (!stripped.isEmpty()) {
            for (String part : stripped.split(" ")) {
                java.util.regex.Matcher m = ALTER_OPTION_PATTERN.matcher(part);
                if (!m.matches()) {
                    throw new SyntaxErrorException(
                            "Invalid ALTER option: " + part
                            + " (expected ALGORITHM=<name> or LOCK=<mode>)");
                }
                if (m.group("key").equalsIgnoreCase("ALGORITHM")) {
                    if (algo != null) {
                        throw new SyntaxErrorException("Duplicate ALGORITHM option");
                    }
                    algo = m.group("val");
                } else if (m.group("key").equalsIgnoreCase("LOCK")) {
                    if (lock != null) {
                        throw new SyntaxErrorException("Duplicate LOCK option");
                    }
                    lock = m.group("val");
                } else {
                    throw new SyntaxErrorException(
                            "Unknown ALTER option: " + m.group("key")
                            + " (supported: ALGORITHM, LOCK)");
                }
            }
        }
        return new AlterOptions(algo, lock);
    }

    /**
     * Resolves the ALGORITHM token: null keeps the statement default, COPY and
     * INPLACE are accepted (prompt4 #39), anything else is a syntax error.
     */
    private static diesel.schema.AlterAlgorithm resolveAlterAlgorithm(String algoToken,
                                                                      diesel.schema.AlterAlgorithm defaultAlgorithm) {
        if (algoToken == null) {
            return defaultAlgorithm;
        }
        if (algoToken.equalsIgnoreCase("COPY")) {
            return diesel.schema.AlterAlgorithm.COPY;
        }
        if (algoToken.equalsIgnoreCase("INPLACE")) {
            return diesel.schema.AlterAlgorithm.INPLACE;
        }
        throw new SyntaxErrorException(
                "Unsupported ALGORITHM: " + algoToken + " (supported: COPY, INPLACE)");
    }

    private Query<?> buildAlterExchangePartitionQuery(java.util.regex.Matcher m) {
        return new AlterTableExchangePartitionQuery(
                unquoteIdentifier(m.group("table")).toUpperCase(java.util.Locale.ROOT),
                unquoteIdentifier(m.group("partition")),
                unquoteIdentifier(m.group("other")).toUpperCase(java.util.Locale.ROOT));
    }

    private Query<?> buildAlterAddColumnQuery(java.util.regex.Matcher m) {
        String tableName = unquoteIdentifier(m.group("table"));
        String columnName = unquoteIdentifier(m.group("column"));
        String typeToken = m.group("type").toUpperCase();
        String sql = "ALTER TABLE " + tableName + " ADD COLUMN " + columnName + " " + typeToken;

        Class<?> columnType = resolveColumnJavaType(typeToken);
        AlterDefaultClause defaultClause = extractAlterDefault(m.group("opts"), sql);
        AlterOptions options = parseAlterOptions(defaultClause.remainingOpts());
        diesel.schema.AlterAlgorithm algorithm =
                resolveAlterAlgorithm(options.algoToken(), diesel.schema.AlterAlgorithm.DEFAULT);
        diesel.schema.AlterLockMode lockMode =
                diesel.schema.AlterLockMode.fromToken(options.lockToken());
        String defaultExpression = defaultClause.expression();
        if (defaultExpression != null) {
            validateDefaultExpressions(Map.of(columnName, defaultExpression),
                    Map.of(columnName, columnType));
        }

        return new AlterTableAddColumnQuery(tableName, columnName, columnType, algorithm, lockMode,
                defaultExpression);
    }

    private Query<?> buildAlterDropColumnQuery(java.util.regex.Matcher m) {
        String tableName = unquoteIdentifier(m.group("table"));
        String columnName = unquoteIdentifier(m.group("column"));
        String behavior = m.group("behavior");
        String opts = m.group("opts");
        java.util.regex.Matcher tail = ALTER_COLUMN_BEHAVIOR_TAIL_PATTERN.matcher(opts);
        if (tail.find()) {
            if (behavior == null) {
                behavior = tail.group(1);
            }
            opts = opts.substring(0, tail.start());
        }
        AlterOptions options = parseAlterOptions(opts);
        // DROP defaults to INPLACE (the online path, MySQL 8 semantics).
        diesel.schema.AlterAlgorithm algorithm =
                resolveAlterAlgorithm(options.algoToken(), diesel.schema.AlterAlgorithm.INPLACE);
        diesel.schema.AlterLockMode lockMode =
                diesel.schema.AlterLockMode.fromToken(options.lockToken());
        boolean cascade = behavior != null && behavior.equalsIgnoreCase("CASCADE");

        return new AlterTableDropColumnQuery(tableName, columnName, algorithm, lockMode, cascade);
    }

    private Query<Void> parseCreateIndexQuery(String normalized, Database database) {
        String[] parts = normalized.split(SqlKeywords.ON);
        if (parts.length != 2) {
            throw new SyntaxErrorException("Invalid CREATE INDEX query format");
        }
        String tableAndColumn = parts[1].trim();
        int open = tableAndColumn.indexOf('(');
        int close = matchingParenthesis(tableAndColumn, open);
        String tableName = tableAndColumn.substring(0, open).trim();

        String indexExpression = tableAndColumn.substring(open + 1, close).trim();
        Matcher call = EXPRESSION_INDEX_CALL.matcher(indexExpression);
        if (call.matches()) {
            String functionName = call.group(1);
            String sourceColumn = call.group(2).toUpperCase(Locale.ROOT);
            SqlFunction function = resolveIndexedFunction(database, tableName, functionName, sourceColumn);
            if (function != null) {
                return new CreateExpressionIndexQuery(tableName, function, sourceColumn);
            }
        }

        // Prompt4 #138: INCLUDE is the SQL-standard spelling of the legacy COVERING
        // clause. Both forms create the same CoveringBTreeIndex (INCLUDE columns are
        // kept off the B-tree navigation path).
        String upperClauseText = tableAndColumn.toUpperCase(Locale.ROOT);
        String includeKeyword = null;
        int includeIdx = -1;
        for (String keyword : new String[]{SqlKeywords.INCLUDE, SqlKeywords.COVERING}) {
            int idx = upperClauseText.indexOf(keyword);
            if (idx >= 0 && (includeIdx < 0 || idx < includeIdx)) {
                includeIdx = idx;
                includeKeyword = keyword;
            }
        }
        if (includeKeyword != null) {
            String beforeInclude = tableAndColumn.substring(0, includeIdx).trim();
            String afterInclude = tableAndColumn.substring(includeIdx + includeKeyword.length()).trim();

            String indexColumn = beforeInclude.substring(
                    beforeInclude.indexOf("(") + 1, beforeInclude.indexOf(")")).trim();

            String coverPart = afterInclude.substring(
                    afterInclude.indexOf("(") + 1, afterInclude.indexOf(")")).trim();
            String[] coverColNames = coverPart.split(",");
            List<String> coverColumns = new ArrayList<>();
            for (String c : coverColNames) {
                coverColumns.add(c.trim());
            }
            return new CreateCoveringIndexQuery(tableName, indexColumn, coverColumns);
        }

        String columnsPart = tableAndColumn.substring(open + 1, close).trim();
        String[] columnNames = columnsPart.split(",");
        if (columnNames.length == 1) {
            return new CreateIndexQuery(tableName, columnNames[0].trim());
        } else {
            List<String> columns = new ArrayList<>();
            for (String c : columnNames) {
                columns.add(c.trim());
            }
            return new CreateCompositeIndexQuery(tableName, columns);
        }
    }

    private static int matchingParenthesis(String text, int open) {
        if (open < 0) {
            throw new SyntaxErrorException("Invalid CREATE INDEX query format");
        }
        int depth = 0;
        for (int i = open; i < text.length(); i++) {
            char ch = text.charAt(i);
            if (ch == '(') {
                depth++;
            } else if (ch == ')' && --depth == 0) {
                return i;
            }
        }
        throw new SyntaxErrorException("Invalid CREATE INDEX query format");
    }

    private SqlFunction resolveIndexedFunction(Database database, String tableName,
                                               String functionName, String sourceColumn) {
        if (database == null || !database.getFunctionRegistry().hasFunction(functionName)) {
            return null;
        }
        Table table = database.findTable(tableName);
        Class<?> argumentType = table == null
                ? Object.class : table.getColumnTypes().get(sourceColumn);
        if (argumentType == null) {
            argumentType = Object.class;
        }
        SqlFunction function;
        try {
            function = database.getFunctionRegistry().resolve(functionName, List.of(argumentType));
        } catch (FunctionNotFoundException e) {
            throw new IllegalArgumentException("No matching IMMUTABLE function for index expression: "
                    + functionName + "(" + sourceColumn + ")", e);
        }
        if (!FunctionInliningRewriter.isInlinable(function)) {
            throw new IllegalArgumentException("Index expression requires an IMMUTABLE function: " + function.key());
        }
        return function;
    }

    private Query<Void> parseCreateFtsIndexQuery(String normalized) {
        String[] parts = normalized.split(SqlKeywords.ON);
        if (parts.length != 2) {
            throw new SyntaxErrorException("Invalid CREATE FTS INDEX query format");
        }
        String tableAndColumn = parts[1].trim();
        int open = tableAndColumn.indexOf('(');
        int close = tableAndColumn.indexOf(')');
        if (open < 0 || close < open) {
            throw new SyntaxErrorException("Invalid CREATE FTS INDEX query format");
        }
        String tableName = tableAndColumn.substring(0, open).trim();
        String columnName = tableAndColumn.substring(open + 1, close).trim();
        if (tableName.isEmpty() || columnName.isEmpty()) {
            throw new SyntaxErrorException("Invalid CREATE FTS INDEX query format");
        }
        Language language = Language.EN;
        String tail = tableAndColumn.substring(close + 1).trim();
        if (!tail.isEmpty()) {
            if (!tail.toUpperCase(Locale.ROOT).startsWith(SqlKeywords.LANGUAGE)) {
                throw new SyntaxErrorException("Invalid CREATE FTS INDEX option: " + tail);
            }
            language = Language.from(tail.substring(SqlKeywords.LANGUAGE.length()).trim());
        }
        return new CreateFtsIndexQuery(tableName, columnName, language);
    }

    private Query<Void> parseCreateGinIndexQuery(String normalized) {
        String[] parts = normalized.split("(?i)\\bON\\b", 2);
        if (parts.length != 2) {
            throw new SyntaxErrorException("Invalid CREATE GIN INDEX query format");
        }
        String tableAndColumn = parts[1].trim();
        int open = tableAndColumn.indexOf('(');
        int close = tableAndColumn.indexOf(')');
        if (open < 0 || close < open) {
            throw new SyntaxErrorException("Invalid CREATE GIN INDEX query format");
        }
        String tableName = tableAndColumn.substring(0, open).trim();
        String columnName = tableAndColumn.substring(open + 1, close).trim();
        if (tableName.isEmpty() || columnName.isEmpty()) {
            throw new SyntaxErrorException("Invalid CREATE GIN INDEX query format");
        }
        String tail = tableAndColumn.substring(close + 1).trim();
        if (!tail.isEmpty()) {
            throw new SyntaxErrorException("Invalid CREATE GIN INDEX option: " + tail);
        }
        return new CreateGinIndexQuery(tableName, columnName);
    }

    private Query<Void> parseCreateHashIndexQuery(String normalized) {
        String[] parts = normalized.split(SqlKeywords.ON);
        if (parts.length != 2) {
            throw new IllegalArgumentException("Invalid CREATE HASH INDEX query format");
        }
        String tableAndColumn = parts[1].trim();
        String tableName = tableAndColumn.substring(0, tableAndColumn.indexOf("(")).trim();
        String columnName = tableAndColumn.substring(tableAndColumn.indexOf("(") + 1, tableAndColumn.indexOf(")")).trim();
        return new CreateHashIndexQuery(tableName, columnName);
    }

    private Query<Void> parseCreateBitmapIndexQuery(String normalized) {
        String[] parts = normalized.split(SqlKeywords.ON);
        if (parts.length != 2) {
            throw new SyntaxErrorException("Invalid CREATE BITMAP INDEX query format");
        }
        String tableAndColumn = parts[1].trim();
        int open = tableAndColumn.indexOf('(');
        int close = tableAndColumn.indexOf(')');
        if (open < 0 || close < open) {
            throw new SyntaxErrorException("Invalid CREATE BITMAP INDEX query format");
        }
        String tableName = tableAndColumn.substring(0, open).trim();
        String columnName = tableAndColumn.substring(open + 1, close).trim();
        if (tableName.isEmpty() || columnName.isEmpty()) {
            throw new SyntaxErrorException("Invalid CREATE BITMAP INDEX query format");
        }
        String indexName = null;
        Matcher nameMatcher = Pattern
                .compile("(?i)^CREATE\\s+BITMAP\\s+INDEX\\s+(.+)$").matcher(parts[0].trim());
        if (nameMatcher.matches()) {
            indexName = unquoteIdentifier(nameMatcher.group(1).trim());
        }
        return new CreateBitmapIndexQuery(tableName, columnName, indexName);
    }

    private Query<Void> parseCreateUniqueIndexQuery(String normalized) {
        String[] parts = normalized.split(SqlKeywords.ON);
        if (parts.length != 2) {
            throw new IllegalArgumentException("Invalid CREATE UNIQUE INDEX query format");
        }
        String tableAndColumn = parts[1].trim();
        String tableName = tableAndColumn.substring(0, tableAndColumn.indexOf("(")).trim();
        String columnName = tableAndColumn.substring(tableAndColumn.indexOf("(") + 1, tableAndColumn.indexOf(")")).trim();
        String indexName = null;
        String declaration = parts[0].trim();
        java.util.regex.Matcher nameMatcher = java.util.regex.Pattern
                .compile("(?i)^CREATE\\s+UNIQUE\\s+INDEX\\s+(.+)$").matcher(declaration);
        if (nameMatcher.matches()) {
            indexName = unquoteIdentifier(nameMatcher.group(1).trim());
        }
        return new CreateUniqueIndexQuery(tableName, columnName, indexName);
    }

    private Query<Void> parseCreateUniqueDurableClusteredIndexQuery(String normalized) {
        String[] parts = normalized.split(SqlKeywords.ON);
        if (parts.length != 2) {
            throw new IllegalArgumentException("Invalid CREATE UNIQUE CLUSTERED INDEX query format");
        }
        String tableAndColumn = parts[1].trim();
        String tableName = tableAndColumn.substring(0, tableAndColumn.indexOf("(")).trim();
        String columnName = tableAndColumn.substring(tableAndColumn.indexOf("(") + 1, tableAndColumn.indexOf(")")).trim();
        return new CreateUniqueClusteredIndexQuery(tableName, columnName);
    }

    private Query<?> parseCreateMaterializedViewQuery(String original) {
        String normalized = toUpperCasePreservingQuotedIdentifiers(original.trim());
        if (normalized == null || !normalized.startsWith(SqlKeywords.CREATE_MATERIALIZED_VIEW)) {
            throw new IllegalArgumentException("Invalid CREATE MATERIALIZED VIEW query");
        }
        int pos = skipWhitespace(normalized, SqlKeywords.CREATE_MATERIALIZED_VIEW.length());
        int nameEnd = parseMaterializedViewNameEnd(normalized, pos);
        if (nameEnd <= pos) {
            throw new IllegalArgumentException("Missing materialized view name");
        }
        String viewName = unquoteIdentifier(original.substring(pos, nameEnd));
        pos = skipWhitespace(normalized, nameEnd);
        RefreshPolicy policy = RefreshPolicy.MANUAL;
        String refreshInterval = null;
        if (matchesMvKeyword(normalized, pos, SqlKeywords.REFRESH)) {
            int policyPos = skipWhitespace(normalized, pos + SqlKeywords.REFRESH.length());
            if (matchesMvKeyword(normalized, policyPos, SqlKeywords.ON_COMMIT)) {
                policy = RefreshPolicy.ON_COMMIT;
                policyPos += SqlKeywords.ON_COMMIT.length();
            } else if (matchesMvKeyword(normalized, policyPos, SqlKeywords.EVERY)) {
                policy = RefreshPolicy.EVERY;
                policyPos = skipWhitespace(normalized, policyPos + SqlKeywords.EVERY.length());
                if (policyPos >= original.length() || original.charAt(policyPos) != '\'') {
                    throw new IllegalArgumentException("REFRESH EVERY requires a quoted interval literal");
                }
                int quoteEnd = original.indexOf('\'', policyPos + 1);
                if (quoteEnd < 0) {
                    throw new IllegalArgumentException("Unterminated REFRESH EVERY interval literal");
                }
                refreshInterval = original.substring(policyPos + 1, quoteEnd);
                RefreshInterval.toMillis(refreshInterval);
                policyPos = quoteEnd + 1;
            } else {
                throw new IllegalArgumentException("Expected ON COMMIT or EVERY after REFRESH");
            }
            pos = skipWhitespace(normalized, policyPos);
        }
        if (!normalized.regionMatches(pos, SqlKeywords.AS, 0, SqlKeywords.AS.length())
                || (pos + SqlKeywords.AS.length() < normalized.length()
                    && !Character.isWhitespace(normalized.charAt(pos + SqlKeywords.AS.length())))) {
            throw new IllegalArgumentException("CREATE MATERIALIZED VIEW requires AS SELECT");
        }
        pos = skipWhitespace(normalized, pos + SqlKeywords.AS.length());
        String selectSql = stripTrailingSemicolon(original.substring(pos).trim());
        if (!toUpperCasePreservingQuotedIdentifiers(selectSql).startsWith(SqlKeywords.SELECT)) {
            throw new IllegalArgumentException("CREATE MATERIALIZED VIEW requires a SELECT statement");
        }
        return new CreateMaterializedViewQuery(viewName, selectSql, policy, refreshInterval);
    }

    private static final java.util.regex.Pattern CREATE_POLICY_PATTERN = java.util.regex.Pattern.compile(
            "^CREATE\\s+POLICY\\s+(?<name>\"[^\"]*\"|[A-Za-z_]\\w*)"
            + "\\s+ON\\s+(?<table>\"[^\"]*\"|[A-Za-z_]\\w*)"
            + "(?:\\s+AS\\s+(?<kindBefore>PERMISSIVE|RESTRICTIVE))?"
            + "(?:\\s+FOR\\s+(?<command>SELECT|INSERT|UPDATE|DELETE|ALL))?"
            + "(?:\\s+AS\\s+(?<kindAfter>PERMISSIVE|RESTRICTIVE))?"
            + "\\s+USING\\s*\\((?<expr>.*)\\)\\s*$",
            java.util.regex.Pattern.CASE_INSENSITIVE | java.util.regex.Pattern.DOTALL);

    private static final java.util.regex.Pattern DROP_POLICY_PATTERN = java.util.regex.Pattern.compile(
            "^DROP\\s+POLICY\\s+(?<name>\"[^\"]*\"|[A-Za-z_]\\w*)"
            + "\\s+ON\\s+(?<table>\"[^\"]*\"|[A-Za-z_]\\w*)\\s*$",
            java.util.regex.Pattern.CASE_INSENSITIVE);

    private Query<?> parseCreatePolicyQuery(String original) {
        Matcher matcher = CREATE_POLICY_PATTERN.matcher(stripTrailingSemicolon(original.trim()));
        if (!matcher.matches()) {
            throw new SyntaxErrorException("Invalid CREATE POLICY syntax: expected CREATE POLICY <name> ON <table> "
                    + "[AS PERMISSIVE|RESTRICTIVE] [FOR SELECT|INSERT|UPDATE|DELETE|ALL] USING (<condition>)");
        }
        if (matcher.group("kindBefore") != null && matcher.group("kindAfter") != null) {
            throw new SyntaxErrorException("CREATE POLICY accepts AS PERMISSIVE|RESTRICTIVE only once");
        }
        String expression = matcher.group("expr").trim();
        if (expression.isEmpty()) {
            throw new SyntaxErrorException("CREATE POLICY requires a non-empty USING condition");
        }
        String kindValue = matcher.group("kindBefore") != null
                ? matcher.group("kindBefore") : matcher.group("kindAfter");
        String commandValue = matcher.group("command") == null ? "ALL" : matcher.group("command");
        return new CreatePolicyQuery(unquoteIdentifier(matcher.group("name")),
                unquoteIdentifier(matcher.group("table")),
                RowLevelSecurityPolicy.parseCommand(commandValue), expression,
                RowLevelSecurityPolicy.parseKind(kindValue));
    }

    private Query<?> parseDropPolicyQuery(String original) {
        Matcher matcher = DROP_POLICY_PATTERN.matcher(stripTrailingSemicolon(original.trim()));
        if (!matcher.matches()) {
            throw new SyntaxErrorException("Invalid DROP POLICY syntax: expected DROP POLICY <name> ON <table>");
        }
        return new DropPolicyQuery(unquoteIdentifier(matcher.group("name")),
                unquoteIdentifier(matcher.group("table")));
    }

    private static List<String> parseColumnList(String text) {
        List<String> columns = new ArrayList<>();
        for (String item : text.split("\\s*,\\s*")) {
            if (item.isBlank()) {
                throw new SyntaxErrorException("Invalid column list: empty column name");
            }
            columns.add(unquoteIdentifier(item.trim()).toUpperCase(Locale.ROOT));
        }
        return List.copyOf(columns);
    }

    private Query<?> parseCreateMaskingPolicyQuery(String original) {
        Matcher matcher = CREATE_MASKING_POLICY_PATTERN.matcher(stripTrailingSemicolon(original.trim()));
        if (!matcher.matches()) {
            throw new SyntaxErrorException("Invalid CREATE MASKING POLICY syntax: expected "
                    + "CREATE MASKING POLICY <name> ON <table> COLUMN <col> USING (<case expression>)");
        }
        String expression = matcher.group("expression").trim();
        try {
            // Validate early so malformed CASE expressions fail at parse time.
            new MaskingPolicy("validation", "validation", "validation", expression);
        } catch (IllegalArgumentException invalid) {
            throw new SyntaxErrorException("Invalid masking expression: " + invalid.getMessage());
        }
        return new CreateMaskingPolicyQuery(unquoteIdentifier(matcher.group("name")),
                unquoteIdentifier(matcher.group("table")),
                unquoteIdentifier(matcher.group("column")).toUpperCase(Locale.ROOT), expression);
    }

    private Query<?> parseCreateViewQuery(String original) {
        String normalized = toUpperCasePreservingQuotedIdentifiers(original.trim());
        boolean orReplace = normalized != null
                && normalized.startsWith(SqlKeywords.CREATE_OR_REPLACE_VIEW);
        String keyword = orReplace ? SqlKeywords.CREATE_OR_REPLACE_VIEW : SqlKeywords.CREATE_VIEW;
        if (normalized == null || !normalized.startsWith(keyword)) {
            throw new IllegalArgumentException("Invalid CREATE VIEW query");
        }
        int pos = skipWhitespace(normalized, keyword.length());
        int nameEnd = parseMaterializedViewNameEnd(normalized, pos);
        if (nameEnd <= pos) {
            throw new IllegalArgumentException("Missing view name");
        }
        String viewName = unquoteIdentifier(original.substring(pos, nameEnd));
        pos = skipWhitespace(normalized, nameEnd);
        if (!normalized.regionMatches(pos, SqlKeywords.AS, 0, SqlKeywords.AS.length())
                || (pos + SqlKeywords.AS.length() < normalized.length()
                    && !Character.isWhitespace(normalized.charAt(pos + SqlKeywords.AS.length())))) {
            throw new IllegalArgumentException("CREATE VIEW requires AS SELECT");
        }
        pos = skipWhitespace(normalized, pos + SqlKeywords.AS.length());
        String selectSql = stripTrailingSemicolon(original.substring(pos).trim());
        String upperSelect = toUpperCasePreservingQuotedIdentifiers(selectSql);
        if (upperSelect == null || !upperSelect.startsWith(SqlKeywords.SELECT)) {
            throw new IllegalArgumentException("CREATE VIEW requires a SELECT statement");
        }
        return new CreateViewQuery(viewName, selectSql, orReplace);
    }

    private Query<?> parseCreateTriggerQuery(String original) {
        Matcher matcher = CREATE_TRIGGER_PATTERN.matcher(original.trim());
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Invalid CREATE TRIGGER query: " + original);
        }
        String name = unquoteIdentifier(matcher.group(1));
        Trigger.Timing timing = Trigger.Timing.valueOf(matcher.group(2).toUpperCase(Locale.ROOT));
        EnumSet<Trigger.Event> events = EnumSet.noneOf(Trigger.Event.class);
        for (String eventText : TRIGGER_EVENT_SEPARATOR.split(matcher.group(3))) {
            Trigger.Event event = Trigger.Event.valueOf(eventText.trim().toUpperCase(Locale.ROOT));
            if (!events.add(event)) {
                throw new IllegalArgumentException("Duplicate trigger event: " + event);
            }
        }
        Trigger.Granularity granularity = Trigger.Granularity.valueOf(
                matcher.group(5).toUpperCase(Locale.ROOT));
        if (granularity == Trigger.Granularity.ROW
                && timing == Trigger.Timing.BEFORE && events.contains(Trigger.Event.DELETE)) {
            throw new IllegalArgumentException("BEFORE DELETE row triggers are not supported");
        }
        String tableName = unquoteIdentifier(matcher.group(4));
        int priority = 0;
        if (matcher.group(6) != null) {
            try {
                priority = Integer.parseInt(matcher.group(6));
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Invalid trigger priority: " + matcher.group(6), e);
            }
        }
        String body = stripTrailingSemicolon(matcher.group(7).trim());
        if (granularity == Trigger.Granularity.STATEMENT
                && TRIGGER_ROW_REFERENCE.matcher(body).find()) {
            throw new IllegalArgumentException(
                    "Statement-level triggers cannot reference OLD or NEW rows");
        }
        String upperBody = toUpperCasePreservingQuotedIdentifiers(body);
        if (upperBody == null || !(upperBody.startsWith(SqlKeywords.SELECT)
                || upperBody.startsWith(SqlKeywords.INSERT_INTO)
                || upperBody.startsWith(SqlKeywords.UPDATE)
                || upperBody.startsWith(SqlKeywords.DELETE))) {
            throw new IllegalArgumentException(
                    "CREATE TRIGGER body must be one SELECT, INSERT, UPDATE or DELETE statement");
        }
        return new CreateTriggerQuery(name, tableName, events, body, timing, priority, granularity);
    }

    private Query<?> parseDropTriggerQuery(String original) {
        Matcher matcher = DROP_TRIGGER_PATTERN.matcher(original.trim());
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Invalid DROP TRIGGER query: " + original);
        }
        String tableName = matcher.group(2) == null ? null : unquoteIdentifier(matcher.group(2));
        return new DropTriggerQuery(unquoteIdentifier(matcher.group(1)), tableName,
                original.toUpperCase(Locale.ROOT).contains("IF EXISTS"));
    }

    private Query<?> parseRefreshMaterializedViewQuery(String original) {
        String normalized = toUpperCasePreservingQuotedIdentifiers(original.trim());
        if (normalized == null || !normalized.startsWith(SqlKeywords.REFRESH_MATERIALIZED_VIEW)) {
            throw new IllegalArgumentException("Invalid REFRESH MATERIALIZED VIEW query");
        }
        int pos = skipWhitespace(normalized, SqlKeywords.REFRESH_MATERIALIZED_VIEW.length());
        int nameEnd = parseMaterializedViewNameEnd(normalized, pos);
        if (nameEnd <= pos) {
            throw new IllegalArgumentException("Missing materialized view name");
        }
        String viewName = unquoteIdentifier(original.substring(pos, nameEnd));
        String rest = stripTrailingSemicolon(normalized.substring(nameEnd).trim());
        boolean concurrent = false;
        if (matchesMvKeyword(rest, 0, SqlKeywords.CONCURRENTLY)
                && rest.length() == SqlKeywords.CONCURRENTLY.length()) {
            concurrent = true;
        } else if (!rest.isEmpty()) {
            throw new IllegalArgumentException("Unexpected text after REFRESH MATERIALIZED VIEW: " + rest);
        }
        return new RefreshMaterializedViewQuery(viewName, concurrent);
    }

    /** Case-sensitive keyword match with an identifier boundary (MV clauses). */
    private static boolean matchesMvKeyword(String text, int pos, String keyword) {
        if (pos < 0 || !text.regionMatches(pos, keyword, 0, keyword.length())) {
            return false;
        }
        int after = pos + keyword.length();
        return after == text.length()
                || (!Character.isLetterOrDigit(text.charAt(after)) && text.charAt(after) != '_');
    }

    private static int parseMaterializedViewNameEnd(String normalized, int start) {
        if (start >= normalized.length()) {
            return start;
        }
        if (normalized.charAt(start) == '"') {
            int pos = start + 1;
            while (pos < normalized.length()) {
                if (normalized.charAt(pos) == '"') {
                    if (pos + 1 < normalized.length() && normalized.charAt(pos + 1) == '"') {
                        pos += 2;
                        continue;
                    }
                    return pos + 1;
                }
                pos++;
            }
            return normalized.length();
        }
        int pos = start;
        while (pos < normalized.length()) {
            char c = normalized.charAt(pos);
            if (!(Character.isLetterOrDigit(c) || c == '_' || c == '$')) {
                break;
            }
            pos++;
        }
        return pos;
    }

    private static String stripTrailingSemicolon(String sql) {
        String result = sql.trim();
        while (result.endsWith(";")) {
            result = result.substring(0, result.length() - 1).trim();
        }
        return result;
    }

    private Query<Void> parseCreateTypeQuery(String original) {
        Matcher matcher = CREATE_TYPE_PATTERN.matcher(original.trim());
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Invalid CREATE TYPE syntax: " + original);
        }
        String name = unquoteIdentifier(matcher.group(1));
        List<String> labels = EnumType.parseLabels("(" + matcher.group(2) + ")");
        return new CreateTypeQuery(name, labels);
    }

    private Query<Void> parseCreateTablespaceQuery(String original) {
        Matcher matcher = CREATE_TABLESPACE_PATTERN.matcher(stripTrailingSemicolon(original));
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Invalid CREATE TABLESPACE syntax: " + original);
        }
        String name = unquoteIdentifier(matcher.group(1));
        String location = unquoteSqlLiteral(matcher.group(2));
        String algorithm = unquoteSqlLiteral(matcher.group(3));
        if (algorithm != null) {
            algorithm = algorithm.toUpperCase(java.util.Locale.ROOT);
            if (!EncryptionPolicy.ALGORITHM_AES_GCM.equals(algorithm)
                    && !EncryptionPolicy.ALGORITHM_NONE.equals(algorithm)) {
                throw new IllegalArgumentException("Unsupported tablespace encryption algorithm: " + algorithm);
            }
        }
        return new CreateTablespaceQuery(name, location, algorithm, algorithm != null);
    }

    private static String unquoteSqlLiteral(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        if (trimmed.length() >= 2 && trimmed.startsWith("'") && trimmed.endsWith("'")) {
            return trimmed.substring(1, trimmed.length() - 1).replace("''", "'");
        }
        return trimmed;
    }

    private Query<Void> parseCreateFunctionQuery(String original) {
        Matcher matcher = CREATE_FUNCTION_PATTERN.matcher(original.trim());
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Invalid CREATE FUNCTION syntax: " + original);
        }
        Matcher language = Pattern.compile("(?i)\\bLANGUAGE\\s+(\\w+)").matcher(original);
        if (language.find() && !"SQL".equalsIgnoreCase(language.group(1))) {
            throw new IllegalArgumentException("Only LANGUAGE SQL functions are supported: " + original);
        }
        String name = unquoteIdentifier(matcher.group(1));
        List<String> names = new ArrayList<>();
        List<Class<?>> types = new ArrayList<>();
        Map<String, DefaultArgument> defaults = new LinkedHashMap<>();
        String arguments = matcher.group(2).trim();
        if (!arguments.isEmpty()) {
            List<String> parts = splitTopLevelComma(arguments);
            for (int i = 0; i < parts.size(); i++) {
                String part = parts.get(i).trim();
                Matcher defaultClause = FUNCTION_DEFAULT_CLAUSE.matcher(part);
                String defaultText = defaultClause.find() ? part.substring(defaultClause.end()).trim() : null;
                String declaration = defaultText == null ? part : part.substring(0, defaultClause.start()).trim();
                Matcher argument = FUNCTION_ARGUMENT_PATTERN.matcher(declaration);
                if (!argument.matches()) {
                    throw new IllegalArgumentException("Invalid function argument: " + part);
                }
                String argumentName = argument.group(1) == null
                        ? "ARG" + (i + 1) : unquoteIdentifier(argument.group(1));
                names.add(argumentName);
                types.add(resolveFunctionType(argument.group(2)));
                if (defaultText != null) {
                    defaults.put(argumentName, DefaultArgument.parse(defaultText));
                }
            }
        }
        String returns = matcher.group(3).trim();
        List<SqlFunction.ReturnColumn> returnColumns = new ArrayList<>();
        Class<?> returnType;
        String returnTypeName;
        Matcher tableReturn = TABLE_RETURN_CLAUSE.matcher(returns);
        if (tableReturn.matches()) {
            returnTypeName = returns.toUpperCase(Locale.ROOT);
            returnType = Object.class;
            for (String column : splitTopLevelComma(tableReturn.group(1))) {
                Matcher columnDefinition = FUNCTION_ARGUMENT_PATTERN.matcher(column.trim());
                if (!columnDefinition.matches() || columnDefinition.group(1) == null) {
                    throw new IllegalArgumentException("Invalid table function column: " + column);
                }
                returnColumns.add(new SqlFunction.ReturnColumn(
                        unquoteIdentifier(columnDefinition.group(1)),
                        resolveFunctionType(columnDefinition.group(2))));
            }
        } else {
            returnTypeName = returns.toUpperCase(Locale.ROOT);
            returnType = resolveFunctionType(returnTypeName);
        }
        String body = matcher.group(4).trim();
        if (body.isEmpty()) {
            throw new IllegalArgumentException("Function body must not be empty: " + original);
        }
        Matcher volatility = FUNCTION_VOLATILITY.matcher(original.substring(0, matcher.start(4)));
        FunctionVolatility kind = volatility.find()
                ? FunctionVolatility.parse(volatility.group(1)) : FunctionVolatility.VOLATILE;
        return new CreateFunctionQuery(name, names, types, returnType, returnTypeName, "SQL", kind,
                body, returnColumns, defaults);
    }

    private Query<Void> parseDropFunctionQuery(String original) {
        Matcher matcher = DROP_FUNCTION_PATTERN.matcher(original.trim());
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Invalid DROP FUNCTION syntax: " + original);
        }
        List<Class<?>> types = new ArrayList<>();
        String arguments = matcher.group(2).trim();
        if (!arguments.isEmpty()) {
            for (String part : splitTopLevelComma(arguments)) {
                Matcher argument = FUNCTION_ARGUMENT_PATTERN.matcher(part.trim());
                if (!argument.matches()) {
                    throw new IllegalArgumentException("Invalid function argument: " + part);
                }
                types.add(resolveFunctionType(argument.group(2)));
            }
        }
        return new DropFunctionQuery(unquoteIdentifier(matcher.group(1)), types);
    }

    private Class<?> resolveFunctionType(String typeName) {
        String normalized = typeName.trim().toUpperCase(Locale.ROOT);
        return switch (normalized) {
            case "INT" -> Integer.class;
            case "BIGINT" -> Long.class;
            case "TEXT", "VARCHAR" -> String.class;
            default -> resolveColumnJavaType(normalized);
        };
    }

    private static String parseTwoPcGid(String original) {
        Matcher matcher = Pattern.compile("(?i)^\\s*(?:PREPARE\\s+TRANSACTION|COMMIT\\s+PREPARED|"
                + "ROLLBACK\\s+PREPARED)\\s+'((?:''|[^'])*)'\\s*;?\\s*$").matcher(original);
        if (!matcher.find()) {
            throw new IllegalArgumentException("Invalid two-phase commit statement: " + original);
        }
        return validatedTwoPcGid(matcher.group(1));
    }

    private static Query<String> parseHeuristicResolutionQuery(String original) {
        Matcher matcher = HEURISTIC_RESOLUTION_PATTERN.matcher(original);
        if (!matcher.find()) {
            throw new IllegalArgumentException("Invalid heuristic resolution statement: " + original);
        }
        HeuristicDecision decision = "COMMIT".equalsIgnoreCase(matcher.group(1))
                ? HeuristicDecision.COMMIT : HeuristicDecision.ABORT;
        return new HeuristicResolutionQuery(validatedTwoPcGid(matcher.group(2)), decision);
    }

    private static String validatedTwoPcGid(String raw) {
        String gid = raw.replace("''", "'");
        if (!gid.matches("[A-Za-z0-9_-]+")) {
            throw new IllegalArgumentException("Invalid 2PC transaction id: " + gid);
        }
        return gid;
    }

    private Query<Void> parseCreateShardedTableQuery(String original) {
        Matcher nameMatcher = CREATE_SHARDED_TABLE_PATTERN.matcher(original);
        if (!nameMatcher.find()) {
            throw new IllegalArgumentException("Invalid CREATE SHARDED TABLE query: " + original);
        }
        String rawName = nameMatcher.group(1);
        String tableName = rawName.startsWith("\"")
                ? unquoteIdentifier(rawName)
                : rawName.toUpperCase(Locale.ROOT);
        int firstParen = nameMatcher.end() - 1;
        int lastParen = findMatchingParen(original, firstParen);
        if (lastParen < 0) {
            throw new IllegalArgumentException("Invalid CREATE SHARDED TABLE query: missing closing parenthesis");
        }
        String columnsSql = original.substring(firstParen + 1, lastParen).trim();
        String options = original.substring(lastParen + 1).trim();
        if (options.endsWith(";")) {
            options = options.substring(0, options.length() - 1).trim();
        }
        Matcher keyMatcher = Pattern.compile("(?i)\\bSHARDING_KEY\\s*=\\s*(" + IDENTIFIER_PATTERN + ")")
                .matcher(options);
        Matcher countMatcher = Pattern.compile("(?i)\\bSHARD_COUNT\\s*=\\s*(\\d+)").matcher(options);
        Matcher nodesMatcher = Pattern.compile("(?i)\\bNODES\\s*=\\s*'([^']*)'").matcher(options);
        boolean broadcast = Pattern.compile("(?i)\\bBROADCAST\\s*=\\s*(?:TRUE|1)\\b").matcher(options).find();
        if (!keyMatcher.find() || !countMatcher.find()) {
            throw new IllegalArgumentException(
                    "CREATE SHARDED TABLE requires WITH (sharding_key=column, shard_count=N)");
        }
        String shardKey = unquoteIdentifier(keyMatcher.group(1)).toUpperCase(Locale.ROOT);
        int shardCount;
        try {
            shardCount = Integer.parseInt(countMatcher.group(1));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid shard_count: " + countMatcher.group(1), e);
        }
        if (shardCount <= 0) {
            throw new IllegalArgumentException("shard_count must be positive");
        }
        if (!Pattern.compile("(?i)(?:^|[\\s(])\\Q" + shardKey + "\\E(?:\\s|,)")
                .matcher(columnsSql).find()) {
            throw new IllegalArgumentException("Sharding key column " + shardKey + " is not defined in " + tableName);
        }
        String nodeSpec = nodesMatcher.find() ? nodesMatcher.group(1) : null;
        CreateTableQuery base = (CreateTableQuery) parseCreateRegularTableQuery(
                "CREATE TABLE " + rawName + " (" + columnsSql + ")");
        return new CreateShardedTableQuery(base, shardKey, shardCount, columnsSql, nodeSpec, broadcast);
    }

    private Query<Void> parseDropShardedTableQuery(String original) {
        Matcher matcher = DROP_SHARDED_TABLE_PATTERN.matcher(original);
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Invalid DROP SHARDED TABLE query: " + original);
        }
        String rawName = matcher.group(1);
        String tableName = rawName.startsWith("\"")
                ? unquoteIdentifier(rawName)
                : rawName.toUpperCase(Locale.ROOT);
        return new DropShardedTableQuery(tableName);
    }

    private Query<Void> parseCreateTableQuery(String original) {
        // Check if this is a partitioned table
        Matcher partitionMatcher = CREATE_PARTITIONED_TABLE_PATTERN.matcher(original);
        boolean isPartitioned = partitionMatcher.find();
        System.out.println("DEBUG: Checking if query is partitioned: " + original);
        System.out.println("DEBUG: Pattern matches: " + isPartitioned);
        
        if (isPartitioned) {
            System.out.println("DEBUG: Found partitioned table with groups: " + partitionMatcher.group(1) + ", " + partitionMatcher.group(2) + ", " + partitionMatcher.group(3));
            try {
                Query<Void> result = parseCreatePartitionedTableQuery(original);
                System.out.println("DEBUG: parseCreatePartitionedTableQuery returned: " + result);
                return result;
            } catch (Exception e) {
                System.out.println("DEBUG: parseCreatePartitionedTableQuery failed with exception: " + e.getMessage());
                e.printStackTrace();
                // Fall back to regular table creation
                return parseCreateRegularTableQuery(original);
            }
        }
        
        // Regular table creation
        return parseCreateRegularTableQuery(original);
    }
    
    private Query<Void> parseCreateRegularTableQuery(String original) {
        int firstParen = original.indexOf('(');
        int lastParen = findMatchingParen(original, firstParen);
        if (firstParen == -1 || lastParen == -1 || lastParen < firstParen) {
            throw new IllegalArgumentException("Invalid CREATE TABLE query format: missing or mismatched parentheses");
        }

        String tableName = extractCreateTableName(original, firstParen);
        String definitionPart = original.substring(firstParen + 1, lastParen).trim();
        ForeignKeyDefinitionParse foreignKeyParse = parseForeignKeyDefinitions(definitionPart, tableName);
        CheckDefinitionParse checkParse = parseCheckDefinitions(foreignKeyParse.columnsPart(), tableName);
        String columnsPart = checkParse.columnsPart();
        List<ForeignKeyConstraint> foreignKeys = foreignKeyParse.constraints();
        List<CheckConstraint> checkConstraints = new ArrayList<>(checkParse.constraints());

        List<String> columnDefs = splitColumnDefinitions(columnsPart);
        List<String> columns = new ArrayList<>();
        Map<String, Class<?>> columnTypes = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        Map<String, Sequence> sequences = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        Map<String, String> columnCollations = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        Set<String> notNullColumns = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        Map<String, String> defaultExpressions = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        Map<String, String> notNullNames = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        Map<String, String> defaultNames = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        String primaryKeyColumn = null;

        for (String colDef : columnDefs) {
            InlineCheckParse inlineCheck = extractInlineCheck(colDef);
            ColumnParseResult result = parseColumnDefinition(inlineCheck.definition(), tableName);
            columns.add(result.colName);
            if (result.notNull) {
                notNullColumns.add(result.colName);
                notNullNames.put(result.colName, result.notNullName);
            }
            if (result.defaultExpression != null) {
                defaultExpressions.put(result.colName, result.defaultExpression);
                defaultNames.put(result.colName, result.defaultName);
            }
            if (inlineCheck.expression() != null) {
                checkConstraints.add(new CheckConstraint(inlineCheck.name(), tableName, inlineCheck.expression()));
            }

            if (result.hasSequence) {
                parseSequenceColumn(result.colName, result.type, result.constraints, inlineCheck.definition(),
                        result.colParts, sequences, columnTypes);
            } else {
                columnTypes.put(result.colName, resolveColumnJavaType(result.type));
            }

            if (result.collation != null) {
                // Prompt 4 #49: COLLATE on a primary key would make the
                // clustered index keys disagree with the comparison semantics.
                if (result.isPrimaryKey) {
                    throw new IllegalArgumentException(
                            "COLLATE is not supported on PRIMARY KEY column " + result.colName);
                }
                columnCollations.put(result.colName, result.collation);
            }

            if (result.isPrimaryKey) {
                if (primaryKeyColumn != null) {
                    throw new IllegalArgumentException("Multiple primary keys defined in table " + tableName);
                }
                primaryKeyColumn = result.colName;
            }
        }

        validateDefaultExpressions(defaultExpressions, columnTypes);
        LOGGER.info("Parsed CREATE TABLE query: table={}, columns={}, types={}, primaryKey={}, sequences={}", tableName, columns, columnTypes, primaryKeyColumn, sequences.keySet());

        String tablespaceName = null;
        Matcher tablespaceMatcher = TABLESPACE_CLAUSE_PATTERN.matcher(
                stripTrailingSemicolon(original.substring(lastParen + 1)));
        if (tablespaceMatcher.find()) {
            tablespaceName = unquoteIdentifier(tablespaceMatcher.group(1));
        }

        return new CreateTableQuery(tableName, columns, columnTypes, primaryKeyColumn,
                sequences, columnCollations, null, foreignKeys, checkConstraints,
                notNullColumns, defaultExpressions, notNullNames, defaultNames, tablespaceName);
    }
    
    private Query<Void> parseCreatePartitionedTableQuery(String original) {
        int firstParen = original.indexOf('(');
        if (firstParen == -1) {
            throw new IllegalArgumentException("Invalid CREATE TABLE query format: missing opening parenthesis");
        }
        
        // Find the matching closing parenthesis for the table definition
        int parenCount = 1;
        int lastParen = firstParen + 1;
        while (lastParen < original.length() && parenCount > 0) {
            char c = original.charAt(lastParen);
            if (c == '(') {
                parenCount++;
            } else if (c == ')') {
                parenCount--;
            }
            lastParen++;
        }
        
        if (parenCount > 0) {
            throw new IllegalArgumentException("Invalid CREATE TABLE query format: missing closing parenthesis");
        }
        lastParen--; // Adjust to the position of the closing parenthesis

        String tableName = extractCreateTableName(original, firstParen);
        String columnsPart = original.substring(firstParen + 1, lastParen).trim();
        
        // Extract partition information from the part after the columns
        String tableDef = original.substring(lastParen + 1).trim();
        // Remove the trailing semicolon if present
        if (tableDef.endsWith(";")) {
            tableDef = tableDef.substring(0, tableDef.length() - 1).trim();
        }
        System.out.println("DEBUG: tableDef = '" + tableDef + "'");
        LOGGER.debug("Table definition for partition parsing: '{}'", tableDef);
        
        // The parsePartitionClause method expects only the PARTITION BY clause
        // So we need to extract just that part
        Matcher partitionMatcher = PARTITION_BY_PATTERN.matcher(tableDef);
        boolean found = partitionMatcher.find();
        if (!found) {
            throw new IllegalArgumentException("Invalid partitioned table: missing PARTITION BY clause");
        }
        
        String partitionClause = partitionMatcher.group(0); // The entire PARTITION BY clause
        LOGGER.debug("Partition clause for parsing: '{}'", partitionClause);
        
        PartitionInfo partitionInfo = parsePartitionClause(tableDef, tableName);
        CheckDefinitionParse checkParse = parseCheckDefinitions(columnsPart, tableName);
        List<CheckConstraint> checkConstraints = new ArrayList<>(checkParse.constraints());

        List<String> columnDefs = splitColumnDefinitions(checkParse.columnsPart());
        List<String> columns = new ArrayList<>();
        Map<String, Class<?>> columnTypes = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        Map<String, Sequence> sequences = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        Map<String, String> columnCollations = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        Set<String> notNullColumns = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        Map<String, String> defaultExpressions = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        Map<String, String> notNullNames = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        Map<String, String> defaultNames = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        String primaryKeyColumn = null;

        for (String colDef : columnDefs) {
            InlineCheckParse inlineCheck = extractInlineCheck(colDef);
            ColumnParseResult result = parseColumnDefinition(inlineCheck.definition(), tableName);
            columns.add(result.colName);
            if (result.notNull) {
                notNullColumns.add(result.colName);
                notNullNames.put(result.colName, result.notNullName);
            }
            if (result.defaultExpression != null) {
                defaultExpressions.put(result.colName, result.defaultExpression);
                defaultNames.put(result.colName, result.defaultName);
            }
            if (inlineCheck.expression() != null) {
                checkConstraints.add(new CheckConstraint(inlineCheck.name(), tableName, inlineCheck.expression()));
            }

            if (result.hasSequence) {
                parseSequenceColumn(result.colName, result.type, result.constraints, inlineCheck.definition(),
                        result.colParts, sequences, columnTypes);
            } else {
                columnTypes.put(result.colName, resolveColumnJavaType(result.type));
            }

            if (result.collation != null) {
                if (result.isPrimaryKey) {
                    throw new IllegalArgumentException(
                            "COLLATE is not supported on PRIMARY KEY column " + result.colName);
                }
                columnCollations.put(result.colName, result.collation);
            }

            if (result.isPrimaryKey) {
                if (primaryKeyColumn != null) {
                    throw new IllegalArgumentException("Multiple primary keys defined in table " + tableName);
                }
                primaryKeyColumn = result.colName;
            }
        }

        validateDefaultExpressions(defaultExpressions, columnTypes);
        LOGGER.info("Parsed CREATE PARTITIONED TABLE query: table={}, columns={}, types={}, primaryKey={}, partitionType={}, partitionColumn={}", 
                tableName, columns, columnTypes, primaryKeyColumn, partitionInfo.type, partitionInfo.column);

        return new CreateTableQuery(tableName, columns, columnTypes, primaryKeyColumn, sequences,
                columnCollations, partitionInfo, List.of(), checkConstraints,
                notNullColumns, defaultExpressions, notNullNames, defaultNames);
    }
    
    private PartitionInfo parsePartitionClause(String tableDef, String tableName) {
        Matcher partitionMatcher = PARTITION_BY_PATTERN.matcher(tableDef);
        boolean found = partitionMatcher.find();
        if (!found) {
            throw new IllegalArgumentException("Invalid partitioned table: missing PARTITION BY clause");
        }
        
        String partitionTypeStr = partitionMatcher.group(1);
        String partitionColumn = unquoteIdentifier(partitionMatcher.group(2));
        
        PartitionInfo.PartitionType partitionType;
        switch (partitionTypeStr.toUpperCase()) {
            case "RANGE":
                partitionType = PartitionInfo.PartitionType.RANGE;
                break;
            case "LIST":
                partitionType = PartitionInfo.PartitionType.LIST;
                break;
            case "HASH":
                partitionType = PartitionInfo.PartitionType.HASH;
                break;
            default:
                throw new IllegalArgumentException("Unsupported partition type: " + partitionTypeStr);
        }
        
        // Parse partition definitions
        List<Map<String, Object>> partitionDefinitions = parsePartitionDefinitions(tableDef);
        
        return new PartitionInfo(partitionType, partitionColumn, tableName, partitionDefinitions);
    }
    
    private List<Map<String, Object>> parsePartitionDefinitions(String tableDef) {
        List<Map<String, Object>> partitionDefinitions = new ArrayList<>();
        
        // Check if this is HASH partitioning with PARTITIONS clause
        Matcher hashMatcher = HASH_PARTITION_PATTERN.matcher(tableDef);
        if (hashMatcher.find()) {
            // For HASH partitioning, we don't have individual partition definitions
            // Instead, we create a single definition that specifies the number of partitions
            Map<String, Object> hashDef = new HashMap<>();
            hashDef.put("type", "HASH");
            hashDef.put("total_partitions", Integer.parseInt(hashMatcher.group(2)));
            partitionDefinitions.add(hashDef);
            return partitionDefinitions;
        }
        
        // For RANGE and LIST partitioning, parse individual partition definitions
        int partitionByIndex = tableDef.indexOf("PARTITION BY");
        if (partitionByIndex != -1) {
            String partitionDefinitionsPart = tableDef.substring(partitionByIndex);
            
            // Find the opening parenthesis that contains the partition definitions
            // This should be the second parenthesis in the string
            int firstParen = partitionDefinitionsPart.indexOf('(');
            if (firstParen != -1) {
                int secondParen = partitionDefinitionsPart.indexOf('(', firstParen + 1);
                if (secondParen != -1) {
                    int parenCount = 1;
                    int endIndex = secondParen + 1;
                    while (endIndex < partitionDefinitionsPart.length() && parenCount > 0) {
                        char c = partitionDefinitionsPart.charAt(endIndex);
                        if (c == '(') {
                            parenCount++;
                        } else if (c == ')') {
                            parenCount--;
                        }
                        endIndex++;
                    }
                    
                    if (parenCount == 0) {
                        String definitions = partitionDefinitionsPart.substring(secondParen + 1, endIndex - 1).trim();
                        
                        // Split on top-level commas only; commas inside VALUES IN (...) belong to one definition
                        List<String> partitionDefs = splitPartitionDefinitions(definitions);
                        for (String partitionDef : partitionDefs) {
                            partitionDef = partitionDef.trim();
                            if (!partitionDef.isEmpty()) {
                                Map<String, Object> partitionDefMap = parseSinglePartitionDefinition(partitionDef);
                                if (partitionDefMap != null) {
                                    partitionDefinitions.add(partitionDefMap);
                                }
                            }
                        }
                    }
                }
            }
        }
        
        return partitionDefinitions;
    }
    
    private List<String> splitPartitionDefinitions(String definitions) {
        List<String> result = new ArrayList<>();
        int depth = 0;
        int start = 0;
        for (int i = 0; i < definitions.length(); i++) {
            char c = definitions.charAt(i);
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (c == ',' && depth == 0) {
                result.add(definitions.substring(start, i));
                start = i + 1;
            }
        }
        result.add(definitions.substring(start));
        return result;
    }

    private Map<String, Object> parseSinglePartitionDefinition(String partitionDef) {
        // Handle MAXVALUE case first
        if (partitionDef.contains("MAXVALUE")) {
            // Extract partition name using regex
            Pattern namePattern = Pattern.compile("PARTITION\\s+([^\\s]+)");
            Matcher nameMatcher = namePattern.matcher(partitionDef);
            if (nameMatcher.find()) {
                String partitionName = nameMatcher.group(1);
                Map<String, Object> definition = new HashMap<>();
                definition.put("name", partitionName);
                definition.put("type", "LESS_THAN_MAXVALUE");
                return definition;
            }
        }
        
        Matcher partitionMatcher = PARTITION_DEFINITION_PATTERN.matcher(partitionDef);
        if (partitionMatcher.find()) {
            String partitionName = partitionMatcher.group(1);
            Map<String, Object> definition = new HashMap<>();
            definition.put("name", partitionName);
            
            String lessThanValue = partitionMatcher.group(3);
            String inValues = partitionMatcher.group(4);
            
            if (lessThanValue != null) {
                // Handle VALUES LESS THAN
                if (lessThanValue.trim().equalsIgnoreCase("MAXVALUE")) {
                    definition.put("type", "LESS_THAN_MAXVALUE");
                } else {
                    definition.put("type", "LESS_THAN");
                    // Parse the value (remove quotes)
                    String value = lessThanValue.trim();
                    if (value.startsWith("'") && value.endsWith("'")) {
                        value = value.substring(1, value.length() - 1);
                    }
                    definition.put("value", value);
                }
            } else if (inValues != null) {
                // Handle VALUES IN
                definition.put("type", "IN");
                // Parse the list of values
                String[] values = inValues.split(",");
                List<String> valueList = new ArrayList<>();
                for (String value : values) {
                    value = value.trim();
                    if (value.startsWith("'") && value.endsWith("'")) {
                        value = value.substring(1, value.length() - 1);
                    }
                    if (value.equalsIgnoreCase("NULL")) {
                        valueList.add(null);
                    } else {
                        valueList.add(value);
                    }
                }
                definition.put("values", valueList);
            }
            
            return definition;
        }
        
        return null;
    }

    private String extractCreateTableName(String original, int firstParen) {
        String rawName = original.substring(0, firstParen).replace(SqlKeywords.CREATE_TABLE, "").trim();
        boolean quoted = rawName.length() >= 2 && rawName.charAt(0) == '"' && rawName.charAt(rawName.length() - 1) == '"';
        String tableName = unquoteIdentifier(rawName);
        if (!quoted) {
            tableName = tableName.toUpperCase();
        }
        return tableName;
    }

    private static final Pattern NOT_NULL_PATTERN =
            Pattern.compile("(?:^|\\s)NOT\\s+NULL(?=\\s|$)", Pattern.CASE_INSENSITIVE);
    private static final Pattern DEFAULT_OPTION_PATTERN =
            Pattern.compile("(?:^|\\s)DEFAULT\\s+", Pattern.CASE_INSENSITIVE);
    private static final Pattern DEFAULT_TERMINATOR_PATTERN = Pattern.compile(
            "^(?:NOT\\s+NULL|PRIMARY\\s+KEY|SEQUENCE|COLLATE|CHECK|UNIQUE|REFERENCES|CONSTRAINT)\\b",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern DEFAULT_SUBQUERY_PATTERN =
            Pattern.compile("\\bSELECT\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern NAMED_NOT_NULL_PATTERN = Pattern.compile(
            "(?:^|\\s)(?:CONSTRAINT\\s+(?<name>\"[^\"]*\"|[\\w]+)\\s+)?NOT\\s+NULL(?=\\s|$)",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern NAMED_DEFAULT_PATTERN = Pattern.compile(
            "(?:^|\\s)(?:CONSTRAINT\\s+(?<name>\"[^\"]*\"|[\\w]+)\\s+)?DEFAULT\\s+",
            Pattern.CASE_INSENSITIVE);

    private ColumnParseResult parseColumnDefinition(String colDef, String tableName) {
        // Prompt 4 #109: collapse two-word BIT VARYING into one token so the
        // generic three-part split keeps the declared width in colParts[1].
        String definition = colDef.trim().replaceAll("(?i)\\bBIT\\s+VARYING\\b", "BIT_VARYING");
        String[] colParts = definition.split("\\s+", 3);
        if (colParts.length < 2) {
            throw new IllegalArgumentException("Invalid column definition: " + colDef);
        }
        String colName = unquoteIdentifier(colParts[0]);
        String type = colParts[1].toUpperCase(Locale.ROOT);
        Matcher bitWidthMatcher = BIT_WIDTH.matcher(type);
        if (bitWidthMatcher.find()) {
            Table.registerBitWidth(tableName, colName, Integer.parseInt(bitWidthMatcher.group(2)),
                    "BIT_VARYING".equals(bitWidthMatcher.group(1)) || "VARBIT".equals(bitWidthMatcher.group(1)));
        }

        // Clean up type by removing trailing characters like commas and parentheses
        type = type.replaceAll("[,\\)]+$", "");

        // Extract base type without parentheses (e.g., "DECIMAL(10,2)" -> "DECIMAL")
        String baseType = type.split("\\(")[0];
        if (currentDatabase != null && currentDatabase.hasEnumType(baseType)) {
            currentDatabase.registerEnumColumn(tableName, colName, baseType);
        }

        String tail = colParts.length > 2 ? colParts[2] : "";
        String constraints = tail.toUpperCase(Locale.ROOT);
        boolean isPrimaryKey = constraints.contains(SqlKeywords.PRIMARY_KEY);
        boolean hasSequence = constraints.contains(SqlKeywords.SEQUENCE) || baseType.endsWith("_SEQUENCE");
        // Prompt 4 #49: COLLATE <name> column option; only CASE_INSENSITIVE today.
        String collation = extractCollation(constraints, baseType, colDef);
        boolean notNull = hasNotNullOption(tail);
        String defaultExpression = extractDefaultExpression(tail, colDef);
        if (notNull && defaultExpression != null
                && defaultExpression.equalsIgnoreCase(SqlKeywords.NULL)) {
            throw new IllegalArgumentException("NOT NULL column cannot have DEFAULT NULL: " + colDef);
        }
        String notNullName = notNull ? ConstraintNames.normalize(
                extractNamedOptionName(tail, NAMED_NOT_NULL_PATTERN)) : null;
        if (notNullName == null && notNull) {
            notNullName = ConstraintNames.implicitNotNull(tableName, colName);
        }
        String defaultName = defaultExpression == null ? null : ConstraintNames.normalize(
                extractNamedOptionName(tail, NAMED_DEFAULT_PATTERN));
        if (defaultName == null && defaultExpression != null) {
            defaultName = ConstraintNames.implicitDefault(tableName, colName);
        }
        return new ColumnParseResult(colName, baseType, constraints, colParts,
                isPrimaryKey, hasSequence, collation, notNull, defaultExpression,
                notNullName, defaultName);
    }

    private String extractNamedOptionName(String tail, Pattern pattern) {
        Matcher matcher = pattern.matcher(tail);
        while (matcher.find()) {
            if (isOutsideQuotes(tail, matcher.start())) {
                return unquoteIdentifier(matcher.group("name"));
            }
        }
        return null;
    }

    private boolean hasNotNullOption(String tail) {
        Matcher matcher = NOT_NULL_PATTERN.matcher(tail);
        while (matcher.find()) {
            if (isOutsideQuotes(tail, matcher.start())) {
                return true;
            }
        }
        return false;
    }

    private String extractDefaultExpression(String tail, String colDef) {
        Matcher matcher = DEFAULT_OPTION_PATTERN.matcher(tail);
        if (!matcher.find() || !isOutsideQuotes(tail, matcher.start())) {
            return null;
        }
        int start = matcher.end();
        int end = tail.length();
        boolean singleQuote = false;
        boolean doubleQuote = false;
        int depth = 0;
        for (int i = start; i < tail.length(); i++) {
            char current = tail.charAt(i);
            if (current == '\\' && singleQuote && i + 1 < tail.length()) {
                i++;
                continue;
            }
            if (current == '\'') {
                if (singleQuote && i + 1 < tail.length() && tail.charAt(i + 1) == '\'') {
                    i++;
                } else {
                    singleQuote = !singleQuote;
                }
                continue;
            }
            if (current == '"') {
                doubleQuote = !doubleQuote;
                continue;
            }
            if (singleQuote || doubleQuote) {
                continue;
            }
            if (current == '(') {
                depth++;
            } else if (current == ')') {
                depth = Math.max(0, depth - 1);
            } else if (depth == 0 && Character.isWhitespace(current)
                    && DEFAULT_TERMINATOR_PATTERN.matcher(tail.substring(i + 1).stripLeading()).find()) {
                end = i;
                break;
            }
        }
        String expression = tail.substring(start, end).trim();
        if (expression.isEmpty()) {
            throw new IllegalArgumentException("Empty DEFAULT expression in column: " + colDef);
        }
        if (DEFAULT_SUBQUERY_PATTERN.matcher(expression).find()) {
            throw new IllegalArgumentException("Subqueries are not supported in DEFAULT expressions: " + colDef);
        }
        return expression;
    }

    private boolean isOutsideQuotes(String text, int index) {
        boolean singleQuote = false;
        boolean doubleQuote = false;
        for (int i = 0; i < index; i++) {
            char current = text.charAt(i);
            if (current == '\\' && singleQuote && i + 1 < index) {
                i++;
            } else if (current == '\'' && !doubleQuote) {
                singleQuote = !singleQuote;
            } else if (current == '"' && !singleQuote) {
                doubleQuote = !doubleQuote;
            }
        }
        return !singleQuote && !doubleQuote;
    }

    private void validateDefaultExpressions(Map<String, String> defaults,
                                            Map<String, Class<?>> columnTypes) {
        for (Map.Entry<String, String> entry : defaults.entrySet()) {
            Class<?> columnType = columnTypes.get(entry.getKey());
            if (columnType == null) {
                throw new IllegalArgumentException("Unknown column in DEFAULT expression: " + entry.getKey());
            }
            new ExpressionParser(columnTypes, QueryParser::parseDefaultLiteral, true)
                    .parse(entry.getValue(), columnType);
        }
    }

    /**
     * Extracts the {@code COLLATE <name>} column option (prompt4 #49) from the
     * uppercased constraints tail. Only {@code CASE_INSENSITIVE} is supported
     * and only on STRING columns; anything else raises a parse error. The
     * matcher requires a word boundary on the left so a SEQUENCE definition
     * whose name happens to be "COLLATE" does not trigger a false positive.
     *
     * @param constraints the uppercased constraint tail of the column definition
     * @param type        the uppercased column type
     * @param colDef      the full column definition (for error messages)
     * @return the collation name, or null when no COLLATE option is present
     */
    private String extractCollation(String constraints, String type, String colDef) {
        java.util.regex.Matcher m = COLLATE_OPTION_PATTERN.matcher(constraints);
        if (!m.find()) {
            return null;
        }
        String collation = m.group(1);
        if (!"CASE_INSENSITIVE".equals(collation)) {
            throw new IllegalArgumentException(
                    "Unsupported collation: " + collation + " (supported: CASE_INSENSITIVE) in column: " + colDef);
        }
        if (!SqlKeywords.TYPE_STRING.equals(type)) {
            throw new IllegalArgumentException(
                    "COLLATE CASE_INSENSITIVE is only supported for STRING columns: " + colDef);
        }
        return collation;
    }

    /** Word-boundary COLLATE option matcher for column constraint tails. */
    private static final java.util.regex.Pattern COLLATE_OPTION_PATTERN =
            java.util.regex.Pattern.compile("(?:^|\\s)COLLATE\\s+(\\S+)");

    private static final class ColumnParseResult {
        final String colName;
        final String type;
        final String constraints;
        final String[] colParts;
        final boolean isPrimaryKey;
        final boolean hasSequence;
        /** COLLATE option (prompt4 #49): CASE_INSENSITIVE or null for the default. */
        final String collation;
        final boolean notNull;
        final String defaultExpression;
        final String notNullName;
        final String defaultName;

        ColumnParseResult(String colName, String type, String constraints, String[] colParts,
                          boolean isPrimaryKey, boolean hasSequence, String collation,
                          boolean notNull, String defaultExpression,
                          String notNullName, String defaultName) {
            this.colName = colName;
            this.type = type;
            this.constraints = constraints;
            this.colParts = colParts;
            this.isPrimaryKey = isPrimaryKey;
            this.hasSequence = hasSequence;
            this.collation = collation;
            this.notNull = notNull;
            this.defaultExpression = defaultExpression;
            this.notNullName = notNullName;
            this.defaultName = defaultName;
        }
    }

    private void parseSequenceColumn(String colName, String type, String constraints, String colDef,
                                     String[] colParts, Map<String, Sequence> sequences,
                                     Map<String, Class<?>> columnTypes) {
        if (!type.equals(SqlKeywords.TYPE_LONG) && !type.equals(SqlKeywords.TYPE_INTEGER) && !type.startsWith("LONG_SEQUENCE") && !type.startsWith("INTEGER_SEQUENCE")) {
            throw new IllegalArgumentException("Sequence is only supported for LONG or INTEGER types: " + colDef);
        }
        String seqDef;
        if (type.endsWith("_SEQUENCE")) {
            seqDef = colParts.length > 2 ? extractSequenceDef(colParts[2]) : "";
        } else {
            seqDef = extractSequenceDef(constraints);
        }
        String[] seqParts = seqDef.split("\\s+");
        if (seqParts.length < 3) {
            throw new IllegalArgumentException("Invalid SEQUENCE definition in column: " + colDef);
        }
        String seqName = seqParts[0];
        long start = Long.parseLong(seqParts[1]);
        long increment = Long.parseLong(seqParts[2]);
        Class<?> seqType = type.equals(SqlKeywords.TYPE_LONG) || type.startsWith("LONG_SEQUENCE") ? Long.class : Integer.class;
        sequences.put(colName, new Sequence(seqName, seqType, start, increment));
        columnTypes.put(colName, seqType);
    }

    private Class<?> resolveColumnJavaType(String type) {
        if (ArrayType.isArrayType(type)) {
            return ArrayType.class;
        }
        if (currentDatabase != null && currentDatabase.hasEnumType(type)) {
            return EnumType.class;
        }
        return switch (type) {
            case SqlKeywords.TYPE_STRING -> String.class;
            case SqlKeywords.TYPE_INTEGER -> Integer.class;
            case SqlKeywords.TYPE_LONG -> Long.class;
            case SqlKeywords.TYPE_SHORT -> Short.class;
            case SqlKeywords.TYPE_BYTE -> Byte.class;
            case SqlKeywords.TYPE_BIGDECIMAL, SqlKeywords.TYPE_DECIMAL -> BigDecimal.class;
            case SqlKeywords.TYPE_FLOAT -> Float.class;
            case SqlKeywords.TYPE_DOUBLE -> Double.class;
            case SqlKeywords.TYPE_CHAR -> Character.class;
            case SqlKeywords.TYPE_UUID -> UUID.class;
            case SqlKeywords.TYPE_JSONB -> JsonbType.class;
            case SqlKeywords.TYPE_ARRAY -> ArrayType.class;
            case SqlKeywords.TYPE_BOOLEAN -> Boolean.class;
            case SqlKeywords.TYPE_DATE -> LocalDate.class;
            case SqlKeywords.TYPE_DATETIME, SqlKeywords.TYPE_DATETIME_MS -> LocalDateTime.class;
            case SqlKeywords.TYPE_INTERVAL -> IntervalType.class;
            case SqlKeywords.TYPE_INET -> InetType.class;
            case SqlKeywords.TYPE_CIDR -> CidrType.class;
            case SqlKeywords.TYPE_BIT -> BitType.class;
            case "BIT_VARYING", "VARBIT" -> BitVaryingType.class;
            default -> throw new IllegalArgumentException("Unsupported column type: " + type);
        };
    }

    private static int findMatchingParen(String sql, int open) {
        if (open < 0 || open >= sql.length()) {
            return -1;
        }
        int depth = 0;
        boolean inQuote = false;
        for (int i = open; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (c == '\'') {
                inQuote = !inQuote;
            } else if (!inQuote && c == '(') {
                depth++;
            } else if (!inQuote && c == ')') {
                depth--;
                if (depth == 0) {
                    return i;
                }
            }
        }
        return -1;
    }

    private record ForeignKeyDefinitionParse(List<ForeignKeyConstraint> constraints, String columnsPart) {
    }

    private record CheckDefinitionParse(List<CheckConstraint> constraints, String columnsPart) {
    }

    private record InlineCheckParse(String definition, String expression, String name) {
    }

    private static final Pattern TABLE_CHECK_DEFINITION_PATTERN = Pattern.compile(
            "^(?:CONSTRAINT\\s+(?<name>\"[^\"]+\"|[\\w]+)\\s+)?CHECK\\s*\\((?<expr>.*)\\)$",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

    private static final Pattern INLINE_CHECK_PATTERN = Pattern.compile(
            "(?:^|\\s)(?:CONSTRAINT\\s+(?<name>\"[^\"]+\"|[\\w]+)\\s+)?CHECK\\s*\\((?<expr>.*)\\)\\s*$",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

    private CheckDefinitionParse parseCheckDefinitions(String definitions, String tableName) {
        List<CheckConstraint> constraints = new ArrayList<>();
        if (definitions == null || definitions.isBlank()) {
            return new CheckDefinitionParse(constraints, definitions);
        }
        StringJoiner remaining = new StringJoiner(", ");
        for (String part : splitTopLevelComma(definitions)) {
            Matcher matcher = TABLE_CHECK_DEFINITION_PATTERN.matcher(part.trim());
            if (matcher.matches()) {
                constraints.add(new CheckConstraint(matcher.group("name"), tableName, matcher.group("expr")));
            } else if (!part.isBlank()) {
                remaining.add(part.trim());
            }
        }
        return new CheckDefinitionParse(constraints, remaining.toString());
    }

    private static InlineCheckParse extractInlineCheck(String columnDefinition) {
        if (columnDefinition == null || columnDefinition.isBlank()) {
            return new InlineCheckParse(columnDefinition, null, null);
        }
        Matcher matcher = INLINE_CHECK_PATTERN.matcher(columnDefinition);
        if (!matcher.find()) {
            return new InlineCheckParse(columnDefinition, null, null);
        }
        String definition = columnDefinition.substring(0, matcher.start())
                + columnDefinition.substring(matcher.end()).trim();
        return new InlineCheckParse(definition.trim(), matcher.group("expr"), matcher.group("name"));
    }

    private static ForeignKeyDefinitionParse parseForeignKeyDefinitions(String definitions, String tableName) {
        List<ForeignKeyConstraint> constraints = new ArrayList<>();
        if (definitions == null || definitions.isBlank()) {
            return new ForeignKeyDefinitionParse(constraints, definitions);
        }
        if (!definitions.toUpperCase(Locale.ROOT).contains("FOREIGN")) {
            return new ForeignKeyDefinitionParse(constraints, definitions);
        }
        Matcher matcher = FOREIGN_KEY_DEFINITION_PATTERN.matcher(definitions);
        while (matcher.find()) {
            constraints.add(buildForeignKey(matcher.group("name"), tableName, matcher));
        }
        String remaining = matcher.replaceAll("");
        if (remaining.toUpperCase(Locale.ROOT).contains("FOREIGN")
                || remaining.toUpperCase(Locale.ROOT).contains("REFERENCES")) {
            throw new SyntaxErrorException("Invalid table-level foreign key definition: " + definitions);
        }
        return new ForeignKeyDefinitionParse(constraints, remaining);
    }

    private List<String> splitColumnDefinitions(String columnsPart) {
        if (columnsPart == null || columnsPart.trim().isEmpty()) {
            return new ArrayList<>();
        }

        List<String> columnDefs = new ArrayList<>();
        for (String part : splitTopLevelComma(columnsPart)) {
            String trimmed = part.trim();
            if (!trimmed.isEmpty()) {
                columnDefs.add(trimmed);
            }
        }

        return columnDefs;
    }

    /**
     * Splits a string on commas that are outside single-quoted string literals
     * and outside parenthesized groups. Quoted strings may contain doubled
     * quotes ({@code ''}) and backslash escapes, neither of which ends the
     * literal. A linear single-pass scan replaces the previous catastrophic
     * {@code (?=([^']*'[^']*')*[^']*$)} lookahead split, which could backtrack
     * exponentially (and overflow the regex stack) on long inputs with quotes.
     */
    private List<String> splitTopLevelComma(String input) {
        List<String> parts = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean[] inQuotes = {false};
        int[] parenDepth = {0};

        for (int i = 0; i < input.length(); ) {
            char c = input.charAt(i);
            if (inQuotes[0]) {
                i = processCharInQuotes(c, i, input, current, inQuotes);
            } else {
                processCharOutsideQuotes(c, current, inQuotes, parenDepth, parts);
                i++;
            }
        }

        parts.add(current.toString());
        return parts;
    }

    private int processCharInQuotes(char c, int i, String input, StringBuilder current, boolean[] inQuotes) {
        if (c == '\\' && i + 1 < input.length()) {
            current.append(c);
            current.append(input.charAt(i + 1));
            return i + 2;
        }
        if (c == '\'') {
            if (i + 1 < input.length() && input.charAt(i + 1) == '\'') {
                current.append('\'');
                current.append('\'');
                return i + 2;
            }
            inQuotes[0] = false;
            current.append(c);
            return i + 1;
        }
        current.append(c);
        return i + 1;
    }

    private void processCharOutsideQuotes(char c, StringBuilder current,
                                          boolean[] inQuotes, int[] parenDepth, List<String> parts) {
        if (c == '\'') {
            inQuotes[0] = true;
            current.append(c);
        } else if (c == ',' && parenDepth[0] == 0) {
            parts.add(current.toString());
            current.setLength(0);
        } else {
            if (c == '(') {
                parenDepth[0]++;
            } else if (c == ')' && parenDepth[0] > 0) {
                parenDepth[0]--;
            }
            current.append(c);
        }
    }

    private int indexOfIgnoreCase(String source, String target) {
        if (source == null || target == null || target.isEmpty()) {
            return -1;
        }
        return source.toUpperCase().indexOf(target.toUpperCase());
    }

    private record MainFromTokenInfo(String tokenType, int startPos, int endPos) {}

    private int findMainFromClause(String query) {
        if (query == null || query.isEmpty()) {
            LOGGER.debug("Недопустимый ввод: query={}", query);
            return -1;
        }

        int bracketDepth = 0;
        int currentPos = 0;

        for (; currentPos < query.length(); ) {
            MainFromTokenInfo info = matchMainFromToken(query, currentPos);
            if (info == null) {
                currentPos++;
            } else {
                int result = handleMainFromToken(info, bracketDepth, query);
                if (result == -2) return -1;
                if (result >= 0) return result;
                bracketDepth = handleMainFromBracketDepth(info.tokenType, bracketDepth);
                currentPos = info.endPos;
            }
        }

        if (bracketDepth != 0) {
LOGGER.error("Несбалансированные скобки в запросе: bracketDepth={}, query={}", bracketDepth, query);
            return -1;
        }

        LOGGER.debug("Основной FROM не найден в запросе: {}", query);
        return -1;
    }

    private MainFromTokenInfo matchMainFromToken(String query, int currentPos) {
        Pattern quotedStringPattern = MAIN_QUOTED_STRING_PATTERN;
        Pattern quotedIdentifierPattern = QUOTED_IDENTIFIER_REGEX;
        Pattern openParenPattern = OPEN_PAREN_REGEX;
        Pattern closeParenPattern = CLOSE_PAREN_REGEX;
        Pattern fromPattern = FROM_KEYWORD_PATTERN;
        Pattern wordPattern = WORD_TOKEN_PATTERN;

        Matcher qsMatcher = quotedStringPattern.matcher(query).region(currentPos, query.length());
        Matcher qiMatcher = quotedIdentifierPattern.matcher(query).region(currentPos, query.length());
        Matcher opMatcher = openParenPattern.matcher(query).region(currentPos, query.length());
        Matcher cpMatcher = closeParenPattern.matcher(query).region(currentPos, query.length());
        Matcher fromMatcher = fromPattern.matcher(query).region(currentPos, query.length());
        Matcher wordMatcher = wordPattern.matcher(query).region(currentPos, query.length());

        if (qsMatcher.lookingAt()) {
            return new MainFromTokenInfo(ErrorMessages.TAG_QUOTED_STRING, currentPos, qsMatcher.end());
        } else if (qiMatcher.lookingAt()) {
            return new MainFromTokenInfo("quotedIdentifier", currentPos, qiMatcher.end());
        } else if (opMatcher.lookingAt()) {
            return new MainFromTokenInfo(ErrorMessages.TAG_OPEN_PAREN, currentPos, opMatcher.end());
        } else if (cpMatcher.lookingAt()) {
            return new MainFromTokenInfo(ErrorMessages.TAG_CLOSE_PAREN, currentPos, cpMatcher.end());
        } else if (fromMatcher.lookingAt()) {
            return new MainFromTokenInfo("from", currentPos, fromMatcher.end());
        } else if (wordMatcher.lookingAt()) {
            return new MainFromTokenInfo("word", currentPos, wordMatcher.end());
        }
        return null;
    }

    private int handleMainFromToken(MainFromTokenInfo info, int bracketDepth, String query) {
        if (info.tokenType.equals(ErrorMessages.TAG_CLOSE_PAREN) && bracketDepth - 1 < 0) {
LOGGER.error("Несбалансированные скобки в запросе на позиции {}: {}", info.startPos, query);
            return -2;
        }
        if (info.tokenType.equals("from") && bracketDepth == 0) {
            LOGGER.trace("Найден основной FROM на позиции {} в запросе: {}", info.startPos, query);
            return info.startPos;
        }
        return -1;
    }

    private int handleMainFromBracketDepth(String tokenType, int bracketDepth) {
        if (tokenType.equals(ErrorMessages.TAG_OPEN_PAREN)) {
            return bracketDepth + 1;
        } else if (tokenType.equals(ErrorMessages.TAG_CLOSE_PAREN)) {
            return bracketDepth - 1;
        }
        return bracketDepth;
    }
    private Query<List<Map<String, Object>>> parseSelectQuery(String original, Database database) {
        // Prompt 4 #48 (R3-013b): a SELECT without FROM is a constant select
        // (SELECT 1 = 1, SELECT TRUE, SELECT 'x'). It must be recognised before
        // the FROM-phase throws "отсутствует FROM"; both the lexer path and the
        // legacy strategy path funnel through this method, so one check covers
        // them. A non-constant expression falls through to the normal error.
        if (findMainFromClause(original) == -1) {
            Query<List<Map<String, Object>>> constantSelect = tryParseConstantSelect(original);
            if (constantSelect != null) {
                return constantSelect;
            }
        }
        Table fromFunctionTable = parseFromFunction(original, database);
        SelectQueryPhaseContext phaseContext = parseSelectQueryPhases(original, database, fromFunctionTable);
        
        LOGGER.info("Разобран SELECT-запрос: таблица={}, столбцы={}, агрегации={}, соединения={}, условия={}", phaseContext.tableName, phaseContext.columns, phaseContext.aggregates, phaseContext.joins, phaseContext.conditions);

        // Get the table to check if it's JSONL storage to get the correct JSON configuration
        Table mainTable = fromFunctionTable != null
                ? fromFunctionTable : database.getTable(phaseContext.tableName);
        diesel.storage.json.JsonParserConfig jsonConfig = diesel.storage.json.JsonParserConfig.defaults();
        
        if (mainTable != null) {
            RowStorage storage = mainTable.getStorage();
            if (storage instanceof diesel.storage.JsonlRowStorage jsonlStorage) {
                jsonConfig = jsonlStorage.getConfig();
                LOGGER.info("QueryParser using JsonlRowStorage config with nested mode: {}", jsonConfig.nestedMode());
            }
        } else {
            LOGGER.info("QueryParser using default config with nested mode: {}", jsonConfig.nestedMode());
        }
        
        SelectQuery query = SelectQuery.builder()
                .tableName(phaseContext.tableName)
                .tableAlias(phaseContext.tableAlias)
                .columns(phaseContext.columns)
                .aggregates(phaseContext.aggregates)
                .windowFunctions(phaseContext.windowFunctions)
                .snippetFunctions(phaseContext.snippetFunctions)
                .joins(phaseContext.joins)
                .conditions(phaseContext.conditions)
                .ftsPredicates(phaseContext.ftsPredicates)
                .jsonbPredicates(phaseContext.jsonbPredicates)
                .jsonbProjections(phaseContext.jsonbProjections)
                .functionCalls(phaseContext.functionCalls)
                .sqlMarkers(phaseContext.sqlMarkers)
                .groupBy(phaseContext.groupBy)
                .havingConditions(phaseContext.havingConditions)
                .orderBy(phaseContext.orderBy)
                .limit(phaseContext.limit)
                .offset(phaseContext.offset)
                .tableAliases(phaseContext.columnAliases)
                .extraTableAliases(phaseContext.tableAliases)
                .columnTypes(phaseContext.combinedColumnTypes)
                .jsonConfig(jsonConfig)
                .build();
        if (fromFunctionTable != null) {
            query.setDerivedMainTable(fromFunctionTable);
        }
        return query;
    }

    private Table parseFromFunction(String original, Database database) {
        if (database == null) {
            return null;
        }
        int fromIndex = findMainFromClause(original);
        if (fromIndex == -1) {
            return null;
        }
        String fromPart = original.substring(fromIndex + 4);
        Matcher truncator = TABLE_CLAUSE_TRUNCATOR_PATTERN.matcher(fromPart);
        String tableFactor = truncator.find() ? fromPart.substring(0, truncator.start()) : fromPart;
        Matcher function = FROM_FUNCTION_PATTERN.matcher(tableFactor.trim());
        if (!function.matches()) {
            return null;
        }
        String name = unquoteIdentifier(function.group(1));
        if (!TableReturningFunction.isTableFunction(database, name)) {
            return null;
        }
        String alias = function.group(3) == null ? null : unquoteIdentifier(function.group(3));
        SqlFunction tableFunction = null;
        List<Object> arguments;
        if (name.equalsIgnoreCase(TableReturningFunction.GENERATE_SERIES)
                && database.getFunctionRegistry().getAllFunctions().stream()
                        .noneMatch(candidate -> candidate.getName().equalsIgnoreCase(name)
                                && candidate.isTableReturning())) {
            arguments = parseTableFunctionLiterals(function.group(2));
        } else {
            ResolvedFunctionCall resolved = resolveStoredFunctionCall(name, function.group(2),
                    null, database, false);
            if (!resolved.function().isTableReturning()) {
                throw new IllegalArgumentException("FROM function does not return TABLE: " + name);
            }
            tableFunction = resolved.function();
            arguments = new ArrayList<>();
            for (FunctionCall.Argument argument : resolved.arguments()) {
                if (argument.isColumn()) {
                    throw new IllegalArgumentException("FROM function arguments must be literals: " + name);
                }
                arguments.add(argument.literal());
            }
        }
        return TableReturningFunction.materialize(database, name, tableFunction, arguments, alias);
    }

    private Query<List<Map<String, Object>>> tryParseSequenceSelect(String sql) {
        Matcher matcher = SEQUENCE_FUNCTION_SELECT_PATTERN.matcher(sql);
        if (!matcher.matches()) {
            return null;
        }
        SequenceManager manager = currentDatabase != null
                ? currentDatabase.getSequenceManager() : SequenceManager.CURRENT.get();
        if (manager == null) {
            return null;
        }
        String function = matcher.group(1).toUpperCase(Locale.ROOT);
        String name = sequenceArgument(matcher.group(2));
        String alias = matcher.group(3) == null
                ? function.toLowerCase(Locale.ROOT) : unquoteIdentifier(matcher.group(3));
        return new SequenceFunctionSelectQuery(alias, function, name);
    }

    static String sequenceArgument(String text) {
        if (text == null) {
            return "";
        }
        String trimmed = text.trim();
        if (trimmed.length() >= 2 && trimmed.startsWith("'") && trimmed.endsWith("'")) {
            return trimmed.substring(1, trimmed.length() - 1).replace("''", "'");
        }
        return unquoteIdentifier(trimmed);
    }

    /**
     * Prompt 4 #48 (R3-013b): parses a constant SELECT without FROM, such as
     * {@code SELECT 1 = 1}, {@code SELECT TRUE} or {@code SELECT 'x' AS label}.
     * Supported grammar: a single literal (INTEGER, DECIMAL, STRING_LITERAL,
     * TRUE, FALSE, NULL) or a binary comparison of two literals with =, !=, &lt;&gt;,
     * &lt;, &gt;, &lt;=, &gt;=, optionally followed by {@code AS alias} and a trailing
     * semicolon. The expression is constant-folded here and wrapped in a
     * {@link ConstantSelectQuery}; returns {@code null} when the statement does
     * not match the grammar so the caller can raise the normal missing-FROM error.
     */
    private Query<List<Map<String, Object>>> tryParseConstantSelect(String original) {
        String sql = original.trim();
        if (sql.endsWith(";")) {
            sql = sql.substring(0, sql.length() - 1).trim();
        }
        Query<List<Map<String, Object>>> sequenceSelect = tryParseSequenceSelect(sql);
        if (sequenceSelect != null) {
            return sequenceSelect;
        }
        Matcher currentTenant = CURRENT_TENANT_CONSTANT_SELECT.matcher(sql);
        if (currentTenant.matches()) {
            String alias = currentTenant.group(1) == null
                    ? "current_tenant" : unquoteIdentifier(currentTenant.group(1));
            String tenant = CurrentUserContext.currentTenant();
            return new ConstantSelectQuery(alias, tenant == null ? "" : tenant);
        }
        Matcher uuidFunction = UUID_CONSTANT_SELECT.matcher(sql);
        if (uuidFunction.matches()) {
            boolean v7 = !"GEN_RANDOM_UUID".equalsIgnoreCase(uuidFunction.group(1));
            String alias = uuidFunction.group(2) == null
                    ? (v7 ? "uuidv7" : "gen_random_uuid") : unquoteIdentifier(uuidFunction.group(2));
            Object value = v7 ? UuidType.timeOrderedV7() : UuidType.randomV4();
            return new ConstantSelectQuery(alias, value);
        }
        Matcher arrayCast = ARRAY_CONSTANT_SELECT.matcher(sql);
        if (arrayCast.matches()) {
            String castType = arrayCast.group(2).toUpperCase(Locale.ROOT);
            Object value = parseCastLiteral(arrayCast.group(1), castType);
            String alias = arrayCast.group(3) == null ? castType : unquoteIdentifier(arrayCast.group(3));
            return new ConstantSelectQuery(alias, value);
        }
        Query<List<Map<String, Object>>> intervalSelect = tryParseIntervalExpressionSelect(sql);
        if (intervalSelect != null) {
            return intervalSelect;
        }
        Query<List<Map<String, Object>>> typeOperationSelect = tryParseTypeOperationSelect(sql);
        if (typeOperationSelect != null) {
            return typeOperationSelect;
        }
        Query<List<Map<String, Object>>> functionSelect = tryParseFunctionSelect(sql);
        if (functionSelect != null) {
            return functionSelect;
        }
        List<SqlLexer.Token> tokens;
        try {
            tokens = new SqlLexer().tokenize(sql);
        } catch (IllegalArgumentException e) {
            return null;
        }
        if (tokens.isEmpty() || tokens.get(0).type != SqlLexer.TokenType.KEYWORD
                || !SqlKeywords.SELECT.equals(tokens.get(0).value.toUpperCase())) {
            return null;
        }
        // Drop a trailing semicolon token if the lexer kept it as punctuation
        // (tokenize already stops at ';', but be defensive).
        while (!tokens.isEmpty() && ";".equals(tokens.get(tokens.size() - 1).value)) {
            tokens.remove(tokens.size() - 1);
        }
        if (tokens.size() < 2) {
            return null;
        }

        int end = tokens.size();
        String alias = null;
        // Optional trailing AS alias
        if (end >= 3 && tokens.get(end - 2).type == SqlLexer.TokenType.KEYWORD
                && "AS".equalsIgnoreCase(tokens.get(end - 2).value)
                && isIdentifierToken(tokens.get(end - 1))) {
            alias = SqlParsingUtils.unquoteIdentifier(tokens.get(end - 1).value);
            end -= 2;
        }
        List<SqlLexer.Token> expr = tokens.subList(1, end);
        if (expr.isEmpty()) {
            return null;
        }

        Object value;
        String columnName;
        if (expr.size() == 1) {
            value = parseConstantLiteral(expr.get(0));
            if (value == MISSING_LITERAL) {
                return null;
            }
            columnName = alias != null ? alias : expr.get(0).value;
        } else if (expr.size() == 3 && isComparisonOperatorToken(expr.get(1))) {
            Object left = parseConstantLiteral(expr.get(0));
            Object right = parseConstantLiteral(expr.get(2));
            if (left == MISSING_LITERAL || right == MISSING_LITERAL) {
                return null;
            }
            value = evaluateConstantComparison(left, expr.get(1).value, right);
            columnName = alias != null ? alias : (expr.get(0).value + " " + expr.get(1).value + " " + expr.get(2).value);
        } else {
            return null;
        }
        return new ConstantSelectQuery(columnName, value);
    }

    private Query<List<Map<String, Object>>> tryParseFunctionSelect(String sql) {
        Matcher matcher = FUNCTION_CONSTANT_SELECT.matcher(sql);
        if (!matcher.matches() || currentDatabase == null) {
            return null;
        }
        String name = matcher.group(1);
        FunctionRegistry registry = currentDatabase.getFunctionRegistry();
        if (!registry.hasFunction(name)) {
            return null;
        }
        ResolvedFunctionCall resolved = resolveStoredFunctionCall(name, matcher.group(2), null,
                currentDatabase, false);
        SqlFunction function = resolved.function();
        List<Object> arguments = new ArrayList<>();
        for (FunctionCall.Argument argument : resolved.arguments()) {
            arguments.add(argument.literal());
        }
        String alias = matcher.group(3) == null ? name : unquoteIdentifier(matcher.group(3));
        Optional<Object> inlined = FunctionInliningRewriter.constantValue(
                function, arguments, QueryParser::parseDefaultLiteral);
        if (inlined.isPresent()) {
            return new ConstantSelectQuery(alias, inlined.get());
        }
        return new RuntimeFunctionSelectQuery(alias, function, arguments, QueryParser::parseDefaultLiteral);
    }

    private record ResolvedFunctionCall(SqlFunction function, List<FunctionCall.Argument> arguments) {}

    private ResolvedFunctionCall resolveStoredFunctionCall(String name, String argumentText,
                                                           ParseContext ctx, Database database,
                                                           boolean allowColumns) {
        List<NamedArgument> parsed = new ArrayList<>();
        for (String part : splitTopLevelComma(argumentText == null ? "" : argumentText.trim())) {
            if (!part.isBlank()) {
                parsed.add(NamedArgument.parse(part));
            }
        }
        List<FunctionCall.Argument> values = new ArrayList<>();
        Map<String, FunctionCall.Argument> namedValues = new LinkedHashMap<>();
        boolean seenNamed = false;
        for (NamedArgument argument : parsed) {
            FunctionCall.Argument value = argument.isNamed() || allowColumns
                    ? toFunctionArgument(argument.valueText(), allowColumns, ctx, database)
                    : FunctionCall.Argument.literal(parseFunctionLiteralArgument(argument.valueText()));
            if (argument.isNamed()) {
                seenNamed = true;
                String key = argument.name().toUpperCase(Locale.ROOT);
                if (namedValues.putIfAbsent(key, value) != null) {
                    throw new IllegalArgumentException("Duplicate named argument: " + argument.name());
                }
                values.add(null);
            } else {
                if (seenNamed) {
                    throw new IllegalArgumentException("Positional argument after named argument in call to " + name);
                }
                values.add(value);
            }
        }
        List<Class<?>> suppliedTypes = storedFunctionArgumentTypes(values, ctx, database);
        SqlFunction function;
        try {
            function = database.getFunctionRegistry().resolve(name, suppliedTypes);
        } catch (FunctionNotFoundException e) {
            function = resolveWithDefaults(name, suppliedTypes, database, e);
        }
        List<String> parameterNames = new ArrayList<>(function.getParameters().keySet());
        List<FunctionCall.Argument> ordered = new ArrayList<>();
        Set<String> usedNames = new HashSet<>();
        for (int i = 0; i < parameterNames.size(); i++) {
            String parameter = parameterNames.get(i);
            FunctionCall.Argument value = i < values.size() && values.get(i) != null
                    ? values.get(i) : namedValues.get(parameter.toUpperCase(Locale.ROOT));
            if (value != null) {
                usedNames.add(parameter.toUpperCase(Locale.ROOT));
            } else {
                DefaultArgument defaultArgument = function.getDefault(parameter);
                if (defaultArgument == null) {
                    throw new IllegalArgumentException("Missing argument for parameter " + parameter
                            + " in call to " + name);
                }
                value = FunctionCall.Argument.literal(defaultArgument.value());
            }
            ordered.add(value);
        }
        for (String namedName : namedValues.keySet()) {
            if (!usedNames.contains(namedName)) {
                throw new IllegalArgumentException("Unknown named argument " + namedName + " in call to " + name);
            }
        }
        return new ResolvedFunctionCall(function, ordered);
    }

    private SqlFunction resolveWithDefaults(String name, List<Class<?>> suppliedTypes,
                                            Database database, FunctionNotFoundException original) {
        for (SqlFunction candidate : database.getFunctionRegistry().getAllFunctions()) {
            if (!candidate.getName().equalsIgnoreCase(name)) {
                continue;
            }
            List<Class<?>> declared = candidate.getParameterTypes();
            if (declared.size() < suppliedTypes.size()) {
                continue;
            }
            List<String> parameterNames = new ArrayList<>(candidate.getParameters().keySet());
            boolean compatible = true;
            for (int i = 0; i < declared.size(); i++) {
                if (i < suppliedTypes.size()) {
                    Class<?> actual = suppliedTypes.get(i);
                    if (actual != Object.class && !actual.equals(declared.get(i))
                            && !(FunctionTypes.isNumeric(actual) && FunctionTypes.isNumeric(declared.get(i)))) {
                        compatible = false;
                        break;
                    }
                } else if (candidate.getDefault(parameterNames.get(i)) == null) {
                    compatible = false;
                    break;
                }
            }
            if (compatible) {
                return candidate;
            }
        }
        throw original;
    }

    private FunctionCall.Argument toFunctionArgument(String text, boolean allowColumns,
                                                     ParseContext ctx, Database database) {
        if (allowColumns && FUNCTION_ARGUMENT_IDENTIFIER.matcher(text).matches()) {
            return FunctionCall.Argument.column(unquoteQualifiedIdentifier(text));
        }
        return FunctionCall.Argument.literal(parseFunctionLiteralArgument(text));
    }

    private List<Object> parseTableFunctionLiterals(String argumentText) {
        List<Object> arguments = new ArrayList<>();
        for (String part : splitTopLevelComma(argumentText == null ? "" : argumentText.trim())) {
            NamedArgument argument = NamedArgument.parse(part);
            if (argument.isNamed()) {
                throw new IllegalArgumentException("Named arguments are not supported for "
                        + TableReturningFunction.GENERATE_SERIES);
            }
            arguments.add(parseFunctionLiteralArgument(argument.valueText()));
        }
        return arguments;
    }

    private List<Class<?>> storedFunctionArgumentTypes(List<FunctionCall.Argument> arguments,
                                                       ParseContext ctx, Database database) {
        List<Class<?>> types = new ArrayList<>();
        for (FunctionCall.Argument argument : arguments) {
            if (argument == null) {
                types.add(Object.class);
                continue;
            }
            if (!argument.isColumn()) {
                types.add(argument.literal() == null ? Object.class : argument.literal().getClass());
                continue;
            }
            Class<?> type = null;
            if (ctx != null) {
                String key = normalizeColumnName(argument.column(), ctx.defaultTableName, ctx.tableAliases);
                type = ctx.combinedColumnTypes.get(key);
                if (type == null) {
                    for (Map.Entry<String, Class<?>> entry : ctx.combinedColumnTypes.entrySet()) {
                        if (entry.getKey().equalsIgnoreCase(key)) {
                            type = entry.getValue();
                            break;
                        }
                    }
                }
            }
            if (type == null && database != null) {
                String unqualified = argument.column().contains(".")
                        ? argument.column().substring(argument.column().lastIndexOf('.') + 1) : argument.column();
                for (Table table : database.getTables()) {
                    Class<?> candidate = table.getColumnTypes().get(unqualified);
                    if (candidate == null) {
                        for (Map.Entry<String, Class<?>> entry : table.getColumnTypes().entrySet()) {
                            if (entry.getKey().equalsIgnoreCase(unqualified)) {
                                candidate = entry.getValue();
                                break;
                            }
                        }
                    }
                    if (candidate != null) {
                        type = candidate;
                        break;
                    }
                }
            }
            types.add(type == null ? Object.class : type);
        }
        return types;
    }

    private static Object parseFunctionLiteralArgument(String text) {
        if (text.startsWith("'") && text.endsWith("'")) {
            return SqlParsingUtils.normalizeStringLiteralCase(SqlLexer.extractStringLiteral(text));
        }
        if (text.equalsIgnoreCase(SqlKeywords.NULL)) {
            return null;
        }
        if (text.equalsIgnoreCase(SqlKeywords.TRUE)) {
            return Boolean.TRUE;
        }
        if (text.equalsIgnoreCase(SqlKeywords.FALSE)) {
            return Boolean.FALSE;
        }
        try {
            return text.contains(".") ? new BigDecimal(text) : Long.parseLong(text);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid function argument: " + text);
        }
    }

    /** Prompt 4 #108: constant-fold INTERVAL literals and TIMESTAMP arithmetic. */
    private Query<List<Map<String, Object>>> tryParseIntervalExpressionSelect(String sql) {
        Matcher matcher = INTERVAL_EXPRESSION_SELECT.matcher(sql);
        if (!matcher.matches()) {
            return null;
        }
        String alias = matcher.group("alias") == null
                ? null : unquoteIdentifier(matcher.group("alias"));
        String timestamp = matcher.group("timestamp");
        if (timestamp != null) {
            IntervalType.Interval delta = IntervalType.parse(unescapeQuotes(matcher.group("timeInterval")));
            LocalDateTime base = parseTimestampLiteral(timestamp);
            boolean add = "+".equals(matcher.group("timeOp"));
            LocalDateTime result = IntervalType.plus(base,
                    add ? delta : IntervalType.multiply(delta, -1L));
            return new ConstantSelectQuery(alias == null ? "timestamp" : alias, result);
        }
        String timestampLast = matcher.group("timestampLast");
        if (timestampLast != null) {
            IntervalType.Interval delta = IntervalType.parse(unescapeQuotes(matcher.group("intervalFirst")));
            LocalDateTime result = IntervalType.plus(parseTimestampLiteral(timestampLast), delta);
            return new ConstantSelectQuery(alias == null ? "timestamp" : alias, result);
        }
        String interval = matcher.group("interval");
        if (interval != null) {
            IntervalType.Interval value = IntervalType.parse(unescapeQuotes(interval));
            String factor = matcher.group("factor");
            if (factor != null) {
                value = IntervalType.multiply(value, Long.parseLong(factor));
            }
            return new ConstantSelectQuery(alias == null ? "interval" : alias, IntervalType.canonical(value));
        }
        String leftInterval = matcher.group("leftInterval");
        if (leftInterval != null) {
            IntervalType.Interval value = IntervalType.multiply(
                    IntervalType.parse(unescapeQuotes(leftInterval)),
                    Long.parseLong(matcher.group("leftFactor")));
            return new ConstantSelectQuery(alias == null ? "interval" : alias, IntervalType.canonical(value));
        }
        return null;
    }

    private Query<List<Map<String, Object>>> tryParseTypeOperationSelect(String sql) {
        if (!hasTypeOperator(sql)) {
            return null;
        }
        Matcher inet = INET_OPERATION_SELECT.matcher(sql);
        if (inet.matches()) {
            String left = TypeOperatorSql.unescape(inet.group("left"));
            String right = TypeOperatorSql.unescape(inet.group("right"));
            String op = inet.group("op");
            Object value = switch (op) {
                case "<<" -> InetType.contains(right, left);
                case ">>" -> InetType.contains(left, right);
                case "&&" -> InetType.overlaps(left, right);
                default -> throw new IllegalArgumentException("Unsupported INET operator: " + op);
            };
            String alias = inet.group("alias") == null
                    ? ("<<".equals(op) ? "subnet" : ">>".equals(op) ? "supernet" : "overlap")
                    : unquoteIdentifier(inet.group("alias"));
            return new ConstantSelectQuery(alias, value);
        }
        Matcher bit = BIT_OPERATION_SELECT.matcher(sql);
        if (bit.matches()) {
            String left = TypeOperatorSql.bitValue(bit.group("left"));
            String right = TypeOperatorSql.bitValue(bit.group("right"));
            String op = bit.group("op");
            Object value = switch (op) {
                case "&" -> BitType.and(left, right);
                case "|" -> BitType.or(left, right);
                case "#" -> BitType.xor(left, right);
                default -> throw new IllegalArgumentException("Unsupported BIT operator: " + op);
            };
            String alias = bit.group("alias") == null
                    ? ("&".equals(op) ? "bit_and" : "|".equals(op) ? "bit_or" : "bit_xor")
                    : unquoteIdentifier(bit.group("alias"));
            return new ConstantSelectQuery(alias, value);
        }
        Matcher not = BIT_NOT_SELECT.matcher(sql);
        if (not.matches()) {
            String value = BitType.not(TypeOperatorSql.bitValue(not.group("value")));
            String alias = not.group("alias") == null
                    ? "bit_not" : unquoteIdentifier(not.group("alias"));
            return new ConstantSelectQuery(alias, value);
        }
        return null;
    }

    private static String unescapeQuotes(String text) {
        return text == null ? null : text.replace("''", "'");
    }

    private static LocalDateTime parseTimestampLiteral(String text) {
        String value = unescapeQuotes(text).trim();
        if (value.matches("\\d{4}-\\d{2}-\\d{2}")) {
            return LocalDate.parse(value).atStartOfDay();
        }
        try {
            return LocalDateTime.parse(value, DATETIME_MS_FORMATTER);
        } catch (Exception ignored) {
            return LocalDateTime.parse(value, DATETIME_FORMATTER);
        }
    }

    /** Sentinel for "not a constant literal" (null is a valid NULL literal). */
    private static final Object MISSING_LITERAL = new Object();

    private static boolean isIdentifierToken(SqlLexer.Token token) {
        return token.type == SqlLexer.TokenType.IDENTIFIER
                || token.type == SqlLexer.TokenType.QUOTED_IDENTIFIER;
    }

    private static boolean isComparisonOperatorToken(SqlLexer.Token token) {
        if (token.type != SqlLexer.TokenType.COMPARISON_OPERATOR) {
            return false;
        }
        return switch (token.value) {
            case "=", "!=", "<>", "<", ">", "<=", ">=" -> true;
            default -> false;
        };
    }

    private static Object parseConstantLiteral(SqlLexer.Token token) {
        return switch (token.type) {
            case INTEGER -> {
                try {
                    yield Long.parseLong(token.value);
                } catch (NumberFormatException e) {
                    yield MISSING_LITERAL;
                }
            }
            case DECIMAL -> {
                try {
                    yield new BigDecimal(token.value);
                } catch (NumberFormatException e) {
                    yield MISSING_LITERAL;
                }
            }
            case STRING_LITERAL -> SqlParsingUtils.normalizeStringLiteralCase(SqlLexer.extractStringLiteral(token.value));
            case LITERAL -> switch (token.value.toUpperCase()) {
                case SqlKeywords.TRUE -> Boolean.TRUE;
                case SqlKeywords.FALSE -> Boolean.FALSE;
                case SqlKeywords.NULL -> null;
                default -> MISSING_LITERAL;
            };
            default -> MISSING_LITERAL;
        };
    }

    /**
     * Constant-folds a comparison of two literals. NULL operands yield null
     * (SQL UNKNOWN); numbers compare numerically, booleans and strings by
     * their natural order. Mixed types are not equal and cannot be ordered.
     */
    private static Object evaluateConstantComparison(Object left, String operator, Object right) {
        if (left == null || right == null) {
            return null;
        }
        int comparison;
        if (left instanceof Number ln && right instanceof Number rn) {
            comparison = new BigDecimal(ln.toString()).compareTo(new BigDecimal(rn.toString()));
        } else if (left.getClass() == right.getClass() && left instanceof Comparable<?> cmp) {
            @SuppressWarnings("unchecked")
            Comparable<Object> comparable = (Comparable<Object>) cmp;
            comparison = comparable.compareTo(right);
        } else {
            // Mixed types: only equality is defined, and they never match.
            comparison = 1;
        }
        return switch (operator) {
            case "=" -> comparison == 0;
            case "!=", "<>" -> comparison != 0;
            case "<" -> comparison < 0;
            case ">" -> comparison > 0;
            case "<=" -> comparison <= 0;
            case ">=" -> comparison >= 0;
            default -> MISSING_LITERAL;
        };
    }

    /**
     * Контекст для хранения результатов фаз парсинга SELECT-запроса
     */
    private static class SelectQueryPhaseContext {
        String tableName;
        String tableAlias;
        List<String> columns;
        List<AggregateFunction> aggregates;
        List<SubQuery> subQueries;
        List<WindowFunctionCall> windowFunctions;
        List<SnippetFunction> snippetFunctions;
        Map<String, String> columnAliases;
        List<JoinInfo> joins;
        Map<String, String> tableAliases;
        Map<String, Class<?>> combinedColumnTypes;
        List<Condition> conditions;
        List<String> groupBy;
        List<HavingCondition> havingConditions;
        List<OrderByInfo> orderBy;
        Integer limit;
        Integer offset;
        List<FtsPredicate> ftsPredicates;
        List<JsonbPredicate> jsonbPredicates;
        List<JsonbProjection> jsonbProjections;
        List<FunctionCall> functionCalls;
        List<SqlMarker> sqlMarkers = List.of();
        Table derivedMainTable;

        SelectQueryPhaseContext() {
            this.columns = new ArrayList<>();
            this.aggregates = new ArrayList<>();
            this.subQueries = new ArrayList<>();
            this.windowFunctions = new ArrayList<>();
            this.snippetFunctions = new ArrayList<>();
            this.columnAliases = new HashMap<>();
            this.joins = new ArrayList<>();
            this.tableAliases = new HashMap<>();
            this.combinedColumnTypes = new HashMap<>();
            this.conditions = new ArrayList<>();
            this.ftsPredicates = new ArrayList<>();
            this.jsonbPredicates = new ArrayList<>();
            this.jsonbProjections = new ArrayList<>();
            this.functionCalls = new ArrayList<>();
            this.groupBy = new ArrayList<>();
            this.havingConditions = new ArrayList<>();
            this.orderBy = new ArrayList<>();
        }
    }

    /**
     * Основной метод, разделяющий парсинг SELECT-запроса на фазы
     */
    private SelectQueryPhaseContext parseSelectQueryPhases(String original, Database database) {
        return parseSelectQueryPhases(original, database, null);
    }

    private SelectQueryPhaseContext parseSelectQueryPhases(String original, Database database,
                                                           Table derivedMainTable) {
        SelectQueryPhaseContext context = new SelectQueryPhaseContext();
        context.derivedMainTable = derivedMainTable;

        // Фаза 1: Парсим SELECT и FROM клаузы
        parseSelectAndFromClauses(original, database, context);
        
        // Фаза 2: Парсим таблицы и соединения
        parseTableAndJoinsPhase(original, database, context);
        for (SqlMarker sqlMarker : context.sqlMarkers) {
            Class<?> type = diesel.expression.sql.CanonicalSqlRewriter.markerType(sqlMarker.expressionText());
            context.combinedColumnTypes.put(sqlMarker.key(), type);
            context.combinedColumnTypes.put(context.tableName + "." + sqlMarker.key(), type);
        }
        for (String alias : context.columnAliases.values()) {
            context.combinedColumnTypes.putIfAbsent(alias, Object.class);
            if (context.tableName != null) {
                context.combinedColumnTypes.putIfAbsent(context.tableName + "." + alias, Object.class);
            }
        }
        
        // Фаза 3: Парсим дополнительные условия (WHERE, GROUP BY, HAVING, ORDER BY, LIMIT, OFFSET)
        parseAdditionalClausesPhase(original, database, context);
        
        return context;
    }

    /**
     * Фаза 1: Парсим SELECT и FROM клаузы
     */
    private void parseSelectAndFromClauses(String original, Database database, SelectQueryPhaseContext context) {
        // Находим индекс основного FROM
        int fromIndex = findMainFromClause(original);
        if (fromIndex == -1) {
            throw new IllegalArgumentException("Недопустимый формат SELECT-запроса: отсутствует FROM");
        }

        // Извлекаем части запроса
        int selectIndex = indexOfIgnoreCase(original, SqlKeywords.SELECT);
        if (selectIndex == -1) {
            throw new IllegalArgumentException("Недопустимый формат SELECT-запроса: отсутствует SELECT");
        }
        
        String selectPartOriginal = original.substring(selectIndex + 6, fromIndex).trim();
        String tableAndJoinsOriginal = original.substring(fromIndex + 4).trim();

        // Парсим элементы SELECT
        SelectItems selectItems = parseSelectItems(selectPartOriginal, database);
        context.columns = selectItems.columns;
        context.aggregates = selectItems.aggregates;
        context.subQueries = selectItems.subQueries;
        context.windowFunctions = selectItems.windowFunctions;
        context.snippetFunctions = selectItems.snippets;
        context.jsonbProjections = selectItems.jsonbProjections;
        context.functionCalls = selectItems.functionCalls;
        context.columnAliases = selectItems.columnAliases;
        context.sqlMarkers = selectItems.sqlMarkers;
        for (SqlMarker sqlMarker : selectItems.sqlMarkers) {
            context.combinedColumnTypes.put(sqlMarker.key(), Object.class);
            context.combinedColumnTypes.put(context.tableName + "." + sqlMarker.key(), Object.class);
        }
    }

    /**
     * Фаза 2: Парсим таблицы и соединения
     */
    private void parseTableAndJoinsPhase(String original, Database database, SelectQueryPhaseContext context) {
        int fromIndex = findMainFromClause(original);
        String tableAndJoinsOriginal = original.substring(fromIndex + 4).trim();

        if (context.derivedMainTable != null) {
            Table virtualTable = context.derivedMainTable;
            context.tableName = virtualTable.getName();
            context.tableAlias = virtualTable.getName();
            context.tableAliases.put(context.tableName, context.tableName);
            context.combinedColumnTypes = new HashMap<>(virtualTable.getColumnTypes());
            return;
        }

        // Парсим таблицы и соединения
        TableJoins tableJoins = parseTableAndJoins(tableAndJoinsOriginal, database);
        context.tableName = tableJoins.tableName;
        context.tableAlias = tableJoins.tableAlias;
        context.joins = tableJoins.joins;
        context.tableAliases = tableJoins.tableAliases;
        context.combinedColumnTypes = tableJoins.combinedColumnTypes;
    }

    /**
     * Фаза 3: Парсим дополнительные условия и клаузы
     */
    private void parseAdditionalClausesPhase(String original, Database database, SelectQueryPhaseContext context) {
        int fromIndex = findMainFromClause(original);
        String tableAndJoinsOriginal = original.substring(fromIndex + 4).trim();

        // Парсим дополнительные условия и клаузы
        ParseContext ctx = new ParseContext(context.tableName, database, original, false, 
                                          context.combinedColumnTypes, context.tableAliases, context.columnAliases);
        AdditionalClauses clauses = parseAdditionalClauses(tableAndJoinsOriginal, ctx, context.aggregates,
                context.subQueries, context.functionCalls.size());
        
        context.conditions = clauses.conditions;
        context.ftsPredicates = clauses.ftsPredicates;
        context.jsonbPredicates = clauses.jsonbPredicates;
        context.functionCalls.addAll(clauses.functionCalls);
        context.groupBy = clauses.groupBy;
        context.havingConditions = clauses.havingConditions;
        context.orderBy = clauses.orderBy;
        context.limit = clauses.limit;
        context.offset = clauses.offset;
    }


    // Парсит элементы SELECT (столбцы, агрегации, подзапросы)
    private SelectItems parseSelectItems(String selectPartOriginal, Database database) {
        List<String> selectItems = splitSelectItems(selectPartOriginal);
        List<String> columns = new ArrayList<>();
        List<AggregateFunction> aggregates = new ArrayList<>();
        List<SubQuery> subQueries = new ArrayList<>();
        List<WindowFunctionCall> windowFunctions = new ArrayList<>();
        List<SnippetFunction> snippets = new ArrayList<>();
        List<JsonbProjection> jsonbProjections = new ArrayList<>();
        List<FunctionCall> functionCalls = new ArrayList<>();
        Map<String, String> columnAliases = new HashMap<>();

        Pattern aggPattern = SELECT_AGG_PATTERN;
        Pattern columnPattern = SELECT_COLUMN_PATTERN;
        Pattern subQueryPattern = SELECT_SUBQUERY_PATTERN;

        for (String item : selectItems) {
            String trimmedItem = item.trim();
            parseSingleSelectItem(trimmedItem, aggPattern, columnPattern, subQueryPattern,
                    columns, aggregates, subQueries, windowFunctions, snippets, jsonbProjections,
                    functionCalls, columnAliases, database);
        }
        for (SqlMarker sqlMarker : SqlMarkerContext.current()) {
            columnAliases.putIfAbsent(sqlMarker.key(), sqlMarker.key());
        }

        return new SelectItems(columns, aggregates, subQueries, windowFunctions, snippets,
                jsonbProjections, functionCalls, columnAliases, SqlMarkerContext.current());
    }

    private static boolean isTypeProjectionColumn(Database database, String column, boolean bit) {
        if (database == null) {
            return false;
        }
        for (Table table : database.getTables()) {
            Class<?> type = table.getColumnTypes().get(column);
            if (type == null) {
                continue;
            }
            if (bit ? type == BitType.class || type == BitVaryingType.class
                    : type == InetType.class || type == CidrType.class) {
                return true;
            }
        }
        return false;
    }

    private void parseSingleSelectItem(String trimmedItem, Pattern aggPattern, Pattern columnPattern,
                                       Pattern subQueryPattern, List<String> columns,
                                       List<AggregateFunction> aggregates, List<SubQuery> subQueries,
                                        List<WindowFunctionCall> windowFunctions, List<SnippetFunction> snippets,
                                        List<JsonbProjection> jsonbProjections, List<FunctionCall> functionCalls,
                                        Map<String, String> columnAliases, Database database) {
        Matcher functionItem = SELECT_FUNCTION_CALL_PATTERN.matcher(trimmedItem);
        if (functionItem.matches()) {
            String name = functionItem.group(1);
            if (database != null && database.getFunctionRegistry().hasFunction(name)) {
                ResolvedFunctionCall resolved = resolveStoredFunctionCall(name, functionItem.group(2),
                        null, database, true);
                SqlFunction function = resolved.function();
                String resultKey = "__FUNC_" + functionCalls.size();
                String alias = functionItem.group(3) == null
                        ? name : unquoteIdentifier(functionItem.group(3));
                functionCalls.add(new FunctionCall(resultKey, alias, function, resolved.arguments()));
                columns.add(resultKey + " AS " + alias);
                columnAliases.put(resultKey, alias);
                return;
            }
        }
        Matcher arrayConcatMatcher = ArraySql.CONCAT_ITEM.matcher(trimmedItem);
        if (arrayConcatMatcher.matches()) {
            String column = ArraySql.normalizeColumn(arrayConcatMatcher.group(1));
            String resultKey = SelectQuery.JSONB_PREFIX + jsonbProjections.size();
            String alias = arrayConcatMatcher.group(3) == null
                    ? "array_concat" : unquoteIdentifier(arrayConcatMatcher.group(3));
            jsonbProjections.add(new JsonbProjection(JsonbProjection.Kind.ARRAY_CONCAT,
                    column, List.of(), ArraySql.unescape(arrayConcatMatcher.group(2)), resultKey, alias));
            columns.add(resultKey + " AS " + alias);
            columnAliases.put(resultKey, alias);
            return;
        }
        boolean typeOperatorItem = hasTypeOperator(trimmedItem);
        Matcher inetProjection = typeOperatorItem
                ? TypeOperatorSql.INET_PROJECTION_ITEM.matcher(trimmedItem) : null;
        if (inetProjection != null && inetProjection.matches()) {
            String column = TypeOperatorSql.normalizeColumn(inetProjection.group("column"));
            if (isTypeProjectionColumn(database, column, false)) {
                String op = inetProjection.group("op");
                JsonbProjection.Kind kind = switch (op) {
                    case "<<" -> JsonbProjection.Kind.INET_SUBNET;
                    case ">>" -> JsonbProjection.Kind.INET_SUPERNET;
                    case "&&" -> JsonbProjection.Kind.INET_OVERLAP;
                    default -> throw new IllegalArgumentException("Unsupported INET operator: " + op);
                };
                String resultKey = SelectQuery.JSONB_PREFIX + jsonbProjections.size();
                String alias = inetProjection.group("alias") == null ? "inet_match"
                        : unquoteIdentifier(inetProjection.group("alias"));
                jsonbProjections.add(new JsonbProjection(kind, column, List.of(),
                        inetProjection.group("literal"), resultKey, alias));
                columns.add(resultKey + " AS " + alias);
                columnAliases.put(resultKey, alias);
                return;
            }
        }
        Matcher bitNotProjection = typeOperatorItem
                ? TypeOperatorSql.BIT_NOT_PROJECTION_ITEM.matcher(trimmedItem) : null;
        if (bitNotProjection != null && bitNotProjection.matches()) {
            String column = TypeOperatorSql.normalizeColumn(bitNotProjection.group("column"));
            if (isTypeProjectionColumn(database, column, true)) {
                String resultKey = SelectQuery.JSONB_PREFIX + jsonbProjections.size();
                String alias = bitNotProjection.group("alias") == null ? "bit_not"
                        : unquoteIdentifier(bitNotProjection.group("alias"));
                jsonbProjections.add(new JsonbProjection(JsonbProjection.Kind.BIT_NOT, column,
                        List.of(), null, resultKey, alias));
                columns.add(resultKey + " AS " + alias);
                columnAliases.put(resultKey, alias);
                return;
            }
        }
        Matcher bitProjection = typeOperatorItem
                ? TypeOperatorSql.BIT_PROJECTION_ITEM.matcher(trimmedItem) : null;
        if (bitProjection != null && bitProjection.matches()) {
            String column = TypeOperatorSql.normalizeColumn(bitProjection.group("column"));
            if (isTypeProjectionColumn(database, column, true)) {
                JsonbProjection.Kind kind = switch (bitProjection.group("op")) {
                    case "&" -> JsonbProjection.Kind.BIT_AND;
                    case "|" -> JsonbProjection.Kind.BIT_OR;
                    case "#" -> JsonbProjection.Kind.BIT_XOR;
                    default -> throw new IllegalArgumentException("Unsupported BIT operator: " + bitProjection.group("op"));
                };
                String resultKey = SelectQuery.JSONB_PREFIX + jsonbProjections.size();
                String alias = bitProjection.group("alias") == null ? "bit_op"
                        : unquoteIdentifier(bitProjection.group("alias"));
                jsonbProjections.add(new JsonbProjection(kind, column, List.of(),
                        bitProjection.group("literal"), resultKey, alias));
                columns.add(resultKey + " AS " + alias);
                columnAliases.put(resultKey, alias);
                return;
            }
        }
        Matcher uuidFunctionMatcher = JsonbSql.UUID_FUNCTION_ITEM.matcher(trimmedItem);
        if (uuidFunctionMatcher.matches()) {
            boolean v7 = !"GEN_RANDOM_UUID".equalsIgnoreCase(uuidFunctionMatcher.group(1));
            JsonbProjection.Kind kind = v7 ? JsonbProjection.Kind.UUID_V7 : JsonbProjection.Kind.UUID_V4;
            String resultKey = SelectQuery.JSONB_PREFIX + jsonbProjections.size();
            String alias = uuidFunctionMatcher.group(2) == null
                    ? (v7 ? "uuidv7" : "gen_random_uuid")
                    : unquoteIdentifier(uuidFunctionMatcher.group(2));
            jsonbProjections.add(new JsonbProjection(kind, "", List.of(), null, resultKey, alias));
            columns.add(resultKey + " AS " + alias);
            columnAliases.put(resultKey, alias);
            return;
        }
        Matcher jsonbSetMatcher = JsonbSql.JSONB_SET_ITEM.matcher(trimmedItem);
        if (jsonbSetMatcher.matches()) {
            String column = JsonbSql.normalizeColumn(jsonbSetMatcher.group(1));
            List<String> path = JsonbSql.parsePath(jsonbSetMatcher.group(2));
            String valueLiteral = JsonbSql.unescape(jsonbSetMatcher.group(3));
            String resultKey = SelectQuery.JSONB_PREFIX + jsonbProjections.size();
            String alias = jsonbSetMatcher.group(4) == null
                    ? "jsonb_set" : unquoteIdentifier(jsonbSetMatcher.group(4));
            jsonbProjections.add(new JsonbProjection(JsonbProjection.Kind.JSONB_SET,
                    column, path, valueLiteral, resultKey, alias));
            columns.add(resultKey + " AS " + alias);
            columnAliases.put(resultKey, alias);
            return;
        }
        Matcher hasKeyMatcher = JsonbSql.HAS_KEY_ITEM.matcher(trimmedItem);
        if (hasKeyMatcher.matches()) {
            String column = JsonbSql.normalizeColumn(hasKeyMatcher.group(1));
            List<String> path = JsonbSql.parsePath(hasKeyMatcher.group(2));
            String resultKey = SelectQuery.JSONB_PREFIX + jsonbProjections.size();
            String alias = hasKeyMatcher.group(3) == null
                    ? "jsonb_has_key" : unquoteIdentifier(hasKeyMatcher.group(3));
            jsonbProjections.add(new JsonbProjection(JsonbProjection.Kind.HAS_KEY,
                    column, path, null, resultKey, alias));
            columns.add(resultKey + " AS " + alias);
            columnAliases.put(resultKey, alias);
            return;
        }
        Matcher extractMatcher = JsonbSql.EXTRACT_ITEM.matcher(trimmedItem);
        if (extractMatcher.matches()) {
            String column = JsonbSql.normalizeColumn(extractMatcher.group(1));
            List<String> path = JsonbSql.parsePath(extractMatcher.group(3));
            JsonbProjection.Kind kind = "->>".equals(extractMatcher.group(2))
                    ? JsonbProjection.Kind.EXTRACT_TEXT : JsonbProjection.Kind.EXTRACT;
            String resultKey = SelectQuery.JSONB_PREFIX + jsonbProjections.size();
            String alias = extractMatcher.group(4) == null
                    ? "jsonb_extract" : unquoteIdentifier(extractMatcher.group(4));
            jsonbProjections.add(new JsonbProjection(kind, column, path, null, resultKey, alias));
            columns.add(resultKey + " AS " + alias);
            columnAliases.put(resultKey, alias);
            return;
        }
        Matcher snippetMatcher = SELECT_SNIPPET_PATTERN.matcher(trimmedItem);
        if (snippetMatcher.matches()) {
            String column = unquoteQualifiedIdentifier(snippetMatcher.group(1));
            String terms = snippetMatcher.group(2).replace("''", "'");
            int maxLength = snippetMatcher.group(3) == null
                    ? Highlighter.DEFAULT_MAX_LENGTH : Integer.parseInt(snippetMatcher.group(3));
            String resultKey = SelectQuery.FTS_SNIPPET_PREFIX + snippets.size();
            String alias = snippetMatcher.group(4) == null
                    ? "snippet" : unquoteIdentifier(snippetMatcher.group(4));
            snippets.add(new SnippetFunction(column, terms, maxLength, resultKey));
            columns.add(resultKey + " AS " + alias);
            columnAliases.put(resultKey, alias);
            return;
        }
        Matcher relevanceMatcher = SELECT_RELEVANCE_PATTERN.matcher(trimmedItem);
        if (relevanceMatcher.matches()) {
            String alias = relevanceMatcher.group(1) == null
                    ? "relevance" : unquoteIdentifier(relevanceMatcher.group(1));
            columns.add(SelectQuery.FTS_RELEVANCE_KEY + " AS " + alias);
            columnAliases.put(SelectQuery.FTS_RELEVANCE_KEY, alias);
            return;
        }
        WindowFunctionCall windowCall = parseWindowFunctionItem(trimmedItem);
        if (windowCall != null) {
            windowFunctions.add(windowCall);
            return;
        }

        Matcher aggMatcher = aggPattern.matcher(trimmedItem);
        if (aggMatcher.matches()) {
            String arg = aggMatcher.group(2);
            boolean distinct = arg.regionMatches(true, 0, "DISTINCT ", 0, 9);
            if (distinct) {
                arg = arg.substring(9).trim();
            }
            String alias = unquoteIdentifier(aggMatcher.group(3));
            QueryParser.AggregateFunction aggregate = parseAggregateArg(aggMatcher.group(1), arg, alias, database);
            aggregate.distinct = distinct;
            aggregates.add(aggregate);
            if (alias != null) {
                columnAliases.putIfAbsent(aggregate.toString().replace(MessageConstants.SQL_AS_SPACED + alias, ""), alias);
            }
            return;
        }

        Matcher subQueryMatcher = subQueryPattern.matcher(trimmedItem);
        if (subQueryMatcher.matches()) {
            parseSelectSubQuery(trimmedItem, subQueryMatcher, subQueries, columnAliases, database);
            return;
        }

        Matcher columnMatcher = columnPattern.matcher(trimmedItem);
        if (columnMatcher.matches()) {
            parseSelectColumn(columnMatcher, columns, columnAliases);
        } else if (trimmedItem.equals("*")) {
            columns.add("*");
            LOGGER.debug("Разобран столбец: *");
        } else {
            SqlMarker sqlMarker = SqlMarkerContext.current().stream()
                    .filter(m -> m.expressionText().equals(trimmedItem))
                    .findFirst().orElse(null);
            if (sqlMarker == null) {
                throw new IllegalArgumentException("Недопустимый элемент SELECT: " + trimmedItem);
            }
            columns.add(sqlMarker.key());
            columnAliases.putIfAbsent(sqlMarker.key(), sqlMarker.key());
        }
    }

    WindowFunctionCall parseWindowFunctionItem(String trimmedItem) {
        Matcher matcher = SELECT_WINDOW_PATTERN.matcher(trimmedItem);
        if (!matcher.matches()) {
            return null;
        }
        String functionName = matcher.group(1).toUpperCase();
        List<String> args = new ArrayList<>();
        String argumentText = matcher.group(2) == null ? "" : matcher.group(2).trim();
        if (!argumentText.isEmpty()) {
            for (String arg : splitTopLevelComma(argumentText)) {
                args.add(arg.trim());
            }
        }
        WindowArguments windowArguments = parseWindowArguments(functionName, args, trimmedItem);
        String overBody = matcher.group(3) == null ? "" : matcher.group(3).trim();
        String alias = unquoteIdentifier(matcher.group(4));
        List<String> partitionColumns = new ArrayList<>();
        List<OrderByInfo> orderBy = new ArrayList<>();

        WindowFrameSpec frame = WindowFrameSpec.defaultFrame();
        String clauseText = overBody;
        int rowsIndex = findClauseOutsideSubquery(overBody, SqlKeywords.ROWS);
        int rangeIndex = findClauseOutsideSubquery(overBody, SqlKeywords.RANGE);
        int frameIndex = rowsIndex < 0 ? rangeIndex : rangeIndex < 0 ? rowsIndex : Math.min(rowsIndex, rangeIndex);
        if (frameIndex >= 0) {
            frame = WindowFrameSpec.parse(overBody.substring(frameIndex).trim());
            clauseText = overBody.substring(0, frameIndex).trim();
        }

        String partitionText = clauseText;
        int orderIndex = findClauseOutsideSubquery(clauseText, SqlKeywords.ORDER_BY);
        if (orderIndex >= 0) {
            partitionText = clauseText.substring(0, orderIndex).trim();
            String orderText = clauseText.substring(orderIndex + SqlKeywords.ORDER_BY.length()).trim();
            if (orderText.isEmpty()) {
                throw new IllegalArgumentException("Empty window ORDER BY clause: " + trimmedItem);
            }
            orderBy.addAll(parseWindowOrderBy(orderText));
        }
        if (!partitionText.isEmpty()) {
            Matcher partitionMatcher = WINDOW_PARTITION_PATTERN.matcher(partitionText);
            if (!partitionMatcher.matches()) {
                throw new IllegalArgumentException("Invalid window PARTITION BY clause: " + partitionText);
            }
            for (String part : splitTopLevelComma(partitionMatcher.group(1))) {
                String column = unquoteQualifiedIdentifier(part.trim());
                if (column == null) {
                    throw new IllegalArgumentException("Invalid window PARTITION BY column: " + part);
                }
                partitionColumns.add(column);
            }
        }

        String canonicalKey = functionName + "(" + String.join(",", args) + ") OVER (" + overBody + ")";
        return new WindowFunctionCall(functionName, windowArguments.argument, windowArguments.valueColumn,
                windowArguments.offset, windowArguments.defaultValue, partitionColumns, orderBy, frame,
                alias, canonicalKey);
    }

    private WindowArguments parseWindowArguments(String functionName, List<String> args, String trimmedItem) {
        if (functionName.equals(SqlKeywords.ROW_NUMBER) || functionName.equals(SqlKeywords.RANK)
                || functionName.equals(SqlKeywords.DENSE_RANK)) {
            if (!args.isEmpty()) {
                throw new IllegalArgumentException(functionName + " takes no arguments: " + trimmedItem);
            }
            return new WindowArguments(0, null, 1, null);
        }
        if (functionName.equals(SqlKeywords.NTILE)) {
            requireArgumentCount(functionName, args, 1, trimmedItem);
            return new WindowArguments(parsePositiveInt(args.get(0), "NTILE bucket count"), null, 1, null);
        }
        if (functionName.equals(SqlKeywords.LAG) || functionName.equals(SqlKeywords.LEAD)) {
            if (args.isEmpty() || args.size() > 3) {
                throw new IllegalArgumentException(functionName + " requires 1 to 3 arguments: " + trimmedItem);
            }
            String column = parseWindowColumn(args.get(0), trimmedItem);
            int offset = args.size() > 1 ? parseNonNegativeInt(args.get(1), functionName + " offset") : 1;
            Object defaultValue = args.size() > 2 ? parseWindowDefault(args.get(2)) : null;
            return new WindowArguments(0, column, offset, defaultValue);
        }
        if (functionName.equals(SqlKeywords.FIRST_VALUE) || functionName.equals(SqlKeywords.LAST_VALUE)) {
            requireArgumentCount(functionName, args, 1, trimmedItem);
            return new WindowArguments(0, parseWindowColumn(args.get(0), trimmedItem), 1, null);
        }
        if (functionName.equals(SqlKeywords.NTH_VALUE)) {
            requireArgumentCount(functionName, args, 2, trimmedItem);
            return new WindowArguments(0, parseWindowColumn(args.get(0), trimmedItem),
                    parsePositiveInt(args.get(1), "NTH_VALUE position"), null);
        }
        if (functionName.equals(SqlKeywords.SUM) || functionName.equals(SqlKeywords.AVG)
                || functionName.equals(SqlKeywords.COUNT) || functionName.equals(SqlKeywords.MIN)
                || functionName.equals(SqlKeywords.MAX)) {
            requireArgumentCount(functionName, args, 1, trimmedItem);
            String argument = args.get(0).trim();
            if (argument.equals("*")) {
                if (!functionName.equals(SqlKeywords.COUNT)) {
                    throw new IllegalArgumentException(functionName + " does not accept *: " + trimmedItem);
                }
                return new WindowArguments(0, null, 1, null);
            }
            return new WindowArguments(0, parseWindowColumn(argument, trimmedItem), 1, null);
        }
        throw new IllegalArgumentException("Unsupported window function: " + functionName);
    }

    private void requireArgumentCount(String functionName, List<String> args, int expected, String trimmedItem) {
        if (args.size() != expected) {
            throw new IllegalArgumentException(functionName + " requires " + expected
                    + (expected == 1 ? " argument: " : " arguments: ") + trimmedItem);
        }
    }

    private String parseWindowColumn(String text, String trimmedItem) {
        String column = unquoteQualifiedIdentifier(text);
        if (column == null) {
            throw new IllegalArgumentException("Invalid window function column: " + text + " in " + trimmedItem);
        }
        return column;
    }

    private int parsePositiveInt(String text, String label) {
        try {
            int value = Integer.parseInt(text);
            if (value <= 0) {
                throw new IllegalArgumentException(label + " must be positive: " + text);
            }
            return value;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid " + label + ": " + text, e);
        }
    }

    private int parseNonNegativeInt(String text, String label) {
        try {
            int value = Integer.parseInt(text);
            if (value < 0) {
                throw new IllegalArgumentException(label + " must not be negative: " + text);
            }
            return value;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid " + label + ": " + text, e);
        }
    }

    private Object parseWindowDefault(String text) {
        String token = text.trim();
        if (token.equalsIgnoreCase(SqlKeywords.NULL)) {
            return null;
        }
        if (token.length() >= 2 && token.startsWith("'") && token.endsWith("'")) {
            return SqlParsingUtils.normalizeStringLiteralCase(SqlLexer.extractStringLiteral(token));
        }
        if (token.equalsIgnoreCase(SqlKeywords.TRUE)) {
            return Boolean.TRUE;
        }
        if (token.equalsIgnoreCase(SqlKeywords.FALSE)) {
            return Boolean.FALSE;
        }
        try {
            BigDecimal value = new BigDecimal(token);
            return value.scale() <= 0 && value.precision() <= 18 ? value.longValueExact() : value;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid window function default: " + token, e);
        }
    }

    private static final class WindowArguments {
        final int argument;
        final String valueColumn;
        final int offset;
        final Object defaultValue;

        WindowArguments(int argument, String valueColumn, int offset, Object defaultValue) {
            this.argument = argument;
            this.valueColumn = valueColumn;
            this.offset = offset;
            this.defaultValue = defaultValue;
        }
    }

    private List<OrderByInfo> parseWindowOrderBy(String orderText) {
        List<OrderByInfo> orderBy = new ArrayList<>();
        for (String part : splitTopLevelComma(orderText)) {
            Matcher matcher = ORDER_BY_ITEM_PATTERN.matcher(part.trim());
            if (!matcher.matches()) {
                throw new IllegalArgumentException("Invalid window ORDER BY item: " + part.trim());
            }
            String column = unquoteQualifiedIdentifier(matcher.group(1).trim());
            if (column == null) {
                throw new IllegalArgumentException("Invalid window ORDER BY column: " + part.trim());
            }
            boolean ascending = matcher.group(2) == null
                    || !SqlKeywords.DESC.equalsIgnoreCase(matcher.group(2));
            orderBy.add(new OrderByInfo(column, ascending));
        }
        return orderBy;
    }

    private AggregateFunction parseAggregateArg(String funcName, String arg, String alias, Database database) {
        boolean isSubQuery = arg.startsWith("(") && arg.endsWith(")");
        String subQueryStr = isSubQuery ? arg.substring(1, arg.length() - 1).trim() : null;
        String column = isSubQuery ? null
                : (arg.equals("*") ? null : unquoteQualifiedIdentifier(arg));

        if (isSubQuery) {
            Query<?> subQuery = parse(subQueryStr, database);
            LOGGER.debug("Parsed {}(subquery){}", funcName, alias != null ? MessageConstants.SQL_AS_SPACED + alias : "");
            return new AggregateFunction(funcName, new SubQuery(subQuery, null), alias);
        } else {
            LOGGER.debug("Parsed {}({}){}", funcName, column == null ? "*" : column, alias != null ? MessageConstants.SQL_AS_SPACED + alias : "");
            return new AggregateFunction(funcName, column, alias);
        }
    }

    private void parseSelectSubQuery(String trimmedItem, Matcher subQueryMatcher,
                                      List<SubQuery> subQueries, Map<String, String> columnAliases, Database database) {
        int subQueryEnd = findMatchingParenthesis(trimmedItem, 0);
        if (subQueryEnd == -1) {
            throw new IllegalArgumentException("Недопустимый синтаксис подзапроса в SELECT: " + trimmedItem);
        }
        String subQueryStr = trimmedItem.substring(1, subQueryEnd).trim();
        if (subQueryStr.isEmpty()) {
            throw new IllegalArgumentException("Пустой подзапрос в SELECT: " + trimmedItem);
        }
        String alias = unquoteIdentifier(subQueryMatcher.group(1));
        Query<?> subQuery = parse(subQueryStr, database);
        SubQuery newSubQuery = new SubQuery(subQuery, alias);
        subQueries.add(newSubQuery);
        if (alias != null) {
            String subQueryKey = ErrorMessages.SUBQUERY_PREFIX + subQueries.size();
            columnAliases.put(subQueryKey, alias);
        }
        LOGGER.debug("Parsed SELECT subquery: {}{}", subQueryStr, alias != null ? MessageConstants.SQL_AS_SPACED + alias : "");
    }

    private void parseSelectColumn(Matcher columnMatcher, List<String> columns, Map<String, String> columnAliases) {
        String column = unquoteQualifiedIdentifier(columnMatcher.group(1));
        String alias = unquoteIdentifier(columnMatcher.group(2));
        columns.add(column);
        if (alias != null) {
            columnAliases.put(column, alias);
            LOGGER.debug("Разобран столбец с алиасом: {} AS {}", column, alias);
        } else {
            LOGGER.debug("Разобран столбец: {}", column);
        }
    }

    // Парсит таблицы и соединения
    private TableJoins parseTableAndJoins(String tableAndJoinsOriginal, Database database) {
        String tableAndJoins = normalizeQueryString(tableAndJoinsOriginal).trim();
        List<JoinInfo> joins = new ArrayList<>();
        String tableName;
        String tableAlias = null;
        Map<String, String> tableAliases = new HashMap<>();

        Pattern joinPattern = JOIN_CLAUSE_PATTERN;
        Matcher joinMatcher = joinPattern.matcher(tableAndJoins);
        List<String> joinParts = new ArrayList<>();
        int lastEnd = 0;
        while (joinMatcher.find()) {
            joinParts.add(tableAndJoins.substring(lastEnd, joinMatcher.start()).trim());
            joinParts.add(joinMatcher.group(1).trim());
            lastEnd = joinMatcher.end();
        }
        joinParts.add(tableAndJoins.substring(lastEnd).trim());

        String mainTablePart = joinParts.get(0).trim();
        Matcher clauseTruncator = TABLE_CLAUSE_TRUNCATOR_PATTERN.matcher(mainTablePart);
        if (clauseTruncator.find()) {
            mainTablePart = mainTablePart.substring(0, clauseTruncator.start()).trim();
        }
        String[] mainTableTokens = mainTablePart.split("\\s+");
        tableName = unquoteIdentifier(mainTableTokens[0].trim());
        if (mainTableTokens.length > 1) {
            if (mainTableTokens.length == 3 && mainTableTokens[1].equalsIgnoreCase(SqlKeywords.AS)) {
                tableAlias = unquoteIdentifier(mainTableTokens[2].trim());
            } else if (mainTableTokens.length == 2) {
                tableAlias = unquoteIdentifier(mainTableTokens[1].trim());
            }
        }
        if (tableAlias != null) {
            tableAliases.put(tableAlias, tableName);
            LOGGER.debug("Разобран алиас главной таблицы: {} -> {}", tableAlias, tableName);
        }

        Table mainTable = database.getTable(tableName);
        if (mainTable == null) {
            throw new IllegalArgumentException("Таблица не найдена: " + tableName);
        }

        Map<String, Class<?>> combinedColumnTypes = new HashMap<>(mainTable.getColumnTypes());
        tableAliases.put(tableName, tableName);

        String mainTableName = tableName;
        joins = parseJoins(joinParts, mainTableName, database, tableAndJoinsOriginal, tableAliases, combinedColumnTypes);

        return new TableJoins(mainTableName, tableAlias, joins, tableAliases, combinedColumnTypes);
    }

    // Парсит JOIN-части (выделено из parseTableAndJoins для снижения
    // когнитивной сложности — java:S3776). Мутирует tableAliases и
    // combinedColumnTypes, возвращает список JoinInfo.
    private List<JoinInfo> parseJoins(List<String> joinParts, String mainTableName, Database database,
            String tableAndJoinsOriginal, Map<String, String> tableAliases,
            Map<String, Class<?>> combinedColumnTypes) {
        List<JoinInfo> joins = new ArrayList<>();
        String tableName = mainTableName;
        for (int i = 1; i < joinParts.size() - 1; i += 2) {
            String joinTypeStr = joinParts.get(i).toUpperCase();
            String joinPart = joinParts.get(i + 1).trim();

            JoinType joinType = parseJoinType(joinTypeStr);
            if (isCorrelatedSubqueryJoin(joinType)) {
                int closeParen = findMatchingParenthesis(joinPart, 0);
                String subQuery = joinPart.substring(1, closeParen).trim();
                String rest = joinPart.substring(closeParen + 1).trim();
                String[] restTokens = rest.split("\\s+");
                String alias = null;
                if (restTokens.length > 0) {
                    String aliasToken = restTokens[0];
                    if (aliasToken.equalsIgnoreCase(SqlKeywords.AS) && restTokens.length > 1) {
                        aliasToken = restTokens[1];
                    }
                    alias = unquoteIdentifier(aliasToken.trim());
                }
                if (alias == null || alias.isEmpty()) {
                    throw new IllegalArgumentException(joinTypeStr + " subquery requires an alias: " + joinPart);
                }
                tableAliases.put(alias, alias);
                joins.add(new JoinInfo(tableName, alias, alias, null, null, joinType, new ArrayList<>(), subQuery));
                tableName = alias;
                continue;
            }
            String joinTableName;
            String joinTableAlias = null;
            List<Condition> onConditions = new ArrayList<>();

            // Обновляем разделение joinPart
            Pattern clausePattern = JOIN_PART_CLAUSE_PATTERN;
            Matcher clauseMatcher = clausePattern.matcher(joinPart);
            String onClausePart = joinPart;
            if (clauseMatcher.find()) {
                onClausePart = joinPart.substring(0, clauseMatcher.start()).trim();
                LOGGER.debug("Обрезана часть после ON до {}: {}", clauseMatcher.group(1), onClausePart);
            }

// Обновляем разделение joinPart
            String[] joinTableTokens;
            if (joinType == JoinType.CROSS) {
                joinTableTokens = new String[]{joinPart.trim()};
            } else {
                // Ищем позицию ON вне скобок и кавычек
                int onIndex = findOnClausePosition(joinPart);
                if (onIndex == -1) {
                    throw new IllegalArgumentException("Недопустимый формат " + joinTypeStr + ": отсутствует ON");
                }
                String joinTablePart = joinPart.substring(0, onIndex).trim();
                String onClause = joinPart.substring(onIndex + 2).trim(); // Пропускаем SqlKeywords.ON
                joinTableTokens = new String[]{joinTablePart, onClause};
            }

            String joinTablePart = joinTableTokens[0].trim();
            String[] joinTableParts = joinTablePart.split("\\s+");
            joinTableName = unquoteIdentifier(joinTableParts[0].trim());
            joinTableAlias = parseJoinTableAlias(joinTableParts);
            if (joinTableAlias != null) {
                tableAliases.put(joinTableAlias, joinTableName);
                LOGGER.debug("Разобран алиас таблицы соединения: {} -> {}", joinTableAlias, joinTableName);
            }

            if (joinType == JoinType.CROSS) {
                processCrossJoin(joinTableName, joinTableAlias, joinPart, joinTableTokens, database,
                        combinedColumnTypes, tableAliases, joins, tableName, joinType, onConditions);
            } else {
                processStandardJoin(joinTableName, joinTableAlias, joinTypeStr, joinTableTokens,
                        tableName, tableAndJoinsOriginal, database, combinedColumnTypes, tableAliases,
                        joins, joinType);
            }
            tableName = joinTableName;
        }
        return joins;
    }

    private String parseJoinTableAlias(String[] joinTableParts) {
        if (joinTableParts.length > 1) {
            if (joinTableParts.length == 3 && joinTableParts[1].equalsIgnoreCase(SqlKeywords.AS)) {
                return unquoteIdentifier(joinTableParts[2].trim());
            } else if (joinTableParts.length == 2) {
                return unquoteIdentifier(joinTableParts[1].trim());
            }
        }
        return null;
    }

    private void processCrossJoin(String joinTableName, String joinTableAlias, String joinPart,
                                  String[] joinTableTokens, Database database,
                                  Map<String, Class<?>> combinedColumnTypes, Map<String, String> tableAliases,
                                  List<JoinInfo> joins, String tableName, JoinType joinType,
                                  List<Condition> onConditions) {
        Table joinTable = database.getTable(joinTableName);
        if (joinTable == null) {
            throw new IllegalArgumentException("Таблица соединения не найдена: " + joinTableName);
        }
        combinedColumnTypes.putAll(joinTable.getColumnTypes());
        tableAliases.put(joinTableName, joinTableName);
        if (joinTableTokens.length > 1 && !joinTableTokens[1].trim().isEmpty()) {
            String remaining = joinTableTokens[1].trim();
            if (remaining.toUpperCase().contains(MessageConstants.SQL_ON_SPACED)) {
                throw new IllegalArgumentException("CROSS JOIN не поддерживает ON: " + joinPart);
            }
        }
        LOGGER.debug("Разобран CROSS JOIN: таблица={}, алиас={}", joinTableName, joinTableAlias);
        joins.add(new JoinInfo(tableName, joinTableName, joinTableAlias, null, null, joinType, onConditions));
    }

    private void processStandardJoin(String joinTableName, String joinTableAlias, String joinTypeStr,
                                     String[] joinTableTokens, String tableName, String tableAndJoinsOriginal,
                                     Database database, Map<String, Class<?>> combinedColumnTypes,
                                     Map<String, String> tableAliases, List<JoinInfo> joins, JoinType joinType) {
        if (joinTableTokens.length != 2) {
            throw new IllegalArgumentException("Недопустимый формат " + joinTypeStr + ": неверный ON");
        }
        String onClause = joinTableTokens[1].trim();

        Table joinTable = database.getTable(joinTableName);
        if (joinTable == null) {
            throw new IllegalArgumentException("Таблица соединения не найдена: " + joinTableName);
        }
        combinedColumnTypes.putAll(joinTable.getColumnTypes());
        tableAliases.put(joinTableName, joinTableName);

        List<Condition> onConditions = parseConditions(onClause, new ParseContext(tableName, database, tableAndJoinsOriginal, true,
                combinedColumnTypes, tableAliases, new HashMap<>()));

        for (Condition cond : onConditions) {
            validateJoinCondition(cond, tableName, joinTableName, tableAliases);
        }

        LOGGER.debug( "Разобранные условия ON для {0}: {1}", new Object[]{joinTypeStr, onConditions});
        joins.add(new JoinInfo(tableName, joinTableName, joinTableAlias, null, null, joinType, onConditions));
    }

    // Парсит тип соединения
    private JoinType parseJoinType(String joinTypeStr) {
        return switch (joinTypeStr.toUpperCase()) {
            case SqlKeywords.JOIN, SqlKeywords.INNER_JOIN -> JoinType.INNER;
            case SqlKeywords.LEFT_JOIN, SqlKeywords.LEFT_OUTER_JOIN -> JoinType.LEFT_OUTER;
            case SqlKeywords.RIGHT_JOIN, SqlKeywords.RIGHT_OUTER_JOIN -> JoinType.RIGHT_OUTER;
            case SqlKeywords.FULL_JOIN, SqlKeywords.FULL_OUTER_JOIN -> JoinType.FULL_OUTER;
            case SqlKeywords.LEFT_INNER_JOIN -> JoinType.LEFT_INNER;
            case SqlKeywords.RIGHT_INNER_JOIN -> JoinType.RIGHT_INNER;
            case SqlKeywords.CROSS_JOIN -> JoinType.CROSS;
            case SqlKeywords.CROSS_JOIN_LATERAL, SqlKeywords.INNER_JOIN_LATERAL, SqlKeywords.JOIN_LATERAL ->
                    JoinType.LATERAL;
            case SqlKeywords.CROSS_APPLY -> JoinType.CROSS_APPLY;
            case SqlKeywords.OUTER_APPLY -> JoinType.OUTER_APPLY;
            default -> throw new IllegalArgumentException("Неподдерживаемый тип соединения: " + joinTypeStr);
        };
    }

    // Парсит дополнительные клаузы (WHERE, GROUP BY, HAVING, ORDER BY, LIMIT, OFFSET)
    private AdditionalClauses parseAdditionalClauses(String tableAndJoinsOriginal, ParseContext ctx,
                                                     List<AggregateFunction> aggregates, List<SubQuery> subQueries,
                                                     int functionStartIndex) {
        // Prompt 37 (java:S2259): tableAndJoinsOriginal is nullable; dereferencing
        // it in findClauseOutsideSubquery below would NPE.
        if (tableAndJoinsOriginal == null) {
            throw new QueryParseException("Table and joins clause must not be null");
        }
        
        AdditionalClausesBuilder builder = new AdditionalClausesBuilder();
        builder.setFunctionStartIndex(functionStartIndex);
        
        // Parse clauses in order: GROUP BY, ORDER BY, LIMIT/OFFSET, WHERE
        parseGroupByClause(tableAndJoinsOriginal, ctx, aggregates, builder);
        parseOrderByClause(tableAndJoinsOriginal, ctx, subQueries, builder);
        parseLimitOffsetClause(tableAndJoinsOriginal, builder);
        parseWhereClause(tableAndJoinsOriginal, ctx, builder);
        
        return builder.build();
    }
    
    private static class AdditionalClausesBuilder {
        private List<Condition> conditions = new ArrayList<>();
        private List<String> groupBy = new ArrayList<>();
        private List<HavingCondition> havingConditions = new ArrayList<>();
        private List<OrderByInfo> orderBy = new ArrayList<>();
        private Integer limit = null;
        private Integer offset = null;
        private Map<String, String> groupBySubQueries = new HashMap<>();
        private List<FtsPredicate> ftsPredicates = List.of();
        private List<JsonbPredicate> jsonbPredicates = List.of();
        private List<FunctionCall> functionCalls = new ArrayList<>();
        private int functionStartIndex;

        public void setFunctionStartIndex(int functionStartIndex) {
            this.functionStartIndex = functionStartIndex;
        }

        public void addFunctionCalls(List<FunctionCall> extra) {
            this.functionCalls.addAll(extra);
        }

        public void setFtsPredicates(List<FtsPredicate> ftsPredicates) {
            this.ftsPredicates = ftsPredicates;
        }

        public void setJsonbPredicates(List<JsonbPredicate> jsonbPredicates) {
            this.jsonbPredicates = jsonbPredicates;
        }

        public void addJsonbPredicates(List<JsonbPredicate> extra) {
            List<JsonbPredicate> combined = new ArrayList<>(this.jsonbPredicates);
            combined.addAll(extra);
            this.jsonbPredicates = combined;
        }

        public void setGroupBy(List<String> groupBy, List<HavingCondition> havingConditions, Map<String, String> groupBySubQueries) {
            this.groupBy = groupBy;
            this.havingConditions = havingConditions;
            this.groupBySubQueries = groupBySubQueries;
        }
        
        public void setOrderBy(List<OrderByInfo> orderBy) {
            this.orderBy = orderBy;
        }
        
        public void setLimitOffset(Integer limit, Integer offset) {
            this.limit = limit;
            this.offset = offset;
        }
        
        public void setConditions(List<Condition> conditions) {
            this.conditions = conditions;
        }
        
        public AdditionalClauses build() {
            AdditionalClauses clauses = new AdditionalClauses(conditions, groupBy, havingConditions, orderBy, limit, offset, groupBySubQueries);
            clauses.setFtsPredicates(ftsPredicates);
            clauses.setJsonbPredicates(jsonbPredicates);
            clauses.setFunctionCalls(functionCalls);
            return clauses;
        }
    }
    
    private void parseGroupByClause(String tableAndJoinsOriginal, ParseContext ctx, 
                                   List<AggregateFunction> aggregates, AdditionalClausesBuilder builder) {
        int groupByIndex = findClauseOutsideSubquery(tableAndJoinsOriginal, SqlKeywords.GROUP_BY);
        if (groupByIndex != -1) {
            Map<String, String> groupBySubQueries = new HashMap<>();
            ParsedGroupBy parsedGroupBy = extractGroupBy(tableAndJoinsOriginal, groupByIndex,
                    ctx.defaultTableName, ctx.database, ctx.combinedColumnTypes, ctx.tableAliases,
                    ctx.columnAliases, groupBySubQueries, aggregates, ctx);
            builder.setGroupBy(parsedGroupBy.groupBy, parsedGroupBy.havingConditions, groupBySubQueries);
        }
    }
    
    private void parseOrderByClause(String tableAndJoinsOriginal, ParseContext ctx, 
                                   List<SubQuery> subQueries, AdditionalClausesBuilder builder) {
        int orderByIndex = findClauseOutsideSubquery(tableAndJoinsOriginal, SqlKeywords.ORDER_BY);
        if (orderByIndex != -1) {
            ParsedOrderBy parsedOrderBy = extractOrderBy(tableAndJoinsOriginal, orderByIndex,
                    ctx.defaultTableName, ctx.combinedColumnTypes, ctx.tableAliases,
                    ctx.columnAliases, subQueries);
            builder.setOrderBy(parsedOrderBy.orderBy);
        }
    }
    
    private void parseLimitOffsetClause(String tableAndJoinsOriginal, AdditionalClausesBuilder builder) {
        int limitIndex = findClauseOutsideSubquery(tableAndJoinsOriginal, SqlKeywords.LIMIT);
        if (limitIndex != -1) {
            parseWithLimit(tableAndJoinsOriginal, limitIndex, builder);
        } else {
            parseWithoutLimit(tableAndJoinsOriginal, builder);
        }
    }
    
    private void parseWithLimit(String tableAndJoinsOriginal, int limitIndex, AdditionalClausesBuilder builder) {
        ParsedLimitOffset parsedLimit = extractLimit(tableAndJoinsOriginal, limitIndex);
        // Prompt 37 (java:S2259): extractLimit returns a record with nullable
        // Integer fields; guard before dereferencing.
        if (parsedLimit == null) {
            throw new QueryParseException("Failed to parse LIMIT clause");
        }
        builder.setLimitOffset(parsedLimit.limit, parsedLimit.offset);
    }
    
    private void parseWithoutLimit(String tableAndJoinsOriginal, AdditionalClausesBuilder builder) {
        int offsetIndex = findClauseOutsideSubquery(tableAndJoinsOriginal, SqlKeywords.OFFSET);
        if (offsetIndex != -1) {
            Integer extractedOffset = extractOffset(tableAndJoinsOriginal, offsetIndex);
            // Prompt 37 (java:S2259): extractOffset can return null.
            if (extractedOffset != null) {
                builder.setLimitOffset(null, extractedOffset);
            }
        }
    }
    
    private String extractFunctionPredicates(String conditionStr, AdditionalClausesBuilder builder,
                                             ParseContext ctx) {
        Matcher matcher = WHERE_FUNCTION_PREDICATE.matcher(conditionStr);
        StringBuffer rewritten = new StringBuffer();
        List<FunctionCall> calls = new ArrayList<>();
        while (matcher.find()) {
            String name = matcher.group(2);
            if (ctx.database == null || !ctx.database.getFunctionRegistry().hasFunction(name)) {
                continue;
            }
            ResolvedFunctionCall resolved = resolveStoredFunctionCall(name, matcher.group(3),
                    ctx, ctx.database, true);
            List<FunctionCall.Argument> arguments = resolved.arguments();
            SqlFunction function = resolved.function();
            String resultKey = "__FUNC_" + (builder.functionStartIndex + calls.size());
            String conjunction = matcher.group(1) == null ? "" : matcher.group(1) + " ";
            ctx.combinedColumnTypes.put(
                    normalizeColumnName(resultKey, ctx.defaultTableName, ctx.tableAliases),
                    function.getReturnType());
            calls.add(new FunctionCall(resultKey, name, function, arguments));
            matcher.appendReplacement(rewritten, Matcher.quoteReplacement(
                    conjunction + resultKey + matcher.group(4) + matcher.group(5)));
        }
        matcher.appendTail(rewritten);
        if (calls.isEmpty()) {
            return conditionStr;
        }
        builder.addFunctionCalls(calls);
        return rewritten.toString().trim();
    }

    private void parseWhereClause(String tableAndJoinsOriginal, ParseContext ctx, AdditionalClausesBuilder builder) {
        int whereIndex = findClauseOutsideSubquery(tableAndJoinsOriginal, SqlKeywords.WHERE);
        if (whereIndex != -1) {
            String conditionStr = trimToClause(tableAndJoinsOriginal.substring(whereIndex + 6).trim());
            conditionStr = extractFtsPredicates(conditionStr, builder);
            conditionStr = extractJsonbPredicates(conditionStr, builder, ctx);
            conditionStr = extractArrayPredicates(conditionStr, builder, ctx);
            conditionStr = extractTypePredicates(conditionStr, builder, ctx);
            conditionStr = extractFunctionPredicates(conditionStr, builder, ctx);
            conditionStr = normalizeCastLiterals(conditionStr);
            List<Condition> conditions = parseConditions(conditionStr, ctx);
            builder.setConditions(conditions);
        }
    }

    /** Prompt 4 #108: fold ENUM/INTERVAL casts in WHERE before generic tokenization. */
    private String normalizeCastLiterals(String conditionStr) {
        Matcher matcher = WHERE_CAST_PATTERN.matcher(conditionStr);
        StringBuffer result = new StringBuffer();
        while (matcher.find()) {
            String castType = matcher.group(2).toUpperCase(Locale.ROOT);
            boolean supported = SqlKeywords.TYPE_INTERVAL.equals(castType)
                    || isInetCast(castType) || isBitCast(castType)
                    || (currentDatabase != null && currentDatabase.hasEnumType(castType));
            if (!supported) {
                continue;
            }
            Object value = parseCastLiteral(matcher.group(1), castType);
            String replacement = value == null ? SqlKeywords.NULL
                    : "'" + value.toString().replace("'", "''") + "'";
            matcher.appendReplacement(result, Matcher.quoteReplacement(replacement));
        }
        matcher.appendTail(result);
        return result.toString();
    }

    private String extractFtsPredicates(String conditionStr, AdditionalClausesBuilder builder) {
        List<FtsPredicate> predicates = new ArrayList<>();
        List<int[]> spans = new ArrayList<>();
        Matcher matchMatcher = FTS_MATCH_PATTERN.matcher(conditionStr);
        while (matchMatcher.find()) {
            spans.add(new int[]{matchMatcher.start(), matchMatcher.end()});
            predicates.add(new FtsPredicate(normalizeFtsColumn(matchMatcher.group(1)),
                    matchMatcher.group(2).replace("''", "'"), true));
        }
        Matcher operatorMatcher = FTS_OPERATOR_PATTERN.matcher(conditionStr);
        while (operatorMatcher.find()) {
            boolean overlaps = false;
            for (int[] span : spans) {
                if (operatorMatcher.start() < span[1] && operatorMatcher.end() > span[0]) {
                    overlaps = true;
                    break;
                }
            }
            if (overlaps) {
                continue;
            }
            spans.add(new int[]{operatorMatcher.start(), operatorMatcher.end()});
            predicates.add(new FtsPredicate(normalizeFtsColumn(operatorMatcher.group(1)),
                    operatorMatcher.group(2).replace("''", "'"), false));
        }
        if (spans.isEmpty()) {
            return conditionStr;
        }
        spans.sort(Comparator.comparingInt(span -> span[0]));
        StringBuilder remaining = new StringBuilder(conditionStr);
        for (int i = spans.size() - 1; i >= 0; i--) {
            remaining.delete(spans.get(i)[0], spans.get(i)[1]);
        }
        String cleaned = remaining.toString()
                .replaceAll("(?i)^\\s*(AND|OR)\\b\\s*", "")
                .replaceAll("(?i)\\b(AND|OR)\\s*$", "")
                .trim();
        builder.setFtsPredicates(predicates);
        return cleaned;
    }

    private String extractJsonbPredicates(String conditionStr, AdditionalClausesBuilder builder, ParseContext ctx) {
        List<JsonbPredicate> predicates = new ArrayList<>();
        List<int[]> spans = new ArrayList<>();
        collectJsonbSpans(JsonbSql.CONTAINS_CONDITION.matcher(conditionStr), spans, predicates,
                JsonbPredicate.Kind.CONTAINS, 1, 2, ctx);
        collectJsonbSpans(JsonbSql.KEY_EXISTS_CONDITION.matcher(conditionStr), spans, predicates,
                JsonbPredicate.Kind.KEY_EXISTS, 1, 2, ctx);
        collectExtractSpans(JsonbSql.EXTRACT_CONDITION.matcher(conditionStr), spans, predicates);
        if (spans.isEmpty()) {
            return conditionStr;
        }
        spans.sort(Comparator.comparingInt(span -> span[0]));
        StringBuilder remaining = new StringBuilder(conditionStr);
        for (int i = spans.size() - 1; i >= 0; i--) {
            remaining.delete(spans.get(i)[0], spans.get(i)[1]);
        }
        String cleaned = remaining.toString()
                .replaceAll("(?i)^\\s*(AND|OR)\\b\\s*", "")
                .replaceAll("(?i)\\b(AND|OR)\\s*$", "")
                .trim();
        builder.setJsonbPredicates(predicates);
        return cleaned;
    }

    private static boolean isArrayColumn(ParseContext ctx, String column) {
        if (ctx == null || ctx.combinedColumnTypes == null) {
            return false;
        }
        String unqualified = column.contains(".") ? column.substring(column.lastIndexOf('.') + 1) : column;
        for (Map.Entry<String, Class<?>> entry : ctx.combinedColumnTypes.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(unqualified)) {
                return entry.getValue() == ArrayType.class;
            }
        }
        return false;
    }

    private String extractArrayPredicates(String conditionStr, AdditionalClausesBuilder builder, ParseContext ctx) {
        List<JsonbPredicate> predicates = new ArrayList<>();
        List<int[]> spans = new ArrayList<>();
        collectArraySpans(ArraySql.OVERLAP_CONDITION.matcher(conditionStr), spans, predicates,
                JsonbPredicate.Kind.ARRAY_OVERLAP, ctx);
        collectArraySpans(ArraySql.CONTAINS_CONDITION.matcher(conditionStr), spans, predicates,
                JsonbPredicate.Kind.ARRAY_CONTAINS, ctx);
        collectArraySpans(ArraySql.CONTAINED_BY_CONDITION.matcher(conditionStr), spans, predicates,
                JsonbPredicate.Kind.ARRAY_CONTAINED_BY, ctx);
        if (spans.isEmpty()) {
            return conditionStr;
        }
        spans.sort(Comparator.comparingInt(span -> span[0]));
        StringBuilder remaining = new StringBuilder(conditionStr);
        for (int i = spans.size() - 1; i >= 0; i--) {
            remaining.delete(spans.get(i)[0], spans.get(i)[1]);
        }
        String cleaned = remaining.toString()
                .replaceAll("(?i)^\\s*(AND|OR)\\b\\s*", "")
                .replaceAll("(?i)\\b(AND|OR)\\s*$", "")
                .trim();
        builder.addJsonbPredicates(predicates);
        return cleaned;
    }

    private static boolean isTypeColumn(ParseContext ctx, String column, boolean bit) {
        if (ctx == null || ctx.combinedColumnTypes == null) {
            return false;
        }
        String unqualified = column.contains(".") ? column.substring(column.lastIndexOf('.') + 1) : column;
        for (Map.Entry<String, Class<?>> entry : ctx.combinedColumnTypes.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(unqualified)) {
                Class<?> type = entry.getValue();
                return bit ? type == BitType.class || type == BitVaryingType.class
                        : type == InetType.class || type == CidrType.class;
            }
        }
        return false;
    }

    private static boolean hasTypeOperator(String text) {
        return text.indexOf("<<") >= 0 || text.indexOf(">>") >= 0 || text.indexOf("&&") >= 0
                || text.indexOf('&') >= 0 || text.indexOf('|') >= 0
                || text.indexOf('#') >= 0 || text.indexOf('~') >= 0;
    }

    /** Prompt 4 #109: extract INET/CIDR and BIT predicates before generic tokenization. */
    private String extractTypePredicates(String conditionStr, AdditionalClausesBuilder builder, ParseContext ctx) {
        if (!hasTypeOperator(conditionStr)) {
            return conditionStr;
        }
        List<JsonbPredicate> predicates = new ArrayList<>();
        List<int[]> spans = new ArrayList<>();
        Matcher inet = TypeOperatorSql.INET_CONDITION.matcher(conditionStr);
        while (inet.find()) {
            if (jsonbSpanOverlaps(spans, inet.start(), inet.end())) {
                continue;
            }
            String column = TypeOperatorSql.normalizeColumn(inet.group("column"));
            if (!isTypeColumn(ctx, column, false)) {
                continue;
            }
            spans.add(new int[]{inet.start(), inet.end()});
            JsonbPredicate.Kind kind = switch (inet.group("op")) {
                case "<<" -> JsonbPredicate.Kind.INET_SUBNET;
                case ">>" -> JsonbPredicate.Kind.INET_SUPERNET;
                case "&&" -> JsonbPredicate.Kind.INET_OVERLAP;
                default -> throw new IllegalArgumentException("Unsupported INET operator: " + inet.group("op"));
            };
            predicates.add(new JsonbPredicate(kind, column, List.of(),
                    TypeOperatorSql.unescape(inet.group("literal"))));
        }
        Matcher bit = TypeOperatorSql.BIT_CONDITION.matcher(conditionStr);
        while (bit.find()) {
            if (jsonbSpanOverlaps(spans, bit.start(), bit.end())) {
                continue;
            }
            String column = TypeOperatorSql.normalizeColumn(bit.group("column"));
            if (!isTypeColumn(ctx, column, true)) {
                continue;
            }
            spans.add(new int[]{bit.start(), bit.end()});
            predicates.add(new JsonbPredicate(JsonbPredicate.Kind.BIT_MASK_EQUALS, column, List.of(),
                    bit.group("literal"), bit.group("op"), bit.group("expected")));
        }
        if (spans.isEmpty()) {
            return conditionStr;
        }
        spans.sort(Comparator.comparingInt(span -> span[0]));
        StringBuilder remaining = new StringBuilder(conditionStr);
        for (int i = spans.size() - 1; i >= 0; i--) {
            remaining.delete(spans.get(i)[0], spans.get(i)[1]);
        }
        String cleaned = remaining.toString()
                .replaceAll("(?i)^\\s*(AND|OR)\\b\\s*", "")
                .replaceAll("(?i)\\b(AND|OR)\\s*$", "")
                .trim();
        builder.addJsonbPredicates(predicates);
        return cleaned;
    }

    private void collectArraySpans(Matcher matcher, List<int[]> spans, List<JsonbPredicate> predicates,
                                   JsonbPredicate.Kind kind, ParseContext ctx) {
        while (matcher.find()) {
            if (jsonbSpanOverlaps(spans, matcher.start(), matcher.end())) {
                continue;
            }
            String column = ArraySql.normalizeColumn(matcher.group(1));
            if (!isArrayColumn(ctx, column)) {
                continue;
            }
            spans.add(new int[]{matcher.start(), matcher.end()});
            predicates.add(new JsonbPredicate(kind, column, List.of(), ArraySql.unescape(matcher.group(2))));
        }
    }

    private void collectJsonbSpans(Matcher matcher, List<int[]> spans, List<JsonbPredicate> predicates,
                                   JsonbPredicate.Kind kind, int columnGroup, int literalGroup, ParseContext ctx) {
        while (matcher.find()) {
            if (jsonbSpanOverlaps(spans, matcher.start(), matcher.end())) {
                continue;
            }
            String column = JsonbSql.normalizeColumn(matcher.group(columnGroup));
            if (isArrayColumn(ctx, column)) {
                continue;
            }
            spans.add(new int[]{matcher.start(), matcher.end()});
            predicates.add(new JsonbPredicate(kind, JsonbSql.normalizeColumn(matcher.group(columnGroup)),
                    kind == JsonbPredicate.Kind.KEY_EXISTS
                            ? JsonbSql.parsePath(matcher.group(literalGroup)) : List.of(),
                    JsonbSql.unescape(matcher.group(literalGroup))));
        }
    }

    private void collectExtractSpans(Matcher matcher, List<int[]> spans, List<JsonbPredicate> predicates) {
        while (matcher.find()) {
            if (jsonbSpanOverlaps(spans, matcher.start(), matcher.end())) {
                continue;
            }
            spans.add(new int[]{matcher.start(), matcher.end()});
            JsonbPredicate.Kind kind = "->>".equals(matcher.group(2))
                    ? JsonbPredicate.Kind.EXTRACT_TEXT_EQUALS : JsonbPredicate.Kind.EXTRACT_EQUALS;
            predicates.add(new JsonbPredicate(kind, JsonbSql.normalizeColumn(matcher.group(1)),
                    JsonbSql.parsePath(matcher.group(3)), JsonbSql.unescape(matcher.group(5))));
        }
    }

    private boolean jsonbSpanOverlaps(List<int[]> spans, int start, int end) {
        for (int[] span : spans) {
            if (start < span[1] && end > span[0]) {
                return true;
            }
        }
        return false;
    }

    private static String normalizeFtsColumn(String value) {
        return unquoteIdentifier(value).toUpperCase(Locale.ROOT);
    }

    

    private record ParsedGroupBy(List<String> groupBy, List<HavingCondition> havingConditions, int endIndex) {}
    private record ParsedOrderBy(List<OrderByInfo> orderBy) {}
    private record ParsedLimitOffset(Integer limit, Integer offset) {}

    private ParsedGroupBy extractGroupBy(String text, int groupByIndex, String tableName, Database database,
            Map<String, Class<?>> combinedColumnTypes, Map<String, String> tableAliases,
            Map<String, String> columnAliases, Map<String, String> groupBySubQueries,
            List<AggregateFunction> aggregates, ParseContext ctx) {
        int orderByIndex = findClauseOutsideSubquery(text, SqlKeywords.ORDER_BY);
        int limitIndex = findClauseOutsideSubquery(text, SqlKeywords.LIMIT);
        int endIndex = text.length();
        for (int idx : new int[]{orderByIndex, limitIndex}) {
            if (idx != -1 && idx > groupByIndex && idx < endIndex) {
                endIndex = idx;
            }
        }
        String groupByClause = text.substring(groupByIndex + 8, endIndex).trim();
        int havingIndex = findClauseOutsideSubquery(groupByClause, SqlKeywords.HAVING);
        String havingClause = null;
        if (havingIndex != -1) {
            havingClause = groupByClause.substring(havingIndex + 6).trim();
            groupByClause = groupByClause.substring(0, havingIndex).trim();
        }
        List<String> groupBy = parseGroupByClause(groupByClause, tableName, database,
                combinedColumnTypes, tableAliases, columnAliases, groupBySubQueries);
        List<HavingCondition> havingConditions = havingClause != null
                ? parseHavingConditions(havingClause, ctx, aggregates) : new ArrayList<>();
        return new ParsedGroupBy(groupBy, havingConditions, endIndex);
    }

    private ParsedOrderBy extractOrderBy(String text, int orderByIndex, String defaultTableName,
            Map<String, Class<?>> combinedColumnTypes, Map<String, String> tableAliases,
            Map<String, String> columnAliases, List<SubQuery> subQueries) {
        String orderByClause = text.substring(orderByIndex + 8).trim();
        Pattern orderByLimitPattern = ORDER_BY_LIMIT_PATTERN;
        Matcher orderByLimitMatcher = orderByLimitPattern.matcher(orderByClause);
        if (orderByLimitMatcher.find()) {
            orderByClause = orderByClause.substring(0, orderByLimitMatcher.start()).trim();
        }
        List<OrderByInfo> orderBy = parseOrderByClause(orderByClause, defaultTableName,
                combinedColumnTypes, tableAliases, columnAliases, subQueries);
        return new ParsedOrderBy(orderBy);
    }

    private ParsedLimitOffset extractLimit(String text, int limitIndex) {
        String afterLimit = text.substring(limitIndex + 5).trim();
        Pattern limitPattern = LIMIT_VALUE_PATTERN;
        Matcher limitMatcher = limitPattern.matcher(afterLimit);
        if (!limitMatcher.find()) {
            throw new IllegalArgumentException("Недопустимый формат LIMIT: " + afterLimit);
        }
        Integer limitVal = Integer.parseInt(limitMatcher.group(1));
        Integer offsetVal = null;
        Pattern offsetTailPattern = OFFSET_TAIL_PATTERN;
        Matcher offsetTailMatcher = offsetTailPattern.matcher(afterLimit);
        if (offsetTailMatcher.find()) {
            offsetVal = Integer.parseInt(offsetTailMatcher.group(1));
        }
        return new ParsedLimitOffset(limitVal, offsetVal);
    }

    private Integer extractOffset(String text, int offsetIndex) {
        String afterOffset = text.substring(offsetIndex + 6).trim();
        Pattern offsetPattern = OFFSET_VALUE_PATTERN;
        Matcher offsetMatcher = offsetPattern.matcher(afterOffset);
        if (!offsetMatcher.find()) {
            throw new IllegalArgumentException("Недопустимый формат OFFSET: " + afterOffset);
        }
        return Integer.parseInt(offsetMatcher.group(1));
    }

    private record ClauseScanToken(String tokenType, int endPos) {}

    private int findClauseOutsideSubquery(String query, String clause) {
        if (query == null || clause == null || query.isEmpty() || clause.isEmpty()) {
            LOGGER.debug("Недопустимый ввод: query={}, clause={}", query, clause);
            return -1;
        }

        int parenDepth = 0;
        int lastClauseIndex = -1;
        int currentPos = 0;
        boolean inQuotes = false;
        Pattern clausePattern = CLAUSE_SCAN_PATTERN_CACHE.computeIfAbsent(clause.toUpperCase(),
                k -> Pattern.compile("\\b" + Pattern.quote(k) + "\\b"));

        while (currentPos < query.length()) {
            ClauseScanToken token = matchClauseScanToken(query, currentPos, clausePattern);
            if (token != null) {
                if (ErrorMessages.TAG_QUOTED_STRING.equals(token.tokenType)) {
                    currentPos = token.endPos;
                } else if (MessageConstants.TOKEN_CLAUSE.equals(token.tokenType) && !inQuotes && parenDepth == 0) {
                    lastClauseIndex = currentPos;
                    currentPos = token.endPos;
                } else {
                    parenDepth = updateClauseScanParenDepth(token.tokenType, parenDepth);
                    if (parenDepth < 0) {
LOGGER.error("Несбалансированные скобки в запросе на позиции {}: {}", currentPos, query);
                        return -1;
                    }
                    currentPos = token.endPos;
                }
            } else {
                currentPos++;
            }
        }

        if (parenDepth != 0) {
LOGGER.error("Несбалансированные скобки в запросе: parenDepth={}, query={}", parenDepth, query);
            return -1;
        }

        if (lastClauseIndex != -1) {
LOGGER.debug("Найдено последнее {} на индексе {} в запросе: {}", clause, lastClauseIndex, query);
            return lastClauseIndex;
        }

LOGGER.debug("Допустимое {} не найдено вне подзапросов в запросе: {}", clause, query);
        return -1;
    }

    private ClauseScanToken matchClauseScanToken(String query, int currentPos, Pattern clausePattern) {
        Matcher quotedStringMatcher = CLAUSE_QUOTED_STRING_PATTERN
                .matcher(query).region(currentPos, query.length());
        Matcher openParenMatcher = OPEN_PAREN_REGEX.matcher(query).region(currentPos, query.length());
        Matcher closeParenMatcher = CLOSE_PAREN_REGEX.matcher(query).region(currentPos, query.length());
        Matcher clauseMatcher = clausePattern.matcher(query.toUpperCase()).region(currentPos, query.length());

        if (quotedStringMatcher.lookingAt()) {
            return new ClauseScanToken(ErrorMessages.TAG_QUOTED_STRING, quotedStringMatcher.end());
        } else if (openParenMatcher.lookingAt()) {
            return new ClauseScanToken(ErrorMessages.TAG_OPEN_PAREN, openParenMatcher.end());
        } else if (closeParenMatcher.lookingAt()) {
            return new ClauseScanToken(ErrorMessages.TAG_CLOSE_PAREN, closeParenMatcher.end());
        } else if (clauseMatcher.lookingAt()) {
            return new ClauseScanToken(MessageConstants.TOKEN_CLAUSE, clauseMatcher.end());
        }
        return null;
    }

    private int updateClauseScanParenDepth(String tokenType, int parenDepth) {
        if (tokenType.equals(ErrorMessages.TAG_OPEN_PAREN)) {
            return parenDepth + 1;
        } else if (tokenType.equals(ErrorMessages.TAG_CLOSE_PAREN)) {
            return parenDepth - 1;
        }
        return parenDepth;
    }

     private int findOnClausePosition(String joinPart) {
         boolean[] inQuotes = {false};
         int[] parenDepth = {0};
         Pattern onPattern = ON_KEYWORD_PATTERN;
         int[] onIndex = {-1};
         IntStream.range(0, joinPart.length()).forEach(i -> {
             char c = joinPart.charAt(i);
             if (c == '\'') {
                 inQuotes[0] = !inQuotes[0];
             } else if (!inQuotes[0]) {
                 if (c == '(') {
                     parenDepth[0]++;
                 } else if (c == ')') {
                     parenDepth[0]--;
                 } else if (parenDepth[0] == 0) {
                     Matcher onMatcher = onPattern.matcher(joinPart.substring(i));
                     if (onMatcher.lookingAt()) {
                         onIndex[0] = i;
                     }
                 }
             }
         });
         return onIndex[0];
     }
    private List<String> splitSelectItems(String selectPart) {
        if (selectPart == null || selectPart.trim().isEmpty()) {
            return new ArrayList<>();
        }

        // Split on top-level commas (outside quotes and parentheses). The previous
        // regex split {@code (?=([^']*'[^']*')*[^']*$)(?![^()]*\\)),\\s*} could overflow
        // the regex stack on long inputs with many quotes.
        List<String> selectItems = new ArrayList<>();
        for (String part : splitTopLevelComma(selectPart)) {
            String trimmed = part.trim();
            if (!trimmed.isEmpty()) {
                selectItems.add(trimmed);
            }
        }

        return selectItems;
    }

    private List<OrderByInfo> parseOrderByClause(String orderByClause, String defaultTableName,
                                                 Map<String, Class<?>> combinedColumnTypes,
                                                 Map<String, String> tableAliases,
                                                 Map<String, String> columnAliases,
                                                 List<SubQuery> subQueries) {
        List<OrderByInfo> orderBy = new ArrayList<>();
        String[] orderItems = orderByClause.split(",");
        Pattern orderPattern = ORDER_BY_ITEM_PATTERN;

        for (String item : orderItems) {
            String trimmedItem = item.trim();
            Matcher limitMatcher = Pattern.compile("(?i)^(.*?)\\s+LIMIT\\s+\\d+(?:\\s+OFFSET\\s+\\d+)?\\s*$")
                    .matcher(trimmedItem);
            if (limitMatcher.matches()) {
                trimmedItem = limitMatcher.group(1).trim();
            }
            Matcher directionMatcher = Pattern.compile("(?i)^(.*?)\\s+(ASC|DESC)\\s*$")
                    .matcher(trimmedItem);
            String explicitDirection = null;
            if (directionMatcher.matches()) {
                trimmedItem = directionMatcher.group(1).trim();
                explicitDirection = directionMatcher.group(2);
            }
            Matcher orderMatcher = orderPattern.matcher(trimmedItem);
            if (!orderMatcher.matches()) {
                LOGGER.error("Invalid ORDER BY item: {}", trimmedItem);
                throw new IllegalArgumentException("Invalid ORDER BY item: " + trimmedItem);
            }
            String column = unquoteQualifiedIdentifier(orderMatcher.group(1).trim());
            // Prompt 39 (java:S2259): unquoteQualifiedIdentifier returns null
            // for null input; guard against dereferencing it below.
            if (column == null) {
                throw new IllegalArgumentException("Invalid ORDER BY column: " + trimmedItem);
            }
            String direction = explicitDirection != null ? explicitDirection.toUpperCase()
                    : orderMatcher.group(2) != null ? orderMatcher.group(2).toUpperCase() : SqlKeywords.ASC;
            boolean ascending = direction.equals(SqlKeywords.ASC);

            String unqualifiedColumn = column.contains(".") ? column.split("\\.")[1].trim() : column;
            OrderColumnContext orderContext = new OrderColumnContext(column, unqualifiedColumn,
                    defaultTableName, combinedColumnTypes, tableAliases, columnAliases, subQueries);
            OrderColumnMatch match = resolveOrderColumn(orderContext);

            if (!match.found) {
                for (String alias : columnAliases.values()) {
                    if (alias.equalsIgnoreCase(unqualifiedColumn)) {
                        match = new OrderColumnMatch(true, unqualifiedColumn);
                        break;
                    }
                }
            }
            if (!match.found) {
LOGGER.error("Unknown column, alias, or subquery in ORDER BY: {}, available columns: {}, aliases: {}, subqueries: {}", unqualifiedColumn, combinedColumnTypes.keySet(), tableAliases.keySet(), subQueries);
                throw new IllegalArgumentException("Invalid column name or subquery in ORDER BY: " + unqualifiedColumn);
            }
            column = match.column;

            orderBy.add(new OrderByInfo(column, ascending));
            LOGGER.debug("Parsed ORDER BY item: column={}, ascending={}", column, ascending);
        }

        return orderBy;
    }

    private static final class OrderColumnContext {
        final String column;
        final String unqualifiedColumn;
        final String defaultTableName;
        final Map<String, Class<?>> combinedColumnTypes;
        final Map<String, String> tableAliases;
        final Map<String, String> columnAliases;
        final List<SubQuery> subQueries;

        OrderColumnContext(String column, String unqualifiedColumn, String defaultTableName,
                           Map<String, Class<?>> combinedColumnTypes, Map<String, String> tableAliases,
                           Map<String, String> columnAliases, List<SubQuery> subQueries) {
            this.column = column;
            this.unqualifiedColumn = unqualifiedColumn;
            this.defaultTableName = defaultTableName;
            this.combinedColumnTypes = combinedColumnTypes;
            this.tableAliases = tableAliases;
            this.columnAliases = columnAliases;
            this.subQueries = subQueries;
        }
    }

    private static final class OrderColumnMatch {
        final boolean found;
        final String column;

        OrderColumnMatch(boolean found, String column) {
            this.found = found;
            this.column = column;
        }
    }

    private OrderColumnMatch resolveOrderColumn(OrderColumnContext ctx) {
        if (columnExistsInTypes(ctx.unqualifiedColumn, ctx.combinedColumnTypes)) {
            return new OrderColumnMatch(true, ctx.column);
        }
        String aliasResolvedColumn = resolveColumnAliasResolved(ctx);
        if (aliasResolvedColumn != null) {
            return new OrderColumnMatch(true, aliasResolvedColumn);
        }
        if (ctx.tableAliases.containsKey(ctx.unqualifiedColumn)) {
            return new OrderColumnMatch(true, ctx.column);
        }
        if (subQueryAliasExists(ctx.unqualifiedColumn, ctx.subQueries)) {
            return new OrderColumnMatch(true, ctx.column);
        }
        if (ctx.unqualifiedColumn.equalsIgnoreCase("relevance")) {
            return new OrderColumnMatch(true, SelectQuery.FTS_RELEVANCE_KEY);
        }
        return new OrderColumnMatch(true, ctx.column);
    }

    private boolean columnExistsInTypes(String unqualifiedColumn, Map<String, Class<?>> combinedColumnTypes) {
        for (Map.Entry<String, Class<?>> entry : combinedColumnTypes.entrySet()) {
            String entryKeyUnqualified = entry.getKey().contains(".") ? entry.getKey().split("\\.")[1].trim() : entry.getKey();
            if (entryKeyUnqualified.equalsIgnoreCase(unqualifiedColumn)) {
                return true;
            }
        }
        return false;
    }

    private String resolveColumnAliasResolved(OrderColumnContext ctx) {
        for (Map.Entry<String, String> aliasEntry : ctx.columnAliases.entrySet()) {
            if (aliasEntry.getValue().equalsIgnoreCase(ctx.unqualifiedColumn)) {
                String actualColumn = aliasEntry.getKey();
                String normalizedColumn = normalizeColumnName(actualColumn, ctx.defaultTableName, ctx.tableAliases);
                for (Map.Entry<String, Class<?>> entry : ctx.combinedColumnTypes.entrySet()) {
                    String entryKeyUnqualified = entry.getKey().contains(".") ? entry.getKey().split("\\.")[1].trim() : entry.getKey();
                    if (entryKeyUnqualified.equalsIgnoreCase(normalizedColumn.contains(".") ? normalizedColumn.split("\\.")[1].trim() : normalizedColumn)) {
                        return actualColumn;
                    }
                }
                break;
            }
        }
        return null;
    }

    private boolean subQueryAliasExists(String unqualifiedColumn, List<SubQuery> subQueries) {
        for (SubQuery subQuery : subQueries) {
            if (subQuery.alias != null && subQuery.alias.equalsIgnoreCase(unqualifiedColumn)) {
                return true;
            }
        }
        return false;
    }

    private List<String> parseGroupByClause(String groupByClause, String defaultTableName, Database database,
                                            Map<String, Class<?>> combinedColumnTypes, Map<String, String> tableAliases,
                                            Map<String, String> columnAliases, Map<String, String> groupBySubQueries) {
        List<String> groupBy = new ArrayList<>();
        List<String> items = splitSelectItems(groupByClause);
        Pattern columnPattern = GROUP_BY_COLUMN_PATTERN;

        for (String item : items) {
            String trimmedItem = item.trim();
            Matcher columnMatcher = columnPattern.matcher(trimmedItem);
            if (columnMatcher.matches()) {
                String columnOrSubQuery = columnMatcher.group(1);
                if (columnOrSubQuery.toUpperCase().startsWith("(") && columnOrSubQuery.toUpperCase().contains(SqlKeywords.SELECT)) {
                    String subQueryStr = columnOrSubQuery.substring(1, columnOrSubQuery.length() - 1).trim();
                    parse(subQueryStr, database);
                    String marker = ErrorMessages.SUBQUERY_PREFIX + System.currentTimeMillis();
                    groupBy.add(marker);
                    if (groupBySubQueries != null) {
                        groupBySubQueries.put(marker, subQueryStr);
                    }
                } else {
                    columnOrSubQuery = unquoteQualifiedIdentifier(columnOrSubQuery);
                    // Prompt 39 (java:S2259): unquoteQualifiedIdentifier can
                    // return null; guard before it is dereferenced below.
                    if (columnOrSubQuery == null) {
                        throw new IllegalArgumentException("Invalid GROUP BY column: " + trimmedItem);
                    }
                    for (Map.Entry<String, String> aliasEntry : columnAliases.entrySet()) {
                        if (aliasEntry.getValue().equalsIgnoreCase(columnOrSubQuery)) {
                            columnOrSubQuery = aliasEntry.getKey();
                            break;
                        }
                    }
                    String normalizedColumn = normalizeColumnName(columnOrSubQuery, defaultTableName, tableAliases);
                    validateColumn(normalizedColumn, combinedColumnTypes);
                    groupBy.add(normalizedColumn);
                }
            } else {
                LOGGER.error("Недопустимый элемент GROUP BY: {}", trimmedItem);
                throw new IllegalArgumentException("Недопустимый элемент GROUP BY: " + trimmedItem);
            }
        }
        return groupBy;
    }


    private void validateJoinCondition(Condition condition, String leftTable, String rightTable, Map<String, String> tableAliases) {
        LOGGER.debug("Validating condition: {} for tables {}, {}, aliases: {}", condition, leftTable, rightTable, tableAliases);
        if (condition.isGrouped()) {
            for (Condition subCond : condition.subConditions) {
                validateJoinCondition(subCond, leftTable, rightTable, tableAliases);
            }
            return;
        }
        if (condition.column != null) {
            String prefix = condition.column.contains(".") ? condition.column.split("\\.")[0] : null;
            if (prefix != null
                    && !tableAliases.getOrDefault(prefix, prefix).equalsIgnoreCase(leftTable)
                    && !tableAliases.getOrDefault(prefix, prefix).equalsIgnoreCase(rightTable)) {
                throw new IllegalArgumentException("Invalid table or alias in ON condition: " + prefix +
                        ", expected " + leftTable + " or " + rightTable);
            }
        }
        if (condition.rightColumn != null) {
            String prefix = condition.rightColumn.contains(".") ? condition.rightColumn.split("\\.")[0] : null;
            if (prefix != null
                    && !tableAliases.getOrDefault(prefix, prefix).equalsIgnoreCase(leftTable)
                    && !tableAliases.getOrDefault(prefix, prefix).equalsIgnoreCase(rightTable)) {
                throw new IllegalArgumentException("Invalid table or alias in ON condition (right column): " + prefix +
                        ", expected " + leftTable + " or " + rightTable);
            }
        }
    }

    /** Uppercases an unquoted identifier, preserving the case of quoted ones. */
    private static String normalizeIdentifier(String identifier) {
        String trimmed = identifier.trim();
        if (trimmed.startsWith("\"") && trimmed.endsWith("\"")) {
            return unquoteIdentifier(trimmed);
        }
        return trimmed.toUpperCase(java.util.Locale.ROOT);
    }

    /** Finds the first standalone SELECT keyword, ignoring quoted strings and identifiers. */
    private static int findSelectKeyword(String sql) {
        boolean inSingleQuote = false;
        boolean inDoubleQuote = false;
        for (int i = 0; i + SqlKeywords.SELECT.length() <= sql.length(); i++) {
            char current = sql.charAt(i);
            if (current == '\'' && !inDoubleQuote) {
                inSingleQuote = !inSingleQuote;
                continue;
            }
            if (current == '"' && !inSingleQuote) {
                inDoubleQuote = !inDoubleQuote;
                continue;
            }
            if (inSingleQuote || inDoubleQuote) {
                continue;
            }
            int end = i + SqlKeywords.SELECT.length();
            if (i > 0 && (Character.isLetterOrDigit(sql.charAt(i - 1)) || sql.charAt(i - 1) == '_')) {
                continue;
            }
            if (end < sql.length()
                    && (Character.isLetterOrDigit(sql.charAt(end)) || sql.charAt(end) == '_')) {
                continue;
            }
            if (sql.regionMatches(true, i, SqlKeywords.SELECT, 0, SqlKeywords.SELECT.length())) {
                return i;
            }
        }
        return -1;
    }

    private Query<List<Map<String, Object>>> parseInsertSelectQuery(String original, Database database,
                                                                     String returningSql,
                                                                     int selectPos) {
        String head = original.substring(SqlKeywords.INSERT_INTO.length(), selectPos).trim();
        String tableName;
        List<String> columns;
        int open = head.indexOf('(');
        if (open >= 0) {
            int close = head.lastIndexOf(')');
            if (close < open) {
                throw new SyntaxErrorException("Invalid INSERT ... SELECT column list");
            }
            tableName = normalizeIdentifier(head.substring(0, open).trim());
            columns = Arrays.stream(head.substring(open + 1, close).split(","))
                    .map(String::trim)
                    .filter(part -> !part.isEmpty())
                    .map(QueryParser::unquoteIdentifier)
                    .collect(Collectors.toList());
            if (columns.isEmpty()) {
                columns = null;
            }
        } else {
            tableName = normalizeIdentifier(head);
            columns = null;
        }
        String selectSql = original.substring(selectPos).trim();
        Table table = database.getTable(tableName);
        if (table == null) {
            throw new IllegalArgumentException(ErrorMessages.TABLE_NOT_FOUND_PREFIX + tableName);
        }
        List<String> returningColumns = parseReturningColumns(returningSql, table.getColumnTypes());
        if (columns != null) {
            for (String column : columns) {
                if (!table.getColumnTypes().containsKey(column)) {
                    throw new IllegalArgumentException(ErrorMessages.UNKNOWN_COLUMN_PREFIX + column);
                }
            }
            String primaryKeyColumn = table.getPrimaryKeyColumn();
            if (primaryKeyColumn != null && table.getSequences().containsKey(primaryKeyColumn)
                    && columns.contains(primaryKeyColumn)) {
                throw new IllegalArgumentException(
                        "Cannot specify value for sequence-based primary key column: " + primaryKeyColumn);
            }
        }
        LOGGER.info("Parsed INSERT ... SELECT query: table={}, columns={}", tableName, columns);
        return InsertQuery.withSelect(selectSql, columns, database, returningColumns);
    }

    private Query<List<Map<String, Object>>> parseInsertQuery(String normalized, String original, Database database) {
        String returningSql = null;
        int returningStart = findReturningSuffix(original);
        if (returningStart >= 0) {
            returningSql = original.substring(returningStart).trim();
            original = original.substring(0, returningStart).trim();
            int normalizedReturningStart = findReturningSuffix(normalized);
            if (normalizedReturningStart >= 0) {
                normalized = normalized.substring(0, normalizedReturningStart).trim();
            }
        }
        String conflictSql = null;
        int conflictStart = findOnConflictSuffix(original);
        if (conflictStart >= 0) {
            conflictSql = original.substring(conflictStart).trim();
            original = original.substring(0, conflictStart).trim();
            int normalizedConflictStart = findOnConflictSuffix(normalized);
            if (normalizedConflictStart >= 0) {
                normalized = normalized.substring(0, normalizedConflictStart).trim();
            }
        }
        int selectPos = findSelectKeyword(original);
        if (selectPos >= 0) {
            if (conflictSql != null) {
                throw new SyntaxErrorException("ON CONFLICT is not supported with INSERT ... SELECT");
            }
            return parseInsertSelectQuery(original, database, returningSql, selectPos);
        }
        String[] parts = normalized.split(SqlKeywords.VALUES);
        if (parts.length != 2) {
            throw new SyntaxErrorException("Invalid INSERT query format");
        }

        String tableAndColumns = parts[0].replace(SqlKeywords.INSERT_INTO, "").trim();
        String tableName = unquoteIdentifier(tableAndColumns.substring(0, tableAndColumns.indexOf("(")).trim());
        String columnsPart = original.substring(original.indexOf("(") + 1, original.indexOf(")")).trim();
        List<String> columns = Arrays.stream(columnsPart.split(","))
                .map(String::trim)
                .map(QueryParser::unquoteIdentifier)
                .collect(Collectors.toList());

        Table table = database.getTable(tableName);
        if (table == null) {
            throw new IllegalArgumentException(ErrorMessages.TABLE_NOT_FOUND_PREFIX + tableName);
        }
        Map<String, Class<?>> columnTypes = table.getColumnTypes();
        Map<String, Sequence> sequences = table.getSequences();
        String primaryKeyColumn = table.getPrimaryKeyColumn();

        if (primaryKeyColumn != null && sequences.containsKey(primaryKeyColumn) && columns.contains(primaryKeyColumn)) {
            throw new IllegalArgumentException("Cannot specify value for sequence-based primary key column: " + primaryKeyColumn);
        }

        String valuesPart = original.substring(parts[0].length() + SqlKeywords.VALUES.length()).trim();
        // o2 CSV-7: VALUES may carry one tuple "(v1, v2)" or many
        // "(v1, v2), (v3, v4), ...". splitTopLevelComma separates the tuples
        // (commas inside the parens sit at depth >= 1); each tuple is then
        // stripped and split exactly like the single-tuple path always did.
        List<String> tuples = splitTopLevelComma(valuesPart);
        List<List<Object>> valueRows = new ArrayList<>(tuples.size());
        for (String rawTuple : tuples) {
            String tuple = rawTuple.trim();
            if (!tuple.startsWith("(") || !tuple.endsWith(")")) {
                throw new IllegalArgumentException("Invalid VALUES syntax");
            }
            tuple = tuple.substring(1, tuple.length() - 1).trim();
            List<String> valueStrings = splitTopLevelComma(tuple);
            List<Object> values = new ArrayList<>();
            for (int i = 0; i < valueStrings.size(); i++) {
                String val = valueStrings.get(i).trim();
                String column = columns.get(i);
                Class<?> columnType = columnTypes.get(column);
                if (columnType == null) {
LOGGER.error("Unknown column in INSERT: {}, available columns: {}", column, columnTypes.keySet());
                    throw new IllegalArgumentException(ErrorMessages.UNKNOWN_COLUMN_PREFIX + column);
                }
                values.add(parseConditionValue(val, columnType));
            }
            valueRows.add(values);
        }

        LOGGER.info("Parsed INSERT query: table={}, columns={}, rows={}", tableName, columns, valueRows.size());

        InsertQuery.ConflictClause conflictClause = parseOnConflict(conflictSql, columnTypes);
        if (conflictClause != null && valueRows.size() > 1) {
            throw new SyntaxErrorException("ON CONFLICT is supported only for a single-row INSERT");
        }
        List<String> returningColumns = parseReturningColumns(returningSql, columnTypes);
        return valueRows.size() == 1
                ? InsertQuery.withConflict(columns, valueRows.get(0), conflictClause, returningColumns)
                : InsertQuery.multiRow(columns, valueRows, returningColumns);
    }

    private static int findOnConflictSuffix(String sql) {
        boolean inSingleQuote = false;
        boolean inDoubleQuote = false;
        for (int i = 0; i < sql.length(); i++) {
            char current = sql.charAt(i);
            if (inSingleQuote) {
                if (current == '\\' && i + 1 < sql.length()) {
                    i++;
                } else if (current == '\'') {
                    if (i + 1 < sql.length() && sql.charAt(i + 1) == '\'') {
                        i++;
                    } else {
                        inSingleQuote = false;
                    }
                }
                continue;
            }
            if (inDoubleQuote) {
                if (current == '"') {
                    inDoubleQuote = false;
                }
                continue;
            }
            if (current == '\'') {
                inSingleQuote = true;
                continue;
            }
            if (current == '"') {
                inDoubleQuote = true;
                continue;
            }
            if (i == 0 || !Character.isWhitespace(sql.charAt(i - 1))
                    || !sql.regionMatches(true, i, "ON", 0, 2)) {
                continue;
            }
            int cursor = i + 2;
            if (cursor < sql.length() && Character.isLetterOrDigit(sql.charAt(cursor))) {
                continue;
            }
            while (cursor < sql.length() && Character.isWhitespace(sql.charAt(cursor))) {
                cursor++;
            }
            if (sql.regionMatches(true, cursor, "CONFLICT", 0, 8)
                    && (cursor + 8 >= sql.length()
                    || !Character.isLetterOrDigit(sql.charAt(cursor + 8)))) {
                return i - 1;
            }
        }
        return -1;
    }

    /**
     * Finds the top-level RETURNING keyword of a DML statement. Quoted strings
     * and quoted identifiers are skipped so a literal such as
     * {@code 'RETURNING'} cannot start a projection clause.
     *
     * @param sql the SQL text to scan
     * @return the index of the whitespace before RETURNING, or -1
     */
    private static int findReturningSuffix(String sql) {
        boolean inSingleQuote = false;
        boolean inDoubleQuote = false;
        String keyword = "RETURNING";
        for (int i = 0; i < sql.length(); i++) {
            char current = sql.charAt(i);
            if (inSingleQuote) {
                if (current == '\\' && i + 1 < sql.length()) {
                    i++;
                } else if (current == '\'') {
                    if (i + 1 < sql.length() && sql.charAt(i + 1) == '\'') {
                        i++;
                    } else {
                        inSingleQuote = false;
                    }
                }
                continue;
            }
            if (inDoubleQuote) {
                if (current == '"') {
                    inDoubleQuote = false;
                }
                continue;
            }
            if (current == '\'') {
                inSingleQuote = true;
                continue;
            }
            if (current == '"') {
                inDoubleQuote = true;
                continue;
            }
            if (i == 0 || !Character.isWhitespace(sql.charAt(i - 1))
                    || !sql.regionMatches(true, i, keyword, 0, keyword.length())) {
                continue;
            }
            int cursor = i + keyword.length();
            if (cursor < sql.length() && (Character.isLetterOrDigit(sql.charAt(cursor))
                    || sql.charAt(cursor) == '_')) {
                continue;
            }
            return i - 1;
        }
        return -1;
    }

    /**
     * Parses and validates the RETURNING projection against the target table.
     *
     * @param returningSql the clause text including the keyword, or null
     * @param columnTypes  the target table columns
     * @return validated column names, {@code List.of("*")} for a star
     *         projection, or null when no clause was present
     */
    private List<String> parseReturningColumns(String returningSql, Map<String, Class<?>> columnTypes) {
        if (returningSql == null) {
            return null;
        }
        String clause = returningSql.trim();
        if (clause.regionMatches(true, 0, "RETURNING", 0, 9)) {
            clause = clause.substring(9).trim();
        }
        while (clause.endsWith(";")) {
            clause = clause.substring(0, clause.length() - 1).trim();
        }
        if (clause.isEmpty()) {
            throw new SyntaxErrorException("Empty RETURNING clause");
        }
        if (clause.equals("*")) {
            return List.of("*");
        }
        List<String> columns = new ArrayList<>();
        for (String part : splitTopLevelComma(clause)) {
            String column = part.trim();
            if (column.equals("*")) {
                throw new SyntaxErrorException("RETURNING * must be the only projection item");
            }
            columns.add(resolveUpsertColumn(unquoteIdentifier(column), columnTypes));
        }
        if (columns.isEmpty()) {
            throw new SyntaxErrorException("Empty RETURNING clause");
        }
        return columns;
    }

    private InsertQuery.ConflictClause parseOnConflict(String conflictSql, Map<String, Class<?>> columnTypes) {
        if (conflictSql == null) {
            return null;
        }
        String clause = conflictSql.trim();
        while (clause.endsWith(";")) {
            clause = clause.substring(0, clause.length() - 1).trim();
        }
        Matcher matcher = ON_CONFLICT_CLAUSE_PATTERN.matcher(clause);
        if (!matcher.matches()) {
            throw new SyntaxErrorException("Invalid ON CONFLICT syntax");
        }
        String constraintName = matcher.group(2) == null
                ? null : unquoteIdentifier(matcher.group(2));
        String target = matcher.group(1) == null
                ? null : resolveUpsertColumn(unquoteIdentifier(matcher.group(1)), columnTypes);
        if (target != null && constraintName != null) {
            throw new SyntaxErrorException("ON CONFLICT cannot specify both a column target and a constraint name");
        }
        String action = matcher.group(3).trim();
        if (action.equalsIgnoreCase("NOTHING")) {
            return new InsertQuery.ConflictClause(target, constraintName, true, Map.of());
        }
        Matcher updateMatcher = DO_UPDATE_SET_PATTERN.matcher(action);
        if (!updateMatcher.matches()) {
            throw new SyntaxErrorException("Invalid ON CONFLICT action: " + action);
        }
        if (target == null && constraintName == null) {
            throw new SyntaxErrorException("ON CONFLICT DO UPDATE requires a conflict target column or constraint name");
        }
        Map<String, Expression> assignments = new LinkedHashMap<>();
        ExpressionParser expressionParser = new ExpressionParser(columnTypes, this::parseConditionValue);
        for (String assignment : splitTopLevelComma(updateMatcher.group(1))) {
            int equalsIndex = assignment.indexOf('=');
            if (equalsIndex < 0) {
                throw new SyntaxErrorException("Invalid ON CONFLICT DO UPDATE SET clause: " + assignment);
            }
            String column = resolveUpsertColumn(
                    unquoteIdentifier(assignment.substring(0, equalsIndex).trim()), columnTypes);
            assignments.put(column, expressionParser.parse(
                    assignment.substring(equalsIndex + 1).trim(), columnTypes.get(column)));
        }
        return new InsertQuery.ConflictClause(target, constraintName, false, assignments);
    }

    private static String resolveUpsertColumn(String column, Map<String, Class<?>> columnTypes) {
        for (String knownColumn : columnTypes.keySet()) {
            if (knownColumn.equalsIgnoreCase(column)) {
                return knownColumn;
            }
        }
        throw new IllegalArgumentException(ErrorMessages.UNKNOWN_COLUMN_PREFIX + column);
    }

    private Query<List<Map<String, Object>>> parseUpdateQuery(String normalized, String original, Database database) {
        String returningSql = null;
        int returningStart = findReturningSuffix(original);
        if (returningStart >= 0) {
            returningSql = original.substring(returningStart).trim();
            original = original.substring(0, returningStart).trim();
            int normalizedReturningStart = findReturningSuffix(normalized);
            if (normalizedReturningStart >= 0) {
                normalized = normalized.substring(0, normalizedReturningStart).trim();
            }
        }
        String[] parts = normalized.split("(?i)\\bSET\\b", 2);
        if (parts.length != 2) {
            throw new SyntaxErrorException("Invalid UPDATE query format");
        }

        String tablePart = parts[0].replace(SqlKeywords.UPDATE, "").trim();
        String[] tableTokens = tablePart.split("\\s+");
        String tableName = unquoteIdentifier(tableTokens[0].trim());
        String tableAlias = null;
        if (tableTokens.length > 1) {
            if (tableTokens.length == 3 && tableTokens[1].equalsIgnoreCase(SqlKeywords.AS)) {
                tableAlias = unquoteIdentifier(tableTokens[2].trim());
            } else if (tableTokens.length == 2) {
                tableAlias = unquoteIdentifier(tableTokens[1].trim());
            }
        }

        Table table = database.getTable(tableName);
        if (table == null) {
            throw new IllegalArgumentException(ErrorMessages.TABLE_NOT_FOUND_PREFIX + tableName);
        }
        Map<String, Class<?>> columnTypes = table.getColumnTypes();
        Map<String, String> tableAliases = new HashMap<>();
        tableAliases.put(tableName, tableName);
        if (tableAlias != null) {
            tableAliases.put(tableAlias, tableName);
            LOGGER.debug("Parsed UPDATE table alias: {} -> {}", tableAlias, tableName);
        }

        String setAndWhere = original.substring(parts[0].length() + SqlKeywords.SET.length()).trim();
        String setPart;
        List<Condition> conditions = new ArrayList<>();

        if (setAndWhere.toUpperCase().contains(SqlKeywords.WHERE)) {
            String[] setWhereParts = setAndWhere.split("(?i)WHERE");
            setPart = setWhereParts[0].trim();
            String conditionStr = setWhereParts[1].trim();
            conditions = parseConditions(conditionStr, new ParseContext(tableName, database, original, false,
                    columnTypes, tableAliases, new HashMap<>()));
        } else {
            setPart = setAndWhere;
        }

        List<String> assignments = splitTopLevelComma(setPart);
        Map<String, Object> updates = new HashMap<>();
        for (String assignment : assignments) {
            String[] kv = assignment.split("=");
            if (kv.length != 2) {
                throw new IllegalArgumentException("Invalid SET clause");
            }
            String column = unquoteIdentifier(kv[0].trim());
            String valueStr = kv[1].trim();
            Class<?> columnType = columnTypes.get(column);
            if (columnType == null) {
LOGGER.error("Unknown column in UPDATE: {}, available columns: {}", column, columnTypes.keySet());
                throw new IllegalArgumentException(ErrorMessages.UNKNOWN_COLUMN_PREFIX + column);
            }
            Matcher jsonbSetMatcher = JsonbSql.JSONB_SET_ITEM.matcher(valueStr);
            if (jsonbSetMatcher.matches() && jsonbSetMatcher.group(4) == null) {
                updates.put(column, new JsonbSetExpression(
                        JsonbSql.parsePath(jsonbSetMatcher.group(2)),
                        JsonbSql.unescape(jsonbSetMatcher.group(3))));
                continue;
            }
            Object value = parseConditionValue(valueStr, columnType);
            updates.put(column, value);
        }

        LOGGER.info("Parsed UPDATE query: table={}, alias={}, updates={}, conditions={}", tableName, tableAlias, updates, conditions);

        return new UpdateQuery(updates, conditions, parseReturningColumns(returningSql, columnTypes));
    }

    private Query<List<Map<String, Object>>> parseDeleteQuery(String normalized, String original, Database database) {
        String returningSql = null;
        int returningStart = findReturningSuffix(original);
        if (returningStart >= 0) {
            returningSql = original.substring(returningStart).trim();
            original = original.substring(0, returningStart).trim();
            int normalizedReturningStart = findReturningSuffix(normalized);
            if (normalizedReturningStart >= 0) {
                normalized = normalized.substring(0, normalizedReturningStart).trim();
            }
        }
        LOGGER.debug("Raw DELETE query: {}", original);
        LOGGER.debug("Normalized DELETE query: {}", normalized);

        // Use normalized query for table name extraction (identifiers are uppercased)
        String[] fromParts = normalized.split(ErrorMessages.FROM_PATTERN, 2);
        if (fromParts.length != 2) {
            LOGGER.error("Invalid DELETE query format: missing FROM clause, normalized: {}", normalized);
            throw new SyntaxErrorException("Invalid DELETE query format: missing FROM clause");
        }
        String tableAndConditionNorm = fromParts[1].trim();
        String[] wherePartsNorm = tableAndConditionNorm.split("(?i)WHERE\\s+", 2);
        String tableName = unquoteIdentifier(wherePartsNorm[0].trim());
        Table deleteTable = database.getTable(tableName);
        if (deleteTable == null) {
            throw new IllegalArgumentException(ErrorMessages.TABLE_NOT_FOUND_PREFIX + tableName);
        }

        // Use original query for WHERE condition extraction (preserves string literal case)
        String[] fromPartsOrig = original.split(ErrorMessages.FROM_PATTERN, 2);
        List<Condition> conditions = new ArrayList<>();

        if (fromPartsOrig.length == 2) {
            String tableAndConditionOrig = fromPartsOrig[1].trim();
            String[] wherePartsOrig = tableAndConditionOrig.split("(?i)WHERE\\s+", 2);

            if (wherePartsOrig.length == 2) {
                String conditionStr = wherePartsOrig[1].trim();
                LOGGER.debug("Parsing WHERE clause for DELETE: {}", conditionStr);
                if (conditionStr.isEmpty()) {
                    LOGGER.error("Empty WHERE clause in DELETE query: {}", original);
                    throw new IllegalArgumentException("Invalid DELETE query: empty WHERE clause");
                }
                conditions = parseConditions(conditionStr, new ParseContext(tableName, database, original, false,
                        deleteTable.getColumnTypes(), new HashMap<>(), new HashMap<>()));
            } else {
LOGGER.debug("No WHERE clause in DELETE query");
            }
        } else {
            LOGGER.debug( "No WHERE clause in DELETE query");
        }

        LOGGER.info("Parsed DELETE query: table={}, conditions={}", tableName, conditions);

        return new DeleteQuery(conditions, parseReturningColumns(returningSql, deleteTable.getColumnTypes()));
    }

    /**
     * Parses a SAVEPOINT name query (prompt4.md #26).
     */
    private Query<?> parseSavepointQuery(String originalQuery, Database database) {
        Pattern pattern = Pattern.compile("(?i)^SAVEPOINT\\s+([a-zA-Z_][a-zA-Z0-9_]*)\\s*;?\\s*$");
        Matcher matcher = pattern.matcher(originalQuery.trim());
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Invalid SAVEPOINT syntax: " + originalQuery);
        }
        String name = matcher.group(1);
        return new SavepointQuery(name);
    }

    /**
     * Parses a ROLLBACK TO SAVEPOINT name query (prompt4.md #26).
     */
    private Query<?> parseRollbackToSavepointQuery(String originalQuery, Database database) {
        Pattern pattern = Pattern.compile("(?i)^ROLLBACK\\s+TO\\s+SAVEPOINT\\s+([a-zA-Z_][a-zA-Z0-9_]*)\\s*;?\\s*$");
        Matcher matcher = pattern.matcher(originalQuery.trim());
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Invalid ROLLBACK TO SAVEPOINT syntax: " + originalQuery);
        }
        String name = matcher.group(1);
        return new RollbackToSavepointQuery(name);
    }

    /**
     * Parses a RELEASE SAVEPOINT name query (prompt4.md #26).
     */
    private Query<?> parseReleaseSavepointQuery(String originalQuery, Database database) {
        Pattern pattern = Pattern.compile("(?i)^RELEASE\\s+SAVEPOINT\\s+([a-zA-Z_][a-zA-Z0-9_]*)\\s*;?\\s*$");
        Matcher matcher = pattern.matcher(originalQuery.trim());
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Invalid RELEASE SAVEPOINT syntax: " + originalQuery);
        }
        String name = matcher.group(1);
        return new ReleaseSavepointQuery(name);
    }

    static Object parseDefaultLiteral(String valueStr, Class<?> columnType) {
        return new QueryParser().parseConditionValue(valueStr, columnType);
    }

    private Object parseConditionValue(String valueStr, Class<?> columnType) {
        // Prompt 39 (java:S2259): columnType is nullable here; all callers
        // resolve it via getColumnType() which throws when unknown, so a guard
        // clause keeps the contract explicit and prevents an NPE in getSimpleName().
        Objects.requireNonNull(columnType, ErrorMessages.COLUMN_TYPE_NULL_MSG);
        try {
            if (valueStr.equalsIgnoreCase(SqlKeywords.NULL)) {
                return null;
            }
            Matcher uuidFunction = UUID_FUNCTION_CALL.matcher(valueStr.trim());
            if (uuidFunction.matches()) {
                return "GEN_RANDOM_UUID".equalsIgnoreCase(uuidFunction.group(1))
                        ? UuidType.randomV4() : UuidType.timeOrderedV7();
            }
            Matcher sequenceCall = SEQUENCE_VALUE_CALL.matcher(valueStr.trim());
            if (sequenceCall.matches()) {
                SequenceManager manager = currentDatabase != null
                        ? currentDatabase.getSequenceManager() : SequenceManager.CURRENT.get();
                if (manager != null) {
                    String name = sequenceArgument(sequenceCall.group(2));
                    return "CURRVAL".equalsIgnoreCase(sequenceCall.group(1))
                            ? manager.currVal(name) : manager.nextVal(name);
                }
            }
            Matcher cast = POSTFIX_CAST.matcher(valueStr.trim());
            if (cast.matches()) {
                return parseCastLiteral(cast.group(1), cast.group(2).toUpperCase(Locale.ROOT));
            }
            if (columnType == ArrayType.class && valueStr.trim().startsWith("{")) {
                return ArrayType.parse(valueStr.trim());
            }
            if (valueStr.startsWith("'") && valueStr.endsWith("'")) {
                return parseStringLiteral(valueStr, columnType);
            }
            if (valueStr.equalsIgnoreCase(SqlKeywords.TRUE) || valueStr.equalsIgnoreCase(SqlKeywords.FALSE)) {
                if (columnType != Boolean.class) {
                    throw new IllegalArgumentException(MessageConstants.ERROR_BOOLEAN_VALUE_PREFIX + valueStr + ErrorMessages.TYPE_MISMATCH_SUFFIX + columnType.getSimpleName());
                }
                return Boolean.parseBoolean(valueStr);
            }
            // Prompt 4 #48 (R3-013b): boolean-as-integer coercion - a BOOLEAN
            // column accepts the integer literals 1/0 (and the other storage
            // synonyms) so WHERE active = 1 is equivalent to WHERE active = TRUE.
            // Coercion happens here, at parse time, so every downstream path
            // (condition evaluation, index lookups, INSERT/UPDATE/IN/HAVING
            // which share this method) sees a real Boolean and never a stray
            // Integer that Boolean.parseBoolean("1") would silently turn FALSE.
            if (columnType == Boolean.class) {
                return SqlParsingUtils.parseBooleanLiteral(valueStr);
            }
            return parseNumericLiteral(valueStr, columnType);
        } catch (IllegalArgumentException e) {
            throw e;
        }
    }

    private static boolean isInetCast(String castType) {
        return SqlKeywords.TYPE_INET.equalsIgnoreCase(castType)
                || SqlKeywords.TYPE_CIDR.equalsIgnoreCase(castType);
    }

    private static boolean isBitCast(String castType) {
        return SqlKeywords.TYPE_BIT.equalsIgnoreCase(castType)
                || "BIT_VARYING".equalsIgnoreCase(castType) || "VARBIT".equalsIgnoreCase(castType);
    }

    private Object parseCastLiteral(String literal, String castType) {
        String text = literal != null && literal.startsWith("'") && literal.endsWith("'")
                ? SqlLexer.extractStringLiteral(literal) : literal;
        if (currentDatabase != null && currentDatabase.hasEnumType(castType)) {
            return EnumType.validate(castType, currentDatabase.getEnumLabels(castType), text, null);
        }
        if (SqlKeywords.TYPE_INTERVAL.equalsIgnoreCase(castType)) {
            return IntervalType.canonical(IntervalType.parse(text));
        }
        if (isInetCast(castType)) {
            return InetType.canonical(text);
        }
        if (isBitCast(castType)) {
            return BitType.parse(text);
        }
        if (ArrayType.isArrayType(castType)) {
            return ArrayType.parse(text, ArrayType.elementClass(castType), ArrayType.arrayDepth(castType));
        }
        Class<?> target = resolveColumnJavaType(castType);
        return parseConditionValue(literal, target);
    }

    private Object parseStringLiteral(String valueStr, Class<?> columnType) {
        // Prompt 39 (java:S2259): guard against a nullable columnType before
        // getSimpleName() is reached on unsupported types.
        Objects.requireNonNull(columnType, ErrorMessages.COLUMN_TYPE_NULL_MSG);
        // Prompt 4 #49 (R3-013c): compat.uppercase.string.literals=true
        // uppercases the extracted literal here (all types, matching the
        // pre-#49 whole-query uppercase); default leaves case untouched.
        String strippedValue = SqlParsingUtils.normalizeStringLiteralCase(SqlLexer.extractStringLiteral(valueStr));
        if (columnType == String.class) return strippedValue;
        if (columnType == JsonbType.class) return JsonbType.canonical(strippedValue);
        if (columnType == ArrayType.class) return ArrayType.parse(strippedValue);
        if (columnType == IntervalType.class) return IntervalType.canonical(IntervalType.parse(strippedValue));
        if (columnType == InetType.class || columnType == CidrType.class) return InetType.canonical(strippedValue);
        if (columnType == BitType.class || columnType == BitVaryingType.class) return BitType.parse(strippedValue);
        if (columnType == EnumType.class) return strippedValue;
        if (columnType == LocalDate.class && CharOps.isLocalDateLiteral(strippedValue)) return LocalDate.parse(strippedValue);
        if (columnType == LocalDateTime.class && CharOps.isLocalDateTimeMillisLiteral(strippedValue)) return LocalDateTime.parse(strippedValue, DATETIME_MS_FORMATTER);
        if (columnType == LocalDateTime.class && CharOps.isLocalDateTimeLiteral(strippedValue)) return LocalDateTime.parse(strippedValue, DATETIME_FORMATTER);
        if (columnType == UUID.class && strippedValue.matches(UUID_PATTERN)) return UUID.fromString(strippedValue);
        if (columnType == Character.class && strippedValue.length() == 1) return strippedValue.charAt(0);
        throw new IllegalArgumentException("Value '" + strippedValue + ErrorMessages.TYPE_MISMATCH_SUFFIX + columnType.getSimpleName());
    }

    private Object parseNumericLiteral(String valueStr, Class<?> columnType) {
        // Prompt 39 (java:S2259): guard against a nullable columnType before
        // getSimpleName() is reached on unsupported types.
        Objects.requireNonNull(columnType, ErrorMessages.COLUMN_TYPE_NULL_MSG);
        try {
            if (columnType == BigDecimal.class) {
                return new BigDecimal(valueStr);
            }
            if (columnType == Float.class) {
                return parseBoundedFloat(valueStr);
            }
            if (columnType == Double.class) {
                return parseBoundedDouble(valueStr);
            }
            if (columnType == Byte.class) {
                return parseBoundedByte(valueStr);
            }
            if (columnType == Short.class) {
                return parseBoundedShort(valueStr);
            }
            if (columnType == Integer.class) {
                return Integer.parseInt(valueStr);
            }
            if (columnType == Long.class) {
                return Long.parseLong(valueStr);
            }
            throw new IllegalArgumentException(ErrorMessages.NUMERIC_VALUE_PREFIX + valueStr + ErrorMessages.TYPE_MISMATCH_SUFFIX + columnType.getSimpleName());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid numeric value '" + valueStr + "' for column type: " + columnType.getSimpleName());
        }
    }

    private float parseBoundedFloat(String valueStr) {
        float f = new BigDecimal(valueStr).floatValue();
        if (Float.isInfinite(f) || Float.isNaN(f)) {
            throw new IllegalArgumentException(ErrorMessages.NUMERIC_VALUE_PREFIX + valueStr + "' out of range for Float");
        }
        return f;
    }

    private double parseBoundedDouble(String valueStr) {
        double d = new BigDecimal(valueStr).doubleValue();
        if (Double.isInfinite(d) || Double.isNaN(d)) {
            throw new IllegalArgumentException(ErrorMessages.NUMERIC_VALUE_PREFIX + valueStr + "' out of range for Double");
        }
        return d;
    }

    private byte parseBoundedByte(String valueStr) {
        long v = Long.parseLong(valueStr);
        if (v < Byte.MIN_VALUE || v > Byte.MAX_VALUE) {
            throw new IllegalArgumentException(ErrorMessages.NUMERIC_VALUE_PREFIX + valueStr + "' out of range for Byte");
        }
        return (byte) v;
    }

    private short parseBoundedShort(String valueStr) {
        long v = Long.parseLong(valueStr);
        if (v < Short.MIN_VALUE || v > Short.MAX_VALUE) {
            throw new IllegalArgumentException(ErrorMessages.NUMERIC_VALUE_PREFIX + valueStr + "' out of range for Short");
        }
        return (short) v;
    }

    private List<Condition> parseConditions(String conditionStr, ParseContext ctx) {
        LOGGER.debug("Начало парсинга условий: conditionStr={}, defaultTableName={}, isJoinCondition={}",
                conditionStr, ctx.defaultTableName, ctx.isJoinCondition);

        if (conditionStr == null || conditionStr.trim().isEmpty()) {
            LOGGER.debug("Пустая строка условий, возвращается пустой список условий");
            return new ArrayList<>();
        }

        // Обрезаем строку до ключевых слов
        String trimmedConditionStr = trimToClause(conditionStr);
        LOGGER.debug("Условие обрезано до: {}", trimmedConditionStr);

        List<Token> tokens = tokenizeConditions(trimmedConditionStr);
        return parseTokenizedConditions(tokens, ctx, null, false);
    }

    static List<Condition> parseCheckConditions(String expression, Table table) {
        if (expression == null || expression.isBlank()) {
            return List.of();
        }
        if (Pattern.compile("(?i)\\bSELECT\\b").matcher(expression).find()) {
            throw new SyntaxErrorException("Subqueries are not supported in CHECK constraints");
        }
        Map<String, Class<?>> columnTypes = table.getColumnTypes();
        ParseContext ctx = new ParseContext(table.getName(), table.getDatabase(), expression, false,
                columnTypes == null ? Map.of() : columnTypes, Map.of(), Map.of());
        List<Condition> conditions = new QueryParser().parseConditions(expression, ctx);
        for (Condition condition : conditions) {
            requireSimpleCheckCondition(condition);
            stripCheckTablePrefix(condition, table.getName());
        }
        return conditions;
    }

    private static void requireSimpleCheckCondition(Condition condition) {
        if (condition.subQuery != null) {
            throw new SyntaxErrorException("Subqueries are not supported in CHECK constraints");
        }
        if (condition.subConditions != null) {
            for (Condition sub : condition.subConditions) {
                requireSimpleCheckCondition(sub);
            }
        }
    }

    private static void stripCheckTablePrefix(Condition condition, String tableName) {
        if (condition == null) {
            return;
        }
        String prefix = tableName + ".";
        if (condition.column != null && condition.column.regionMatches(true, 0, prefix, 0, prefix.length())) {
            condition.column = condition.column.substring(prefix.length());
        }
        if (condition.rightColumn != null
                && condition.rightColumn.regionMatches(true, 0, prefix, 0, prefix.length())) {
            condition.rightColumn = condition.rightColumn.substring(prefix.length());
        }
        if (condition.subConditions != null) {
            for (Condition sub : condition.subConditions) {
                stripCheckTablePrefix(sub, tableName);
            }
        }
    }

    // Обрезает строку до ключевых слов
    private String trimToClause(String conditionStr) {
        Pattern clausePattern = CLAUSE_BOUNDARY_PATTERN;
        Matcher clauseMatcher = clausePattern.matcher(conditionStr);
        if (clauseMatcher.find()) {
            return conditionStr.substring(0, clauseMatcher.start()).trim();
        }
        return conditionStr.trim();
    }

    // Токенизирует строку условий с использованием регулярных выражений
    private List<Token> tokenizeConditions(String conditionStr) {
        List<Map.Entry<String, Pattern>> patterns = buildTokenPatterns();

        List<Token> tokens = new ArrayList<>();
        int currentPos = 0;
        int stringLength = conditionStr.length();

        while (currentPos < stringLength) {
            // Пропускаем пробелы
            while (currentPos < stringLength && Character.isWhitespace(conditionStr.charAt(currentPos))) {
                currentPos++;
            }
            if (currentPos >= stringLength) {
                break;
            }

LOGGER.debug("Processing token at position {}: {}", currentPos, conditionStr.substring(currentPos));

            TokenMatchResult matchResult = findTokenMatch(conditionStr, currentPos, stringLength, patterns, tokens);
            if (matchResult.matched) {
                processMatchedToken(matchResult.tokenValue, matchResult.patternName, currentPos, tokens);
                currentPos = matchResult.nextPos;
            } else if (matchResult.handled) {
                currentPos = matchResult.nextPos;
            } else {
                // Пропускаем пробелы или неизвестные символы
                currentPos++;
            }
        }

        if (tokens.isEmpty()) {
            LOGGER.error("Не удалось выделить токены из условия: {}", conditionStr);
            throw new IllegalArgumentException("Невалидное условие: не удалось выделить токенов из '" + conditionStr + "'");
        }

        LOGGER.debug( "Токенизация завершена, получено токенов: {0}, токены: {1}",
                new Object[]{tokens.size(), tokens});
        return tokens;
    }

    private List<Map.Entry<String, Pattern>> buildTokenPatterns() {
        return TOKEN_PATTERNS;
    }

    private record TokenMatchResult(boolean handled, boolean matched, int nextPos, String tokenValue, String patternName) {}

    private TokenMatchResult findTokenMatch(String conditionStr, int currentPos, int stringLength,
                                            List<Map.Entry<String, Pattern>> patterns, List<Token> tokens) {
        char c = conditionStr.charAt(currentPos);
        if (c == '\'') {
            Pattern quotedStringPattern = patterns.get(0).getValue(); // Quoted String
            Matcher qsMatcher = quotedStringPattern.matcher(conditionStr).region(currentPos, stringLength);
            if (qsMatcher.lookingAt()) {
                String qsToken = qsMatcher.group();
                tokens.add(new Token(TokenType.CONDITION, qsToken));
                LOGGER.debug("Добавлен токен Quoted String: {}", qsToken);
                return new TokenMatchResult(true, false, qsMatcher.end(), null, null);
            }
            // Quoted string pattern didn't match — try other patterns below
            return matchOtherPatterns(conditionStr, currentPos, stringLength, patterns, false);
        }
        if (c == '(') {
            // Группированные условия в скобках выделяются как единый токен (с учётом вложенности)
            int endParen = findMatchingParenthesis(conditionStr, currentPos);
            String groupedToken = conditionStr.substring(currentPos, endParen + 1);
            tokens.add(new Token(TokenType.CONDITION, groupedToken));
            LOGGER.debug("Добавлен токен группированного условия: {}", groupedToken);
            return new TokenMatchResult(true, false, endParen + 1, null, null);
        }
        // Проверяем остальные паттерны, исключая содержимое строк
        return matchOtherPatterns(conditionStr, currentPos, stringLength, patterns, true);
    }

    private TokenMatchResult matchOtherPatterns(String conditionStr, int currentPos, int stringLength,
                                                List<Map.Entry<String, Pattern>> patterns, boolean logMatching) {
        for (Map.Entry<String, Pattern> entry : patterns.subList(1, patterns.size())) {
            String patternName = entry.getKey();
            Pattern pattern = entry.getValue();
            Matcher matcher = pattern.matcher(conditionStr).region(currentPos, stringLength);

            if (matcher.lookingAt()) {
                String tokenValue = matcher.group().trim();
                if (logMatching) {
LOGGER.debug("Паттерн '{}' сработал, токен: {}, конец: {}", patternName, tokenValue, matcher.end());
                }
                if (!tokenValue.isEmpty()) {
                    return new TokenMatchResult(false, true, matcher.end(), tokenValue, patternName);
                }
            }
        }
        return new TokenMatchResult(false, false, currentPos, null, null);
    }

    private void processMatchedToken(String matchedToken, String matchedPatternName, int currentPos, List<Token> tokens) {
        if (matchedPatternName.equals(MessageConstants.TOKEN_LIKE_CONDITION)) {
            Matcher likeMatcher = LIKE_TOKEN_PATTERN.matcher(matchedToken);
            if (likeMatcher.matches()) {
                String pattern = likeMatcher.group(3);
                if (!pattern.endsWith("'")) {
                    LOGGER.warn( "Незакрытая кавычка в LIKE шаблоне на позиции {0}: {1}",
                            new Object[]{currentPos, matchedToken});
                    throw new IllegalArgumentException("Незакрытая кавычка в LIKE шаблоне на позиции " + currentPos + ": " + matchedToken);
                }
                pattern = pattern.substring(1, pattern.length() - 1);
                validateLikePattern(pattern, currentPos);
                tokens.add(new Token(TokenType.CONDITION, matchedToken));
                LOGGER.debug("Добавлен токен Like Condition: {}", matchedToken);
            } else {
                LOGGER.warn( "Некорректный LIKE токен на позиции {0}: {1}",
                        new Object[]{currentPos, matchedToken});
                throw new IllegalArgumentException("Некорректный LIKE токен на позиции " + currentPos + ": " + matchedToken);
            }
        } else if (matchedPatternName.equals(MessageConstants.TOKEN_LOGICAL_OPERATOR)) {
            tokens.add(new Token(TokenType.LOGICAL_OPERATOR, matchedToken));
            LOGGER.debug("Добавлен токен Logical Operator: {}", matchedToken);
        } else if (matchedPatternName.equals("Invalid Token")) {
            LOGGER.warn( "Обнаружен некорректный токен на позиции {0}: {1}",
                    new Object[]{currentPos, matchedToken});
            throw new IllegalArgumentException("Некорректный токен в условии на позиции " + currentPos + ": " + matchedToken);
        } else {
            tokens.add(new Token(TokenType.CONDITION, matchedToken));
            LOGGER.debug("Добавлен токен условия: {}", matchedToken);
        }
    }

    private void validateLikePattern(String pattern, int position) {
        if (pattern == null || pattern.isEmpty()) {
            LOGGER.warn( "Empty LIKE pattern at position {0}", position);
            throw new IllegalArgumentException("LIKE pattern cannot be empty at position " + position);
        }
        // Проверка на SQL-конструкции удалена, так как строковый литерал — это просто строка
    }


    // Парсит токенизированные условия
    private List<Condition> parseTokenizedConditions(List<Token> tokens, ParseContext ctx,
                                                     String conjunction, boolean not) {
        List<Condition> conditions = new ArrayList<>();
        for (int i = 0; i < tokens.size(); i++) {
            Token token = tokens.get(i);
            switch (token.type) {
                case LOGICAL_OPERATOR -> {
                    conjunction = token.value.toUpperCase();
LOGGER.debug("Processing logical operator: {}, setting conjunction to {}", token.value, conjunction);
                }
                case CONDITION -> {
                    if (token.value.equalsIgnoreCase(SqlKeywords.NOT)) {
                        not = true;
                    } else {
                        Condition condition = processConditionToken(token.value, ctx, conjunction, not);
                        if (condition != null) {
                            conditions.add(condition);
                        }
                        conjunction = null;
                        not = false;
                    }
                }
            }
        }
        return conditions;
    }
    
    private Condition processConditionToken(String condStr, ParseContext ctx, String conjunction, boolean not) {
        if (condStr.equalsIgnoreCase(SqlKeywords.NOT)) {
            not = true;
            LOGGER.debug("Processing NOT keyword, negation enabled for next condition");
            return null;
        }
        
        if (isQuotedString(condStr)) {
            LOGGER.debug("Skipping quoted string token: {}", condStr);
            return null;
        }
        
        return switch (getConditionType(condStr)) {
            case GROUPED -> parseGroupedCondition(condStr, ctx, conjunction, not);
                        case IN -> parseInCondition(condStr, ctx, conjunction);
            case SINGLE -> parseSingleCondition(condStr, ctx, conjunction, not, condStr);
        };
    }
    
    private boolean isQuotedString(String condStr) {
        return condStr.toUpperCase().startsWith("'") && condStr.toUpperCase().endsWith("'");
    }
    
    private ConditionType getConditionType(String condStr) {
        if (isGroupedCondition(condStr)) {
            return ConditionType.GROUPED;
        }
        if (isInCondition(condStr)) {
            return ConditionType.IN;
        }
        return ConditionType.SINGLE;
    }
    
    private enum ConditionType {
        GROUPED, IN, SINGLE
    }

    private void validateSubquery(String subquery) {
        if (!subquery.startsWith("(") || !subquery.endsWith(")")) {
            LOGGER.error("Subquery does not start with '(' or end with ')': {}", subquery);
            throw new IllegalArgumentException("Invalid subquery syntax: " + subquery);
        }
        long openParen = subquery.chars().filter(c -> c == '(').count();
        long closeParen = subquery.chars().filter(c -> c == ')').count();
        if (openParen != closeParen) {
LOGGER.error("Unbalanced parentheses in subquery: {}, open={}, close={}", subquery, openParen, closeParen);
            throw new IllegalArgumentException(ErrorMessages.UNBALANCED_PARENS_SUBQUERY + subquery);
        }
        String upperSubquery = subquery.toUpperCase();
        if (!upperSubquery.contains(SqlKeywords.SELECT + " ") || !upperSubquery.contains("FROM ")) {
            LOGGER.error("Subquery missing SELECT or FROM clause: {}", subquery);
            throw new IllegalArgumentException("Subquery must contain SELECT and FROM clauses: " + subquery);
        }
        int selectIndex = upperSubquery.indexOf(SqlKeywords.SELECT + " ");
        int fromIndex = upperSubquery.indexOf("FROM ", selectIndex);
        if (fromIndex == -1 || fromIndex < selectIndex) {
            LOGGER.error("Invalid subquery structure: SELECT and FROM out of order in {}", subquery);
            throw new IllegalArgumentException("Invalid subquery structure: " + subquery);
        }
        LOGGER.debug("Validated subquery: {}", subquery);
    }

    private Operator parseOperator(String operatorStr) {
        return SqlParsingUtils.parseOperator(operatorStr);
    }

    private void validateColumn(String column, Map<String, Class<?>> combinedColumnTypes) {
        if (column != null && column.toUpperCase(Locale.ROOT).contains("__SQL_TPC_")) {
            return;
        }
        SqlParsingUtils.validateColumn(column, combinedColumnTypes);
    }

    private String getNextToken(String conditionStr, int startIndex) {
        if (conditionStr == null || startIndex < 0 || startIndex >= conditionStr.length()) {
            LOGGER.debug("Invalid input for getNextToken: conditionStr={}, startIndex={}",
                    conditionStr, startIndex);
            return "";
        }

        // Improved regex pattern to better handle nested parentheses and subqueries
        // Possessive quantifiers (++/*+) keep matching linear on deeply nested
        // parentheses and on backslash-heavy strings (java:S5998).
        Pattern tokenPattern = NEXT_TOKEN_PATTERN;

        // Find tokens starting from the given index
        Matcher matcher = tokenPattern.matcher(conditionStr.substring(startIndex));

        if (matcher.find()) {
            String token = matcher.group().trim();
            LOGGER.debug( "Extracted token from index {0}: {1}",
                    new Object[]{startIndex, token});
            return token;
        }

        LOGGER.debug( "No token found from index {0}", startIndex);
        return "";
    }

    private Condition parseSingleCondition(String condStr, ParseContext ctx,
                                           String conjunction, boolean not, String conditionStr) {
        LOGGER.debug("Parsing single condition: {}, full condition={}", condStr, conditionStr);

        String normalizedCondStr = normalizeCondition(condStr);
        if (isGroupedCondition(normalizedCondStr)) {
            return parseGroupedCondition(normalizedCondStr, ctx, conjunction, not);
        }

        if (isInCondition(normalizedCondStr)) {
            return parseInCondition(normalizedCondStr, ctx, conjunction);
        }

        if (isNullCondition(normalizedCondStr)) {
            return parseNullCondition(normalizedCondStr, ctx.defaultTableName, ctx.combinedColumnTypes,
                    ctx.tableAliases, ctx.columnAliases, conjunction, not);
        }

        if (isSubQueryCondition(normalizedCondStr)) {
            return parseSubQueryCondition(normalizedCondStr, ctx, conjunction, not);
        }

        // Проверка на корректность шаблона LIKE
        Pattern likePattern = CONDITION_LIKE_PATTERN;
        Matcher likeMatcher = likePattern.matcher(normalizedCondStr);
        if (likeMatcher.matches()) {
            String column = unquoteQualifiedIdentifier(likeMatcher.group(1).trim());
            String operatorStr = likeMatcher.group(2).toUpperCase();
            String value = likeMatcher.group(3).substring(1, likeMatcher.group(3).length() - 1); // Удаляем кавычки
            String actualColumn = resolveColumnAlias(column, ctx.columnAliases);
            String normalizedColumn = normalizeColumnName(actualColumn, ctx.defaultTableName, ctx.tableAliases);
            validateColumn(normalizedColumn, ctx.combinedColumnTypes);

            Operator operator = operatorStr.equals(SqlKeywords.LIKE) ? Operator.LIKE : Operator.NOT_LIKE;
            Object parsedValue = parseConditionValue("'" + value + "'",
                    getColumnType(actualColumn, ctx.combinedColumnTypes, ctx.defaultTableName, ctx.tableAliases, ctx.columnAliases));

            return new Condition(actualColumn, parsedValue, operator, conjunction, not);
        }

        LOGGER.debug("Передача в parseComparisonCondition: condStr={}", normalizedCondStr);
        return parseComparisonCondition(normalizedCondStr, ctx, conjunction, not);
    }

    private boolean isGroupedCondition(String condStr) {
        return condStr.toUpperCase().startsWith("(") && condStr.toUpperCase().endsWith(")");
    }

    private Condition parseGroupedCondition(String condStr, ParseContext ctx,
                                            String conjunction, boolean not) {
        String subCondStr = condStr.substring(1, condStr.length() - 1).trim();
        if (subCondStr.isEmpty()) {
            throw new IllegalArgumentException("Пустое группированное условие: " + condStr);
        }
        List<Condition> subConditions = parseConditions(subCondStr, ctx);
        if (subConditions.isEmpty()) {
            throw new IllegalArgumentException("Не удалось разобрать подусловия в группированном условии: " + subCondStr);
        }
        return new Condition(subConditions, conjunction, not);
    }

    private boolean isInCondition(String condStr) {
        Pattern inPattern = IN_CONDITION_PATTERN;
        return inPattern.matcher(condStr).matches();
    }

    private Condition parseInCondition(String condStr, ParseContext ctx, String conjunction) {
        Pattern inPattern = IN_CONDITION_PATTERN;
        Matcher inMatcher = inPattern.matcher(condStr);
        if (!inMatcher.matches()) {
            throw new IllegalArgumentException("Invalid IN condition format: " + condStr);
        }

        String column = unquoteQualifiedIdentifier(inMatcher.group(1).trim());
        boolean inNot = inMatcher.group(2) != null;
        String valuesStr = inMatcher.group(3).trim();
        String actualColumn = resolveColumnAlias(column, ctx.columnAliases);
        String normalizedColumn = normalizeColumnName(actualColumn, ctx.defaultTableName, ctx.tableAliases);
        Class<?> columnType = getColumnType(normalizedColumn, ctx.combinedColumnTypes, ctx.defaultTableName,
                ctx.tableAliases, ctx.columnAliases);

        if (valuesStr.trim().toUpperCase().startsWith(SqlKeywords.SELECT + " ")) {
            String subQueryStr = valuesStr.trim();
            if (subQueryStr.startsWith("(") && subQueryStr.endsWith(")")) {
                int subQueryEnd = findMatchingParenthesis(subQueryStr, 0);
                if (subQueryEnd != subQueryStr.length() - 1) {
                    throw new IllegalArgumentException("Invalid subquery syntax in IN condition: " + subQueryStr);
                }
                subQueryStr = subQueryStr.substring(1, subQueryStr.length() - 1).trim();
            }
            validateSubquery(subQueryStr);
            Query<?> subQuery = parse(subQueryStr, ctx.database);
            LOGGER.debug("Parsed IN subquery: {}", subQueryStr);
            return new Condition(actualColumn, new SubQuery(subQuery, null), conjunction, inNot);
        }

        // Разделение списка значений с учётом кавычек
        List<Object> inValues = splitInValues(valuesStr).stream()
                .map(String::trim)
                .filter(val -> !val.isEmpty())
                .map(val -> parseConditionValue(val, columnType))
                .collect(Collectors.toList());
        if (inValues.isEmpty()) {
            throw new IllegalArgumentException("Empty IN list in: " + condStr);
        }

        LOGGER.debug("Parsed IN condition: column={}, values={}", actualColumn, inValues);
        return new Condition(actualColumn, inValues, conjunction, inNot);
    }

    private List<String> splitInValues(String input) {
        List<String> values = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean inQuotes = false;

        for (int i = 0; i < input.length(); i++) {
            char c = input.charAt(i);
            if (c == '\'') {
                inQuotes = !inQuotes;
                current.append(c);
            } else if (c == ',' && !inQuotes) {
                String value = current.toString().trim();
                if (!value.isEmpty()) {
                    values.add(value);
                }
                current = new StringBuilder();
            } else {
                current.append(c);
            }
        }

        // Добавляем последнее значение
        String value = current.toString().trim();
        if (!value.isEmpty()) {
            values.add(value);
        }

        return values;
    }

    private boolean isNullCondition(String condStr) {
        Pattern isNullPattern = IS_NULL_CONDITION_PATTERN;
        return isNullPattern.matcher(condStr).matches();
    }

    private Condition parseNullCondition(String condStr, String defaultTableName, Map<String, Class<?>> combinedColumnTypes,
                                         Map<String, String> tableAliases, Map<String, String> columnAliases,
                                         String conjunction, boolean not) {
        Pattern isNullPattern = IS_NULL_CONDITION_PATTERN;
        Matcher isNullMatcher = isNullPattern.matcher(condStr);
        isNullMatcher.matches();
        String column = unquoteQualifiedIdentifier(isNullMatcher.group(1).trim());
        boolean isNotNull = isNullMatcher.group(2) != null;
        String actualColumn = resolveColumnAlias(column, columnAliases);
        String normalizedColumn = normalizeColumnName(actualColumn, defaultTableName, tableAliases);
        validateColumn(normalizedColumn, combinedColumnTypes);
        return new Condition(actualColumn, isNotNull ? Operator.IS_NOT_NULL : Operator.IS_NULL, conjunction, not);
    }

    private boolean isSubQueryCondition(String condStr) {
        Pattern subQueryPattern = SUBQUERY_COMPARISON_PATTERN;
        return subQueryPattern.matcher(condStr).matches();
    }

    private Condition parseSubQueryCondition(String condStr, ParseContext ctx, String conjunction, boolean not) {
        Pattern subQueryPattern = SUBQUERY_COMPARISON_PATTERN;
        Matcher subQueryMatcher = subQueryPattern.matcher(condStr);
        subQueryMatcher.matches();
        String column = unquoteQualifiedIdentifier(subQueryMatcher.group(1).trim());
        String operatorStr = subQueryMatcher.group(2).trim();
        String subQueryStr = subQueryMatcher.group(3).trim();

        validateSubquery("(" + subQueryStr + ")");
        Query<?> subQuery = new Query<List<?>>() {
            @Override
            @SuppressWarnings("unused")
            public List<?> execute(Table table) {
                throw new UnsupportedOperationException("Subquery execution should be handled by SelectQuery: " + subQueryStr);
            }
            @Override
            public String toString() {
                return subQueryStr;
            }
        };
        SubQuery newSubQuery = new SubQuery(subQuery, null);

        Operator operator = parseOperator(operatorStr);
        String normalizedColumn = normalizeColumnName(column, ctx.defaultTableName, ctx.tableAliases);
        validateColumn(normalizedColumn, ctx.combinedColumnTypes);

        LOGGER.debug("Parsed subquery condition: column={}, operator={}, subQuery={}",
                normalizedColumn, operator, subQueryStr);
        return new Condition(normalizedColumn, newSubQuery, operator, conjunction, not);
    }

    private Condition parseComparisonCondition(String condStr, ParseContext ctx,
                                               String conjunction, boolean not) {
        LOGGER.debug("Parsing comparison condition: {}", condStr);
        OperatorInfo operatorInfo = findOperator(condStr, COMPARISON_OPERATOR_PATTERNS);
        if (operatorInfo == null) {
            LOGGER.error("No valid operator found in condition: {}", condStr);
            throw new IllegalArgumentException("Invalid condition: no valid operator found in '" + condStr + "'");
        }

        String leftPart = condStr.substring(0, operatorInfo.index).trim();
        String rightPart = condStr.substring(operatorInfo.endIndex).trim();
        String actualRightPart = trimRightPart(rightPart);

        String column = unquoteQualifiedIdentifier(leftPart);
        String actualColumn = resolveColumnAlias(column, ctx.columnAliases);
        String normalizedColumn = normalizeColumnName(actualColumn, ctx.defaultTableName, ctx.tableAliases);
        validateColumn(normalizedColumn, ctx.combinedColumnTypes);

        RightPart rightPartResult = parseRightPart(actualRightPart, actualColumn, ctx);
        String rightColumn = rightPartResult.column();
        Object value = rightPartResult.value();

        Operator operator = parseOperator(operatorInfo.operator);

        if (ctx.isJoinCondition && !rightColumnIsFromDifferentTable(actualColumn, rightColumn)) {
            throw new IllegalArgumentException("Join condition must compare columns from different tables: " + condStr);
        }

        if (rightColumn != null) {
            String normalizedRightColumn = normalizeColumnName(rightColumn, ctx.defaultTableName, ctx.tableAliases);
            validateColumn(normalizedRightColumn, ctx.combinedColumnTypes);
            return new Condition(actualColumn, rightColumn, operator, conjunction, not);
        } else {
            return new Condition(actualColumn, value, operator, conjunction, not);
        }
    }

    private record RightPart(String column, Object value) {}

    private RightPart parseRightPart(String rightPart, String actualColumn, ParseContext ctx) {
        String upperRightPart = rightPart.toUpperCase();
        
        if (isKeywordLiteral(upperRightPart)) {
            return parseKeywordLiteral(rightPart, actualColumn, ctx);
        }
        
        if (isColumnReference(rightPart)) {
            return parseColumnReference(rightPart);
        }
        
        return parseValueOrFallback(rightPart, actualColumn, ctx);
    }
    
    private boolean isKeywordLiteral(String upperRightPart) {
        return upperRightPart.equals(SqlKeywords.TRUE) || 
               upperRightPart.equals(SqlKeywords.FALSE) || 
               upperRightPart.equals(SqlKeywords.NULL);
    }
    
    private RightPart parseKeywordLiteral(String rightPart, String actualColumn, ParseContext ctx) {
        Class<?> literalColumnType = getColumnType(actualColumn, ctx.combinedColumnTypes, ctx.defaultTableName,
                ctx.tableAliases, ctx.columnAliases);
        // Prompt 39 (java:S2259): getColumnType throws when the column is
        // unknown but is nullable per analysis; keep the contract explicit.
        Objects.requireNonNull(literalColumnType, "Unknown column type for: " + actualColumn);
        
        return switch (rightPart.toUpperCase()) {
            case SqlKeywords.NULL -> new RightPart(null, null);
            case SqlKeywords.TRUE, SqlKeywords.FALSE -> {
                if (literalColumnType == Boolean.class) {
                    yield new RightPart(null, Boolean.parseBoolean(rightPart));
                } else {
                    throw new IllegalArgumentException(MessageConstants.ERROR_BOOLEAN_VALUE_PREFIX + rightPart + ErrorMessages.TYPE_MISMATCH_SUFFIX + literalColumnType.getSimpleName());
                }
            }
            default -> throw new IllegalArgumentException("Unknown keyword literal: " + rightPart);
        };
    }
    
    private boolean isColumnReference(String rightPart) {
        return RIGHT_PART_COLUMN_PATTERN.matcher(rightPart).matches();
    }
    
    private RightPart parseColumnReference(String rightPart) {
        return new RightPart(unquoteQualifiedIdentifier(rightPart), null);
    }
    
    private RightPart parseValueOrFallback(String rightPart, String actualColumn, ParseContext ctx) {
        try {
            Class<?> columnType = getColumnType(actualColumn, ctx.combinedColumnTypes, ctx.defaultTableName,
                    ctx.tableAliases, ctx.columnAliases);
            Object value = parseConditionValue(rightPart, columnType);
            return new RightPart(null, value);
        } catch (IllegalArgumentException e) {
            LOGGER.warn("Failed to parse rightPart as value, rechecking as column: rightPart={}, error={}", rightPart, e.getMessage());
            if (isColumnReference(rightPart)) {
                return parseColumnReference(rightPart);
            } else {
                throw e;
            }
        }
    }

    

    private String resolveColumnAlias(String column, Map<String, String> columnAliases) {
        String[] columnParts = column.split("\\.");
        String columnName = column.contains(".") ? columnParts[1] : columnParts[0];
        return columnAliases.entrySet().stream()
                .filter(entry -> entry.getValue().equalsIgnoreCase(columnName))
                .map(Map.Entry::getKey)
                .findFirst()
                .orElse(column);
    }
    private OperatorInfo findOperator(String condStr, Pattern[] operatorPatterns) {
        int parenDepth = 0;
        boolean inQuotes = false;
        int subQueryStart = -1;

        for (int i = 0; i < condStr.length(); i++) {
            char c = condStr.charAt(i);
            if (c == '\'') {
                inQuotes = !inQuotes;
            } else if (!inQuotes) {
                if (c == '(') {
                    parenDepth++;
                    if (isSubQueryStart(condStr, i, parenDepth)) {
                        subQueryStart = i;
                    }
                } else if (c == ')') {
                    parenDepth--;
                    if (parenDepth == 0 && subQueryStart != -1) {
                        subQueryStart = -1;
                    }
                } else if (canMatchOperator(parenDepth, subQueryStart, i, condStr.length())) {
                    OperatorInfo opInfo = tryMatchOperatorAt(condStr, i, operatorPatterns);
                    if (opInfo != null) {
                        return opInfo;
                    }
                }
            }
        }
        return null;
    }

    private boolean isSubQueryStart(String condStr, int i, int parenDepth) {
        return parenDepth == 1 && i + 7 < condStr.length() &&
                condStr.substring(i, i + 7).toUpperCase().startsWith(ErrorMessages.SELECT_KEYWORD);
    }

    private boolean canMatchOperator(int parenDepth, int subQueryStart, int i, int length) {
        return parenDepth == 0 && subQueryStart == -1 && i < length - 1;
    }

    private OperatorInfo tryMatchOperatorAt(String condStr, int i, Pattern[] operatorPatterns) {
        for (Pattern opPattern : operatorPatterns) {
            Matcher opMatcher = opPattern.matcher(condStr.substring(i));
            if (opMatcher.lookingAt()) {
                String remaining = condStr.substring(i + opMatcher.group().length()).trim();
                if (!remaining.isEmpty() && !remaining.toUpperCase().startsWith(ErrorMessages.SELECT_KEYWORD)) {
                    return new OperatorInfo(opMatcher.group().trim(), i, i + opMatcher.group().length());
                }
            }
        }
        return null;
    }

    private String trimRightPart(String rightPart) {
        Pattern keywordPattern = RIGHT_PART_CLAUSE_PATTERN;
        Matcher keywordMatcher = keywordPattern.matcher(rightPart);
        if (keywordMatcher.find()) {
            return rightPart.substring(0, keywordMatcher.start()).trim();
        }
        return rightPart.trim();
    }

    private boolean rightColumnIsFromDifferentTable(String leftColumn, String rightColumn) {
        if (rightColumn == null) {
            return true;
        }
        String leftPrefix = leftColumn.contains(".") ? leftColumn.split("\\.")[0] : null;
        String rightPrefix = rightColumn.contains(".") ? rightColumn.split("\\.")[0] : null;
        if (leftPrefix == null || rightPrefix == null) {
            return true;
        }
        // Compare aliases directly instead of resolved table names
        return !leftPrefix.equalsIgnoreCase(rightPrefix);
    }

    private Class<?> getColumnType(String column, Map<String, Class<?>> combinedColumnTypes, String defaultTableName,
                                   Map<String, String> tableAliases, Map<String, String> columnAliases) {
        // Resolve alias
        String actualColumn = columnAliases.entrySet().stream()
                .filter(entry -> entry.getValue().equalsIgnoreCase(column.split("\\.")[column.contains(".") ? 1 : 0]))
                .map(Map.Entry::getKey)
                .findFirst()
                .orElse(column);
        String normalizedColumn = normalizeColumnName(actualColumn, defaultTableName, tableAliases);
        if (normalizedColumn.toUpperCase(Locale.ROOT).contains("__SQL_TPC_")) {
            String upper = normalizedColumn.toUpperCase(Locale.ROOT);
            for (String key : diesel.expression.sql.CanonicalSqlRewriter.markerKeys()) {
                if (upper.endsWith(key.toUpperCase(Locale.ROOT))) {
                    return diesel.expression.sql.CanonicalSqlRewriter.markerTypeByKey(key);
                }
            }
        }
        Class<?> type = SqlParsingUtils.resolveColumnType(normalizedColumn, combinedColumnTypes);
        if (type != null) {
            return type;
        }
        throw new IllegalArgumentException(ErrorMessages.UNKNOWN_COLUMN_PREFIX + column);
    }

    private String normalizeColumnName(String column, String defaultTableName, Map<String, String> tableAliases) {
        return SqlParsingUtils.normalizeColumnName(column, defaultTableName, tableAliases);
    }

    private List<HavingCondition> checkForEmptyHavingClause(String havingClause) {
        if (havingClause == null || havingClause.isEmpty()) {
            return new ArrayList<>();
        }
        return null;
    }
    private List<HavingCondition> parseHavingConditions(String havingClause, ParseContext ctx,
                                                    List<AggregateFunction> aggregates) {
        List<HavingCondition> result = checkForEmptyHavingClause(havingClause);
        if (result != null) {
            return result;
        }
        List<HavingCondition> conditions = new ArrayList<>();
        HavingParseState state = new HavingParseState();

        for (int i = 0; i < havingClause.length(); ) {
            char c = havingClause.charAt(i);
            if (c == '\'') {
                state.inQuotes = !state.inQuotes;
                state.currentCondition.append(c);
                i++;
            } else if (!state.inQuotes && c == '(') {
                handleOpenParen(c, i, havingClause, state);
                i++;
            } else if (!state.inQuotes && c == ')') {
                handleCloseParen(state, conditions, ctx, aggregates);
                i++;
            } else if (!state.inQuotes && state.parenDepth == 0 && c == ' ' && state.subQueryStart == -1) {
                i = handleSpaceSeparator(i, havingClause, state, conditions, ctx, aggregates);
                if (i == AND_OR_BREAK_SENTINEL) {
                    break;
                }
            } else {
                state.currentCondition.append(c);
                i++;
            }
        }

        String finalCondStr = state.currentCondition.toString().trim();
        if (!finalCondStr.isEmpty()) {
            HavingCondition condition = parseSingleHavingCondition(finalCondStr, ctx, aggregates, state.conjunction, state.not);
            conditions.add(condition);
            LOGGER.debug("Parsed final HAVING condition: {}", condition);
        }

        return conditions;
    }

    private static final int AND_OR_BREAK_SENTINEL = -1;

    private void handleOpenParen(char c, int i, String havingClause, HavingParseState state) {
        if (state.parenDepth == 0 && !state.inAggregateCall && i > 0
                && (Character.isLetterOrDigit(havingClause.charAt(i - 1)) || havingClause.charAt(i - 1) == '_')) {
            state.inAggregateCall = true;
        } else {
            state.parenDepth++;
            if (state.parenDepth == 1 && i + 7 < havingClause.length()
                    && havingClause.substring(i, i + 7).toUpperCase().startsWith(ErrorMessages.SELECT_KEYWORD)) {
                state.subQueryStart = i;
            }
        }
        state.currentCondition.append(c);
    }

    private void handleCloseParen(HavingParseState state, List<HavingCondition> conditions,
                                  ParseContext ctx, List<AggregateFunction> aggregates) {
        if (state.parenDepth == 0 && state.inAggregateCall) {
            state.inAggregateCall = false;
            state.currentCondition.append(')');
            return;
        }
        state.parenDepth--;
        if (state.parenDepth == 0 && state.subQueryStart != -1) {
            state.subQueryStart = -1;
        }
        if (state.parenDepth != 0 || state.currentCondition.length() == 0) {
            state.currentCondition.append(')');
            return;
        }
        state.currentCondition.append(')');
        String condStr = state.currentCondition.toString().trim();
        if (condStr.startsWith("(") && condStr.endsWith(")")) {
            condStr = condStr.substring(1, condStr.length() - 1).trim();
            if (!condStr.isEmpty()) {
                List<HavingCondition> subConditions = parseHavingConditions(condStr, ctx, aggregates);
                conditions.add(new HavingCondition(subConditions, state.conjunction, state.not));
                LOGGER.debug("Parsed grouped HAVING condition: {}, conjunction={}, not={}",
                        subConditions, state.conjunction, state.not);
            }
        }
        state.currentCondition = new StringBuilder();
        state.conjunction = null;
        state.not = false;
    }

    private int handleSpaceSeparator(int i, String havingClause, HavingParseState state,
                                     List<HavingCondition> conditions, ParseContext ctx,
                                     List<AggregateFunction> aggregates) {
        String nextToken = getNextToken(havingClause, i + 1);
        if (nextToken.equalsIgnoreCase(SqlKeywords.AND) || nextToken.equalsIgnoreCase(SqlKeywords.OR)) {
            String condStr = state.currentCondition.toString().trim();
            if (!condStr.isEmpty()) {
                HavingCondition condition = parseSingleHavingCondition(condStr, ctx, aggregates, state.conjunction, state.not);
                conditions.add(condition);
                LOGGER.debug( "Parsed HAVING condition: {0}", condition);
            }
            state.conjunction = nextToken.toUpperCase();
            state.not = false;
            state.currentCondition = new StringBuilder();
            return i + nextToken.length();
        }
        if (nextToken.equalsIgnoreCase(SqlKeywords.NOT)) {
            state.not = true;
            state.currentCondition.append(' ');
            return i + nextToken.length();
        }
        if ((nextToken.equalsIgnoreCase(SqlKeywords.ORDER) && getNextToken(havingClause, i + nextToken.length() + 2).equalsIgnoreCase(SqlKeywords.BY)) ||
                (nextToken.equalsIgnoreCase(SqlKeywords.LIMIT) && state.subQueryStart == -1) ||
                (nextToken.equalsIgnoreCase(SqlKeywords.OFFSET) && state.subQueryStart == -1)) {
            String condStr = state.currentCondition.toString().trim();
            if (!condStr.isEmpty()) {
                HavingCondition condition = parseSingleHavingCondition(condStr, ctx, aggregates, state.conjunction, state.not);
                conditions.add(condition);
                LOGGER.debug("Parsed HAVING condition before LIMIT/OFFSET/ORDER BY: {}", condition);
            }
            return AND_OR_BREAK_SENTINEL;
        }
        state.currentCondition.append(' ');
        return i + 1;
    }

    private static final class HavingParseState {
        StringBuilder currentCondition = new StringBuilder();
        boolean inQuotes;
        int parenDepth;
        String conjunction;
        boolean not;
        boolean inAggregateCall;
        int subQueryStart = -1;
    }

    private HavingCondition parseSingleHavingCondition(String condStr, ParseContext ctx,
                                                       List<AggregateFunction> aggregates,
                                                       String conjunction, boolean not) {
        if (condStr.toUpperCase().startsWith("(") && condStr.toUpperCase().endsWith(")")) {
            String subCondStr = condStr.substring(1, condStr.length() - 1).trim();
            List<HavingCondition> subConditions = parseHavingConditions(subCondStr, ctx, aggregates);
            return new HavingCondition(subConditions, conjunction, not);
        }

        HavingOperatorMatch operatorMatch = findHavingOperator(condStr);
        if (operatorMatch.operatorIndex == -1) {
            throw new IllegalArgumentException("Invalid HAVING condition: no valid operator found in '" + condStr + "'");
        }

        String leftPart = condStr.substring(0, operatorMatch.operatorIndex).trim();
        String rightPart = condStr.substring(operatorMatch.operatorIndex + operatorMatch.selectedOperator.length()).trim();

        AggregateFunction aggregate = resolveHavingAggregate(leftPart, aggregates, ctx);

        Class<?> valueType = aggregate.functionName.equals(SqlKeywords.COUNT) ? Long.class :
                (aggregate.column != null ? getColumnType(aggregate.column, ctx.combinedColumnTypes, ctx.defaultTableName,
                        ctx.tableAliases, ctx.columnAliases) : Double.class);
        Object value = parseConditionValue(rightPart, valueType);

        Operator operator = parseHavingOperator(operatorMatch.selectedOperator);

        return new HavingCondition(aggregate, operator, value, conjunction, not);
    }

    private record HavingOperatorMatch(String selectedOperator, int operatorIndex) {}

    private HavingOperatorMatch findHavingOperator(String condStr) {
        Pattern[] operatorPatterns = HAVING_OPERATOR_PATTERNS;
        String[] operators = HAVING_OPERATORS;
        for (int j = 0; j < operators.length; j++) {
            Matcher opMatcher = operatorPatterns[j].matcher(" " + condStr + " ");
            if (opMatcher.find()) {
                return new HavingOperatorMatch(operators[j], opMatcher.start());
            }
        }
        return new HavingOperatorMatch(null, -1);
    }

    private AggregateFunction resolveHavingAggregate(String leftPart, List<AggregateFunction> aggregates, ParseContext ctx) {
        for (AggregateFunction agg : aggregates) {
            String aggStr = agg.toString();
            if (aggStr.equalsIgnoreCase(leftPart) || (agg.alias != null && agg.alias.equalsIgnoreCase(leftPart))) {
                return agg;
            }
        }
        return parseHavingAggregateFromText(leftPart, ctx);
    }

    private AggregateFunction parseHavingAggregateFromText(String leftPart, ParseContext ctx) {
        Pattern aggPattern = HAVING_AGGREGATE_PATTERN;
        Matcher aggMatcher = aggPattern.matcher(leftPart);
        if (!aggMatcher.matches()) {
            throw new IllegalArgumentException("Invalid HAVING condition: left side must be an aggregate function: " + leftPart);
        }
        String funcName = aggMatcher.group(1);
        String columnOrSubQuery = aggMatcher.group(2);
        String alias = unquoteIdentifier(aggMatcher.group(3));
        if (columnOrSubQuery.equals("*")) {
            return new AggregateFunction(funcName, (String) null, alias);
        }
        if (columnOrSubQuery.startsWith("(") && columnOrSubQuery.endsWith(")")) {
            String subQueryStr = columnOrSubQuery.substring(1, columnOrSubQuery.length() - 1).trim();
            Query<?> subQuery = parse(subQueryStr, ctx.database);
            return new AggregateFunction(funcName, new SubQuery(subQuery, null), alias);
        }
        return new AggregateFunction(funcName, resolveHavingAggregateColumn(columnOrSubQuery, ctx), alias);
    }

    private String resolveHavingAggregateColumn(String columnOrSubQuery, ParseContext ctx) {
        columnOrSubQuery = unquoteQualifiedIdentifier(columnOrSubQuery);
        // Prompt 39 (java:S2259): unquoteQualifiedIdentifier returns null for
        // null input; guard before normalizeColumnName dereferences it.
        if (columnOrSubQuery == null) {
            throw new IllegalArgumentException("Invalid HAVING column: column must not be null");
        }
        String normalizedColumn = normalizeColumnName(columnOrSubQuery, ctx.defaultTableName, ctx.tableAliases);
        String unqualifiedColumn = normalizedColumn.contains(".") ? normalizedColumn.split("\\.")[1].trim() : normalizedColumn;
        for (Map.Entry<String, Class<?>> entry : ctx.combinedColumnTypes.entrySet()) {
            String entryKeyUnqualified = entry.getKey().contains(".") ? entry.getKey().split("\\.")[1].trim() : entry.getKey();
            if (entryKeyUnqualified.equalsIgnoreCase(unqualifiedColumn)) {
                return columnOrSubQuery;
            }
        }
        throw new IllegalArgumentException("Unknown column in HAVING aggregate: " + columnOrSubQuery);
    }

    private Operator parseHavingOperator(String selectedOperator) {
        return switch (selectedOperator) {
            case "=" -> Operator.EQUALS;
            case "!=", "<>" -> Operator.NOT_EQUALS;
            case "<" -> Operator.LESS_THAN;
            case ">" -> Operator.GREATER_THAN;
            case "<=" -> Operator.LESS_THAN_OR_EQUALS;
            case ">=" -> Operator.GREATER_THAN_OR_EQUALS;
            default -> throw new IllegalArgumentException("Unsupported operator in HAVING: " + selectedOperator);
        };
    }

    private int findMatchingParenthesis(String str, int startIndex) {
        validateParenthesisInput(str, startIndex);
        logSubqueryCheck(str, startIndex);

        int parenDepth = 0;
        boolean inQuotes = false;

         for (int i = startIndex; i < str.length(); i++) {
             char c = str.charAt(i);
             if (c == '\'') {
                 inQuotes = !inQuotes;
             } else if (!inQuotes) {
                 parenDepth = updateParenDepth(c, parenDepth);
                 if (parenDepth == 0) {
                     validateSubqueryStructure(str, startIndex, i);
                     return i;
                 }
             }
         }

        throw new IllegalArgumentException("Парная закрывающая скобка не найдена в строке: " + str.substring(startIndex));
    }

    private void validateParenthesisInput(String str, int startIndex) {
        if (str == null || startIndex < 0 || startIndex >= str.length() || str.charAt(startIndex) != '(') {
            throw new IllegalArgumentException("Недопустимый вход для findMatchingParenthesis: startIndex должен указывать на открывающую скобку");
        }
    }

    private void logSubqueryCheck(String str, int startIndex) {
        Pattern subQueryPattern = SUBQUERY_LOOKAHEAD_PATTERN;
        String fromStart = startIndex + 7 < str.length() ? str.substring(startIndex, startIndex + 7) : "";
        if (!subQueryPattern.matcher(fromStart).lookingAt()) {
            LOGGER.debug( "Строка в startIndex не похожа на подзапрос: {0}", fromStart);
        }
    }

    private int updateParenDepth(char c, int parenDepth) {
        if (c == '(') {
            return parenDepth + 1;
        } else if (c == ')') {
            return parenDepth - 1;
        }
        return parenDepth;
    }

    private void validateSubqueryStructure(String str, int startIndex, int endIndex) {
        String subQueryStr = str.substring(startIndex, endIndex + 1);
        Pattern selectPattern = SUBQUERY_STRUCTURE_PATTERN;
        if (!selectPattern.matcher(subQueryStr).matches()) {
            LOGGER.warn("Подзапрос может быть некорректным: {}", subQueryStr);
        }
    }

    private String normalizeCondition(String condition) {
        if (condition == null || condition.isEmpty()) {
            return "";
        }
        SubQueryScanner firstPass = scanPreservingWhitespace(condition);
        String normalized = replaceConditionKeywords(firstPass);
        return collapseWhitespaceOutsideSubqueries(normalized).trim();
    }

    private record SubQueryScanner(String text, boolean inSubQuery) {}

    private SubQueryScanner scanPreservingWhitespace(String input) {
        StringBuilder result = new StringBuilder();
        boolean[] inQuotes = {false};
        int[] parenDepth = {0};
        boolean[] inSubQuery = {false};
         IntStream.range(0, input.length()).forEach(i -> {
             char c = input.charAt(i);
             if (c == '\'') {
                 inQuotes[0] = !inQuotes[0];
                 result.append(c);
             } else {
                 if (!inQuotes[0]) {
                     trackSubQueryBoundary(c, i, input, parenDepth, inSubQuery);
                 }
                 result.append(c);
             }
         });
        return new SubQueryScanner(result.toString(), inSubQuery[0]);
    }

    private void trackSubQueryBoundary(char c, int i, String input, int[] parenDepth, boolean[] inSubQuery) {
        if (c == '(') {
            parenDepth[0]++;
            if (parenDepth[0] == 1 && i + 7 < input.length() && input.substring(i, i + 7).toUpperCase().startsWith(ErrorMessages.SELECT_KEYWORD)) {
                inSubQuery[0] = true;
            }
        } else if (c == ')') {
            parenDepth[0]--;
            if (parenDepth[0] == 0 && inSubQuery[0]) {
                inSubQuery[0] = false;
            }
        }
    }

    private String replaceConditionKeywords(SubQueryScanner scan) {
        if (scan.inSubQuery) {
            return scan.text;
        }
        // Prompt 4 #49 (R3-013c): keyword rewrites (EQUALS->= etc.) apply only
        // outside single-quoted string literals - a literal containing the
        // word "LIKE" must not be rewritten.
        return SqlParsingUtils.mapOutsideSingleQuotes(scan.text, text -> text
                .replaceAll("(?i)\\bEQUALS\\b", "=")
                .replaceAll("(?i)\\bNOT_EQUALS\\b", "!=")
                .replaceAll("(?i)\\bGREATER_THAN\\b", ">")
                .replaceAll("(?i)\\bLIKE\\b", SqlKeywords.LIKE)
                .replaceAll("(?i)\\bNOT_LIKE\\b", SqlKeywords.NOT_LIKE));
    }

    private String collapseWhitespaceOutsideSubqueries(String input) {
        StringBuilder result = new StringBuilder();
        boolean[] inQuotes = {false};
        int[] parenDepth = {0};
        boolean[] inSubQuery = {false};
         IntStream.range(0, input.length()).forEach(i -> {
             char c = input.charAt(i);
             if (c == '\'') {
                 inQuotes[0] = !inQuotes[0];
                 result.append(c);
             } else {
                 if (!inQuotes[0]) {
                     trackSubQueryBoundary(c, i, input, parenDepth, inSubQuery);
                 }
                 // Prompt 4 #49: collapse only OUTSIDE string literals -
                 // double spaces inside 'a  =  b' must survive verbatim.
                 if (!inQuotes[0] && !inSubQuery[0] && Character.isWhitespace(c)
                         && result.length() > 0 && Character.isWhitespace(result.charAt(result.length() - 1))) {
                     // collapse consecutive whitespace outside subqueries
                 } else {
                     result.append(c);
                 }
             }
         });
        return result.toString();
    }

    private String normalizeQueryString(String query) {
        // Prompt 4 #49 (R3-013c): every rewrite below runs only outside
        // single-quoted string literals - whitespace collapses, operator
        // spacing, keyword rewrites (EQUALS/LIKE/WHERE/...) and the final
        // '= ' trim must not touch literal contents; the uppercase pass
        // (toUpperCasePreservingQuotedIdentifiers) preserves literals too.
        String trimmed = query.trim();
        String withRegexes = SqlParsingUtils.mapOutsideSingleQuotes(trimmed, seg -> seg
                .replaceAll("\\s+", " ")
                .replaceAll("\\s*([=><!(),])\\s*", "$1")
                .replaceAll("(?i)\\bEQUALS\\b", "=")
                .replaceAll("(?i)\\bNOT_EQUALS\\b", "!=")
                .replaceAll("(?i)\\bGREATER_THAN\\b", ">")
                .replaceAll("(?i)\\bLIKE\\b", SqlKeywords.LIKE)
                .replaceAll("(?i)\\bNOT_LIKE\\b", SqlKeywords.NOT_LIKE)
                .replaceAll("\\s*;", "")
                .replaceAll("(?i)\\bLIMIT\\s*(\\d+)\\b", MessageConstants.SQL_LIMIT_SPACED + "$1 ")
                .replaceAll("(?i)\\bWHERE\\b", MessageConstants.SQL_WHERE_SPACED)
                .replaceAll("(?i)\\bFROM\\b", MessageConstants.SQL_FROM_SPACED)
                .replaceAll("(?i)\\bSELECT\\b", MessageConstants.SQL_SELECT_SPACED)
                .replaceAll("(?i)\\bAS\\b", MessageConstants.SQL_AS_SPACED)
                .replaceAll("\\(\\s+", "(")
                .replaceAll("\\s+\\)", ")")
                .replaceAll("(?i)\\bID\\s*=\\s*U\\.ID\\b", "ID=U.ID")
                .replaceAll("(?i)\\bU\\.ID\\s*=\\s*ID\\b", "ID=U.ID"));
        // Prompt 38 (java:S2259): toUpperCasePreservingQuotedIdentifiers can
        // return null; wrap in Optional to avoid NPE on replaceAll.
        String normalized = Optional.ofNullable(toUpperCasePreservingQuotedIdentifiers(withRegexes)).orElse(withRegexes);
        return SqlParsingUtils.mapOutsideSingleQuotes(normalized, seg -> seg
                .replaceAll("\\s*=", "=")
                .replaceAll("=\\s*", "="));
    }

    /**
     * Uppercases every character of the input except the contents of
     * double-quoted identifiers and single-quoted string literals, which
     * keep their original case. Prompt 4 #49 (R3-013c): single-quoted
     * literals were previously uppercased here, breaking case-sensitive
     * comparisons in the JOIN ON path that consumes normalized text.
     * Escaped quotes ({@code ''} and {@code \'}) stay inside the literal.
     */
    @Nullable
    static String toUpperCasePreservingQuotedIdentifiers(String input) {
        if (input == null) {
            return null;
        }
        StringBuilder sb = new StringBuilder(input.length());
        boolean inQuotedIdentifier = false;
        boolean inStringLiteral = false;
        for (int i = 0; i < input.length(); i++) {
            char c = input.charAt(i);
            if (inStringLiteral) {
                sb.append(c);
                if (c == '\\' && i + 1 < input.length()) {
                    sb.append(input.charAt(i + 1));
                    i++;
                } else if (c == '\'') {
                    if (i + 1 < input.length() && input.charAt(i + 1) == '\'') {
                        sb.append(input.charAt(i + 1));
                        i++;
                    } else {
                        inStringLiteral = false;
                    }
                }
            } else if (c == '\'') {
                inStringLiteral = true;
                sb.append(c);
            } else if (c == '"') {
                inQuotedIdentifier = !inQuotedIdentifier;
                sb.append(c);
            } else {
                sb.append(inQuotedIdentifier ? c : Character.toUpperCase(c));
            }
        }
        return sb.toString();
    }

    /**
     * Removes the surrounding double quotes from a quoted identifier.
     * Identifiers that are not quoted are returned unchanged.
     */
    static String unquoteIdentifier(String identifier) {
        return SqlParsingUtils.unquoteIdentifier(identifier);
    }

    /**
     * Removes the surrounding double quotes from each part of a possibly
     * qualified (table.column) identifier.
     */
    private static String unquoteQualifiedIdentifier(String identifier) {
        return SqlParsingUtils.unquoteQualifiedIdentifier(identifier);
    }

    /**
     * Parses a prepared statement by substituting bound parameters and
     * returning the parsed AST (using the PreparedStatement LRU cache).
     *
     * @param ps       the prepared statement whose bound parameters are used
     * @param database the database for schema resolution during parsing
     * @return the parsed query for the currently bound parameters
     */
    public Query<?> parsePrepared(PreparedStatement ps, Database database) {
        Objects.requireNonNull(ps, "PreparedStatement must not be null");
        Objects.requireNonNull(database, "Database must not be null");
        return ps.getParsedQuery(database);
    }
}
