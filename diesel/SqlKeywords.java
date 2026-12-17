package diesel;

/**
 * Prompt 31 (java:S1192): SQL keyword string literals that repeat 3+ times in
 * the engine, extracted into named constants. Behaviour is identical to using
 * the inline literal - this class only centralises the spelling so a keyword
 * cannot drift between files. Regex fragments, error-message fragments and
 * single-occurrence keywords are deliberately left inline.
 */
public final class SqlKeywords {

    private SqlKeywords() {
    }

    public static final String SELECT = "SELECT";
    public static final String INSERT = "INSERT";
    public static final String BULK = "BULK";
    public static final String COPY = "COPY";
    public static final String UPDATE = "UPDATE";
    public static final String DELETE = "DELETE";
    public static final String WHERE = "WHERE";
    public static final String GROUP_BY = "GROUP BY";
    public static final String ORDER_BY = "ORDER BY";
    public static final String LIMIT = "LIMIT";
    public static final String OFFSET = "OFFSET";
    public static final String JOIN = "JOIN";
    public static final String INNER_JOIN = "INNER JOIN";
    public static final String LEFT_JOIN = "LEFT JOIN";
    public static final String RIGHT_JOIN = "RIGHT JOIN";
    public static final String ON = "ON";
    public static final String AND = "AND";
    public static final String OR = "OR";
    public static final String NOT = "NOT";
    public static final String LIKE = "LIKE";
    public static final String NOT_LIKE = "NOT LIKE";
    public static final String AS = "AS";
    public static final String WITH = "WITH";
    public static final String RECURSIVE = "RECURSIVE";
    public static final String MATERIALIZED = "MATERIALIZED";
    public static final String UNION = "UNION";
    public static final String INTERSECT = "INTERSECT";
    public static final String EXCEPT = "EXCEPT";
    public static final String ALL = "ALL";
    public static final String TRUE = "TRUE";
    public static final String FALSE = "FALSE";
    public static final String ASC = "ASC";
    public static final String VALUES = "VALUES";
    public static final String TABLE = "TABLE";
    public static final String HAVING = "HAVING";
    public static final String COUNT = "COUNT";
    public static final String SUM = "SUM";
    public static final String MIN = "MIN";
    public static final String MAX = "MAX";
    public static final String AVG = "AVG";
    public static final String OVER = "OVER";
    public static final String PARTITION_BY = "PARTITION BY";
    public static final String ROW_NUMBER = "ROW_NUMBER";
    public static final String RANK = "RANK";
    public static final String DENSE_RANK = "DENSE_RANK";
    public static final String NTILE = "NTILE";
    public static final String LAG = "LAG";
    public static final String LEAD = "LEAD";
    public static final String FIRST_VALUE = "FIRST_VALUE";
    public static final String LAST_VALUE = "LAST_VALUE";
    public static final String NTH_VALUE = "NTH_VALUE";
    public static final String ROWS = "ROWS";
    public static final String RANGE = "RANGE";
    public static final String BETWEEN = "BETWEEN";
    public static final String UNBOUNDED = "UNBOUNDED";
    public static final String PRECEDING = "PRECEDING";
    public static final String FOLLOWING = "FOLLOWING";
    public static final String CURRENT_ROW = "CURRENT ROW";
    public static final String SET = "SET";
    public static final String RESET = "RESET";
    public static final String RESET_ROLE = "RESET ROLE";
    public static final String RESET_PLAN_FEEDBACK = "RESET PLAN FEEDBACK";
    public static final String MAX_PARALLEL_WORKERS = "MAX_PARALLEL_WORKERS";
    public static final String RESET_MAX_PARALLEL_WORKERS = "RESET MAX_PARALLEL_WORKERS";
    public static final String ANALYZE = "ANALYZE";
    public static final String VACUUM = "VACUUM";
    public static final String FLUSH = "FLUSH";
    public static final String CACHE = "CACHE";
    public static final String FLUSH_CACHE = "FLUSH CACHE";
    public static final String EXPLAIN = "EXPLAIN";
    public static final String NULL = "NULL";
    public static final String INSERT_INTO = "INSERT INTO";
    public static final String COMMIT_TRANSACTION = "COMMIT TRANSACTION";
    public static final String ROLLBACK_TRANSACTION = "ROLLBACK TRANSACTION";
    public static final String CREATE_TABLE = "CREATE TABLE";
    public static final String CREATE_TABLESPACE = "CREATE TABLESPACE";
    public static final String CREATE_SHARDED_TABLE = "CREATE SHARDED TABLE";
    public static final String DROP_SHARDED_TABLE = "DROP SHARDED TABLE";
    public static final String CREATE_TYPE = "CREATE TYPE";
    public static final String CREATE_FUNCTION = "CREATE FUNCTION";
    public static final String DROP_FUNCTION = "DROP FUNCTION";
    public static final String FUNCTION = "FUNCTION";
    public static final String RETURNS = "RETURNS";
    public static final String IMMUTABLE = "IMMUTABLE";
    public static final String STABLE = "STABLE";
    public static final String VOLATILE = "VOLATILE";
    public static final String CREATE_MATERIALIZED_VIEW = "CREATE MATERIALIZED VIEW";
    public static final String CREATE_VIEW = "CREATE VIEW";
    public static final String CREATE_OR_REPLACE_VIEW = "CREATE OR REPLACE VIEW";
    public static final String CREATE_TRIGGER = "CREATE TRIGGER";
    public static final String DROP_TRIGGER = "DROP TRIGGER";
    public static final String DROP_VIEW = "DROP VIEW";
    public static final String CREATE_POLICY = "CREATE POLICY";
    public static final String DROP_POLICY = "DROP POLICY";
    public static final String CREATE_MASKING_POLICY = "CREATE MASKING POLICY";
    public static final String PERMISSIVE = "PERMISSIVE";
    public static final String RESTRICTIVE = "RESTRICTIVE";
    public static final String ENABLE_ROW_LEVEL_SECURITY = "ENABLE ROW LEVEL SECURITY";
    public static final String DISABLE_ROW_LEVEL_SECURITY = "DISABLE ROW LEVEL SECURITY";
    public static final String ROW_LEVEL_SECURITY = "ROW LEVEL SECURITY";
    public static final String BEFORE = "BEFORE";
    public static final String AFTER = "AFTER";
    public static final String TRIGGER = "TRIGGER";
    public static final String EXECUTE = "EXECUTE";
    public static final String FOR_EACH_ROW = "FOR EACH ROW";
    public static final String FOR_EACH_STATEMENT = "FOR EACH STATEMENT";
    public static final String NEW = "NEW";
    public static final String OLD = "OLD";
    public static final String REFRESH_MATERIALIZED_VIEW = "REFRESH MATERIALIZED VIEW";
    public static final String VIEW = "VIEW";
    public static final String REFRESH = "REFRESH";
    public static final String REFRESH_ON_COMMIT = "REFRESH ON COMMIT";
    public static final String REFRESH_EVERY = "REFRESH EVERY";
    public static final String CONCURRENTLY = "CONCURRENTLY";
    public static final String EVERY = "EVERY";
    public static final String ON_COMMIT = "ON COMMIT";
    public static final String DROP_TABLE = "DROP TABLE";
    public static final String DROP_INDEX = "DROP INDEX";
    public static final String DROP_SEQUENCE = "DROP SEQUENCE";
    public static final String TRUNCATE_TABLE = "TRUNCATE TABLE";
    public static final String CREATE_SEQUENCE = "CREATE SEQUENCE";
    public static final String CREATE_INDEX = "CREATE INDEX";
    public static final String CREATE_UNIQUE_INDEX = "CREATE UNIQUE INDEX";
    public static final String CREATE_HASH_INDEX = "CREATE HASH INDEX";
    public static final String CREATE_BITMAP_INDEX = "CREATE BITMAP INDEX";
    public static final String CREATE_UNIQUE_CLUSTERED_INDEX = "CREATE UNIQUE CLUSTERED INDEX";
    public static final String CREATE_FTS_INDEX = "CREATE FTS INDEX";
    public static final String CREATE_GIN_INDEX = "CREATE GIN INDEX";
    public static final String CREATE_USER = "CREATE USER";
    public static final String CREATE_ROLE = "CREATE ROLE";
    public static final String CREATE_TENANT = "CREATE TENANT";
    public static final String DROP_USER = "DROP USER";
    public static final String DROP_ROLE = "DROP ROLE";
    public static final String DROP_TENANT = "DROP TENANT";
    public static final String GRANT = "GRANT";
    public static final String REVOKE = "REVOKE";
    public static final String ALTER_USER = "ALTER USER";
    public static final String ALTER_ROLE = "ALTER ROLE";
    public static final String ALTER_TABLE = "ALTER TABLE";
    public static final String ALTER_STATUS = "ALTER STATUS";
    public static final String VALIDATE_CONSTRAINT = "VALIDATE CONSTRAINT";
    public static final String PASSWORD = "PASSWORD";
    public static final String COVERING = "COVERING";
    public static final String INCLUDE = "INCLUDE";
    public static final String LANGUAGE = "LANGUAGE";
    public static final String MATCH = "MATCH";
    public static final String AGAINST = "AGAINST";

    // Single keywords (used in SqlLexer and elsewhere)
    public static final String FROM = "FROM";
    public static final String INTO = "INTO";
    public static final String CREATE = "CREATE";
    public static final String TYPE = "TYPE";
    public static final String ENUM = "ENUM";
    public static final String INTERVAL = "INTERVAL";
    public static final String INDEX = "INDEX";
    public static final String HASH = "HASH";
    public static final String BITMAP = "BITMAP";
    public static final String UNIQUE = "UNIQUE";
    public static final String CLUSTERED = "CLUSTERED";
    public static final String PRIMARY = "PRIMARY";
    public static final String KEY = "KEY";
    public static final String SEQUENCE = "SEQUENCE";
    public static final String IN = "IN";
    public static final String IS = "IS";
    public static final String IS_NULL = "IS NULL";
    public static final String IS_NOT_NULL = "IS NOT NULL";
    public static final String INNER = "INNER";
    public static final String LEFT = "LEFT";
    public static final String RIGHT = "RIGHT";
    public static final String OUTER = "OUTER";
    public static final String FULL = "FULL";
    public static final String CROSS = "CROSS";
    public static final String LATERAL = "LATERAL";
    public static final String GROUP = "GROUP";
    public static final String BY = "BY";
    public static final String ORDER = "ORDER";
    public static final String DESC = "DESC";
    public static final String DISTINCT = "DISTINCT";
    public static final String BEGIN = "BEGIN";
    public static final String TRANSACTION = "TRANSACTION";
    public static final String COMMIT = "COMMIT";
    public static final String ROLLBACK = "ROLLBACK";
    public static final String PREPARE_TRANSACTION = "PREPARE TRANSACTION";
    public static final String COMMIT_PREPARED = "COMMIT PREPARED";
    public static final String ROLLBACK_PREPARED = "ROLLBACK PREPARED";
    public static final String HEURISTIC = "HEURISTIC";
    public static final String ISOLATION = "ISOLATION";
    public static final String LEVEL = "LEVEL";
    public static final String AUTOCOMMIT = "AUTOCOMMIT";
    public static final String POLICY = "POLICY";
    public static final String USING = "USING";
    public static final String ENABLE = "ENABLE";
    public static final String DISABLE = "DISABLE";
    public static final String ROW = "ROW";
    public static final String SECURITY = "SECURITY";
    public static final String TABLESPACE = "TABLESPACE";
    public static final String ENCRYPTION = "ENCRYPTION";
    public static final String LOCATION = "LOCATION";

    // Transaction commands
    public static final String DELETE_FROM = "DELETE FROM";
    public static final String BEGIN_TRANSACTION = "BEGIN TRANSACTION";
    public static final String START_TRANSACTION = "START TRANSACTION";
    public static final String BEGIN_TRANSACTION_ISOLATION_LEVEL = "BEGIN TRANSACTION ISOLATION LEVEL";
    public static final String START_TRANSACTION_ISOLATION_LEVEL = "START TRANSACTION ISOLATION LEVEL";
    
    // Savepoint commands (prompt4.md #26)
    public static final String SAVEPOINT = "SAVEPOINT";
    public static final String RELEASE = "RELEASE";
    public static final String TO = "TO";
    public static final String ROLLBACK_TO_SAVEPOINT = "ROLLBACK TO SAVEPOINT";
    public static final String ROLLBACK_TO = "ROLLBACK TO";
    public static final String RELEASE_SAVEPOINT = "RELEASE SAVEPOINT";

    // Isolation levels
    public static final String ISOLATION_LEVEL_READ_UNCOMMITTED = "ISOLATION LEVEL READ UNCOMMITTED";
    public static final String ISOLATION_LEVEL_READ_COMMITTED = "ISOLATION LEVEL READ COMMITTED";
    public static final String ISOLATION_LEVEL_REPEATABLE_READ = "ISOLATION LEVEL REPEATABLE READ";
    public static final String ISOLATION_LEVEL_SERIALIZABLE = "ISOLATION LEVEL SERIALIZABLE";
    public static final String SET_TRANSACTION_ISOLATION_LEVEL_READ_UNCOMMITTED = "SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED";
    public static final String SET_TRANSACTION_ISOLATION_LEVEL_READ_COMMITTED = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED";
    public static final String SET_TRANSACTION_ISOLATION_LEVEL_REPEATABLE_READ = "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ";
    public static final String SET_TRANSACTION_ISOLATION_LEVEL_SERIALIZABLE = "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE";

    // Join types
    public static final String LEFT_OUTER_JOIN = "LEFT OUTER JOIN";
    public static final String RIGHT_OUTER_JOIN = "RIGHT OUTER JOIN";
    public static final String FULL_JOIN = "FULL JOIN";
    public static final String FULL_OUTER_JOIN = "FULL OUTER JOIN";
    public static final String LEFT_INNER_JOIN = "LEFT INNER JOIN";
    public static final String RIGHT_INNER_JOIN = "RIGHT INNER JOIN";
    public static final String CROSS_JOIN = "CROSS JOIN";
    public static final String JOIN_LATERAL = "JOIN LATERAL";
    public static final String CROSS_JOIN_LATERAL = "CROSS JOIN LATERAL";
    public static final String INNER_JOIN_LATERAL = "INNER JOIN LATERAL";
    public static final String CROSS_APPLY = "CROSS APPLY";
    public static final String OUTER_APPLY = "OUTER APPLY";
    public static final String APPLY = "APPLY";

    // Column types
    public static final String TYPE_STRING = "STRING";
    public static final String TYPE_INTEGER = "INTEGER";
    public static final String TYPE_LONG = "LONG";
    public static final String TYPE_SHORT = "SHORT";
    public static final String TYPE_BYTE = "BYTE";
    public static final String TYPE_BIGDECIMAL = "BIGDECIMAL";
    public static final String TYPE_DECIMAL = "DECIMAL";
    public static final String TYPE_FLOAT = "FLOAT";
    public static final String TYPE_DOUBLE = "DOUBLE";
    public static final String TYPE_CHAR = "CHAR";
    public static final String TYPE_UUID = "UUID";
    public static final String TYPE_ARRAY = "ARRAY";
    public static final String TYPE_JSONB = "JSONB";
    public static final String TYPE_BOOLEAN = "BOOLEAN";
    public static final String TYPE_DATE = "DATE";
    public static final String TYPE_DATETIME = "DATETIME";
    public static final String TYPE_DATETIME_MS = "DATETIME_MS";
    public static final String TYPE_INTERVAL = "INTERVAL";
    public static final String TYPE_INET = "INET";
    public static final String TYPE_CIDR = "CIDR";
    public static final String TYPE_BIT = "BIT";
    public static final String TYPE_BIT_VARYING = "BIT VARYING";

    // Constraint keywords
    public static final String PRIMARY_KEY = "PRIMARY KEY";
    public static final String FOREIGN_KEY = "FOREIGN KEY";
    public static final String FOREIGN = "FOREIGN";
    public static final String CHECK = "CHECK";
    public static final String REFERENCES = "REFERENCES";
    public static final String CONSTRAINT = "CONSTRAINT";
    public static final String ON_DELETE = "ON DELETE";
    public static final String ON_UPDATE = "ON UPDATE";
    public static final String CASCADE = "CASCADE";
    public static final String SET_NULL = "SET NULL";
    public static final String RESTRICT = "RESTRICT";
    public static final String NO_ACTION = "NO ACTION";
    public static final String NOT_NULL = "NOT NULL";
    public static final String DEFAULT = "DEFAULT";

    // DEFAULT expression functions (prompt4 #92)
    public static final String NOW = "NOW";
    public static final String CURRENT_TIMESTAMP = "CURRENT_TIMESTAMP";
    public static final String CURRENT_DATE = "CURRENT_DATE";
    public static final String CURRENT_USER = "CURRENT_USER";
    public static final String CURRENT_TENANT = "CURRENT_TENANT";
    public static final String NEXTVAL = "NEXTVAL";
    public static final String CURRVAL = "CURRVAL";
    public static final String GEN_RANDOM_UUID = "GEN_RANDOM_UUID";
    public static final String UUIDV7 = "UUIDV7";
    public static final String GEN_RANDOM_UUID_V7 = "GEN_RANDOM_UUID_V7";

    // Batch execution
    public static final String BATCH = "BATCH";
    public static final String BEGIN_BATCH = "BEGIN BATCH";
    public static final String END_BATCH = "END BATCH";

    // Bulk load options (prompt4 #157)
    public static final String SIZE = "SIZE";
    public static final String ERROR = "ERROR";
    public static final String STATUS = "STATUS";
    public static final String PROGRESS = "PROGRESS";
    public static final String INDEXES = "INDEXES";
    public static final String BULK_STATUS = "BULK STATUS";
    public static final String BATCH_SIZE = "BATCH SIZE";
    public static final String ON_ERROR = "ON ERROR";

    // SHOW commands (backup/restore)
    public static final String SHOW = "SHOW";
    public static final String SHOW_TABLES = "SHOW TABLES";
    public static final String SHOW_CREATE_TABLE = "SHOW CREATE TABLE";
    public static final String SHOW_CREATE_INDEXES = "SHOW CREATE INDEXES";
    
    // Replication slot commands (prompt4 #59)
    public static final String CREATE_REPLICATION_SLOT = "CREATE REPLICATION SLOT";
    public static final String DROP_REPLICATION_SLOT = "DROP REPLICATION SLOT";
    
    // Logical replication commands (prompt4 #61)
    public static final String CREATE_PUBLICATION = "CREATE PUBLICATION";
    public static final String CREATE_SUBSCRIPTION = "CREATE SUBSCRIPTION";
    public static final String DROP_PUBLICATION = "DROP PUBLICATION";
    public static final String DROP_SUBSCRIPTION = "DROP SUBSCRIPTION";
}