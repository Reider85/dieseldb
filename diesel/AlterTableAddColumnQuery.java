package diesel;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import diesel.types.JsonbType;

/**
 * Query DTO for ALTER TABLE ... ADD COLUMN (step 1: nullable metadata-only).
 * Routes through internal Database.applySchemaChange API.
 * 
 * @see Database#applySchemaChange(String, List, Map, String)
 * @see diesel.schema.SchemaVersion
 */
public final class AlterTableAddColumnQuery implements Query<String> {
    private final String tableName;
    private final String columnName;
    private final Class<?> columnType;
    private final diesel.schema.AlterAlgorithm algorithm;
    private final diesel.schema.AlterLockMode lockMode;
    /** Verbatim DEFAULT expression (prompt4 #148), null when absent. */
    private final String defaultExpression;
    
    /**
     * Creates a metadata-only ALTER TABLE ADD COLUMN query (R3-010 step 1).
     * 
     * @param tableName    Name of the table to modify
     * @param columnName   Name of the new column (must not exist)
     * @param columnType   Type of the new column (nullable metadata-only)
     * @throws IllegalArgumentException if any argument is null
     */
    public AlterTableAddColumnQuery(String tableName, String columnName, Class<?> columnType) {
        this(tableName, columnName, columnType, diesel.schema.AlterAlgorithm.DEFAULT,
                diesel.schema.AlterLockMode.NONE, null);
    }
    
    /**
     * Creates an ALTER TABLE ADD COLUMN query with an explicit algorithm hint.
     * 
     * @param tableName    Name of the table to modify
     * @param columnName   Name of the new column (must not exist)
     * @param columnType   Type of the new column (nullable)
     * @param algorithm    DEFAULT (instant), COPY (background rewrite, prompt4 #38)
     *                     or INPLACE (metadata-only, prompt4 #39)
     * @throws IllegalArgumentException if any argument is null
     */
    public AlterTableAddColumnQuery(String tableName, String columnName, Class<?> columnType,
                                    diesel.schema.AlterAlgorithm algorithm) {
        this(tableName, columnName, columnType, algorithm, diesel.schema.AlterLockMode.NONE, null);
    }
    
    /**
     * Creates an ALTER TABLE ADD COLUMN query with explicit algorithm and lock mode
     * (prompt4 #39).
     * 
     * @param tableName    Name of the table to modify
     * @param columnName   Name of the new column (must not exist)
     * @param columnType   Type of the new column (nullable)
     * @param algorithm    DEFAULT (instant), COPY (background rewrite) or INPLACE (metadata-only)
     * @param lockMode     NONE (default), SHARED (writers blocked) or EXCLUSIVE (all blocked)
     * @throws IllegalArgumentException if any argument is null
     */
    public AlterTableAddColumnQuery(String tableName, String columnName, Class<?> columnType,
                                    diesel.schema.AlterAlgorithm algorithm,
                                    diesel.schema.AlterLockMode lockMode) {
        this(tableName, columnName, columnType, algorithm, lockMode, null);
    }

    /**
     * Creates an ALTER TABLE ADD COLUMN query with a DEFAULT expression
     * (prompt4 #148). Existing rows are backfilled with the expression value.
     *
     * @param tableName        Name of the table to modify
     * @param columnName       Name of the new column (must not exist)
     * @param columnType       Type of the new column
     * @param algorithm        DEFAULT (instant), COPY (background rewrite) or INPLACE
     * @param lockMode         NONE (default), SHARED or EXCLUSIVE
     * @param defaultExpression Verbatim DEFAULT expression, or null when absent
     * @throws IllegalArgumentException if a required argument is null
     */
    public AlterTableAddColumnQuery(String tableName, String columnName, Class<?> columnType,
                                    diesel.schema.AlterAlgorithm algorithm,
                                    diesel.schema.AlterLockMode lockMode,
                                    String defaultExpression) {
        this.tableName = Objects.requireNonNull(tableName, "Table name cannot be null");
        this.columnName = Objects.requireNonNull(columnName, "Column name cannot be null");
        this.columnType = Objects.requireNonNull(columnType, "Column type cannot be null");
        this.algorithm = Objects.requireNonNull(algorithm, "Algorithm cannot be null");
        this.lockMode = Objects.requireNonNull(lockMode, "Lock mode cannot be null");
        if (defaultExpression != null && defaultExpression.trim().isEmpty()) {
            throw new IllegalArgumentException("DEFAULT expression cannot be empty");
        }
        this.defaultExpression = defaultExpression == null ? null : defaultExpression.trim();
        
        if (tableName.trim().isEmpty()) {
            throw new IllegalArgumentException("Table name cannot be empty");
        }
        if (columnName.trim().isEmpty()) {
            throw new IllegalArgumentException("Column name cannot be empty");
        }
        
        // Validate supported types for step 1 (same as CREATE TABLE)
        validateColumnType(columnType);
    }
    
    public String getTableName() {
        return tableName;
    }
    
    public String getColumnName() {
        return columnName;
    }
    
    public Class<?> getColumnType() {
        return columnType;
    }
    
    /** DEFAULT (instant), COPY (background rewrite) or INPLACE (metadata-only). */
    public diesel.schema.AlterAlgorithm getAlgorithm() {
        return algorithm;
    }
    
    /** NONE (default), SHARED (writers blocked) or EXCLUSIVE (all blocked). */
    public diesel.schema.AlterLockMode getLockMode() {
        return lockMode;
    }

    /** Verbatim DEFAULT expression (prompt4 #148); null when the clause was absent. */
    public String getDefaultExpression() {
        return defaultExpression;
    }
    
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        AlterTableAddColumnQuery that = (AlterTableAddColumnQuery) o;
        return tableName.equals(that.tableName) &&
               columnName.equals(that.columnName) &&
               columnType.equals(that.columnType) &&
               algorithm == that.algorithm &&
               lockMode == that.lockMode &&
               Objects.equals(defaultExpression, that.defaultExpression);
    }
    
    @Override
    public int hashCode() {
        return Objects.hash(tableName, columnName, columnType, algorithm, lockMode, defaultExpression);
    }
    
    @Override
    public String execute(Table table) {
        // This is called by Database.execute() - the actual work is done there
        // Return a placeholder that will be replaced by the actual result
        return "ALTER TABLE " + tableName + " ADD COLUMN " + columnName + " " + columnType.getSimpleName();
    }
    
    @Override
    public String toString() {
        return "AlterTableAddColumnQuery{" +
               "tableName='" + tableName + '\'' +
               ", columnName='" + columnName + '\'' +
               ", columnType=" + columnType.getSimpleName() +
               ", algorithm=" + algorithm +
               ", lockMode=" + lockMode +
               ", defaultExpression=" + defaultExpression +
               '}';
    }
    
    /**
     * Validates column type for step 1 (nullable metadata-only ADD COLUMN).
     * Same types as CREATE TABLE for consistency.
     */
    private static void validateColumnType(Class<?> type) {
        if (type == null) {
            throw new IllegalArgumentException("Column type cannot be null");
        }
        
        // Supported types (same as QueryParser.parseColumnDefinition)
        if (type != String.class &&
            type != Integer.class &&
            type != Long.class &&
            type != Double.class &&
            type != Float.class && 
            type != Boolean.class &&
            type != BigDecimal.class &&
            type != LocalDate.class &&
            type != LocalDateTime.class &&
            type != UUID.class &&
            type != JsonbType.class &&
            type != diesel.types.ArrayType.class &&
            type != diesel.types.InetType.class &&
            type != diesel.types.CidrType.class &&
            type != diesel.types.BitType.class &&
            type != diesel.types.BitVaryingType.class &&
            type != byte[].class) {
            throw new IllegalArgumentException("Unsupported column type: " + type.getName() +
                ". Supported: String, Integer, Long, Double, Float, Boolean, BigDecimal, " +
                "LocalDate, LocalDateTime, UUID, JSONB, ARRAY, INET, CIDR, BIT, BIT VARYING, byte[]");
        }
    }
}