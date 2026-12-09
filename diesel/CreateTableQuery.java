package diesel;

import diesel.constraint.CheckConstraint;
import diesel.constraint.ForeignKeyConstraint;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Executes a CREATE TABLE statement: creates the table through the database
 * and registers its sequences.
 *
 * @see Query
 */
class CreateTableQuery implements Query<Void> {
    private final String tableName;
    private final List<String> columns;
    private final Map<String, Class<?>> columnTypes;
    private final String primaryKeyColumn;
    private final Map<String, Sequence> sequences;
    private final Map<String, String> columnCollations;
    private final PartitionInfo partitionInfo;
    private final List<ForeignKeyConstraint> foreignKeys;
    private final List<CheckConstraint> checkConstraints;
    private final Set<String> notNullColumns;
    private final Map<String, String> defaultExpressions;
    private final Map<String, String> notNullConstraintNames;
    private final Map<String, String> defaultConstraintNames;
    private final String tablespaceName;

    /**
     * Creates a CREATE TABLE query with the given schema (no collations).
     *
     * @param tableName        the table name
     * @param columns          the ordered column names
     * @param columnTypes      the column name to type mapping
     * @param primaryKeyColumn the primary key column, or null
     * @param sequences        the sequences declared in the CREATE TABLE
     */
    public CreateTableQuery(String tableName, List<String> columns, Map<String, Class<?>> columnTypes, String primaryKeyColumn, Map<String, Sequence> sequences) {
        this(tableName, columns, columnTypes, primaryKeyColumn, sequences, Collections.emptyMap(), null);
    }

    /**
     * Creates a CREATE TABLE query with per-column collations (prompt4 #49).
     *
     * @param tableName        the table name
     * @param columns          the ordered column names
     * @param columnTypes      the column name to type mapping
     * @param primaryKeyColumn the primary key column, or null
     * @param sequences        the sequences declared in the CREATE TABLE
     * @param columnCollations  the column name to collation mapping (only
     *                         CASE_INSENSITIVE is supported today)
     */
    public CreateTableQuery(String tableName, List<String> columns, Map<String, Class<?>> columnTypes,
                            String primaryKeyColumn, Map<String, Sequence> sequences,
                            Map<String, String> columnCollations) {
        this(tableName, columns, columnTypes, primaryKeyColumn, sequences, columnCollations, null);
    }

    /**
     * Creates a CREATE TABLE query with partitioning support.
     *
     * @param tableName        the table name
     * @param columns          the ordered column names
     * @param columnTypes      the column name to type mapping
     * @param primaryKeyColumn the primary key column, or null
     * @param sequences        the sequences declared in the CREATE TABLE
     * @param columnCollations  the column name to collation mapping (only
     *                         CASE_INSENSITIVE is supported today)
     * @param partitionInfo    the partitioning information, or null for non-partitioned tables
     */
    public CreateTableQuery(String tableName, List<String> columns, Map<String, Class<?>> columnTypes,
                            String primaryKeyColumn, Map<String, Sequence> sequences,
                            Map<String, String> columnCollations, PartitionInfo partitionInfo) {
        this(tableName, columns, columnTypes, primaryKeyColumn, sequences, columnCollations,
                partitionInfo, Collections.emptyList());
    }

    public CreateTableQuery(String tableName, List<String> columns, Map<String, Class<?>> columnTypes,
                            String primaryKeyColumn, Map<String, Sequence> sequences,
                            Map<String, String> columnCollations, PartitionInfo partitionInfo,
                            List<ForeignKeyConstraint> foreignKeys) {
        this(tableName, columns, columnTypes, primaryKeyColumn, sequences, columnCollations,
                partitionInfo, foreignKeys, Collections.emptyList());
    }

    public CreateTableQuery(String tableName, List<String> columns, Map<String, Class<?>> columnTypes,
                            String primaryKeyColumn, Map<String, Sequence> sequences,
                            Map<String, String> columnCollations, PartitionInfo partitionInfo,
                            List<ForeignKeyConstraint> foreignKeys, List<CheckConstraint> checkConstraints) {
        this(tableName, columns, columnTypes, primaryKeyColumn, sequences, columnCollations,
                partitionInfo, foreignKeys, checkConstraints, Collections.emptySet(), Collections.emptyMap());
    }

    public CreateTableQuery(String tableName, List<String> columns, Map<String, Class<?>> columnTypes,
                            String primaryKeyColumn, Map<String, Sequence> sequences,
                            Map<String, String> columnCollations, PartitionInfo partitionInfo,
                            List<ForeignKeyConstraint> foreignKeys, List<CheckConstraint> checkConstraints,
                            Set<String> notNullColumns, Map<String, String> defaultExpressions) {
        this(tableName, columns, columnTypes, primaryKeyColumn, sequences, columnCollations,
                partitionInfo, foreignKeys, checkConstraints, notNullColumns, defaultExpressions,
                Collections.emptyMap(), Collections.emptyMap());
    }

    public CreateTableQuery(String tableName, List<String> columns, Map<String, Class<?>> columnTypes,
                            String primaryKeyColumn, Map<String, Sequence> sequences,
                            Map<String, String> columnCollations, PartitionInfo partitionInfo,
                            List<ForeignKeyConstraint> foreignKeys, List<CheckConstraint> checkConstraints,
                            Set<String> notNullColumns, Map<String, String> defaultExpressions,
                             Map<String, String> notNullConstraintNames,
                             Map<String, String> defaultConstraintNames) {
        this(tableName, columns, columnTypes, primaryKeyColumn, sequences, columnCollations,
                partitionInfo, foreignKeys, checkConstraints, notNullColumns, defaultExpressions,
                notNullConstraintNames, defaultConstraintNames, null);
    }

    public CreateTableQuery(String tableName, List<String> columns, Map<String, Class<?>> columnTypes,
                            String primaryKeyColumn, Map<String, Sequence> sequences,
                            Map<String, String> columnCollations, PartitionInfo partitionInfo,
                            List<ForeignKeyConstraint> foreignKeys, List<CheckConstraint> checkConstraints,
                            Set<String> notNullColumns, Map<String, String> defaultExpressions,
                            Map<String, String> notNullConstraintNames,
                            Map<String, String> defaultConstraintNames, String tablespaceName) {
        this.tableName = tableName;
        this.columns = columns;
        this.columnTypes = columnTypes;
        this.primaryKeyColumn = primaryKeyColumn;
        this.sequences = sequences;
        this.columnCollations = columnCollations != null ? columnCollations : Collections.emptyMap();
        this.partitionInfo = partitionInfo;
        this.foreignKeys = foreignKeys == null ? Collections.emptyList() : List.copyOf(foreignKeys);
        this.checkConstraints = checkConstraints == null
                ? Collections.emptyList() : List.copyOf(checkConstraints);
        this.notNullColumns = notNullColumns == null
                ? Collections.emptySet() : Set.copyOf(notNullColumns);
        this.defaultExpressions = defaultExpressions == null
                ? Collections.emptyMap() : Map.copyOf(defaultExpressions);
        this.notNullConstraintNames = notNullConstraintNames == null
                ? Collections.emptyMap() : Map.copyOf(notNullConstraintNames);
        this.defaultConstraintNames = defaultConstraintNames == null
                ? Collections.emptyMap() : Map.copyOf(defaultConstraintNames);
        this.tablespaceName = tablespaceName;
    }

    public String getTablespaceName() {
        return tablespaceName;
    }

    /**
     * Returns the table name.
     *
     * @return the table name
     */
    public String getTableName() {
        return tableName;
    }

    /**
     * Returns the column names.
     *
     * @return the column list
     */
    public List<String> getColumns() {
        return columns;
    }

    /**
     * Returns the column name to type mapping.
     *
     * @return the column type map
     */
    public Map<String, Class<?>> getColumnTypes() {
        return columnTypes;
    }

    /**
     * Returns the primary key column, or null.
     *
     * @return the primary key column
     */
    public String getPrimaryKeyColumn() {
        return primaryKeyColumn;
    }

    /**
     * Returns the sequences declared in the statement.
     *
     * @return the sequence map
     */
    public Map<String, Sequence> getSequences() {
        return sequences;
    }

    /**
     * Returns the per-column collation mapping (prompt4 #49).
     *
     * @return column name to collation name, empty when none declared
     */
    public Map<String, String> getColumnCollations() {
        return columnCollations;
    }

    /**
     * Returns the partitioning information, or null for non-partitioned tables.
     *
     * @return the partition information
     */
    public PartitionInfo getPartitionInfo() {
        return partitionInfo;
    }

    public List<ForeignKeyConstraint> getForeignKeys() {
        return foreignKeys;
    }

    public List<CheckConstraint> getCheckConstraints() {
        return checkConstraints;
    }

    public Set<String> getNotNullColumns() {
        return notNullColumns;
    }

    public Map<String, String> getDefaultExpressions() {
        return defaultExpressions;
    }

    public Map<String, String> getNotNullConstraintNames() {
        return notNullConstraintNames;
    }

    public Map<String, String> getDefaultConstraintNames() {
        return defaultConstraintNames;
    }

    /**
     * Returns true if this is a partitioned table.
     *
     * @return true if the table is partitioned
     */
    public boolean isPartitioned() {
        return partitionInfo != null;
    }

    /**
     * Creates the table through the attached database and registers the
     * sequences on it.
     *
     * @param table the (temporary) table the query was dispatched with
     * @return null on success
     */
    @Override
    public Void execute(Table table) {
        Database database = table.getDatabase(); // Assuming Table has a method to get the Database
        database.createTable(tableName, columns, columnTypes, primaryKeyColumn,
                columnCollations, partitionInfo, foreignKeys, checkConstraints,
                notNullColumns, defaultExpressions, notNullConstraintNames, defaultConstraintNames,
                tablespaceName);
        for (Map.Entry<String, Sequence> entry : sequences.entrySet()) {
            table.getSequences().put(entry.getKey(), entry.getValue());
        }
        return null;
    }
}

