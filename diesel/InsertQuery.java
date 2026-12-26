package diesel;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.locks.Lock;
import java.util.function.BiFunction;
import diesel.expression.Expression;
import diesel.trigger.Trigger;
import diesel.view.CheckOptionValidator;
import diesel.types.JsonbType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Executes an INSERT INTO statement: converts the raw values to the column
 * types and adds the resulting row to the table.
 *
 * @see Query
 */
class InsertQuery implements Query<List<Map<String, Object>>> {
    private static final Logger LOGGER = LoggerFactory.getLogger(InsertQuery.class);
    /**
     * Row count above which a multi-row INSERT is executed inside a deferred
     * storage bulk-update window (o2 CSV-7), mirroring
     * {@code diesel.bulkUpdate.threshold} on the UPDATE path.
     */
    private static final int BULK_INSERT_THRESHOLD =
            Integer.getInteger("diesel.bulkInsert.threshold", 100);
    private final List<String> columns;
    private final List<Object> values;
    private final List<List<Object>> valueRows;
    private final ConflictClause onConflict;
    private final List<String> returningColumns;
    private final String sourceSql;
    private final Database sourceDatabase;
    private long lastAffectedRows;

    static final class ConflictClause {
        final String targetColumn;
        final String constraintName;
        final boolean doNothing;
        final Map<String, Expression> assignments;

        ConflictClause(String targetColumn, boolean doNothing, Map<String, Expression> assignments) {
            this(targetColumn, null, doNothing, assignments);
        }

        ConflictClause(String targetColumn, String constraintName, boolean doNothing,
                       Map<String, Expression> assignments) {
            this.targetColumn = targetColumn;
            this.constraintName = constraintName;
            this.doNothing = doNothing;
            this.assignments = assignments;
        }
    }

    /**
     * Returns the columns being inserted into.
     *
     * @return the unmodifiable column list
     */
    public List<String> getColumns() {
        return Collections.unmodifiableList(columns);
    }

    /**
     * Returns the number of rows the last {@link #execute} inserted (the
     * statement's row count: 1 for a single-tuple INSERT, the tuple count for
     * a multi-row VALUES batch), exposed for EXPLAIN ANALYZE metrics.
     *
     * @return the affected row count of the last execution
     */
    long getLastAffectedRows() {
        return lastAffectedRows;
    }

    /**
     * Creates an insert query for the given columns and values.
     *
     * @param columns the column names being inserted into
     * @param values  the values, one per column
     */
    public InsertQuery(List<String> columns, List<Object> values) {
        this(columns, values, null, null, null);
        LOGGER.debug("Created InsertQuery with columns: {}, values: {}", columns, values);
    }

    private InsertQuery(List<String> columns, List<Object> values, List<List<Object>> valueRows) {
        this(columns, values, valueRows, null, null);
    }

    private InsertQuery(List<String> columns, List<Object> values, List<List<Object>> valueRows,
                        ConflictClause onConflict) {
        this(columns, values, valueRows, onConflict, null);
    }

    private InsertQuery(List<String> columns, List<Object> values, List<List<Object>> valueRows,
                        ConflictClause onConflict, List<String> returningColumns) {
        this.columns = columns;
        this.values = values;
        this.valueRows = valueRows;
        this.onConflict = onConflict;
        this.returningColumns = returningColumns;
        this.sourceSql = null;
        this.sourceDatabase = null;
    }

    /**
     * Prompt4 #76: creates an INSERT whose rows come from a SELECT (which may
     * reference a CTE). A null column list maps the SELECT's result columns by
     * name; otherwise values are mapped positionally to the listed columns.
     */
    static InsertQuery withSelect(String sourceSql, List<String> columns, Database database,
                                  List<String> returningColumns) {
        return new InsertQuery(sourceSql, database, columns, returningColumns);
    }

    private InsertQuery(String sourceSql, Database database, List<String> columns,
                        List<String> returningColumns) {
        this.columns = columns;
        this.values = null;
        this.valueRows = null;
        this.onConflict = null;
        this.returningColumns = returningColumns;
        this.sourceSql = sourceSql;
        this.sourceDatabase = database;
    }

    static InsertQuery withConflict(List<String> columns, List<Object> values, ConflictClause onConflict) {
        return withConflict(columns, values, onConflict, null);
    }

    static InsertQuery withConflict(List<String> columns, List<Object> values, ConflictClause onConflict,
                                    List<String> returningColumns) {
        return new InsertQuery(columns, values, null, onConflict, returningColumns);
    }

    /**
     * Creates a multi-row insert for a {@code VALUES (...), (...), ...}
     * statement (o2 CSV-7).
     *
     * @param columns the column names being inserted into
     * @param rows    the value tuples, one list per inserted row
     * @return the multi-row insert query
     */
    static InsertQuery multiRow(List<String> columns, List<List<Object>> rows) {
        return multiRow(columns, rows, null);
    }

    static InsertQuery multiRow(List<String> columns, List<List<Object>> rows, List<String> returningColumns) {
        if (rows == null || rows.isEmpty()) {
            throw new IllegalArgumentException("Multi-row INSERT requires at least one VALUES tuple");
        }
        return new InsertQuery(columns, rows.get(0), rows, null, returningColumns);
    }

    /**
     * Converts and validates each value against the table's column types and
     * inserts the row (or every row of a multi-row VALUES batch, o2 CSV-7).
     *
     * @param table the table to insert into
     * @return null on success
     * @throws IllegalArgumentException if the column/value counts mismatch or
     *                                  a value is invalid for its column type
     * @throws IllegalStateException    if a unique constraint is violated
     */
    @Override
    public List<Map<String, Object>> execute(Table table) {
        TriggerDmlBridge.fireBeforeStatement(table, Trigger.Event.INSERT);
        List<Map<String, Object>> result;
        if (sourceSql != null) {
            result = executeSelectSource(table);
        } else if (onConflict != null) {
            result = executeWithConflict(table);
        } else if (valueRows == null) {
            validateInput();
            Map<String, Object> row = buildRow(table);
            Map<String, Object> storedRow = insertRow(table, row);
            lastAffectedRows = 1;
            result = returningRows(table, List.of(storedRow));
        } else {
            result = executeMultiRow(table);
        }
        TriggerDmlBridge.fireAfterStatement(table, Trigger.Event.INSERT, (int) getLastAffectedRows());
        return result;
    }

    /** Executes the SELECT source and inserts each returned row into the target table. */
    private List<Map<String, Object>> executeSelectSource(Table table) {
        Object result = sourceDatabase.executeQuery(sourceSql, null);
        if (!(result instanceof List<?> rawRows)) {
            throw new IllegalArgumentException("INSERT ... SELECT must return a row set: " + sourceSql);
        }
        List<Map<String, Object>> storedRows = new ArrayList<>();
        for (Object raw : rawRows) {
            if (!(raw instanceof Map<?, ?> map)) {
                throw new IllegalArgumentException("INSERT ... SELECT returned a non-row result: " + sourceSql);
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> sourceRow = (Map<String, Object>) map;
            storedRows.add(insertRow(table, buildRowFromSource(table, sourceRow)));
        }
        lastAffectedRows = storedRows.size();
        return returningRows(table, storedRows);
    }

    private Map<String, Object> buildRowFromSource(Table table, Map<String, Object> sourceRow) {
        Map<String, Object> built = columns != null
                ? buildExplicitColumns(table, sourceRow)
                : mapRowColumns(table.getColumnTypes(), sourceRow);
        applyDefaults(table, built);
        return built;
    }

    private Map<String, Object> buildExplicitColumns(Table table, Map<String, Object> sourceRow) {
        Map<String, Class<?>> columnTypes = table.getColumnTypes();
        Map<String, Object> built = new HashMap<>();
        for (String column : columns) {
            Class<?> expectedType = columnTypes.get(column);
            if (expectedType == null) {
                throw new IllegalArgumentException(ErrorMessages.UNKNOWN_COLUMN_PREFIX + column);
            }
            built.put(column, convertValue(valueFor(sourceRow, column), column, expectedType));
        }
        return built;
    }

    private static String resolveColumn(Map<String, Class<?>> columnTypes, String column) {
        if (columnTypes.get(column) != null) {
            return column;
        }
        for (Map.Entry<String, Class<?>> candidate : columnTypes.entrySet()) {
            if (candidate.getKey().equalsIgnoreCase(column)) {
                return candidate.getKey();
            }
        }
        return null;
    }

    static void applyDefaults(Table table, Map<String, Object> row) {
        Set<String> present = new HashSet<>();
        for (String key : row.keySet()) {
            present.add(key.toUpperCase(Locale.ROOT));
        }
        for (String column : table.getColumns()) {
            if (present.contains(column.toUpperCase(Locale.ROOT))
                    || !DefaultExpressionEvaluator.hasDefault(table, column)) {
                continue;
            }
            Object value = DefaultExpressionEvaluator.evaluate(table, column, row,
                    CurrentUserContext.currentUser());
            Class<?> expectedType = table.getColumnTypes().get(column);
            row.put(column, convertValue(value, column, expectedType));
            present.add(column.toUpperCase(Locale.ROOT));
        }
    }

    private static Object valueFor(Map<String, Object> row, String column) {
        if (row.containsKey(column)) {
            return row.get(column);
        }
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(column)) {
                return entry.getValue();
            }
        }
        return null;
    }

    /**
     * Builds an insert row from a bulk-file row. Column names are matched
     * case-insensitively; unknown fields are rejected and missing fields are
     * left for the normal INSERT validation (defaults are applied here).
     */
    static Map<String, Object> buildRowFromMap(Table table, Map<String, Object> sourceRow) {
        Map<String, Object> built = mapRowColumns(table.getColumnTypes(), sourceRow);
        applyDefaults(table, built);
        return built;
    }

    private static Map<String, Object> mapRowColumns(Map<String, Class<?>> columnTypes,
                                                     Map<String, Object> sourceRow) {
        Map<String, Object> built = new HashMap<>();
        for (Map.Entry<String, Object> entry : sourceRow.entrySet()) {
            String column = resolveColumn(columnTypes, entry.getKey());
            Class<?> expectedType = column == null ? null : columnTypes.get(column);
            if (expectedType == null) {
                throw new IllegalArgumentException(ErrorMessages.UNKNOWN_COLUMN_PREFIX + entry.getKey());
            }
            built.put(column, convertValue(entry.getValue(), column, expectedType));
        }
        return built;
    }

    @SuppressWarnings("java:S1168") // null = no RETURNING clause (documented DML contract); empty list = RETURNING with 0 rows
    private List<Map<String, Object>> returningRows(Table table, List<Map<String, Object>> storedRows) {
        if (returningColumns == null) {
            return null;
        }
        List<Map<String, Object>> result = new ArrayList<>(storedRows.size());
        for (Map<String, Object> storedRow : storedRows) {
            result.add(ReturningProjection.project(storedRow, returningColumns, table));
        }
        return result;
    }

    private record ConflictMatch(int index, Map<String, Object> row) {}

    private List<Map<String, Object>> executeWithConflict(Table table) {
        validateInput();
        if (valueRows != null) {
            throw new IllegalArgumentException("ON CONFLICT requires a single-row INSERT");
        }
        Lock writeLock = table.getTableLock().writeLock();
        writeLock.lock();
        try {
            Map<String, Object> candidate = buildRow(table);
            List<String> conflictColumns = resolveConflictColumns(table);
            ConflictMatch match = findConflictMatch(table, candidate, conflictColumns);
            if (match.index() < 0) {
                Map<String, Object> storedRow = insertRow(table, candidate);
                lastAffectedRows = 1;
                return returningRows(table, List.of(storedRow));
            }
            if (onConflict.doNothing) {
                lastAffectedRows = 0;
                return returningColumns == null ? null : List.of();
            }
            return applyConflictUpdate(table, candidate, match.row(), conflictColumns);
        } finally {
            writeLock.unlock();
        }
    }

    private List<String> resolveConflictColumns(Table table) {
        if (onConflict.targetColumn != null) {
            return List.of(onConflict.targetColumn);
        }
        if (onConflict.constraintName != null) {
            return List.of(table.resolveConflictColumn(onConflict.constraintName));
        }
        return uniqueColumns(table);
    }

    private ConflictMatch findConflictMatch(Table table, Map<String, Object> candidate,
                                            List<String> conflictColumns) {
        List<Map<String, Object>> rows = table.getRows();
        for (int rowIndex = 0; rowIndex < rows.size(); rowIndex++) {
            if (!table.isRowVisibleToReader(rowIndex)) {
                continue;
            }
            Map<String, Object> visibleRow = table.getVisibleRowForReader(rowIndex, rows.get(rowIndex));
            if (matchesConflictKey(candidate, visibleRow, conflictColumns)) {
                return new ConflictMatch(rowIndex, visibleRow);
            }
        }
        return new ConflictMatch(-1, null);
    }

    private boolean matchesConflictKey(Map<String, Object> candidate, Map<String, Object> visibleRow,
                                       List<String> conflictColumns) {
        for (String column : conflictColumns) {
            Object key = candidate.get(column);
            if (key != null && Objects.equals(key, visibleRow.get(column))) {
                return true;
            }
        }
        return false;
    }

    private List<Map<String, Object>> applyConflictUpdate(Table table, Map<String, Object> candidate,
                                                          Map<String, Object> matchedRow,
                                                          List<String> conflictColumns) {
        Map<String, Object> updates = new LinkedHashMap<>();
        for (Map.Entry<String, Expression> assignment : onConflict.assignments.entrySet()) {
            updates.put(assignment.getKey(),
                    assignment.getValue().evaluate(matchedRow, candidate));
        }
        String conflictColumn = conflictColumns.get(0);
        QueryParser.Condition condition = new QueryParser.Condition(
                conflictColumn,
                candidate.get(conflictColumn),
                QueryParser.Operator.EQUALS, "AND", false);
        List<Map<String, Object>> updatedRows =
                new UpdateQuery(updates, List.of(condition), returningColumns).execute(table);
        lastAffectedRows = 1;
        return updatedRows;
    }

    private static List<String> uniqueColumns(Table table) {
        List<String> columns = new ArrayList<>();
        for (String column : table.getColumnTypes().keySet()) {
            if (table.isUniqueIndexOn(column)) {
                columns.add(column);
            }
        }
        return columns;
    }

    /**
     * Executes a multi-row VALUES batch (o2 CSV-7). Batches at or above
     * {@link #BULK_INSERT_THRESHOLD} run inside a deferred storage
     * bulk-update window so the storage index manager performs one rebuild at
     * the end instead of a per-row position shift. When the batch supplies
     * the table's clustered key, the built rows are stably sorted by that key
     * first: a clustered table stores rows in key order, so the sort changes
     * no final row state, but it turns mid-table inserts into tail appends —
     * both on the engine's row mirror ({@code ArrayList.add} shifts) and on
     * the storage side. Sequence-based primary keys are never part of the
     * column list (the parser rejects them), so their assignment order is
     * unaffected; a non-PK sequence column would be assigned in clustered-key
     * order rather than VALUES order on large batches (documented deviation —
     * small batches keep strict VALUES order). A failing tuple leaves the
     * earlier tuples of the batch inserted (no statement-level rollback
     * outside an MVCC transaction).
     */
    private List<Map<String, Object>> executeMultiRow(Table table) {
        List<Map<String, Object>> builtRows = buildAllRows(table);
        List<Map<String, Object>> storedRows = new ArrayList<>(builtRows.size());
        if (builtRows.size() >= BULK_INSERT_THRESHOLD) {
            storeBulkRows(table, builtRows, storedRows);
        } else {
            for (Map<String, Object> row : builtRows) {
                storedRows.add(insertRow(table, row));
            }
        }
        lastAffectedRows = builtRows.size();
        LOGGER.debug("Inserted {} rows into table {}",
                builtRows.size(), table.getName());
        return returningRows(table, storedRows);
    }

    private List<Map<String, Object>> buildAllRows(Table table) {
        List<Map<String, Object>> builtRows = new ArrayList<>(valueRows.size());
        for (List<Object> rowValues : valueRows) {
            if (columns.size() != rowValues.size()) {
                throw new IllegalArgumentException("Column and value counts mismatch");
            }
            builtRows.add(buildRow(table, rowValues));
        }
        return builtRows;
    }

    private void storeBulkRows(Table table, List<Map<String, Object>> builtRows,
                               List<Map<String, Object>> storedRows) {
        String clusteredColumn = table.getClusteredIndexColumn();
        if (clusteredColumn != null && !builtRows.isEmpty()
                && builtRows.get(0).containsKey(clusteredColumn)) {
            sortByPrimaryKey(builtRows, clusteredColumn);
        }
        table.beginBulkUpdate();
        try {
            for (Map<String, Object> row : builtRows) {
                storedRows.add(insertRow(table, row));
            }
        } finally {
            table.endBulkUpdate();
        }
    }

    /** Stable-sorts the built rows by their clustered-key value (natural order). */
    @SuppressWarnings("unchecked")
    private static void sortByPrimaryKey(List<Map<String, Object>> builtRows, String clusteredColumn) {
        builtRows.sort(Comparator.comparing(
                row -> (Comparable<Object>) row.get(clusteredColumn),
                Comparator.nullsLast(Comparator.naturalOrder())));
    }

    private void validateInput() {
        if (columns.size() != values.size()) {
            throw new IllegalArgumentException("Column and value counts mismatch");
        }
    }

    private Map<String, Object> buildRow(Table table) {
        return buildRow(table, values);
    }

    private Map<String, Object> buildRow(Table table, List<Object> rowValues) {
        Map<String, Object> row = new HashMap<>();
        Map<String, Class<?>> columnTypes = table.getColumnTypes();
        for (int i = 0; i < columns.size(); i++) {
            String column = columns.get(i);
            Object value = rowValues.get(i);
            Class<?> expectedType = columnTypes.get(column);
            if (expectedType == null) {
                throw new IllegalArgumentException(ErrorMessages.UNKNOWN_COLUMN_PREFIX + column);
            }
            row.put(column, convertValue(value, column, expectedType));
        }
        applyDefaults(table, row);
        return row;
    }

    private static final Map<Class<?>, BiFunction<Object, String, Object>> CONVERTERS;

    static {
        Map<Class<?>, BiFunction<Object, String, Object>> converters = new HashMap<>();
        converters.put(Integer.class, InsertQuery::parseInteger);
        converters.put(Long.class, InsertQuery::parseLong);
        converters.put(Short.class, InsertQuery::parseShort);
        converters.put(Byte.class, InsertQuery::parseByte);
        converters.put(BigDecimal.class, InsertQuery::parseBigDecimal);
        converters.put(Float.class, InsertQuery::parseFloat);
        converters.put(Double.class, InsertQuery::parseDouble);
        converters.put(Boolean.class, (value, column) -> value instanceof Boolean b
                ? b : Boolean.parseBoolean(value.toString()));
        converters.put(Character.class, InsertQuery::parseCharacter);
        converters.put(UUID.class, InsertQuery::parseUUID);
        converters.put(JsonbType.class, (value, column) -> JsonbType.canonical(value.toString()));
        converters.put(diesel.types.ArrayType.class,
                (value, column) -> diesel.types.ArrayType.asList(value));
        converters.put(diesel.types.InetType.class,
                (value, column) -> diesel.types.InetType.canonical(String.valueOf(value)));
        converters.put(diesel.types.CidrType.class,
                (value, column) -> diesel.types.InetType.canonical(String.valueOf(value)));
        converters.put(diesel.types.BitType.class,
                (value, column) -> diesel.types.BitType.parse(String.valueOf(value)));
        converters.put(diesel.types.BitVaryingType.class,
                (value, column) -> diesel.types.BitType.parse(String.valueOf(value)));
        converters.put(String.class, (value, column) -> value.toString());
        CONVERTERS = Collections.unmodifiableMap(converters);
    }

    static Object convertValue(Object value, String column, Class<?> expectedType) {
        if (value == null) {
            return null;
        }
        if (expectedType.isInstance(value)) {
            return value;
        }
        BiFunction<Object, String, Object> converter = CONVERTERS.get(expectedType);
        if (converter != null) {
            return converter.apply(value, column);
        }
        if (expectedType == Boolean.class) {
            throwInvalid(value, column, "BOOLEAN");
        }
        if (expectedType == LocalDate.class) {
            throwInvalid(value, column, "DATE");
        }
        if (expectedType == LocalDateTime.class) {
            throwInvalid(value, column, "DATETIME or DATETIME_MS");
        }
        return value;
    }

    private static int parseInteger(Object value, String column) {
        try {
            return Integer.parseInt(value.toString());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    String.format("Invalid value '%s' for column %s: expected INTEGER", value, column));
        }
    }

    private static long parseLong(Object value, String column) {
        try {
            return Long.parseLong(value.toString());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    String.format("Invalid value '%s' for column %s: expected LONG", value, column));
        }
    }

    private static short parseShort(Object value, String column) {
        try {
            return Short.parseShort(value.toString());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    String.format("Invalid value '%s' for column %s: expected SHORT", value, column));
        }
    }

    private static byte parseByte(Object value, String column) {
        try {
            return Byte.parseByte(value.toString());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    String.format("Invalid value '%s' for column %s: expected BYTE", value, column));
        }
    }

    private static float parseFloat(Object value, String column) {
        try {
            return Float.parseFloat(value.toString());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    String.format("Invalid value '%s' for column %s: expected FLOAT", value, column));
        }
    }

    private static double parseDouble(Object value, String column) {
        try {
            return Double.parseDouble(value.toString());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    String.format("Invalid value '%s' for column %s: expected DOUBLE", value, column));
        }
    }

    private static BigDecimal parseBigDecimal(Object value, String column) {
        if (value instanceof BigDecimal bd) {
            return bd;
        }
        try {
            return new BigDecimal(value.toString());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    String.format("Invalid value '%s' for column %s: expected BIGDECIMAL", value, column));
        }
    }

    private static char parseCharacter(Object value, String column) {
        if (value instanceof Character c) {
            return c;
        }
        if (value.toString().length() != 1) {
            throw new IllegalArgumentException(
                    String.format("Invalid value '%s' for column %s: expected CHARACTER", value, column));
        }
        return value.toString().charAt(0);
    }

    private static UUID parseUUID(Object value, String column) {
        if (value instanceof UUID uuid) {
            return uuid;
        }
        try {
            return UUID.fromString(value.toString());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    String.format("Invalid value '%s' for column %s: expected UUID", value, column));
        }
    }

    private static Object throwInvalid(Object value, String column, String typeName) {
        throw new IllegalArgumentException(
                String.format("Invalid value '%s' for column %s: expected %s", value, column, typeName));
    }

    static Map<String, Object> insertRow(Table table, Map<String, Object> row) {
        validateEnumColumns(table, row);
        TriggerDmlBridge.fireBeforeInsert(table, row);
        NotNullEvaluator.validateRow(table, row);
        CheckConstraintEvaluator.validateRow(table, row);
        CheckOptionValidator.validate(table, row);
        diesel.security.rls.RlsRowValidator.validate(table, row);
        diesel.constraint.ConstraintValidator.forTable(table).checkChildRow(table, row, null);
        try {
            // MVCC: the dispatch installed the caller's context; an explicit
            // (non-batch) transaction inserts in place with version metadata and
            // an undo record, everything else uses the plain fast path.
            MvccReadContext.Context context = MvccReadContext.get();
            Transaction transaction = context == null ? null : context.getTransaction();
            int rowIndex;
            if (transaction != null && transaction.isActive() && !context.isBatch()) {
                rowIndex = table.addRowWithMVCC(row, transaction.getTxid());
                transaction.getUndoLog().addUndoRecord(new UndoLog.InsertUndo(table.getName(), rowIndex));
                transaction.noteModifiedRow(table.getName(), rowIndex);
                appendInsertWal(table, transaction.getTxid(), rowIndex, row);
            } else {
                rowIndex = table.addRowWithIndex(row);
            }
            Map<String, Object> storedRow = table.getVisibleRowForReader(rowIndex);
            TriggerDmlBridge.fireAfterInsert(table, storedRow == null ? row : storedRow);

            LOGGER.debug("Inserted row into table {}: {}", table.getName(), row);
            return storedRow == null ? row : storedRow;
        } catch (IllegalStateException e) {
            LOGGER.error("Insert failed due to unique constraint violation: {}", e.getMessage());
            throw new IllegalStateException("Insert failed: " + e.getMessage(), e);
        }
    }

    static void validateEnumColumns(Table table, Map<String, Object> row) {
        Database database = table.getDatabase();
        if (database == null) {
            return;
        }
        for (String column : table.getColumns()) {
            if (table.getColumnTypes().get(column) == diesel.types.EnumType.class) {
                database.validateEnumValue(table.getName(), column, row.get(column));
            }
        }
    }

    /**
     * Appends the logical INSERT record to the WAL when enabled (prompt4
     * #19): the after-image carries the table, row index and inserted values
     * so the undo phase can hide the row again after a crash.
     */
    static void appendInsertWal(Table table, long txid, int rowIndex, Map<String, Object> row) {
        Database database = table.getDatabase();
        if (database == null || !database.isWALEnabled()) {
            return;
        }
        try {
            byte[] after = diesel.wal.DmlPayload.serialize(table.getName(), rowIndex, row);
            database.appendWalDml(txid, diesel.wal.WALOpcode.INSERT, null, after);
        } catch (java.io.IOException e) {
            LOGGER.warn("WAL INSERT payload failed (statement continues): {}", e.getMessage());
        }
    }
}
