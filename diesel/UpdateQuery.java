package diesel;

import java.util.*;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.stream.IntStream;
import diesel.constraint.CascadeExecutor;
import diesel.constraint.ConstraintValidator;
import diesel.storage.json.JsonParserConfig;
import diesel.trigger.Trigger;
import diesel.view.CheckOptionValidator;

/**
 * Executes an UPDATE statement: for every row matching the WHERE conditions,
 * applies the SET assignments, maintaining the secondary indexes.
 *
 * <p>Conditions are evaluated with SQL three-valued logic (see
 * {@link ThreeValuedLogic}), so rows with null values behave like in SQL.
 *
 * @see Query
 */
class UpdateQuery implements Query<List<Map<String, Object>>> {
    private static final Logger LOGGER = LoggerFactory.getLogger(UpdateQuery.class);

    /**
     * Row count threshold above which bulk update mode (disable indices,
     * update rows, rebuild all indexes) is used instead of per-row index
     * maintenance.
     */
    private static final int BULK_UPDATE_THRESHOLD =
            Integer.getInteger("diesel.bulkUpdate.threshold", 100);

    private final Map<String, Object> updates;
    private final List<QueryParser.Condition> conditions;
    private final List<String> returningColumns;
    private final List<AfterUpdateRow> afterUpdateRows = new ArrayList<>();
    private long lastAffectedRows;

    private record AfterUpdateRow(Map<String, Object> oldRow, Map<String, Object> newRow) {
    }

    /**
     * Returns the SET column to new-value assignments.
     *
     * @return the unmodifiable updates map
     */
    public Map<String, Object> getUpdates() {
        return Collections.unmodifiableMap(updates);
    }

    /**
     * Returns the WHERE conditions, empty for updating all rows.
     *
     * @return the unmodifiable condition list
     */
    public List<QueryParser.Condition> getConditions() {
        return Collections.unmodifiableList(conditions);
    }

    /**
     * Returns the number of rows the last {@link #execute} matched, exposed
     * for EXPLAIN ANALYZE metrics.
     *
     * @return the affected row count of the last execution
     */
    long getLastAffectedRows() {
        return lastAffectedRows;
    }

    /**
     * Creates an update query with the given SET assignments and conditions.
     *
     * @param updates    the column to new-value map
     * @param conditions the WHERE conditions, empty for updating all rows
     */
    public UpdateQuery(Map<String, Object> updates, List<QueryParser.Condition> conditions) {
        this(updates, conditions, null);
    }

    public UpdateQuery(Map<String, Object> updates, List<QueryParser.Condition> conditions,
                       List<String> returningColumns) {
        this.updates = updates;
        this.conditions = conditions;
        this.returningColumns = returningColumns;
    }

    /**
     * Finds the matching rows (index-accelerated when possible), locks them,
     * converts the new values to the column types and applies the updates,
     * keeping the indexes in sync.  When the number of affected rows exceeds
     * {@link #BULK_UPDATE_THRESHOLD}, a bulk path is used that disables
     * indices, applies all mutations, then rebuilds indexes in a single pass.
     *
     * @param table the table to update
     * @return null on success
     * @throws IllegalArgumentException if a value cannot be converted to its
     *                                  column type
     */
    @Override
    public List<Map<String, Object>> execute(Table table) {
        TriggerDmlBridge.fireBeforeStatement(table, Trigger.Event.UPDATE);
        List<Map<String, Object>> rows = table.getRows();
        Map<String, Class<?>> columnTypes = table.getColumnTypes();
        List<ReentrantReadWriteLock> acquiredLocks = new ArrayList<>();
        List<Integer> rowsToUpdate = new ArrayList<>();
        Map<Integer, Map<String, Object>> returningBefore = null;
        afterUpdateRows.clear();
        List<Map<String, Object>> result = null;

        try {
            // Phase 1: Identify rows to update (index-accelerated or full scan)
            identifyRows(table, rows, columnTypes, rowsToUpdate);
            // Phase 1b: Apply reader visibility — index hits can carry
            // tombstones left by MVCC deletes (index entries survive until
            // vacuum) and rows the reader may not see at all.
            filterRowsForReader(table, rowsToUpdate);
            List<CascadeExecutor.UpdateTask> cascadeTasks = ConstraintValidator.forTable(table)
                    .checkParentUpdate(table, rowsToUpdate, updates);

            // Phase 2: Acquire write locks
            acquireWriteLocks(table, rowsToUpdate, acquiredLocks);
            if (returningColumns != null) {
                returningBefore = captureReturningBefore(table, rows, rowsToUpdate);
            }

            // Phase 3: MVCC pending-change registration. Conflict-check every
            // target row first so a late failure leaves no stale pending flags,
            // then capture pre-images for undo before any value is mutated.
            MvccReadContext.Context context = MvccReadContext.get();
            Transaction transaction = context == null ? null : context.getTransaction();
            if (isMvccReader()) {
                markRowsUpdated(table, rows, rowsToUpdate, transaction, columnTypes);
            }

            int affectedCount = rowsToUpdate.size();

            applyUpdateRows(rows, rowsToUpdate, columnTypes, table);

            CascadeExecutor.executeUpdate(table, rowsToUpdate, cascadeTasks);

            // Phase 4: Statistics + version bump + logging
            if (affectedCount > 0) {
                table.bumpVersion();
            }
            table.markStatsDirty();
            LOGGER.info("Updated {} rows in table {}", affectedCount, table.getName());
            lastAffectedRows = affectedCount;
            if (returningBefore != null) {
                result = buildReturningRows(table, rows, returningBefore);
            }
        } finally {
            releaseWriteLocks(acquiredLocks);
        }
        for (AfterUpdateRow pair : afterUpdateRows) {
            TriggerDmlBridge.fireAfterUpdate(table, pair.oldRow(), pair.newRow());
        }
        TriggerDmlBridge.fireAfterStatement(table, Trigger.Event.UPDATE, (int) getLastAffectedRows());
        return result;
    }

    private void acquireWriteLocks(Table table, List<Integer> rowsToUpdate,
                                   List<ReentrantReadWriteLock> acquiredLocks) {
        for (int rowIndex : rowsToUpdate) {
            ReentrantReadWriteLock lock = table.getRowLock(rowIndex);
            lock.writeLock().lock();
            acquiredLocks.add(lock);
        }
    }

    private static void releaseWriteLocks(List<ReentrantReadWriteLock> acquiredLocks) {
        for (ReentrantReadWriteLock lock : acquiredLocks) {
            lock.writeLock().unlock();
        }
    }

    private Map<Integer, Map<String, Object>> captureReturningBefore(Table table, List<Map<String, Object>> rows,
                                                                     List<Integer> rowsToUpdate) {
        Map<Integer, Map<String, Object>> returningBefore = new LinkedHashMap<>();
        for (int rowIndex : rowsToUpdate) {
            returningBefore.put(rowIndex,
                    new LinkedHashMap<>(table.getVisibleRowForReader(rowIndex, rows.get(rowIndex))));
        }
        return returningBefore;
    }

    private List<Map<String, Object>> buildReturningRows(Table table, List<Map<String, Object>> rows,
                                                         Map<Integer, Map<String, Object>> returningBefore) {
        List<Map<String, Object>> returningRows = new ArrayList<>(returningBefore.size());
        for (Map.Entry<Integer, Map<String, Object>> entry : returningBefore.entrySet()) {
            Map<String, Object> after = entry.getValue();
            Map<String, Object> storedRow = rows.get(entry.getKey());
            for (String column : updates.keySet()) {
                after.put(column, storedRow.get(column));
            }
            returningRows.add(ReturningProjection.project(after, returningColumns, table));
        }
        return returningRows;
    }

    private void applyUpdateRows(List<Map<String, Object>> rows, List<Integer> rowsToUpdate,
                                 Map<String, Class<?>> columnTypes, Table table) {
        if (rowsToUpdate.size() >= BULK_UPDATE_THRESHOLD) {
            applyBulkUpdate(rows, rowsToUpdate, columnTypes, table);
        } else {
            applyPerRowUpdate(rows, rowsToUpdate, columnTypes, table);
        }
    }

    /**
     * Drops rows the current reader must not update: tombstoned rows (MVCC
     * deletes keep their index entries until vacuum) and rows filtered by the
     * MVCC visibility rules (pending foreign inserts, rows committed after the
     * reader's snapshot). No-op when the table carries no version metadata.
     *
     * @param table        the table being updated
     * @param rowsToUpdate candidate raw row indexes, filtered in place
     */
    private void filterRowsForReader(Table table, List<Integer> rowsToUpdate) {
        if (rowsToUpdate.isEmpty()) {
            return;
        }
        rowsToUpdate.removeIf(rowIndex ->
                rowIndex < 0 || rowIndex >= table.getRawRowCount()
                || !table.isRowVisibleToReader(rowIndex));
    }

    /**
     * Registers every matched row as pending-updated by this transaction:
     * optimistic write-write conflicts throw before the first mark, then each
     * row gets a pre-image snapshot for {@link UndoLog.UpdateUndo}, an entry
     * in the transaction's modified-row set (so COMMIT stamps it with the
     * commit CSN), and a logical UPDATE record in the WAL when enabled
     * (prompt4 #19).
     *
     * @param table        the table being updated
     * @param rows         the reader's row values (shared with the storage mirror)
     * @param rowsToUpdate the locked target row indexes
     * @param transaction  the explicit transaction performing the update
     * @param columnTypes  column name → declared type (for value conversion)
     */
    private void markRowsUpdated(Table table, List<Map<String, Object>> rows,
                                 List<Integer> rowsToUpdate, Transaction transaction,
                                 Map<String, Class<?>> columnTypes) {
        long txid = transaction.getTxid();
        long snapshotCsn = transaction.getSnapshotCsn();
        for (int rowIndex : rowsToUpdate) {
            if (transaction.getIsolationLevel() == IsolationLevel.SERIALIZABLE) {
                table.checkSerializableWriteConflict(rowIndex, txid, snapshotCsn);
                // Track read for SSI: we're reading this row to update it
                transaction.getDatabase().getConflictDetector().noteRead(txid, table.getName(), rowIndex);
            } else {
                table.checkWriteWriteConflict(rowIndex, txid, snapshotCsn);
            }
        }
        Database walDatabase = table.getDatabase();
        boolean walEnabled = walDatabase != null && walDatabase.isWALEnabled();
        for (int rowIndex : rowsToUpdate) {
            Map<String, Object> oldValues = new HashMap<>(rows.get(rowIndex));
            RowVersionMeta oldMetaCopy = table.getRowVersionMeta(rowIndex) == null
                    ? null : table.getRowVersionMeta(rowIndex).copy();
            table.markUpdate(rowIndex, txid, oldValues);
            transaction.getUndoLog().addUndoRecord(
                    new UndoLog.UpdateUndo(table.getName(), rowIndex, oldValues, oldMetaCopy));
            transaction.noteModifiedRow(table.getName(), rowIndex);
            if (walEnabled) {
                appendUpdateWal(walDatabase, table, txid, rowIndex, oldValues,
                        prospectiveAfterValues(oldValues, columnTypes));
            }
            
            // Track write for SSI
            if (transaction.getIsolationLevel() == IsolationLevel.SERIALIZABLE) {
                transaction.getDatabase().getConflictDetector().noteWrite(txid, table.getName(), rowIndex);
            }
        }
    }

    /**
     * Computes the values the row will hold once the SET assignments are
     * applied, mirroring the conversion done by the apply phase. Used as the
     * after-image of the logical WAL UPDATE record (prompt4 #19).
     */
    private Map<String, Object> prospectiveAfterValues(Map<String, Object> oldValues,
                                                       Map<String, Class<?>> columnTypes) {
        Map<String, Object> after = new HashMap<>(oldValues);
        for (Map.Entry<String, Object> update : updates.entrySet()) {
            String column = update.getKey();
            Object converted = EVAL.convertConditionValue(update.getValue(), column, columnTypes.get(column));
            after.put(column, converted);
        }
        return after;
    }

    /**
     * Appends the logical UPDATE record (before + after images) to the WAL
     * when enabled (prompt4 #19).
     */
    private void appendUpdateWal(Database database, Table table, long txid, int rowIndex,
                                 Map<String, Object> before, Map<String, Object> after) {
        try {
            byte[] beforeImage = diesel.wal.DmlPayload.serialize(table.getName(), rowIndex, before);
            byte[] afterImage = diesel.wal.DmlPayload.serialize(table.getName(), rowIndex, after);
            database.appendWalDml(txid, diesel.wal.WALOpcode.UPDATE, beforeImage, afterImage);
        } catch (java.io.IOException e) {
            LOGGER.warn("WAL UPDATE payload failed (statement continues): {}", e.getMessage());
        }
    }

    private void applyBulkUpdate(List<Map<String, Object>> rows, List<Integer> rowsToUpdate,
                                 Map<String, Class<?>> columnTypes, Table table) {
        LOGGER.info("Bulk update mode: {} rows >= threshold {}", 
                rowsToUpdate.size(), BULK_UPDATE_THRESHOLD);
        table.disableIndices();
        // o2 CSV-7: also open the storage bulk-update window so index-aware
        // backends defer their per-row work to one rebuild at the end. The
        // delimited manager's updateRow does not shift positions (already
        // O(log n + k) after CSV-1/CSV-6), so today this is forward-looking
        // wiring that keeps the UPDATE path on the same bulk contract the
        // INSERT/DELETE batch paths use.
        table.beginBulkUpdate();
        try {
            for (int rowIndex : rowsToUpdate) {
                Map<String, Object> row = mutateRowUnderReadLock(table, rows, rowIndex, columnTypes, false);
                table.updateRowInPlace(rowIndex, row);
            }
        } finally {
            table.endBulkUpdate();
            table.enableAndRebuildIndices();
        }
    }

    private void applyPerRowUpdate(List<Map<String, Object>> rows, List<Integer> rowsToUpdate,
                                   Map<String, Class<?>> columnTypes, Table table) {
        for (int rowIndex : rowsToUpdate) {
            Map<String, Object> row = mutateRowUnderReadLock(table, rows, rowIndex, columnTypes, true);
            table.updateRowInPlace(rowIndex, row);
        }
    }

    /**
     * Applies the SET assignments to one target row while holding the table
     * <b>read</b> lock: the lock excludes the baseline capture of a running
     * ALTER COPY (which holds the write lock) so the check-then-mutate is
     * atomic against it. While a copy is active the row is copied first
     * (replacement mode) - the journal replay at finalize owns the update -
     * so the background copy never sees a map mutated in place
     * (prompt4 #38).
     *
     * @param manageIndexes false on the bulk path (indexes are rebuilt at the end)
     * @return the map to store via {@code updateRowInPlace}
     */
    private Map<String, Object> mutateRowUnderReadLock(Table table, List<Map<String, Object>> rows,
                                                       int rowIndex, Map<String, Class<?>> columnTypes,
                                                       boolean manageIndexes) {
        table.getTableLock().readLock().lock();
        try {
            Map<String, Object> row = rows.get(rowIndex);
            if (table.dualWriteActive()) {
                row = new HashMap<>(row);
            }
            Map<String, Object> beforeRow = new HashMap<>(row);
            Map<String, Object> prospective = new HashMap<>(row);
            Map<String, Object> resolvedUpdates = resolveSetUpdates(table, row, columnTypes, prospective);
            Map<String, Object> triggerUpdates = TriggerDmlBridge.fireBeforeUpdate(table, row, prospective);
            Map<String, Object> effectiveUpdates = new LinkedHashMap<>(resolvedUpdates);
            effectiveUpdates.putAll(triggerUpdates);
            validateProspectiveRow(table, prospective, row);
            applyEffectiveUpdates(table, row, rowIndex, columnTypes, effectiveUpdates, manageIndexes);
            afterUpdateRows.add(new AfterUpdateRow(beforeRow, new HashMap<>(row)));
            return row;
        } finally {
            table.getTableLock().readLock().unlock();
        }
    }

    private Map<String, Object> resolveSetUpdates(Table table, Map<String, Object> row,
                                                  Map<String, Class<?>> columnTypes,
                                                  Map<String, Object> prospective) {
        Map<String, Object> resolvedUpdates = new LinkedHashMap<>();
        for (Map.Entry<String, Object> update : updates.entrySet()) {
            Object value = update.getValue();
            if (value instanceof diesel.jsonb.JsonbSetExpression expression) {
                Object current = row.get(update.getKey());
                value = expression.apply(current == null ? "{}" : current.toString());
            }
            resolvedUpdates.put(update.getKey(), value);
            Object convertedValue = EVAL.convertConditionValue(
                    value, update.getKey(), columnTypes.get(update.getKey()));
            prospective.put(update.getKey(), convertedValue);
        }
        return resolvedUpdates;
    }

    private void validateProspectiveRow(Table table, Map<String, Object> prospective, Map<String, Object> row) {
        diesel.constraint.ConstraintValidator.forTable(table).checkChildRow(table, prospective, row);
        CheckConstraintEvaluator.validateRow(table, prospective);
        InsertQuery.validateEnumColumns(table, prospective);
        NotNullEvaluator.validateRow(table, prospective);
        CheckOptionValidator.validate(table, prospective);
    }

    private void applyEffectiveUpdates(Table table, Map<String, Object> row, int rowIndex,
                                       Map<String, Class<?>> columnTypes,
                                       Map<String, Object> effectiveUpdates, boolean manageIndexes) {
        for (Map.Entry<String, Object> update : effectiveUpdates.entrySet()) {
            String column = update.getKey();
            Object convertedValue = EVAL.convertConditionValue(
                    update.getValue(), column, columnTypes.get(column));
            Object oldValue = row.get(column);
            if (!Objects.equals(oldValue, convertedValue)) {
                if (manageIndexes) {
                    maintainIndexForUpdate(table, column, oldValue, convertedValue, rowIndex);
                }
                row.put(column, convertedValue);
            }
        }
    }

    private void maintainIndexForUpdate(Table table, String column, Object oldValue,
                                        Object newValue, int rowIndex) {
        Index index = table.getIndex(column);
        if (index instanceof BitmapIndexAdapter bitmap) {
            bitmap.remove(oldValue, rowIndex);
            bitmap.insert(newValue, rowIndex);
        } else if (index != null) {
            if (oldValue != null) {
                index.remove(oldValue, rowIndex);
            }
            if (newValue != null) {
                table.evictDeadUniqueEntries(column, newValue);
                index.insert(newValue, rowIndex);
            }
        }
    }

    /**
     * Identifies rows matching the WHERE conditions using index lookups
     * when possible, falling back to a full table scan.
     */
    private void identifyRows(Table table, List<Map<String, Object>> rows,
                              Map<String, Class<?>> columnTypes,
                              List<Integer> rowsToUpdate) {
        if (isMvccReader()) {
            // Index keys track physical (possibly newer) values; a snapshot
            // reader must match against the versions it can actually see.
            if (conditions.isEmpty()) {
                fullTableScanAll(rows, table, rowsToUpdate);
            } else {
                fullTableScanWithCondition(rows, columnTypes, table, rowsToUpdate);
            }
            return;
        }
        identifyWithIndex(table, columnTypes, rowsToUpdate);

        // Fallback: full table scan when no index was used
        if (rowsToUpdate.isEmpty() && !conditions.isEmpty()) {
            fullTableScanWithCondition(rows, columnTypes, table, rowsToUpdate);
        } else if (conditions.isEmpty()) {
            fullTableScanAll(rows, table, rowsToUpdate);
        }
    }

    private void identifyWithIndex(Table table, Map<String, Class<?>> columnTypes,
                                   List<Integer> rowsToUpdate) {
        if (conditions.size() != 1 || conditions.get(0).isGrouped() || conditions.get(0).not) {
            return;
        }
        QueryParser.Condition condition = conditions.get(0);
        if (condition.operator == QueryParser.Operator.EQUALS) {
            identifyEqualsRows(table, columnTypes, rowsToUpdate);
        } else if (isPlainInCondition(condition)) {
            identifyInRows(table, columnTypes, rowsToUpdate);
        } else if (isPlainRangeCondition(condition)) {
            identifyRangeRows(table, columnTypes, rowsToUpdate);
        }
    }

    private static boolean isPlainInCondition(QueryParser.Condition condition) {
        return condition.isInOperator() && condition.subQuery == null;
    }

    private static boolean isPlainRangeCondition(QueryParser.Condition condition) {
        return !condition.isInOperator() && condition.rightColumn == null && condition.subQuery == null;
    }

    /** True when an explicit (non-batch) MVCC transaction drives this statement. */
    private boolean isMvccReader() {
        MvccReadContext.Context context = MvccReadContext.get();
        Transaction transaction = context == null ? null : context.getTransaction();
        return transaction != null && transaction.isActive()
                && !context.isBatch() && transaction.getTxid() > 0;
    }

    private void identifyEqualsRows(Table table, Map<String, Class<?>> columnTypes,
                                    List<Integer> rowsToUpdate) {
        QueryParser.Condition condition = conditions.get(0);
        Index index = table.getIndex(condition.column);
        if (index instanceof HashIndex || index instanceof UniqueIndex) {
            Object conditionValue = EVAL.convertConditionValue(
                    condition.value, condition.column,
                    columnTypes.get(condition.column));
            rowsToUpdate.addAll(index.search(conditionValue));
            LOGGER.info("Using {} index for UPDATE WHERE {} = {}", 
                    index instanceof HashIndex ? "hash" : "unique",
                    condition.column, conditionValue);
        } else if (index instanceof BTreeIndex btree) {
            Object conditionValue = EVAL.convertConditionValue(
                    condition.value, condition.column,
                    columnTypes.get(condition.column));
            rowsToUpdate.addAll(btree.search(conditionValue));
            LOGGER.info("Using B-tree index for UPDATE WHERE {} = {}", 
                    condition.column, conditionValue);
        }
    }

    private void identifyInRows(Table table, Map<String, Class<?>> columnTypes,
                                List<Integer> rowsToUpdate) {
        QueryParser.Condition condition = conditions.get(0);
        Index index = table.getIndex(condition.column);
        if (index instanceof HashIndex || index instanceof UniqueIndex || index instanceof BTreeIndex) {
            for (Object value : condition.inValues) {
                Object convertedValue = EVAL.convertConditionValue(
                        value, condition.column,
                        columnTypes.get(condition.column));
                rowsToUpdate.addAll(index.search(convertedValue));
            }
            List<Integer> deduped = rowsToUpdate.stream().distinct().sorted().collect(Collectors.toList());
            rowsToUpdate.clear();
            rowsToUpdate.addAll(deduped);
            LOGGER.info("Using {} index for UPDATE WHERE {} IN (...)",
                    indexTypeName(index), condition.column);
        }
    }

    private static String indexTypeName(Index index) {
        if (index instanceof HashIndex) {
            return "hash";
        }
        if (index instanceof BTreeIndex) {
            return "B-tree";
        }
        return "unique";
    }

    private void identifyRangeRows(Table table, Map<String, Class<?>> columnTypes,
                                   List<Integer> rowsToUpdate) {
        QueryParser.Condition condition = conditions.get(0);
        Index index = table.getIndex(condition.column);
        if (index instanceof BTreeIndex btree) {
            Object conditionValue = EVAL.convertConditionValue(
                    condition.value, condition.column,
                    columnTypes.get(condition.column));
            switch (condition.operator) {
                case GREATER_THAN_OR_EQUALS -> rowsToUpdate.addAll(btree.rangeSearchLow(conditionValue));
                case LESS_THAN_OR_EQUALS -> rowsToUpdate.addAll(btree.rangeSearchHigh(conditionValue));
                default -> { /* GREATER_THAN/LESS_THAN need exclusive bounds — fall through to full scan */ }
            }
            if (!rowsToUpdate.isEmpty()) {
                LOGGER.info("Using B-tree range index for UPDATE WHERE {} {} {}", 
                        condition.column, condition.operator, conditionValue);
            }
        }
    }

     private void fullTableScanWithCondition(List<Map<String, Object>> rows,
                                             Map<String, Class<?>> columnTypes,
                                             Table table, List<Integer> rowsToUpdate) {
         // Prompt 4 #49: collations are resolved once per scan, not per row.
         Map<String, String> collations = table.getColumnCollations();
         IntStream.range(0, rows.size())
                 .filter(i -> !table.isDeleted(i))
                 .forEach(i -> {
                     // Match against the reader-visible version: a snapshot
                     // reader must not target rows through another writer's
                     // newer values (shadow model, prompt4.md #4).
                     if (evaluateConditions(table, table.getVisibleRowForReader(i, rows.get(i)), conditions, columnTypes, collations)) {
                         rowsToUpdate.add(i);
                     }
                 });
     }

     private void fullTableScanAll(List<Map<String, Object>> rows,
                                   Table table, List<Integer> rowsToUpdate) {
         IntStream.range(0, rows.size())
                 .filter(i -> !table.isDeleted(i))
                 .forEach(rowsToUpdate::add);
     }

    private static final ConditionEvaluator EVAL = new ConditionEvaluator();

    private boolean evaluateConditions(Table table, Map<String, Object> row, List<QueryParser.Condition> conditions,
                                       Map<String, Class<?>> columnTypes, Map<String, String> collations) {
        // Get the JsonParserConfig from the table's storage if it's a JsonlRowStorage
        JsonParserConfig jsonConfig = new JsonParserConfig.Builder().build();
        if (table.getStorage() instanceof diesel.storage.JsonlRowStorage jsonlStorage) {
            jsonConfig = jsonlStorage.getConfig();
        }
        return EVAL.evaluateConditions(row, conditions, columnTypes, collations, jsonConfig);
    }
}
