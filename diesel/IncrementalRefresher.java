package diesel;

import diesel.materializedview.MaterializedViewDefinition;
import diesel.materializedview.MaterializedViewDeltaJournal;
import diesel.materializedview.MaterializedViewManager;
import diesel.materializedview.MaterializedViewRefresher;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Applies journal deltas to a materialized view in O(changed rows)
 * (prompt4 #95). Each changed source row is re-evaluated through the defining
 * SELECT on a tiny shadow of its source table; the resulting rows are diffed
 * against a single key snapshot of the view and written with row-level index
 * maintenance instead of a full table rewrite.
 *
 * <p>Definitions with global semantics (aggregates, window functions, LIMIT,
 * ORDER BY, subqueries or set operations) cannot be maintained by row-local
 * deltas; those are deliberately left to the full refresh path.
 */
final class IncrementalRefresher {

    private static final Pattern GLOBAL_SQL = Pattern.compile(
            "\\b(?:OVER|WINDOW|UNION|INTERSECT|EXCEPT|DISTINCT|WITH)\\b", Pattern.CASE_INSENSITIVE);

    private final Database database;
    private final MaterializedViewManager manager;
    private final MaterializedViewDeltaJournal journal;

    IncrementalRefresher(Database database, MaterializedViewManager manager,
                         MaterializedViewDeltaJournal journal) {
        this.database = database;
        this.manager = manager;
        this.journal = journal;
    }

    /** Returns true when the delta was applied, false when a full recompute is needed. */
    boolean refresh(MaterializedViewDefinition definition, Table viewTable) {
        List<MaterializedViewDeltaJournal.Record> pending =
                journal.pending(definition.getSourceTables(), definition.getLastRefreshCsn());
        if (pending.isEmpty()) {
            return false;
        }
        SelectQuery select = parseSupportedSelect(definition.getSelectSql());
        if (select == null) {
            return false;
        }
        String mainTable = select.getTableName();
        if (mainTable == null) {
            return false;
        }
        Table source = database.getTable(mainTable);
        if (source == null) {
            return false;
        }

        PendingRows rows = splitPendingRows(pending);
        List<Map<String, Object>> removed = evaluate(select, source, rows.before(), viewTable);
        List<Map<String, Object>> added = evaluate(select, source, rows.after(), viewTable);

        boolean insertsOnly = pending.stream().allMatch(
                deltaRecord -> "INSERT".equals(deltaRecord.getOperation()));
        List<String> viewColumns = viewTable.getColumns();
        Map<String, Integer> indexByKey = insertsOnly ? Map.of() : keyIndex(viewTable, viewColumns);
        Set<String> deleteKeys = new HashSet<>();
        for (Map<String, Object> row : removed) {
            deleteKeys.add(key(row, viewColumns));
        }
        Map<String, Map<String, Object>> upserts = new LinkedHashMap<>();
        for (Map<String, Object> row : added) {
            String key = key(row, viewColumns);
            deleteKeys.remove(key);
            upserts.put(key, row);
        }

        applyDelta(viewTable, viewColumns, indexByKey, deleteKeys, upserts);
        long cursor = journal.latestSeq(definition.getSourceTables());
        manager.setLastRefreshCsn(definition.getViewName(), cursor);
        database.updateMaterializedViewCursor(definition.getViewName(), cursor);
        database.invalidateCaches();
        return true;
    }

    private record PendingRows(Map<String, List<Map<String, Object>>> after,
                               Map<String, List<Map<String, Object>>> before) {}

    private PendingRows splitPendingRows(List<MaterializedViewDeltaJournal.Record> pending) {
        Map<String, List<Map<String, Object>>> afterRows = new HashMap<>();
        Map<String, List<Map<String, Object>>> beforeRows = new HashMap<>();
        for (MaterializedViewDeltaJournal.Record deltaRecord : pending) {
            if (deltaRecord.getAfter() != null) {
                afterRows.computeIfAbsent(deltaRecord.getTable(), k -> new ArrayList<>()).add(deltaRecord.getAfter());
            }
            if (deltaRecord.getBefore() != null) {
                beforeRows.computeIfAbsent(deltaRecord.getTable(), k -> new ArrayList<>()).add(deltaRecord.getBefore());
            }
        }
        return new PendingRows(afterRows, beforeRows);
    }

    private Map<String, Integer> keyIndex(Table viewTable, List<String> viewColumns) {
        List<Map<String, Object>> currentRows = viewTable.rowMirror();
        Map<String, Integer> indexByKey = new HashMap<>();
        for (int i = 0; i < currentRows.size(); i++) {
            Map<String, Object> row = currentRows.get(i);
            if (row != null) {
                indexByKey.putIfAbsent(key(row, viewColumns), i);
            }
        }
        return indexByKey;
    }

    private void applyDelta(Table viewTable, List<String> viewColumns, Map<String, Integer> indexByKey,
                            Set<String> deleteKeys, Map<String, Map<String, Object>> upserts) {
        List<Integer> deleteIndexes = new ArrayList<>();
        for (String key : deleteKeys) {
            Integer index = indexByKey.get(key);
            if (index != null) {
                deleteIndexes.add(index);
            }
        }
        Map<Integer, Map<String, Object>> updates = new HashMap<>();
        List<Map<String, Object>> inserts = new ArrayList<>();
        for (Map.Entry<String, Map<String, Object>> entry : upserts.entrySet()) {
            Integer index = indexByKey.get(entry.getKey());
            if (index != null) {
                updates.put(index, entry.getValue());
            } else {
                inserts.add(entry.getValue());
            }
        }
        viewTable.applyMvDelta(deleteIndexes, updates, inserts);
    }

    /** Rejects definitions whose result cannot be derived row-locally. */
    private SelectQuery parseSupportedSelect(String sql) {
        if (GLOBAL_SQL.matcher(sql).find()) {
            return null;
        }
        try {
            Query<?> parsed = new QueryParser().parse(sql, database);
            if (!(parsed instanceof SelectQuery select)
                    || select.getDerivedMainTable() != null
                    || !select.getAggregates().isEmpty()
                    || !select.getGroupBy().isEmpty()
                    || !select.getHavingConditions().isEmpty()
                    || select.getLimit() != null
                    || select.getOffset() != null) {
                return null;
            }
            return select;
        } catch (RuntimeException e) {
            return null;
        }
    }

    private List<Map<String, Object>> evaluate(SelectQuery select, Table source,
                                               Map<String, List<Map<String, Object>>> rowsByTable,
                                               Table viewTable) {
        List<Map<String, Object>> result = new ArrayList<>();
        for (Map.Entry<String, List<Map<String, Object>>> entry : rowsByTable.entrySet()) {
            if (entry.getValue().isEmpty()) {
                continue;
            }
            Table shadow = source.createMvShadow(
                    MaterializedViewRefresher.mapToTableColumns(entry.getValue(), source));
            result.addAll(evaluateOnShadow(select, shadow, viewTable));
        }
        return result;
    }

    private List<Map<String, Object>> evaluateOnShadow(SelectQuery select, Table shadow, Table viewTable) {
        Object rows = select.execute(shadow);
        return rows instanceof List<?> list
                ? collectShadowRows(list, viewTable)
                : new ArrayList<>();
    }

    private static List<Map<String, Object>> collectShadowRows(List<?> rows, Table viewTable) {
        List<Map<String, Object>> result = new ArrayList<>();
        for (Object item : rows) {
            if (item instanceof Map<?, ?> map) {
                result.addAll(mapShadowRow(map, viewTable));
            }
        }
        return result;
    }

    private static List<Map<String, Object>> mapShadowRow(Map<?, ?> map, Table viewTable) {
        return MaterializedViewRefresher.mapToTableColumns(List.of(stringKeyedCopy(map)), viewTable);
    }

    private static Map<String, Object> stringKeyedCopy(Map<?, ?> map) {
        Map<String, Object> row = new LinkedHashMap<>();
        for (Map.Entry<?, ?> cell : map.entrySet()) {
            row.put(String.valueOf(cell.getKey()), cell.getValue());
        }
        return row;
    }

    private static String key(Map<String, Object> row, List<String> columns) {
        StringBuilder builder = new StringBuilder();
        for (String column : columns) {
            Object value = row.get(column);
            if (value == null) {
                builder.append("NULL\u0001");
            } else {
                builder.append(value.getClass().getSimpleName()).append(':').append(value).append('\u0001');
            }
        }
        return builder.toString();
    }
}
