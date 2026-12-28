package diesel.cte;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import diesel.Database;
import diesel.Table;
import diesel.optimizer.CteMaterializationPlanner;

public final class CommonTableExpression {
    private static final Logger LOGGER = LoggerFactory.getLogger(CommonTableExpression.class);

    private final String name;
    private final String sql;
    private final Database database;
    private final boolean recursive;
    private final Function<String, List<Map<String, Object>>> executor;
    private final MaterializationHint hint;
    private Table table;
    private Table workingTable;
    private RecursiveCteTerminator terminator;
    private boolean materializing;
    private boolean used;
    private CteMaterializationPlanner.Decision decision;

    public CommonTableExpression(String name, String sql, Database database) {
        this(name, sql, database, false, null);
    }

    public CommonTableExpression(String name, String sql, Database database, boolean recursive,
                                 Function<String, List<Map<String, Object>>> executor) {
        this(name, sql, database, recursive, executor, MaterializationHint.AUTO);
    }

    public CommonTableExpression(String name, String sql, Database database, boolean recursive,
                                 Function<String, List<Map<String, Object>>> executor, MaterializationHint hint) {
        this.name = name;
        this.sql = sql;
        this.database = database;
        this.recursive = recursive;
        this.executor = executor;
        this.hint = hint;
        this.decision = null;
    }

    public String getName() {
        return name;
    }

    public String getSql() {
        return sql;
    }

    public boolean isRecursive() {
        return recursive;
    }

    public RecursiveCteTerminator getTerminator() {
        return terminator;
    }

    public MaterializationHint getHint() {
        return hint;
    }

    public boolean isUsed() {
        return used;
    }

    public void markUsed() {
        this.used = true;
    }

    public CteMaterializationPlanner.Decision getDecision() {
        return decision;
    }

    public void setDecision(CteMaterializationPlanner.Decision decision) {
        this.decision = decision;
    }

    public void bindWorkingRows(List<Map<String, Object>> rows) {
        if (rows == null) {
            workingTable = null;
            return;
        }
        Table createdTable = createTable(rows);
        appendRows(createdTable, rows);
        workingTable = createdTable;
    }

    public RecursiveCteIterator iterator() {
        return new RecursiveCteIterator(name, RecursiveCteIterator.splitTerms(sql), executor,
                this::bindWorkingRows, new RecursiveCteTerminator());
    }

    public Table getTable() {
        markUsed();
        
        // For NOT_MATERIALIZED (inline), always create a fresh table
        if (hint == MaterializationHint.NOT_MATERIALIZED) {
            return materialize();
        }
        
        // For MATERIALIZED or AUTO with decision, use cached table
        if (table != null) {
            return table;
        }
        if (workingTable != null) {
            return workingTable;
        }
        if (materializing) {
            throw new IllegalArgumentException("Recursive CTE reference is not supported: " + name);
        }
        materializing = true;
        try {
            if (recursive) {
                List<RecursiveCteIterator.Term> terms = RecursiveCteIterator.splitTerms(sql);
                table = terms.size() > 1 ? materializeRecursive(terms) : materialize();
            } else {
                table = materialize();
            }
        } finally {
            materializing = false;
            workingTable = null;
        }
        return table;
    }

    private Table materializeRecursive(List<RecursiveCteIterator.Term> terms) {
        if (executor == null) {
            throw new IllegalArgumentException("Recursive CTE has no term executor: " + name);
        }
        terminator = new RecursiveCteTerminator();
        RecursiveCteIterator iterator =
                new RecursiveCteIterator(name, terms, executor, this::bindWorkingRows, terminator);
        Table result = null;
        while (iterator.hasNext()) {
            List<Map<String, Object>> batch = iterator.next();
            if (result == null) {
                result = createTable(batch);
            }
            appendRows(result, batch);
        }
        if (result == null) {
            result = createTable(List.of());
        }
        if (terminator.hitLimit()) {
            LOGGER.warn("Recursive CTE {} stopped at {} iterations (limit {})",
                    name, terminator.getIterations(), terminator.getMaxIterations());
        }
        return result;
    }

    private Table materialize() {
        Object result = database.executeQuery(sql, null);
        if (!(result instanceof List<?> rawRows)) {
            throw new IllegalArgumentException("CTE must return a row set: " + sql);
        }
        List<Map<String, Object>> rows = new ArrayList<>();
        for (Object raw : rawRows) {
            if (!(raw instanceof Map<?, ?> map)) {
                throw new IllegalArgumentException("CTE returned a non-row result: " + sql);
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> row = (Map<String, Object>) map;
            rows.add(row);
        }
        Table virtualTable = createTable(rows);
        appendRows(virtualTable, rows);
        return virtualTable;
    }

    private Table createTable(List<Map<String, Object>> rows) {
        Map<String, Class<?>> columnTypes = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (Map<String, Object> row : rows) {
            for (Map.Entry<String, Object> entry : row.entrySet()) {
                if (!columnTypes.containsKey(entry.getKey()) && entry.getValue() != null) {
                    columnTypes.put(entry.getKey(), entry.getValue().getClass());
                }
            }
        }

        List<String> columns = new ArrayList<>();
        if (!rows.isEmpty()) {
            columns.addAll(rows.get(0).keySet());
        }
        for (String column : new ArrayList<>(columnTypes.keySet())) {
            if (!columns.contains(column)) {
                columns.add(column);
            }
        }
        for (String column : new ArrayList<>(columns)) {
            columnTypes.putIfAbsent(column, String.class);
        }
        return new Table(database, name, columns, columnTypes, null, null);
    }

    private static void appendRows(Table table, List<Map<String, Object>> rows) {
        for (Map<String, Object> row : rows) {
            table.addRow(row);
        }
    }
}
