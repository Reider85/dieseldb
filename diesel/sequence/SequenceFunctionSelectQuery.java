package diesel.sequence;

import diesel.Database;
import diesel.Query;
import diesel.SequenceManager;
import diesel.Table;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public record SequenceFunctionSelectQuery(String columnName, String functionName, String sequenceName) implements Query<List<Map<String, Object>>> {
    public SequenceFunctionSelectQuery {
        functionName = functionName.toUpperCase(java.util.Locale.ROOT);
    }

    @Override
    public List<Map<String, Object>> execute(Table table) {
        throw new UnsupportedOperationException("Sequence function SELECT requires a Database context");
    }

    @Override
    public List<Map<String, Object>> execute(Database database, long txid) {
        SequenceManager manager = database.getSequenceManager();
        Object value = "CURRVAL".equals(functionName)
                ? manager.currVal(sequenceName) : manager.nextVal(sequenceName);
        Map<String, Object> row = new LinkedHashMap<>();
        row.put(columnName, value);
        return List.of(row);
    }

    public String getColumnName() {
        return columnName;
    }

    public String getFunctionName() {
        return functionName;
    }

    public String getSequenceName() {
        return sequenceName;
    }

    public String describePlan() {
        return "Execution Plan\n"
                + "  Operation: SELECT\n"
                + "  Function call: " + functionName + "('" + sequenceName + "')";
    }
}
