package diesel.function;

import diesel.Database;
import diesel.Query;
import diesel.Table;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiFunction;

public final class RuntimeFunctionSelectQuery implements Query<List<Map<String, Object>>> {

    private static final Map<String, Object> STABLE_RESULTS = new ConcurrentHashMap<>();

    private final String columnName;
    private final SqlFunction function;
    private final List<Object> arguments;
    private final BiFunction<String, Class<?>, Object> literalParser;

    public RuntimeFunctionSelectQuery(String columnName, SqlFunction function, List<Object> arguments,
                                      BiFunction<String, Class<?>, Object> literalParser) {
        this.columnName = columnName;
        this.function = function;
        this.arguments = List.copyOf(arguments);
        this.literalParser = literalParser;
    }

    @Override
    public List<Map<String, Object>> execute(Table table) {
        throw new UnsupportedOperationException("RuntimeFunctionSelectQuery is executed without a table");
    }

    @Override
    public List<Map<String, Object>> execute(Database database, long txid) {
        Object value;
        if (function.getVolatility() == FunctionVolatility.STABLE && txid >= 0) {
            String key = function.key() + '\u0000' + arguments + '\u0000' + txid;
            value = STABLE_RESULTS.computeIfAbsent(key, ignored -> evaluate());
            if (STABLE_RESULTS.size() > 1024) {
                STABLE_RESULTS.clear();
            }
        } else {
            value = evaluate();
        }
        Map<String, Object> row = new LinkedHashMap<>();
        row.put(columnName, value);
        return List.of(row);
    }

    public String describePlan() {
        return "Execution Plan\n"
                + "  Operation: SELECT\n"
                + "  Function call: " + function.getName() + " ("
                + function.getVolatility().name() + ", not inlined)\n";
    }

    public Object getValue() {
        return evaluate();
    }

    public static void invalidateStableResults() {
        STABLE_RESULTS.clear();
    }

    private Object evaluate() {
        return FunctionBodyEvaluator.evaluate(function, bindings(), literalParser);
    }

    public String getColumnName() {
        return columnName;
    }

    private Map<String, Object> bindings() {
        Map<String, Object> bindings = new LinkedHashMap<>();
        List<String> names = new ArrayList<>(function.getParameters().keySet());
        for (int i = 0; i < names.size(); i++) {
            bindings.put(names.get(i), arguments.get(i));
        }
        return bindings;
    }
}
