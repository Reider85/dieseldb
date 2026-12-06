package diesel.function;

import java.util.List;

public final class FunctionCall {
    public record Argument(String column, Object literal) {
        public static Argument column(String column) {
            return new Argument(column, null);
        }

        public static Argument literal(Object value) {
            return new Argument(null, value);
        }

        public boolean isColumn() {
            return column != null;
        }
    }

    private final String resultKey;
    private final String alias;
    private final SqlFunction function;
    private final List<Argument> arguments;

    public FunctionCall(String resultKey, String alias, SqlFunction function, List<Argument> arguments) {
        this.resultKey = resultKey;
        this.alias = alias;
        this.function = function;
        this.arguments = List.copyOf(arguments);
    }

    public String resultKey() {
        return resultKey;
    }

    public String alias() {
        return alias;
    }

    public SqlFunction function() {
        return function;
    }

    public List<Argument> arguments() {
        return arguments;
    }
}
