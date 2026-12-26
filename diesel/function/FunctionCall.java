package diesel.function;

import java.util.List;

public record FunctionCall(String resultKey, String alias, SqlFunction function, List<Argument> arguments) {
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
    }public FunctionCall {
        arguments = List.copyOf(arguments);
    }

}
