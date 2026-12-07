package diesel.function;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class FunctionInliningRewriter {

    private FunctionInliningRewriter() {
    }

    public static boolean isInlinable(SqlFunction function) {
        return function != null && function.getVolatility().isInlinable();
    }

    public static Optional<Object> constantValue(SqlFunction function, List<Object> arguments,
                                                   BiFunction<String, Class<?>, Object> literalParser) {
        if (!isInlinable(function) || arguments.size() != function.getParameters().size()) {
            return Optional.empty();
        }
        Map<String, Object> bindings = new LinkedHashMap<>();
        List<String> names = new ArrayList<>(function.getParameters().keySet());
        for (int i = 0; i < names.size(); i++) {
            bindings.put(names.get(i), arguments.get(i));
        }
        return Optional.ofNullable(FunctionBodyEvaluator.evaluate(function, bindings, literalParser));
    }

    public static String renderExpression(SqlFunction function, List<FunctionCall.Argument> arguments) {
        String expression = function.getBodyExpression();
        List<String> names = new ArrayList<>(function.getParameters().keySet());
        for (int i = 0; i < names.size() && i < arguments.size(); i++) {
            FunctionCall.Argument argument = arguments.get(i);
            String replacement = argument.isColumn()
                    ? argument.column() : renderLiteral(argument.literal());
            Matcher identifier = Pattern.compile("\\b" + Pattern.quote(names.get(i)) + "\\b",
                    Pattern.CASE_INSENSITIVE).matcher(expression);
            expression = identifier.replaceAll(Matcher.quoteReplacement(replacement));
        }
        return expression;
    }

    public static String expressionKey(String functionName, String columnArgument) {
        return functionName.toUpperCase(Locale.ROOT) + "(" + columnArgument.toUpperCase(Locale.ROOT) + ")";
    }

    private static String renderLiteral(Object value) {
        if (value == null) {
            return "NULL";
        }
        if (value instanceof CharSequence || value instanceof Character) {
            return "'" + value.toString().replace("'", "''") + "'";
        }
        return value.toString();
    }
}
