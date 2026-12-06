package diesel.function;

import diesel.expression.EvaluationContext;
import diesel.expression.Expression;
import diesel.expression.ExpressionParser;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiFunction;

public final class FunctionBodyEvaluator {
    private static final ConcurrentHashMap<String, Expression> COMPILED = new ConcurrentHashMap<>();

    private FunctionBodyEvaluator() {
    }

    public static Object evaluate(SqlFunction function, Map<String, Object> arguments,
                                  BiFunction<String, Class<?>, Object> literalParser) {
        Expression expression = COMPILED.computeIfAbsent(function.key() + '\u0000' + function.getBodySql(),
                ignored -> new ExpressionParser(function.getParameters(), literalParser, true)
                        .parse(function.getBodyExpression(), function.getReturnType()));
        Map<String, Object> bindings = new LinkedHashMap<>();
        function.getParameters().forEach((name, type) ->
                bindings.put(name, FunctionTypes.coerce(arguments.get(name), type)));
        Object result = expression.evaluate(bindings, null, EvaluationContext.EMPTY);
        return FunctionTypes.coerce(result, function.getReturnType());
    }

    public static void invalidate() {
        COMPILED.clear();
    }
}
