package diesel.expression.sql;

import java.util.Map;
import java.util.UUID;

public interface SqlExpression {

    Object evaluate(Map<String, Object> row, SqlEvalContext ctx);

    static SqlExpression parse(String text) {
        return SqlExpressionParser.parse(text);
    }

    static Object value(Object v) {
        return v;
    }
}
