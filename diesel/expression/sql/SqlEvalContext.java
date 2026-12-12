package diesel.expression.sql;

import diesel.Database;

import java.util.Map;
import java.util.UUID;

public record SqlEvalContext(Database database, UUID transactionId, Map<String, String> tableAliases) {

    public static SqlEvalContext none() {
        return new SqlEvalContext(null, null, Map.of());
    }
}
