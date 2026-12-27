package diesel;

public class QuerySyntaxException extends DieselException {
    // Public exception API: `sql` preserves the offending statement for callers/diagnostics
    // even though the message only carries `reason`.
    @SuppressWarnings("java:S1172")
    public QuerySyntaxException(String sql, String reason) {
        super(reason);
    }

    @SuppressWarnings("java:S1172")
    public QuerySyntaxException(String sql, String reason, Throwable cause) {
        super(reason, cause);
    }
}