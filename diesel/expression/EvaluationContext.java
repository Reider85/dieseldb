package diesel.expression;

import java.time.LocalDateTime;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Runtime values available to functions in a DEFAULT expression.
 *
 * @param currentUser    the acting user name
 * @param currentTenant  session tenant id for CURRENT_TENANT()
 * @param now            supplier for current timestamp functions
 * @param sequenceLookup resolver for NEXTVAL(name)
 */
public record EvaluationContext(String currentUser, String currentTenant, Supplier<Object> now,
                                Function<String, Object> sequenceLookup) {
    public EvaluationContext(String currentUser, Supplier<Object> now,
                             Function<String, Object> sequenceLookup) {
        this(currentUser, null, now, sequenceLookup);
    }

    public static final EvaluationContext EMPTY = new EvaluationContext(
            "embedded", null, LocalDateTime::now,
            name -> {
                throw new IllegalArgumentException("Unknown sequence: " + name);
            });
}
