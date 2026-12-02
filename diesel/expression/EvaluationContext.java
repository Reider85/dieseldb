package diesel.expression;

import java.time.LocalDateTime;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Runtime values available to functions in a DEFAULT expression.
 *
 * @param currentUser    the acting user name
 * @param now            supplier for current timestamp functions
 * @param sequenceLookup resolver for NEXTVAL(name)
 */
public record EvaluationContext(String currentUser, Supplier<Object> now,
                                Function<String, Object> sequenceLookup) {
    public static final EvaluationContext EMPTY = new EvaluationContext(
            "embedded", LocalDateTime::now,
            name -> {
                throw new IllegalArgumentException("Unknown sequence: " + name);
            });
}
