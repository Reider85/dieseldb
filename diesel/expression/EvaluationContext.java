package diesel.expression;

import java.time.LocalDateTime;
import java.util.function.Function;
import java.util.function.Supplier;

public record EvaluationContext(String currentUser, String currentTenant, Supplier<Object> now,
                                Function<String, Object> sequenceLookup,
                                Function<String, Object> currvalLookup) {
    public EvaluationContext(String currentUser, String currentTenant, Supplier<Object> now,
                             Function<String, Object> sequenceLookup) {
        this(currentUser, currentTenant, now, sequenceLookup, name -> null);
    }

    public EvaluationContext(String currentUser, Supplier<Object> now,
                             Function<String, Object> sequenceLookup) {
        this(currentUser, null, now, sequenceLookup, name -> null);
    }

    public static final EvaluationContext EMPTY = new EvaluationContext(
            "embedded", null, LocalDateTime::now,
            name -> {
                throw new IllegalArgumentException("Unknown sequence: " + name);
            },
            name -> {
                throw new IllegalArgumentException("Unknown sequence: " + name);
            });
}
