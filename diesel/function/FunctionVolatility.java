package diesel.function;

import java.util.Locale;

public enum FunctionVolatility {
    IMMUTABLE,
    STABLE,
    VOLATILE;

    public static FunctionVolatility parse(String value) {
        if (value == null || value.isBlank()) {
            return VOLATILE;
        }
        try {
            return valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            return VOLATILE;
        }
    }

    public boolean isInlinable() {
        return this == IMMUTABLE;
    }
}
