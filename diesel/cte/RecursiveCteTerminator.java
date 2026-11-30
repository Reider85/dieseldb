package diesel.cte;

import java.util.List;
import java.util.Map;

import diesel.ConfigLoader;

public final class RecursiveCteTerminator {
    public static final String MAX_ITERATIONS_PROPERTY = "cte.recursive.max.iterations";
    public static final int DEFAULT_MAX_ITERATIONS = 1000;

    private final int maxIterations;
    private int iterations;
    private boolean limitReached;

    public RecursiveCteTerminator() {
        this(resolveMaxIterations());
    }

    public RecursiveCteTerminator(int maxIterations) {
        this.maxIterations = maxIterations > 0 ? maxIterations : DEFAULT_MAX_ITERATIONS;
    }

    public static int resolveMaxIterations() {
        Integer override = Integer.getInteger(MAX_ITERATIONS_PROPERTY);
        if (override != null && override > 0) {
            return override;
        }
        int configured = ConfigLoader.getInt(MAX_ITERATIONS_PROPERTY, DEFAULT_MAX_ITERATIONS);
        return configured > 0 ? configured : DEFAULT_MAX_ITERATIONS;
    }

    public int getMaxIterations() {
        return maxIterations;
    }

    public int getIterations() {
        return iterations;
    }

    public boolean hitLimit() {
        return limitReached;
    }

    public boolean shouldStop(List<Map<String, Object>> newRows) {
        iterations++;
        if (newRows.isEmpty()) {
            return true;
        }
        if (iterations >= maxIterations) {
            limitReached = true;
            return true;
        }
        return false;
    }
}
