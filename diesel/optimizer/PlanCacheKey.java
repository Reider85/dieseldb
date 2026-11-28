package diesel.optimizer;

import java.util.List;
import java.util.Objects;

public final class PlanCacheKey {
    private final String normalizedSql;
    private final List<String> literals;
    private final long statsVersion;

    public PlanCacheKey(String normalizedSql, List<String> literals, long statsVersion) {
        this.normalizedSql = Objects.requireNonNull(normalizedSql, "normalizedSql must not be null");
        this.literals = literals == null ? List.of() : List.copyOf(literals);
        this.statsVersion = statsVersion;
    }

    public static PlanCacheKey of(String normalizedSql, List<String> literals, long statsVersion) {
        return new PlanCacheKey(normalizedSql, literals, statsVersion);
    }

    public String getNormalizedSql() {
        return normalizedSql;
    }

    public List<String> getLiterals() {
        return literals;
    }

    public long getStatsVersion() {
        return statsVersion;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof PlanCacheKey key)) {
            return false;
        }
        return statsVersion == key.statsVersion
                && normalizedSql.equals(key.normalizedSql)
                && literals.equals(key.literals);
    }

    @Override
    public int hashCode() {
        return Objects.hash(normalizedSql, literals, statsVersion);
    }

    @Override
    public String toString() {
        return "PlanCacheKey{sql=" + normalizedSql + ", literals=" + literals
                + ", statsVersion=" + statsVersion + "}";
    }
}
