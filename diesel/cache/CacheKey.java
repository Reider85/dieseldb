package diesel.cache;

import java.util.List;
import java.util.Objects;

/**
 * Immutable key of a cached SELECT result (prompt4 #154): the normalized,
 * literal-free SQL structure plus the ordered list of the literal values that
 * produced the result. Two statements with the same key are guaranteed to have
 * been parsed from equivalent SQL and to carry identical literal values.
 */
public final class CacheKey {

    private final String sqlKey;
    private final List<String> literals;

    public CacheKey(String sqlKey, List<String> literals) {
        this.sqlKey = Objects.requireNonNull(sqlKey, "sqlKey");
        this.literals = List.copyOf(Objects.requireNonNull(literals, "literals"));
    }

    public String getSqlKey() {
        return sqlKey;
    }

    public List<String> getLiterals() {
        return literals;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof CacheKey that)) {
            return false;
        }
        return sqlKey.equals(that.sqlKey) && literals.equals(that.literals);
    }

    @Override
    public int hashCode() {
        return Objects.hash(sqlKey, literals);
    }

    @Override
    public String toString() {
        return sqlKey + " " + literals;
    }
}
