package diesel.cte;

/**
 * Materialization hint for CTEs (Common Table Expressions).
 * Controls whether a CTE is materialized (computed once and cached),
 * inlined (computed independently per reference), or decided by CBO.
 */
public enum MaterializationHint {
    /** CBO decides materialization strategy based on cost and reference count. */
    AUTO,
    /** Force materialization: CTE is computed once and cached. */
    MATERIALIZED,
    /** Force inline: CTE is computed independently per reference. */
    NOT_MATERIALIZED;

    /**
     * Parses a hint token from SQL (case-insensitive).
     * @param token the token from AS [NOT] MATERIALIZED (
     * @return the parsed hint, or AUTO if not recognized
     */
    public static MaterializationHint parse(String token) {
        if (token == null) {
            return AUTO;
        }
        String upper = token.trim().toUpperCase();
        if ("MATERIALIZED".equals(upper)) {
            return MATERIALIZED;
        }
        if ("NOT_MATERIALIZED".equals(upper) || "NOT MATERIALIZED".equals(upper)) {
            return NOT_MATERIALIZED;
        }
        return AUTO;
    }

    /**
     * Returns whether this hint forces materialization.
     */
    public boolean forcesMaterialization() {
        return this == MATERIALIZED;
    }

    /**
     * Returns whether this hint forces inline evaluation.
     */
    public boolean forcesInline() {
        return this == NOT_MATERIALIZED;
    }

    /**
     * Returns whether this hint allows CBO decision.
     */
    public boolean isAuto() {
        return this == AUTO;
    }
}