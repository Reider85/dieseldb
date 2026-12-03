package diesel.materializedview;

/** Refresh strategy declared on a materialized view (prompt4 #95). */
public enum RefreshPolicy {
    /** Refreshed only by an explicit {@code REFRESH MATERIALIZED VIEW}. */
    MANUAL,
    /** Refreshed automatically when a transaction modifying a source table commits. */
    ON_COMMIT,
    /** Refreshed periodically by the background scheduler. */
    EVERY;

    /** Parses a catalog policy name, treating unknown/legacy values as MANUAL. */
    public static RefreshPolicy fromCatalog(String name) {
        if (name == null) {
            return MANUAL;
        }
        for (RefreshPolicy policy : values()) {
            if (policy.name().equalsIgnoreCase(name.trim())) {
                return policy;
            }
        }
        return MANUAL;
    }
}
