package diesel;

/** Opt-in switches used by the certification benchmark harness. */
public final class BenchmarkSupport {

    private static final ThreadLocal<Boolean> CANONICAL_REWRITE = ThreadLocal.withInitial(() -> false);

    private BenchmarkSupport() {
    }

    public static void setMaxResultRows(long rows) {
        SelectQuery.setMaxResultRowsForTest(rows);
    }

    /** Enables canonical TPC-H SQL rewriting for the current thread only. */
    public static void setCanonicalRewrite(boolean enabled) {
        CANONICAL_REWRITE.set(enabled);
    }

    public static boolean isCanonicalRewriteEnabled() {
        return Boolean.TRUE.equals(CANONICAL_REWRITE.get());
    }
}
