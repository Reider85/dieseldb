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
        if (enabled) {
            CANONICAL_REWRITE.set(Boolean.TRUE);
        } else {
            CANONICAL_REWRITE.remove();
        }
    }

    public static boolean isCanonicalRewriteEnabled() {
        return Boolean.TRUE.equals(CANONICAL_REWRITE.get());
    }

    /** Best-effort recursive removal of a temporary benchmark directory. */
    public static void cleanup(java.nio.file.Path directory) {
        try (java.util.stream.Stream<java.nio.file.Path> paths = java.nio.file.Files.walk(directory)) {
            paths.sorted(java.util.Comparator.reverseOrder()).forEach(path -> {
                try {
                    java.nio.file.Files.deleteIfExists(path);
                } catch (java.io.IOException ignored) {
                    // best-effort cleanup of the temporary benchmark directory
                }
            });
        } catch (java.io.IOException ignored) {
            // best-effort cleanup of the temporary benchmark directory
        }
    }
}
