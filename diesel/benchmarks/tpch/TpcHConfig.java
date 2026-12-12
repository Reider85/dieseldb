package diesel.benchmarks.tpch;

import java.util.Locale;

/**
 * Scale configuration for the TPC-H decision-support workload. The CI profile
 * uses {@link #ci()} so the complete 22-query suite fits an ordinary gate.
 */
public record TpcHConfig(double scaleFactor, long seed) {

    /**
     * Small, deterministic scale for the 22-query CI correctness gate. The
     * canonical queries build large cross products before filtering, so the
     * correctness dataset stays at a few dozen lineitem rows.
     */
    public static TpcHConfig ci() {
        return new TpcHConfig(0.000001, 42L);
    }

    /** Full TPC-H scale: SF 1. */
    public static TpcHConfig full() {
        return new TpcHConfig(1.0, 42L);
    }

    public TpcHConfig {
        if (scaleFactor <= 0) {
            throw new IllegalArgumentException("TPC-H scale factor must be positive");
        }
    }

    /** Standard TPC-H cardinalities; the fixed tables are never scaled. */
    public long expectedRows(String tableName) {
        String name = tableName.toUpperCase(Locale.ROOT);
        if ("NATION".equals(name)) {
            return 25;
        }
        if ("REGION".equals(name)) {
            return 5;
        }
        long base = switch (name) {
            case "PART" -> 200_000L;
            case "SUPPLIER" -> 10_000L;
            case "PARTSUPP" -> 800_000L;
            case "CUSTOMER" -> 150_000L;
            case "ORDERS" -> 1_500_000L;
            case "LINEITEM" -> 6_000_000L;
            default -> throw new IllegalArgumentException("Unknown TPC-H table: " + tableName);
        };
        return Math.max(1, Math.round(base * scaleFactor));
    }
}
