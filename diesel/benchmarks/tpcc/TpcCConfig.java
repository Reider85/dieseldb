package diesel.benchmarks.tpcc;

/**
 * Scale configuration for the TPC-C workload. The CI profile uses the small
 * scale defined by {@link #ci()} so the whole benchmark fits in a normal gate.
 */
public record TpcCConfig(int warehouses, int districtsPerWarehouse, int customersPerDistrict,
                         int items, long seed) {

    /** Small, deterministic scale suitable for CI: 10 warehouses. */
    public static TpcCConfig ci() {
        return new TpcCConfig(10, 10, 5, 20, 42L);
    }

    public TpcCConfig {
        if (warehouses < 1 || districtsPerWarehouse < 1 || customersPerDistrict < 1 || items < 1) {
            throw new IllegalArgumentException("TPC-C scale factors must be positive");
        }
    }

    /** Total number of customers across all warehouses. */
    public int totalCustomers() {
        return warehouses * districtsPerWarehouse * customersPerDistrict;
    }
}
