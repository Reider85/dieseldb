package diesel.benchmarks.tpcc;

/**
 * The five transaction types defined by the TPC-C benchmark, with the
 * standard workload mix percentages.
 */
public enum TpcCTransaction {
    NEW_ORDER(45),
    PAYMENT(43),
    ORDER_STATUS(4),
    DELIVERY(4),
    STOCK_LEVEL(4);

    private final int weight;

    TpcCTransaction(int weight) {
        this.weight = weight;
    }

    /** Returns the percentage of the workload mix occupied by this type. */
    public int weight() {
        return weight;
    }

    /** Picks a transaction type from the standard TPC-C mix using {@code roll} in [0, 100). */
    public static TpcCTransaction fromRoll(int roll) {
        int remaining = roll % 100;
        for (TpcCTransaction type : values()) {
            if (remaining < type.weight) {
                return type;
            }
            remaining -= type.weight;
        }
        return PAYMENT;
    }
}
