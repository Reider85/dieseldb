package diesel.optimizer;

import diesel.ConfigLoader;
import diesel.Table;

/**
 * Prompt4 #137 (R3-041, step 3): cost model for bitmap scan access paths.
 *
 * <p>The bitmap cost is {@code bitmaps_read * decode_cost + matching_rows *
 * cpu_tuple_cost}: decoding a compressed WAH bitmap is charged per word read,
 * and each row produced by the scan still costs the usual per-tuple CPU price.
 * Bitmap paths are only admitted for low-cardinality columns; that eligibility
 * decision lives in {@code QueryOptimizer.bitmapPathAllowed(int)}.
 */
public final class BitmapScanCostModel {

    public static final String BITMAP_DECODE_COST = ConfigLoader.BITMAP_DECODE_COST;
    public static final double DEFAULT_BITMAP_DECODE_COST = ConfigLoader.DEFAULT_BITMAP_DECODE_COST;

    private final double decodeCost;
    private final double cpuTupleCost;

    public BitmapScanCostModel(double decodeCost, double cpuTupleCost) {
        this.decodeCost = decodeCost;
        this.cpuTupleCost = cpuTupleCost;
    }

    public static BitmapScanCostModel fromConfig() {
        return new BitmapScanCostModel(ConfigLoader.getBitmapDecodeCost(),
                ConfigLoader.getDouble(CostEstimator.CPU_TUPLE_COST, 0.01));
    }

    public double getDecodeCost() {
        return decodeCost;
    }

    public int getCardinalityThreshold() {
        return ConfigLoader.getBitmapCardinalityThreshold();
    }

    /**
     * Total cost of decoding {@code bitmapsRead} compressed words and
     * processing {@code matchingRows} result rows.
     */
    public double cost(long bitmapsRead, long matchingRows) {
        return bitmapsRead * decodeCost + matchingRows * cpuTupleCost;
    }

    /**
     * Number of compressed WAH words that must be decoded for a predicate.
     * Returns -1 when the column has no bitmap index. IN predicates sum the
     * words of every listed value; NULL predicates use the dedicated bitmap.
     */
    public long bitmapsRead(Table table, String column, ColumnFilter filter) {
        if (table == null || column == null || filter == null) {
            return -1;
        }
        long words = 0;
        if (filter.getOperator() == FilterOperator.IN) {
            for (Object value : filter.getInValues()) {
                int count = table.bitmapWordCount(column, value);
                if (count < 0) {
                    return -1;
                }
                words += count;
            }
        } else if (filter.getOperator() == FilterOperator.IS_NULL
                || filter.getOperator() == FilterOperator.IS_NOT_NULL) {
            int count = table.bitmapWordCount(column, null);
            if (count < 0) {
                return -1;
            }
            words += count;
        } else {
            int count = table.bitmapWordCount(column, filter.getValue());
            if (count < 0) {
                return -1;
            }
            words += count;
        }
        return words;
    }
}
