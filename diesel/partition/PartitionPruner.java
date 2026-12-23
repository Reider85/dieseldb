package diesel.partition;

import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Implements partition pruning logic to determine which partitions can be skipped
 * based on WHERE clause conditions. Supports RANGE, LIST, and HASH partitioning
 * strategies with various predicate types.
 */
public class PartitionPruner {

    private static final String COMPARE_RANGE_BOUNDS_ERROR = "Cannot compare {} with range bounds";

    private static final Logger LOGGER = LoggerFactory.getLogger(PartitionPruner.class);
    
    /**
     * Analyzes filter conditions and returns partitions that should be scanned.
     * 
     * @param partitionManager the partition manager for the table
     * @param filterValues the filter values from WHERE clause
     * @return PruningResult containing partitions to scan and skip counts
     */
public static PruningResult prunePartitions(PartitionManager partitionManager, 
                                               Map<String, Object> filterValues) {
        if (partitionManager == null) {
            throw new IllegalArgumentException("PartitionManager cannot be null");
        }
        
        LOGGER.info("=== PartitionPruner.prunePartitions called for table {} with filters {} ===", 
                partitionManager.getParentTableName(), filterValues);
        
        if (filterValues == null || filterValues.isEmpty()) {
            // No filters - scan all partitions
            List<PartitionManager.Partition> allPartitions = getAllPartitions(partitionManager);
            LOGGER.info("=== No filters - scanning all {} partitions ===", allPartitions.size());
            return new PruningResult(allPartitions, 0, allPartitions.size(), "No filters - scanning all partitions");
        }
        
        String partitionColumn = partitionManager.getPartitionColumn();
        if (!filterValues.containsKey(partitionColumn) && !hasPartitionColumnFilter(filterValues, partitionColumn)) {
            // Partition column not in filter - scan all partitions
            List<PartitionManager.Partition> allPartitions = getAllPartitions(partitionManager);
            LOGGER.info("=== Partition column not in filter - scanning all {} partitions ===", allPartitions.size());
            return new PruningResult(allPartitions, 0, allPartitions.size(), "Partition column not in filter - scanning all partitions");
        }
        
        switch (partitionManager.getPartitionType()) {
            case RANGE:
                LOGGER.info("=== Using RANGE pruning ===");
                return pruneRangePartitions(partitionManager, filterValues);
            case LIST:
                LOGGER.info("=== Using LIST pruning ===");
                return pruneListPartitions(partitionManager, filterValues);
            case HASH:
                LOGGER.info("=== Using HASH pruning ===");
                return pruneHashPartitions(partitionManager, filterValues);
            default:
                throw new IllegalArgumentException("Unsupported partition type: " + partitionManager.getPartitionType());
        }
    }
    
    /**
     * Prunes range partitions based on filter conditions.
     */
    private static PruningResult pruneRangePartitions(PartitionManager partitionManager,
                                                    Map<String, Object> filterValues) {
        String partitionColumn = partitionManager.getPartitionColumn();
        Object filterValue = rangeFilterValue(filterValues, partitionColumn);
        List<PartitionManager.Partition> allPartitions = getAllPartitions(partitionManager);

        LOGGER.info("Pruning range partitions for table {} with filter {} = {}",
                partitionManager.getParentTableName(), partitionColumn, filterValue);

        List<PartitionManager.Partition> matchingPartitions = new ArrayList<>();
        int skippedCount = 0;
        // Check each partition to see if it can be skipped
        for (PartitionManager.Partition partition : allPartitions) {
            if (partition instanceof RangePartition rangePartition
                    && shouldSkipRangePartition(rangePartition, filterValues, partitionColumn, filterValue)) {
                skippedCount++;
                continue;
            }
            if (!(partition instanceof RangePartition)) {
                LOGGER.info("Including non-range partition {}", partition.getName());
            }
            matchingPartitions.add(partition);
        }

        String reason = String.format("Range pruning: %d partitions skipped, %d to scan",
                skippedCount, matchingPartitions.size());
        return new PruningResult(matchingPartitions, skippedCount, allPartitions.size(), reason);
    }

    /** Gets the filter value with the highest-precedence range suffix. */
    private static Object rangeFilterValue(Map<String, Object> filterValues, String partitionColumn) {
        if (filterValues.containsKey(partitionColumn + "_lt")) {
            return filterValues.get(partitionColumn + "_lt");
        } else if (filterValues.containsKey(partitionColumn + "_lte")) {
            return filterValues.get(partitionColumn + "_lte");
        } else if (filterValues.containsKey(partitionColumn + "_gt")) {
            return filterValues.get(partitionColumn + "_gt");
        } else if (filterValues.containsKey(partitionColumn + "_gte")) {
            return filterValues.get(partitionColumn + "_gte");
        } else if (filterValues.containsKey(partitionColumn + "_eq")) {
            return filterValues.get(partitionColumn + "_eq");
        }
        return null;
    }

    private static boolean shouldSkipRangePartition(RangePartition rangePartition,
                                                    Map<String, Object> filterValues,
                                                    String partitionColumn, Object filterValue) {
        LOGGER.info("Checking range partition {} with min={}, max={} for filter {} = {}",
                rangePartition.getName(), rangePartition.getMinValue(), rangePartition.getMaxValue(),
                partitionColumn, filterValue);
        if (canSkipRangePartition(rangePartition, filterValues, partitionColumn)) {
            LOGGER.info("SKIPPING range partition {} for filter {} = {}",
                    rangePartition.getName(), partitionColumn, filterValue);
            return true;
        }
        LOGGER.info("INCLUDING range partition {} for filter {} = {}",
                rangePartition.getName(), partitionColumn, filterValue);
        return false;
    }
    
    /**
     * Determines if a range partition can be skipped based on filter conditions.
     */
    private static boolean canSkipRangePartition(RangePartition partition,
                                               Map<String, Object> filterValues,
                                               String partitionColumn) {
        // Handle equality filters (for single point queries)
        if (filterValues.containsKey(partitionColumn + "_eq")) {
            Object eqValue = filterValues.get(partitionColumn + "_eq");
            return !partition.containsValue(eqValue);
        }
        Boolean lessThan = skipByLessThan(partition, filterValues, partitionColumn);
        if (lessThan != null) {
            return lessThan;
        }
        Boolean lessThanOrEqual = skipByLessThanOrEqual(partition, filterValues, partitionColumn);
        if (lessThanOrEqual != null) {
            return lessThanOrEqual;
        }
        Boolean greaterThan = skipByGreaterThan(partition, filterValues, partitionColumn);
        if (greaterThan != null) {
            return greaterThan;
        }
        Boolean greaterThanOrEqual = skipByGreaterThanOrEqual(partition, filterValues, partitionColumn);
        if (greaterThanOrEqual != null) {
            return greaterThanOrEqual;
        }
        // Handle BETWEEN filters, otherwise don't skip the partition
        return skipByBetween(partition, filterValues, partitionColumn);
    }

    /** Returns null when the suffix is absent or its value is not comparable, so the next pattern applies. */
    private static Boolean skipByLessThan(RangePartition partition, Map<String, Object> filterValues,
                                          String partitionColumn) {
        String key = partitionColumn + "_lt";
        if (!filterValues.containsKey(key)) {
            return null;
        }
        Object ltValue = filterValues.get(key);
        if (!(ltValue instanceof Comparable)) {
            return null;
        }
        // If partition's min >= filter value, skip this partition
        try {
            boolean shouldSkip = skipByBound(partition.getMinValue(), ltValue, true, true);
            LOGGER.info("LT check for partition {}: min={}, ltValue={}, shouldSkip={}",
                    partition.getName(), partition.getMinValue(), ltValue, shouldSkip);
            return shouldSkip;
        } catch (ClassCastException e) {
            LOGGER.warn(COMPARE_RANGE_BOUNDS_ERROR, ltValue);
            return false;
        }
    }

    private static Boolean skipByLessThanOrEqual(RangePartition partition, Map<String, Object> filterValues,
                                                 String partitionColumn) {
        String key = partitionColumn + "_lte";
        if (!filterValues.containsKey(key)) {
            return null;
        }
        Object lteValue = filterValues.get(key);
        if (!(lteValue instanceof Comparable)) {
            return null;
        }
        // Skip when the partition's lower bound is greater than the filter value
        try {
            return skipByBound(partition.getMinValue(), lteValue, true, false);
        } catch (ClassCastException e) {
            LOGGER.warn(COMPARE_RANGE_BOUNDS_ERROR, lteValue);
            return false;
        }
    }

    private static Boolean skipByGreaterThan(RangePartition partition, Map<String, Object> filterValues,
                                             String partitionColumn) {
        String key = partitionColumn + "_gt";
        if (!filterValues.containsKey(key)) {
            return null;
        }
        Object gtValue = filterValues.get(key);
        if (!(gtValue instanceof Comparable)) {
            return null;
        }
        // Skip when the partition's upper bound is at or below the filter value
        try {
            return skipByBound(partition.getMaxValue(), gtValue, false, true);
        } catch (ClassCastException e) {
            LOGGER.warn(COMPARE_RANGE_BOUNDS_ERROR, gtValue);
            return false;
        }
    }

    private static Boolean skipByGreaterThanOrEqual(RangePartition partition, Map<String, Object> filterValues,
                                                    String partitionColumn) {
        String key = partitionColumn + "_gte";
        if (!filterValues.containsKey(key)) {
            return null;
        }
        Object gteValue = filterValues.get(key);
        if (!(gteValue instanceof Comparable)) {
            return null;
        }
        // Skip when the partition's upper bound is below the filter value
        try {
            return skipByBound(partition.getMaxValue(), gteValue, false, false);
        } catch (ClassCastException e) {
            LOGGER.warn(COMPARE_RANGE_BOUNDS_ERROR, gteValue);
            return false;
        }
    }

    private static boolean skipByBetween(RangePartition partition, Map<String, Object> filterValues,
                                         String partitionColumn) {
        String startKey = partitionColumn + "_between_start";
        String endKey = partitionColumn + "_between_end";
        if (!filterValues.containsKey(startKey) || !filterValues.containsKey(endKey)) {
            return false;
        }
        Object startValue = filterValues.get(startKey);
        Object endValue = filterValues.get(endKey);
        if (!(startValue instanceof Comparable) || !(endValue instanceof Comparable)) {
            return false;
        }
        // Skip when the partition lies entirely before or after the BETWEEN range
        try {
            boolean beforeRange = skipByBound(partition.getMaxValue(), startValue, false, true);
            boolean afterRange = skipByBound(partition.getMinValue(), endValue, true, true);
            return beforeRange || afterRange;
        } catch (ClassCastException e) {
            LOGGER.warn("Cannot compare range with BETWEEN bounds");
            return false;
        }
    }

    /** Compares a partition bound with a filter value; lowerBound uses >=/>, upperBound uses <=/<. */
    private static boolean skipByBound(Object bound, Object value, boolean lowerBound, boolean inclusive) {
        if (bound == null) {
            return false;
        }
        @SuppressWarnings("unchecked")
        Comparable<Object> comparable = (Comparable<Object>) bound;
        int comparison = comparable.compareTo(value);
        if (lowerBound) {
            return inclusive ? comparison >= 0 : comparison > 0;
        }
        return inclusive ? comparison <= 0 : comparison < 0;
    }
    
    /**
     * Prunes list partitions based on filter conditions.
     */
    private static PruningResult pruneListPartitions(PartitionManager partitionManager, 
                                                  Map<String, Object> filterValues) {
        String partitionColumn = partitionManager.getPartitionColumn();
        Object filterValue = filterValues.get(partitionColumn);
        PartitionManager.Partition defaultPartition = partitionManager.getDefaultPartition();
        List<PartitionManager.Partition> allPartitions = getAllPartitions(partitionManager);
        List<PartitionManager.Partition> matchingPartitions = new ArrayList<>();
        int skippedCount = 0;
        
        LOGGER.debug("Pruning list partitions for table {} with filter {} = {}", 
                partitionManager.getParentTableName(), partitionColumn, filterValue);
        
        // Check each non-default partition to see if it can be skipped
        for (PartitionManager.Partition partition : allPartitions) {
            if (partition == defaultPartition) {
                continue;
            }
            if (shouldSkipListPartitionLogged(partition, filterValues, partitionColumn, filterValue)) {
                skippedCount++;
            } else {
                matchingPartitions.add(partition);
            }
        }

        // The default partition is only needed when no defined partition can serve the filter
        skippedCount += appendDefaultPartition(matchingPartitions, defaultPartition);

        String reason = String.format("List pruning: %d partitions skipped, %d to scan",
                skippedCount, matchingPartitions.size());
        return new PruningResult(matchingPartitions, skippedCount, allPartitions.size(), reason);
    }

    private static boolean shouldSkipListPartitionLogged(PartitionManager.Partition partition,
                                                         Map<String, Object> filterValues,
                                                         String partitionColumn, Object filterValue) {
        if (partition instanceof ListPartition listPartition
                && canSkipListPartition(listPartition, filterValues, partitionColumn)) {
            LOGGER.debug("Skipping list partition {} for filter {} = {}",
                    listPartition.getName(), partitionColumn, filterValue);
            return true;
        }
        return false;
    }

    private static int appendDefaultPartition(List<PartitionManager.Partition> matchingPartitions,
                                              PartitionManager.Partition defaultPartition) {
        if (defaultPartition == null) {
            return 0;
        }
        if (matchingPartitions.isEmpty()) {
            matchingPartitions.add(defaultPartition);
            return 0;
        }
        return 1;
    }

    /**
     * Determines if a list partition can be skipped based on filter conditions.
     */
    private static boolean canSkipListPartition(ListPartition partition,
                                             Map<String, Object> filterValues,
                                             String partitionColumn) {
        Boolean skipByIn = skipByIn(partition, filterValues, partitionColumn);
        if (skipByIn != null) {
            return skipByIn;
        }
        // Handle equality filters, including IS NULL
        if (filterValues.containsKey(partitionColumn)) {
            return !partition.containsValue(filterValues.get(partitionColumn));
        }
        // Default: don't skip the partition
        return false;
    }

    /** Returns null when no applicable IN filter exists, so equality checks apply next. */
    private static Boolean skipByIn(ListPartition partition, Map<String, Object> filterValues,
                                    String partitionColumn) {
        String key = partitionColumn + "_in";
        if (!filterValues.containsKey(key)) {
            return null;
        }
        Object inValue = filterValues.get(key);
        if (!(inValue instanceof Collection<?> inValues)) {
            return null;
        }
        for (Object value : inValues) {
            if (partition.containsValue(value)) {
                return false; // Can't skip - partition contains a matching value
            }
        }
        return true; // Can skip - no values match this partition
    }
    
    /**
     * Hash partitions cannot be pruned since values can be in any partition.
     */
    private static PruningResult pruneHashPartitions(PartitionManager partitionManager, 
                                                   Map<String, Object> filterValues) {
        // For hash partitions, we must scan all partitions
        List<PartitionManager.Partition> allPartitions = getAllPartitions(partitionManager);
        
        String reason = "Hash partitioning - cannot prune, scanning all partitions";
        return new PruningResult(allPartitions, 0, allPartitions.size(), reason);
    }
    
    /**
     * Returns every partition exactly once. The default partition is usually already
     * present in the partition list, so it is only appended when missing.
     */
    private static List<PartitionManager.Partition> getAllPartitions(PartitionManager partitionManager) {
        List<PartitionManager.Partition> allPartitions = new ArrayList<>(partitionManager.getPartitions());
        PartitionManager.Partition defaultPartition = partitionManager.getDefaultPartition();
        if (defaultPartition != null && !allPartitions.contains(defaultPartition)) {
            allPartitions.add(defaultPartition);
        }
        return allPartitions;
    }
    
    /**
     * Result of partition pruning operation.
     */
    public static class PruningResult {
        private final List<PartitionManager.Partition> partitionsToScan;
        private final int partitionsSkipped;
        private final int totalPartitions;
        private final String reason;
        
        public PruningResult(List<PartitionManager.Partition> partitionsToScan, 
                           int partitionsSkipped, int totalPartitions, String reason) {
            this.partitionsToScan = Collections.unmodifiableList(new ArrayList<>(partitionsToScan));
            this.partitionsSkipped = partitionsSkipped;
            this.totalPartitions = totalPartitions;
            this.reason = reason;
        }
        
        public List<PartitionManager.Partition> getPartitionsToScan() {
            return partitionsToScan;
        }
        
        public int getPartitionsSkipped() {
            return partitionsSkipped;
        }
        
        public int getTotalPartitions() {
            return totalPartitions;
        }
        
        public String getReason() {
            return reason;
        }
        
        public double getPruningRatio() {
            if (totalPartitions == 0) return 0.0;
            return (double) partitionsSkipped / totalPartitions;
        }
        
        @Override
        public String toString() {
            return String.format("PruningResult[scan=%d, skipped=%d, total=%d, ratio=%.2f, reason='%s']", 
                    partitionsToScan.size(), partitionsSkipped, totalPartitions, 
                    getPruningRatio(), reason);
        }
    }
    
    /**
     * Helper method to check if filter values contain any partition column filters with suffixes
     */
    private static boolean hasPartitionColumnFilter(Map<String, Object> filterValues, String partitionColumn) {
        String[] suffixes = {"_eq", "_lt", "_lte", "_gt", "_gte", "_in", "_between_start", "_between_end"};
        for (String suffix : suffixes) {
            if (filterValues.containsKey(partitionColumn + suffix)) {
                return true;
            }
        }
        return false;
    }
}