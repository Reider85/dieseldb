package diesel.optimizer;

import diesel.ConfigLoader;
import diesel.Table;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public final class CostEstimator {
    public static final String SEQ_PAGE_COST = "seq_page_cost";
    public static final String RANDOM_PAGE_COST = "random_page_cost";
    public static final String CPU_TUPLE_COST = "cpu_tuple_cost";
    public static final int PAGE_SIZE_BYTES = 4096;

    private static final double DEFAULT_SEQ_PAGE_COST = 1.0;
    private static final double DEFAULT_RANDOM_PAGE_COST = 4.0;
    private static final double DEFAULT_CPU_TUPLE_COST = 0.01;
    private static final int INDEX_ENTRY_BYTES = 24;
    private static final double DEFAULT_EQUALITY_SELECTIVITY = 0.01;
    private static final double DEFAULT_RANGE_SELECTIVITY = 0.25;
    private static final double DEFAULT_LIKE_SELECTIVITY = 0.1;

    private final double seqPageCost;
    private final double randomPageCost;
    private final double cpuTupleCost;

    public CostEstimator() {
        this(configDouble(SEQ_PAGE_COST, DEFAULT_SEQ_PAGE_COST),
                configDouble(RANDOM_PAGE_COST, DEFAULT_RANDOM_PAGE_COST),
                configDouble(CPU_TUPLE_COST, DEFAULT_CPU_TUPLE_COST));
    }

    public CostEstimator(double seqPageCost, double randomPageCost, double cpuTupleCost) {
        this.seqPageCost = seqPageCost;
        this.randomPageCost = randomPageCost;
        this.cpuTupleCost = cpuTupleCost;
    }

    public static CostEstimator fromConfig() {
        return new CostEstimator();
    }

    private static double configDouble(String key, double defaultValue) {
        String property = System.getProperty(key);
        if (property != null) {
            try {
                return Double.parseDouble(property.trim());
            } catch (NumberFormatException ignored) {
                return defaultValue;
            }
        }
        return ConfigLoader.getDouble(key, defaultValue);
    }

    public double getSeqPageCost() {
        return seqPageCost;
    }

    public double getRandomPageCost() {
        return randomPageCost;
    }

    public double getCpuTupleCost() {
        return cpuTupleCost;
    }

    public AccessPath choosePath(Table table, List<ColumnFilter> filters, Set<String> projectedColumns) {
        return choosePath(table, filters, projectedColumns, 0L);
    }

    /** As {@link #choosePath(Table, List, Set)} with a feedback-corrected matching row count (0 = none). */
    public AccessPath choosePath(Table table, List<ColumnFilter> filters, Set<String> projectedColumns,
                                 long feedbackMatchingRows) {
        if (table == null) {
            return null;
        }
        long totalRows = Math.max(0, table.getLiveRowCount());
        double pages = pageCount(table, totalRows);
        AccessPath best = new SeqScanPath(table.getName(), totalRows, pages, seqPageCost, cpuTupleCost);
        if (filters == null || filters.isEmpty()) {
            return best;
        }

        List<ColumnFilter> usable = new ArrayList<>();
        for (ColumnFilter filter : filters) {
            if (filter != null && filter.isIndexable()
                    && table.hasIndexOn(normalizeColumn(filter.getColumn()))) {
                usable.add(filter);
            }
        }
        if (usable.isEmpty()) {
            return best;
        }

        Map<String, ColumnStatistics> stats = table.getColumnStatistics();
        double selectivity = combinedSelectivity(stats, usable, totalRows);
        long matchingRows = Math.max(1, Math.round(selectivity * totalRows));
        if (feedbackMatchingRows > 0) {
            matchingRows = Math.max(1, Math.min(totalRows, feedbackMatchingRows));
        }
        Set<String> projection = normalizeColumns(projectedColumns);
        Set<String> considered = new HashSet<>();

        for (ColumnFilter filter : usable) {
            String column = normalizeColumn(filter.getColumn());
            if (column == null || !considered.add(column)) {
                continue;
            }
            boolean indexOnly = canUseIndexOnly(table, column, projection, filter);
            double indexPages = indexPageCount(totalRows, indexOnly);
            if (stats == null || !stats.containsKey(column)) {
                return new IndexScanPath(table.getName(), column, indexOnly, matchingRows,
                        indexPages, randomPageCost, seqPageCost, cpuTupleCost);
            }
            IndexScanPath indexScan = new IndexScanPath(table.getName(), column, indexOnly, matchingRows,
                    indexPages, randomPageCost, seqPageCost, cpuTupleCost);
            if (indexScan.getTotalCost() < best.getTotalCost()) {
                best = indexScan;
            }
            BitmapScanPath bitmapScan = new BitmapScanPath(table.getName(), List.of(column), matchingRows,
                    totalRows, pages, indexPages, seqPageCost, randomPageCost, cpuTupleCost);
            if (bitmapScan.getTotalCost() < best.getTotalCost()) {
                best = bitmapScan;
            }
        }
        return best;
    }

    public boolean shouldAutoIndex(Table table, String column, ColumnFilter filter) {
        if (table == null || column == null || filter == null || !filter.isIndexable()) {
            return false;
        }
        Map<String, ColumnStatistics> stats = table.getColumnStatistics();
        if (stats == null || stats.isEmpty() || !stats.containsKey(normalizeColumn(column))) {
            return true;
        }
        long totalRows = Math.max(0, table.getLiveRowCount());
        double pages = pageCount(table, totalRows);
        long matchingRows = Math.max(1, Math.round(selectivity(stats, filter, totalRows) * totalRows));
        double seqCost = pages * seqPageCost + totalRows * cpuTupleCost;
        double indexCost = matchingRows * randomPageCost + matchingRows * cpuTupleCost;
        double indexPages = indexPageCount(totalRows, false);
        double bitmapPages = Math.min(pages, Math.ceil((double) matchingRows / Math.max(1, totalRows) * pages));
        double bitmapCost = BitmapScanPath.STARTUP_COST + indexPages * seqPageCost
                + bitmapPages * randomPageCost + matchingRows * cpuTupleCost;
        return Math.min(indexCost, bitmapCost) < seqCost;
    }

    public double estimateSelectivity(ColumnStatistics stats, ColumnFilter filter, long totalRows) {
        Map<String, ColumnStatistics> byColumn = stats == null ? null : Map.of(stats.getColumnName(), stats);
        return selectivity(byColumn, filter, totalRows);
    }

    private boolean canUseIndexOnly(Table table, String column, Set<String> projection, ColumnFilter filter) {
        if (projection.isEmpty() || column == null) {
            return false;
        }
        if (table.isCoveringIndexOn(column, projection)) {
            return true;
        }
        boolean knownKey = filter.getOperator() == FilterOperator.EQUALS && filter.getValue() != null
                || filter.getOperator() == FilterOperator.IN && !filter.getInValues().isEmpty();
        return knownKey && projection.size() == 1 && projection.contains(column)
                && table.isUniqueIndexOn(column);
    }

    private double combinedSelectivity(Map<String, ColumnStatistics> stats, List<ColumnFilter> filters,
                                       long totalRows) {
        double result = 1.0;
        for (ColumnFilter filter : filters) {
            result *= selectivity(stats, filter, totalRows);
        }
        double minimum = totalRows > 0 ? 1.0 / totalRows : 0.0;
        return Math.max(minimum, Math.min(1.0, result));
    }

    private double selectivity(Map<String, ColumnStatistics> stats, ColumnFilter filter, long totalRows) {
        FilterOperator operator = filter.getOperator();
        if (operator == FilterOperator.IS_NULL || operator == FilterOperator.IS_NOT_NULL) {
            ColumnStatistics columnStats = stats == null ? null : stats.get(normalizeColumn(filter.getColumn()));
            double nullFraction = columnStats == null ? 0.0 : columnStats.getNullFraction();
            return operator == FilterOperator.IS_NULL ? nullFraction : 1.0 - nullFraction;
        }
        ColumnStatistics columnStats = stats == null ? null : stats.get(normalizeColumn(filter.getColumn()));
        if (operator == FilterOperator.EQUALS) {
            return equalitySelectivity(columnStats, filter.getValue(), totalRows);
        }
        if (operator == FilterOperator.IN) {
            double result = 0.0;
            for (Object value : filter.getInValues()) {
                result += equalitySelectivity(columnStats, value, totalRows);
            }
            return Math.min(1.0, result);
        }
        if (operator == FilterOperator.LESS_THAN || operator == FilterOperator.GREATER_THAN
                || operator == FilterOperator.LESS_THAN_OR_EQUALS
                || operator == FilterOperator.GREATER_THAN_OR_EQUALS) {
            return rangeSelectivity(columnStats, operator, filter.getValue(), totalRows);
        }
        if (operator == FilterOperator.LIKE || operator == FilterOperator.NOT_LIKE) {
            return DEFAULT_LIKE_SELECTIVITY;
        }
        return 1.0;
    }

    private double equalitySelectivity(ColumnStatistics stats, Object value, long totalRows) {
        if (stats != null && value != null) {
            for (ColumnStatistics.ValueFrequency entry : stats.getMostCommonValues()) {
                if (sameValue(entry.getValue(), value)) {
                    double frequency = rowCountAware(entry, stats, totalRows);
                    return Math.max(minimumSelectivity(totalRows), Math.min(1.0, frequency));
                }
            }
        }
        if (stats != null && stats.getDistinctCount() > 0) {
            return Math.max(minimumSelectivity(totalRows), 1.0 / stats.getDistinctCount());
        }
        return DEFAULT_EQUALITY_SELECTIVITY;
    }

    private double rowCountAware(ColumnStatistics.ValueFrequency entry, ColumnStatistics stats, long totalRows) {
        if (stats.getRowCount() == totalRows || totalRows <= 0) {
            return entry.getFrequency();
        }
        return (double) entry.getCount() / Math.max(1, totalRows);
    }

    private double rangeSelectivity(ColumnStatistics stats, FilterOperator operator, Object value,
                                    long totalRows) {
        if (stats == null || stats.getHistogramBounds().isEmpty() || value == null) {
            return DEFAULT_RANGE_SELECTIVITY;
        }
        List<Object> bounds = stats.getHistogramBounds();
        int less = 0;
        int lessOrEqual = 0;
        for (Object bound : bounds) {
            int comparison = Histogram.compare(bound, value);
            if (comparison < 0) {
                less++;
                lessOrEqual++;
            } else if (comparison == 0) {
                lessOrEqual++;
            }
        }
        double fraction = switch (operator) {
            case LESS_THAN -> (double) less / bounds.size();
            case LESS_THAN_OR_EQUALS -> (double) lessOrEqual / bounds.size();
            case GREATER_THAN -> (double) (bounds.size() - lessOrEqual) / bounds.size();
            case GREATER_THAN_OR_EQUALS -> (double) (bounds.size() - less) / bounds.size();
            default -> DEFAULT_RANGE_SELECTIVITY;
        };
        return Math.max(minimumSelectivity(totalRows), Math.min(1.0, fraction));
    }

    private boolean sameValue(Object left, Object right) {
        return left != null && right != null && Histogram.compare(left, right) == 0;
    }

    private double minimumSelectivity(long totalRows) {
        return totalRows > 0 ? 1.0 / totalRows : 0.0;
    }

    public static double estimatePages(Table table, long totalRows) {
        long averageRowBytes = table.getStatistics().getAvgRowSizeBytes();
        if (averageRowBytes <= 0) {
            averageRowBytes = 64;
        }
        return Math.max(1, Math.ceil((double) totalRows * averageRowBytes / PAGE_SIZE_BYTES));
    }

    private double pageCount(Table table, long totalRows) {
        return estimatePages(table, totalRows);
    }

    private double indexPageCount(long totalRows, boolean indexOnly) {
        int entryBytes = indexOnly ? INDEX_ENTRY_BYTES * 2 : INDEX_ENTRY_BYTES;
        return Math.max(1, Math.ceil((double) totalRows * entryBytes / PAGE_SIZE_BYTES));
    }

    private String normalizeColumn(String column) {
        if (column == null) {
            return null;
        }
        String simple = column.contains(".") ? column.substring(column.lastIndexOf('.') + 1) : column;
        return simple.trim().toUpperCase(Locale.ROOT);
    }

    private Set<String> normalizeColumns(Set<String> columns) {
        Set<String> result = new HashSet<>();
        if (columns != null) {
            for (String column : columns) {
                String normalized = normalizeColumn(column);
                if (normalized != null) {
                    result.add(normalized);
                }
            }
        }
        return result;
    }
}
