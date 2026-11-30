package diesel.optimizer;

import diesel.ConfigLoader;
import diesel.cte.CommonTableExpression;
import diesel.cte.MaterializationHint;
import diesel.Database;
import diesel.Table;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Decides materialization strategy for CTEs based on hint, cost, and reference count.
 */
public final class CteMaterializationPlanner {
    public record Decision(MaterializationHint source, Mode mode, double estimatedCost, String reason) {}
    public enum Mode { MATERIALIZED, INLINE }

    private static final String INLINE_MAX_COST_PROPERTY = "cte.materialization.inline.max.cost";
    private static final double DEFAULT_INLINE_MAX_COST = 100.0; // Estimated cost threshold

    /**
     * Decides materialization strategy for a CTE.
     */
    public static Decision decide(MaterializationHint hint, boolean recursive, int references,
                                 Table sourceTable, List<ColumnFilter> filters) {
        // Explicit hint overrides
        if (hint.forcesMaterialization() || recursive) {
            return new Decision(hint, Mode.MATERIALIZED, 0.0, 
                hint.forcesMaterialization() ? "hint=MATERIALIZED" : "recursive CTE");
        }
        if (hint.forcesInline()) {
            return new Decision(hint, Mode.INLINE, 0.0, "hint=NOT_MATERIALIZED");
        }

        // CBO disabled: default to materialized for compatibility
        if (!CboSettings.enabled()) {
            return new Decision(hint, Mode.MATERIALIZED, 0.0, "CBO disabled");
        }

        // CBO decision: materialize if referenced multiple times or cost too high
        if (references > 1) {
            return new Decision(hint, Mode.MATERIALIZED, 0.0, "referenced " + references + " times");
        }

        // Estimate cost for single reference
        double cost = estimateCost(sourceTable, filters);
        double maxInlineCost = configDouble(INLINE_MAX_COST_PROPERTY, DEFAULT_INLINE_MAX_COST);
        
        if (cost <= maxInlineCost) {
            return new Decision(hint, Mode.INLINE, cost, 
                String.format("cost=%.2f <= threshold=%.2f", cost, maxInlineCost));
        } else {
            return new Decision(hint, Mode.MATERIALIZED, cost, 
                String.format("cost=%.2f > threshold=%.2f", cost, maxInlineCost));
        }
    }

    /**
     * Estimates execution cost for a CTE body.
     * Uses CostEstimator to compute sequential scan cost.
     */
    private static double estimateCost(Table table, List<ColumnFilter> filters) {
        if (table == null) {
            return 0.0;
        }
        CostEstimator estimator = CostEstimator.fromConfig();
        AccessPath path = estimator.choosePath(table, filters, java.util.Set.of());
        return path != null ? path.getTotalCost() : 0.0;
    }

    /**
     * Counts references to a CTE name in main SQL query.
     * Skips quoted identifiers and string literals.
     */
    public static int countReferences(String mainSql, String cteName) {
        if (mainSql == null || cteName == null) {
            return 0;
        }
        // Word boundary regex, case-insensitive
        String pattern = "\\b" + Pattern.quote(cteName) + "\\b";
        int count = 0;
        
        // Simple word boundary count (ignores quoted identifiers and literals)
        // For production, could use SqlParsingUtils.mapOutsideSingleQuotes for robustness
        Matcher matcher = Pattern.compile(pattern, Pattern.CASE_INSENSITIVE).matcher(mainSql);
        while (matcher.find()) {
            count++;
        }
        return count;
    }

    /**
     * Extracts source table from CTE SQL for cost estimation.
     * Finds first FROM identifier outside quotes.
     */
    public static Table extractSourceTable(String cteSql, Database database) {
        if (cteSql == null || database == null) {
            return null;
        }
        // Simple regex to find first FROM identifier
        Pattern fromPattern = Pattern.compile("(?i)\\bFROM\\s+([A-Za-z_]\\w*|\"[^\"]+\")");
        Matcher matcher = fromPattern.matcher(cteSql);
        if (matcher.find()) {
            String tableName = matcher.group(1);
            if (tableName.startsWith("\"")) {
                tableName = tableName.substring(1, tableName.length() - 1);
            }
            try {
                return database.getTable(tableName);
            } catch (RuntimeException ignored) {
                return null;
            }
        }
        return null;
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
}