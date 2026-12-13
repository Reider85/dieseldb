package diesel.benchmarks.compare;

import diesel.benchmarks.tpch.TpcHQueries;

import java.util.Locale;

/** SQL dialect variants of the canonical TPC-H queries for the external engines. */
final class ExternalQueryVariants {

    private ExternalQueryVariants() {
    }

    static String sql(String engine, int query) {
        String canonical = TpcHQueries.query(query);
        return switch (engine) {
            case "postgresql16" -> canonical;
            case "mysql8" -> mysql(canonical);
            case "clickhouse" -> clickhouse(canonical);
            default -> throw new IllegalArgumentException("Unknown engine: " + engine);
        };
    }

    private static String mysql(String sql) {
        String result = sql.replaceAll(
                "(?i)DATE\\s+'([^']+)'\\s*-\\s*INTERVAL\\s+'(\\d+)'\\s*(DAY|WEEK|MONTH|YEAR)",
                "DATE_SUB(DATE '$1', INTERVAL $2 $3)");
        result = result.replaceAll(
                "(?i)DATE\\s+'([^']+)'\\s*\\+\\s*INTERVAL\\s+'(\\d+)'\\s*(DAY|WEEK|MONTH|YEAR)",
                "DATE_ADD(DATE '$1', INTERVAL $2 $3)");
        return result;
    }

    private static String clickhouse(String sql) {
        String result = sql.replaceAll("(?i)\\bDATE\\s+'([^']+)'", "toDate('$1')");
        result = result.replaceAll(
                "(?i)toDate\\('([^']+)'\\)\\s*-\\s*INTERVAL\\s+'(\\d+)'\\s*DAY",
                "subtractDays(toDate('$1'), $2)");
        result = result.replaceAll(
                "(?i)toDate\\('([^']+)'\\)\\s*\\+\\s*INTERVAL\\s+'(\\d+)'\\s*DAY",
                "addDays(toDate('$1'), $2)");
        result = result.replaceAll(
                "(?i)toDate\\('([^']+)'\\)\\s*\\+\\s*INTERVAL\\s+'(\\d+)'\\s*MONTH",
                "addMonths(toDate('$1'), $2)");
        result = result.replaceAll("(?i)EXTRACT\\s*\\(\\s*YEAR\\s+FROM\\s+", "toYear(");
        result = result.replaceAll("(?i)EXTRACT\\s*\\(\\s*MONTH\\s+FROM\\s+", "toMonth(");
        result = result.replaceAll("(?i)EXTRACT\\s*\\(\\s*DAY\\s+FROM\\s+", "toDayOfMonth(");
        result = result.replaceAll("(?i)\\bSUBSTR\\s*\\(", "substring(");
        return result.toUpperCase(Locale.ROOT).contains("INTERVAL")
                ? result.replaceAll("(?i)\\s*INTERVAL\\s+'(\\d+)'\\s*(DAY|WEEK|MONTH|YEAR)", ", $1")
                : result;
    }
}
