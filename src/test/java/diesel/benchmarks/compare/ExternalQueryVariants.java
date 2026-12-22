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
            case "clickhouse" -> clickhouse(query, canonical);
            default -> throw new IllegalArgumentException("Unknown engine: " + engine);
        };
    }

    private static String clickhouse(int query, String canonical) {
        return switch (query) {
            case 2 -> clickHouseQ2();
            case 4 -> clickHouseQ4();
            case 17 -> clickHouseQ17();
            case 20 -> clickHouseQ20();
            case 21 -> clickHouseQ21();
            default -> clickhouseDialect(canonical);
        };
    }

    private static String clickHouseQ2() {
        return """
                SELECT
                    S_ACCTBAL,
                    S_NAME,
                    N_NAME,
                    P_PARTKEY,
                    P_MFGR,
                    S_ADDRESS,
                    S_PHONE,
                    S_COMMENT
                FROM
                    PART,
                    SUPPLIER,
                    PARTSUPP,
                    NATION,
                    REGION,
                    (
                        SELECT PS_PARTKEY AS MIN_KEY, MIN(PS_SUPPLYCOST) AS MIN_COST
                        FROM
                            PARTSUPP,
                            SUPPLIER,
                            NATION,
                            REGION
                        WHERE
                            S_SUPPKEY = PS_SUPPKEY
                            AND S_NATIONKEY = N_NATIONKEY
                            AND N_REGIONKEY = R_REGIONKEY
                            AND R_NAME = 'EUROPE'
                        GROUP BY
                            PS_PARTKEY
                    ) AS MIN_PS
                WHERE
                    P_PARTKEY = PS_PARTKEY
                    AND S_SUPPKEY = PS_SUPPKEY
                    AND P_SIZE = 15
                    AND P_TYPE LIKE '%BRASS'
                    AND S_NATIONKEY = N_NATIONKEY
                    AND N_REGIONKEY = R_REGIONKEY
                    AND R_NAME = 'EUROPE'
                    AND P_PARTKEY = MIN_PS.MIN_KEY
                    AND PS_SUPPLYCOST = MIN_PS.MIN_COST
                ORDER BY
                    S_ACCTBAL DESC,
                    N_NAME,
                    S_NAME,
                    P_PARTKEY
                LIMIT 100;
                """;
    }

    private static String clickHouseQ4() {
        return """
                SELECT
                    O_ORDERPRIORITY,
                    COUNT(*) AS ORDER_COUNT
                FROM
                    ORDERS
                WHERE
                    O_ORDERDATE >= toDate('1993-07-01')
                    AND O_ORDERDATE < addMonths(toDate('1993-07-01'), 3)
                    AND O_ORDERKEY IN (
                        SELECT L_ORDERKEY
                        FROM LINEITEM
                        WHERE L_COMMITDATE < L_RECEIPTDATE
                    )
                GROUP BY
                    O_ORDERPRIORITY
                ORDER BY
                    O_ORDERPRIORITY;
                """;
    }

    private static String clickHouseQ17() {
        return """
                SELECT
                    SUM(L_EXTENDEDPRICE) / 7.0 AS AVG_YEARLY
                FROM
                    LINEITEM,
                    PART,
                    (
                        SELECT L_PARTKEY AS PART_KEY, 0.2 * AVG(L_QUANTITY) AS AVG_QTY
                        FROM LINEITEM
                        GROUP BY L_PARTKEY
                    ) AS AVG_LINEITEM
                WHERE
                    P_PARTKEY = L_PARTKEY
                    AND P_BRAND = 'Brand#23'
                    AND P_CONTAINER = 'MED BOX'
                    AND L_PARTKEY = AVG_LINEITEM.PART_KEY
                    AND L_QUANTITY < AVG_LINEITEM.AVG_QTY;
                """;
    }

    private static String clickHouseQ20() {
        return """
                SELECT
                    S_NAME,
                    S_ADDRESS
                FROM
                    SUPPLIER,
                    NATION
                WHERE
                    S_SUPPKEY IN (
                        SELECT PS_SUPPKEY
                        FROM
                            PARTSUPP,
                            (
                                SELECT
                                    L_PARTKEY AS PART_KEY,
                                    L_SUPPKEY AS SUPP_KEY,
                                    0.5 * SUM(L_QUANTITY) AS HALF_QTY
                                FROM LINEITEM
                                WHERE
                                    L_SHIPDATE >= toDate('1994-01-01')
                                    AND L_SHIPDATE < toDate('1995-01-01')
                                GROUP BY
                                    L_PARTKEY,
                                    L_SUPPKEY
                            ) AS L_AGG
                        WHERE
                            PS_PARTKEY IN (
                                SELECT P_PARTKEY
                                FROM PART
                                WHERE P_NAME LIKE 'forest%'
                            )
                            AND PS_PARTKEY = L_AGG.PART_KEY
                            AND PS_SUPPKEY = L_AGG.SUPP_KEY
                            AND PS_AVAILQTY > L_AGG.HALF_QTY
                    )
                    AND S_NATIONKEY = N_NATIONKEY
                    AND N_NAME = 'CANADA'
                ORDER BY
                    S_NAME;
                """;
    }

    private static String clickHouseQ21() {
        return """
                SELECT
                    S_NAME,
                    COUNT(*) AS NUMWAIT
                FROM
                    SUPPLIER,
                    LINEITEM L1,
                    ORDERS,
                    NATION
                WHERE
                    S_SUPPKEY = L1.L_SUPPKEY
                    AND O_ORDERKEY = L1.L_ORDERKEY
                    AND O_ORDERSTATUS = 'F'
                    AND L1.L_RECEIPTDATE > L1.L_COMMITDATE
                    AND L1.L_ORDERKEY IN (
                        SELECT L_ORDERKEY
                        FROM LINEITEM
                        GROUP BY L_ORDERKEY
                        HAVING COUNT(DISTINCT L_SUPPKEY) > 1
                    )
                    AND L1.L_ORDERKEY NOT IN (
                        SELECT L_ORDERKEY
                        FROM LINEITEM
                        WHERE L_RECEIPTDATE > L_COMMITDATE
                        GROUP BY L_ORDERKEY
                        HAVING COUNT(DISTINCT L_SUPPKEY) > 1
                    )
                    AND S_NATIONKEY = N_NATIONKEY
                    AND N_NAME = 'SAUDI ARABIA'
                GROUP BY
                    S_NAME
                ORDER BY
                    NUMWAIT DESC,
                    S_NAME
                LIMIT 100;
                """;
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

    private static String clickhouseDialect(String sql) {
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
