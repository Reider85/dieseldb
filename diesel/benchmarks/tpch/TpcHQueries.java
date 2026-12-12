package diesel.benchmarks.tpch;

import java.util.ArrayList;
import java.util.List;

/** Verbatim TPC-H SQL (substitution parameters replaced by the usual spec sample values). */
public final class TpcHQueries {

    private static final List<String> QUERIES = List.of(
            q01(), q02(), q03(), q04(), q05(), q06(),
            q07(), q08(), q09(), q10(), q11(), q12(),
            q13(), q14(), q15(), q16(), q17(), q18(),
            q19(), q20(), q21(), q22());

    private TpcHQueries() {
    }

    public static String query(int number) {
        if (number < 1 || number > QUERIES.size()) {
            throw new IllegalArgumentException("TPC-H query number out of range: " + number);
        }
        return QUERIES.get(number - 1);
    }

    public static List<String> all() {
        return QUERIES;
    }

    public static List<String> outputColumns(int number) {
        String sql = query(number);
        java.util.regex.Matcher select = java.util.regex.Pattern.compile("(?i)\\bSELECT\\b")
                .matcher(sql);
        if (!select.find()) {
            throw new IllegalArgumentException("SELECT not found in TPC-H query " + number);
        }
        java.util.regex.Matcher from = java.util.regex.Pattern.compile("(?i)\\bFROM\\b")
                .matcher(sql);
        if (!from.find(select.end())) {
            throw new IllegalArgumentException("FROM not found in TPC-H query " + number);
        }
        String list = sql.substring(select.end(), from.start());
        List<String> columns = new ArrayList<>();
        int depth = 0;
        boolean quoted = false;
        int start = 0;
        for (int i = 0; i < list.length(); i++) {
            char c = list.charAt(i);
            if (c == '\'') {
                quoted = !quoted;
            }
            if (quoted) {
                continue;
            }
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (c == ',' && depth == 0) {
                columns.add(columnName(list.substring(start, i)));
                start = i + 1;
            }
        }
        columns.add(columnName(list.substring(start)));
        return List.copyOf(columns);
    }

    private static String columnName(String item) {
        String trimmed = item.trim();
        java.util.regex.Matcher alias = java.util.regex.Pattern
                .compile("(?is)\\s+AS\\s+([A-Za-z_][A-Za-z0-9_$]*)\\s*$").matcher(trimmed);
        if (alias.find()) {
            return alias.group(1).toUpperCase(java.util.Locale.ROOT);
        }
        java.util.regex.Matcher plain = java.util.regex.Pattern
                .compile("(?i)^\\s*([A-Za-z_][A-Za-z0-9_$]*(?:\\.[A-Za-z_][A-Za-z0-9_$]*)?)\\s*$")
                .matcher(trimmed);
        if (plain.matches()) {
            String name = plain.group(1);
            int dot = name.lastIndexOf('.');
            return (dot < 0 ? name : name.substring(dot + 1)).toUpperCase(java.util.Locale.ROOT);
        }
        return trimmed.toUpperCase(java.util.Locale.ROOT);
    }

    private static String q01() {
        return """
                SELECT
                    L_RETURNFLAG,
                    L_LINESTATUS,
                    SUM(L_QUANTITY) AS SUM_QTY,
                    SUM(L_EXTENDEDPRICE) AS SUM_BASE_PRICE,
                    SUM(L_EXTENDEDPRICE * (1 - L_DISCOUNT)) AS SUM_DISC_PRICE,
                    SUM(L_EXTENDEDPRICE * (1 - L_DISCOUNT) * (1 + L_TAX)) AS SUM_CHARGE,
                    AVG(L_QUANTITY) AS AVG_QTY,
                    AVG(L_EXTENDEDPRICE) AS AVG_PRICE,
                    AVG(L_DISCOUNT) AS AVG_DISC,
                    COUNT(*) AS COUNT_ORDER
                FROM
                    LINEITEM
                WHERE
                    L_SHIPDATE <= DATE '1998-12-01' - INTERVAL '90' DAY
                GROUP BY
                    L_RETURNFLAG,
                    L_LINESTATUS
                ORDER BY
                    L_RETURNFLAG,
                    L_LINESTATUS;
                """;
    }

    private static String q02() {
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
                    REGION
                WHERE
                    P_PARTKEY = PS_PARTKEY
                    AND S_SUPPKEY = PS_SUPPKEY
                    AND P_SIZE = 15
                    AND P_TYPE LIKE '%BRASS'
                    AND S_NATIONKEY = N_NATIONKEY
                    AND N_REGIONKEY = R_REGIONKEY
                    AND R_NAME = 'EUROPE'
                    AND PS_SUPPLYCOST = (
                        SELECT MIN(PS_SUPPLYCOST)
                        FROM PARTSUPP, SUPPLIER, NATION, REGION
                        WHERE P_PARTKEY = PS_PARTKEY
                        AND S_SUPPKEY = PS_SUPPKEY
                        AND S_NATIONKEY = N_NATIONKEY
                        AND N_REGIONKEY = R_REGIONKEY
                        AND R_NAME = 'EUROPE'
                    )
                ORDER BY
                    S_ACCTBAL DESC,
                    N_NAME,
                    S_NAME,
                    P_PARTKEY
                LIMIT 100;
                """;
    }

    private static String q03() {
        return """
                SELECT
                    L_ORDERKEY,
                    SUM(L_EXTENDEDPRICE * (1 - L_DISCOUNT)) AS REVENUE,
                    O_ORDERDATE,
                    O_SHIPPRIORITY
                FROM
                    CUSTOMER,
                    ORDERS,
                    LINEITEM
                WHERE
                    C_MKTSEGMENT = 'BUILDING'
                    AND C_CUSTKEY = O_CUSTKEY
                    AND L_ORDERKEY = O_ORDERKEY
                    AND O_ORDERDATE < DATE '1995-03-15'
                    AND L_SHIPDATE > DATE '1995-03-15'
                GROUP BY
                    L_ORDERKEY,
                    O_ORDERDATE,
                    O_SHIPPRIORITY
                ORDER BY
                    REVENUE DESC,
                    O_ORDERDATE
                LIMIT 10;
                """;
    }

    private static String q04() {
        return """
                SELECT
                    O_ORDERPRIORITY,
                    COUNT(*) AS ORDER_COUNT
                FROM
                    ORDERS
                WHERE
                    O_ORDERDATE >= DATE '1993-07-01'
                    AND O_ORDERDATE < DATE '1993-07-01' + INTERVAL '3' MONTH
                    AND EXISTS (
                        SELECT *
                        FROM LINEITEM
                        WHERE L_ORDERKEY = O_ORDERKEY
                        AND L_COMMITDATE < L_RECEIPTDATE
                    )
                GROUP BY
                    O_ORDERPRIORITY
                ORDER BY
                    O_ORDERPRIORITY;
                """;
    }

    private static String q05() {
        return """
                SELECT
                    N_NAME,
                    SUM(L_EXTENDEDPRICE * (1 - L_DISCOUNT)) AS REVENUE
                FROM
                    CUSTOMER,
                    ORDERS,
                    LINEITEM,
                    SUPPLIER,
                    NATION,
                    REGION
                WHERE
                    C_CUSTKEY = O_CUSTKEY
                    AND L_ORDERKEY = O_ORDERKEY
                    AND L_SUPPKEY = S_SUPPKEY
                    AND C_NATIONKEY = S_NATIONKEY
                    AND S_NATIONKEY = N_NATIONKEY
                    AND N_REGIONKEY = R_REGIONKEY
                    AND R_NAME = 'ASIA'
                    AND O_ORDERDATE >= DATE '1994-01-01'
                    AND O_ORDERDATE < DATE '1995-01-01'
                GROUP BY
                    N_NAME
                ORDER BY
                    REVENUE DESC;
                """;
    }

    private static String q06() {
        return """
                SELECT
                    SUM(L_EXTENDEDPRICE * L_DISCOUNT) AS REVENUE
                FROM
                    LINEITEM
                WHERE
                    L_SHIPDATE >= DATE '1994-01-01'
                    AND L_SHIPDATE < DATE '1995-01-01'
                    AND L_DISCOUNT BETWEEN 0.06 AND 0.07
                    AND L_QUANTITY BETWEEN 1 AND 30;
                """;
    }

    private static String q07() {
        return """
                SELECT
                    SUPP_NATION,
                    CUST_NATION,
                    L_YEAR,
                    SUM(VOLUME) AS REVENUE
                FROM (
                    SELECT
                        N1.N_NAME AS SUPP_NATION,
                        N2.N_NAME AS CUST_NATION,
                        EXTRACT(YEAR FROM L_SHIPDATE) AS L_YEAR,
                        L_EXTENDEDPRICE * (1 - L_DISCOUNT) AS VOLUME
                    FROM
                        SUPPLIER,
                        LINEITEM,
                        ORDERS,
                        CUSTOMER,
                        NATION N1,
                        NATION N2
                    WHERE
                        S_SUPPKEY = L_SUPPKEY
                        AND O_ORDERKEY = L_ORDERKEY
                        AND C_CUSTKEY = O_CUSTKEY
                        AND S_NATIONKEY = N1.N_NATIONKEY
                        AND C_NATIONKEY = N2.N_NATIONKEY
                        AND (
                            (N1.N_NAME = 'FRANCE' AND N2.N_NAME = 'GERMANY')
                            OR (N1.N_NAME = 'GERMANY' AND N2.N_NAME = 'FRANCE')
                        )
                        AND L_SHIPDATE BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
                ) AS SHIPPING
                GROUP BY
                    SUPP_NATION,
                    CUST_NATION,
                    L_YEAR
                ORDER BY
                    SUPP_NATION,
                    CUST_NATION,
                    L_YEAR;
                """;
    }

    private static String q08() {
        return """
                SELECT
                    EXTRACT(YEAR FROM O_ORDERDATE) AS O_YEAR,
                    SUM(CASE
                        WHEN N_NAME = 'BRAZIL' THEN L_EXTENDEDPRICE * (1 - L_DISCOUNT)
                        ELSE 0
                    END) AS VOLUME
                FROM
                    PART,
                    LINEITEM,
                    ORDERS,
                    CUSTOMER,
                    NATION,
                    REGION
                WHERE
                    P_PARTKEY = L_PARTKEY
                    AND O_ORDERKEY = L_ORDERKEY
                    AND C_CUSTKEY = O_CUSTKEY
                    AND C_NATIONKEY = N_NATIONKEY
                    AND N_REGIONKEY = R_REGIONKEY
                    AND R_NAME = 'AMERICA'
                    AND O_ORDERDATE BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
                    AND P_TYPE = 'ECONOMY ANODIZED STEEL'
                GROUP BY
                    EXTRACT(YEAR FROM O_ORDERDATE)
                ORDER BY
                    O_YEAR;
                """;
    }

    private static String q09() {
        return """
                SELECT
                    N_NAME,
                    EXTRACT(YEAR FROM O_ORDERDATE) AS O_YEAR,
                    SUM(L_EXTENDEDPRICE * (1 - L_DISCOUNT) - PS_SUPPLYCOST * L_QUANTITY) AS AMOUNT
                FROM
                    PART,
                    SUPPLIER,
                    LINEITEM,
                    PARTSUPP,
                    ORDERS,
                    NATION
                WHERE
                    S_SUPPKEY = L_SUPPKEY
                    AND PS_SUPPKEY = L_SUPPKEY
                    AND PS_PARTKEY = L_PARTKEY
                    AND P_PARTKEY = L_PARTKEY
                    AND O_ORDERKEY = L_ORDERKEY
                    AND S_NATIONKEY = N_NATIONKEY
                    AND P_NAME LIKE '%green%'
                GROUP BY
                    N_NAME,
                    EXTRACT(YEAR FROM O_ORDERDATE)
                ORDER BY
                    N_NAME,
                    O_YEAR;
                """;
    }

    private static String q10() {
        return """
                SELECT
                    C_CUSTKEY,
                    C_NAME,
                    SUM(L_EXTENDEDPRICE * (1 - L_DISCOUNT)) AS REVENUE,
                    C_ACCTBAL,
                    N_NAME,
                    C_ADDRESS,
                    C_PHONE,
                    C_COMMENT
                FROM
                    CUSTOMER,
                    ORDERS,
                    LINEITEM,
                    NATION
                WHERE
                    C_CUSTKEY = O_CUSTKEY
                    AND L_ORDERKEY = O_ORDERKEY
                    AND O_ORDERDATE >= DATE '1993-01-01'
                    AND O_ORDERDATE < DATE '1993-01-01' + INTERVAL '3' MONTH
                    AND L_RETURNFLAG = 'R'
                    AND C_NATIONKEY = N_NATIONKEY
                GROUP BY
                    C_CUSTKEY,
                    C_NAME,
                    C_ACCTBAL,
                    C_PHONE,
                    N_NAME,
                    C_ADDRESS,
                    C_COMMENT
                ORDER BY
                    REVENUE DESC
                LIMIT 20;
                """;
    }

    private static String q11() {
        return """
                SELECT
                    PS_PARTKEY,
                    SUM(PS_SUPPLYCOST * PS_AVAILQTY) AS VALUE
                FROM
                    PARTSUPP,
                    SUPPLIER,
                    NATION
                WHERE
                    PS_SUPPKEY = S_SUPPKEY
                    AND S_NATIONKEY = N_NATIONKEY
                    AND N_NAME = 'GERMANY'
                GROUP BY
                    PS_PARTKEY
                HAVING
                    SUM(PS_SUPPLYCOST * PS_AVAILQTY) > (
                        SELECT SUM(PS_SUPPLYCOST * PS_AVAILQTY) * 0.0001000000
                        FROM PARTSUPP, SUPPLIER, NATION
                        WHERE PS_SUPPKEY = S_SUPPKEY
                        AND S_NATIONKEY = N_NATIONKEY
                        AND N_NAME = 'GERMANY'
                    )
                ORDER BY
                    VALUE DESC;
                """;
    }

    private static String q12() {
        return """
                SELECT
                    L_SHIPMODE,
                    SUM(CASE
                        WHEN O_ORDERPRIORITY = '1-URGENT' OR O_ORDERPRIORITY = '2-HIGH' THEN 1
                        ELSE 0
                    END) AS HIGH_LINE_COUNT,
                    SUM(CASE
                        WHEN O_ORDERPRIORITY <> '1-URGENT' AND O_ORDERPRIORITY <> '2-HIGH' THEN 1
                        ELSE 0
                    END) AS LOW_LINE_COUNT
                FROM
                    ORDERS,
                    LINEITEM
                WHERE
                    O_ORDERKEY = L_ORDERKEY
                    AND L_SHIPMODE IN ('MAIL', 'SHIP')
                    AND L_COMMITDATE < L_RECEIPTDATE
                    AND L_SHIPDATE < L_COMMITDATE
                    AND L_RECEIPTDATE >= DATE '1994-01-01'
                    AND L_RECEIPTDATE < DATE '1995-01-01'
                GROUP BY
                    L_SHIPMODE
                ORDER BY
                    L_SHIPMODE;
                """;
    }

    private static String q13() {
        return """
                SELECT
                    C_COUNT,
                    COUNT(*) AS CUSTDIST
                FROM (
                    SELECT
                        C_CUSTKEY,
                        COUNT(O_ORDERKEY) AS C_COUNT
                    FROM
                        CUSTOMER LEFT OUTER JOIN ORDERS ON C_CUSTKEY = O_CUSTKEY
                        AND O_COMMENT NOT LIKE '%special%requests%'
                    GROUP BY
                        C_CUSTKEY
                ) C_ORDERS
                GROUP BY
                    C_COUNT
                ORDER BY
                    CUSTDIST DESC,
                    C_COUNT DESC;
                """;
    }

    private static String q14() {
        return """
                SELECT
                    100.00 * SUM(CASE
                        WHEN P_TYPE LIKE 'PROMO%' THEN L_EXTENDEDPRICE * (1 - L_DISCOUNT)
                        ELSE 0
                    END) / SUM(L_EXTENDEDPRICE * (1 - L_DISCOUNT)) AS PROMO_REVENUE
                FROM
                    LINEITEM,
                    PART
                WHERE
                    L_PARTKEY = P_PARTKEY
                    AND L_SHIPDATE >= DATE '1994-01-01'
                    AND L_SHIPDATE < DATE '1994-01-01' + INTERVAL '1' MONTH;
                """;
    }

    private static String q15() {
        return """
                SELECT
                    L_SUPPKEY,
                    SUM(L_EXTENDEDPRICE * (1 - L_DISCOUNT)) AS TOTAL_REVENUE
                FROM
                    LINEITEM
                WHERE
                    L_SHIPDATE >= DATE '1994-01-01'
                    AND L_SHIPDATE < DATE '1995-01-01'
                GROUP BY
                    L_SUPPKEY
                ORDER BY
                    TOTAL_REVENUE DESC
                LIMIT 10;
                """;
    }

    private static String q16() {
        return """
                SELECT
                    P_BRAND,
                    P_TYPE,
                    P_SIZE,
                    COUNT(DISTINCT PS_SUPPKEY) AS SUPPLIER_CNT
                FROM
                    PARTSUPP,
                    PART
                WHERE
                    P_PARTKEY = PS_PARTKEY
                    AND P_BRAND <> 'BRAND#45'
                    AND P_TYPE NOT LIKE 'MEDIUM POLISHED%'
                    AND P_SIZE IN (49, 14, 23, 45, 19, 3, 36, 9)
                    AND PS_SUPPKEY NOT IN (
                        SELECT S_SUPPKEY
                        FROM SUPPLIER
                        WHERE S_COMMENT LIKE '%Customer%Complaints%'
                    )
                GROUP BY
                    P_BRAND,
                    P_TYPE,
                    P_SIZE
                ORDER BY
                    SUPPLIER_CNT DESC,
                    P_BRAND,
                    P_TYPE,
                    P_SIZE;
                """;
    }

    private static String q17() {
        return """
                SELECT
                    SUM(L_EXTENDEDPRICE) / 7.0 AS AVG_YEARLY
                FROM
                    LINEITEM,
                    PART
                WHERE
                    P_PARTKEY = L_PARTKEY
                    AND P_BRAND = 'Brand#23'
                    AND P_CONTAINER = 'MED BOX'
                    AND L_QUANTITY < (
                        SELECT 0.2 * AVG(L_QUANTITY)
                        FROM LINEITEM
                        WHERE L_PARTKEY = P_PARTKEY
                    );
                """;
    }

    private static String q18() {
        return """
                SELECT
                    C_NAME,
                    C_CUSTKEY,
                    O_ORDERKEY,
                    O_ORDERDATE,
                    O_TOTALPRICE,
                    SUM(L_QUANTITY) AS TOTAL_QUANTITY
                FROM
                    CUSTOMER,
                    ORDERS,
                    LINEITEM
                WHERE
                    O_CUSTKEY = C_CUSTKEY
                    AND L_ORDERKEY = O_ORDERKEY
                    AND O_ORDERKEY IN (
                        SELECT L_ORDERKEY
                        FROM LINEITEM
                        GROUP BY L_ORDERKEY
                        HAVING SUM(L_QUANTITY) > 300
                    )
                GROUP BY
                    C_NAME,
                    C_CUSTKEY,
                    O_ORDERKEY,
                    O_ORDERDATE,
                    O_TOTALPRICE
                ORDER BY
                    O_TOTALPRICE DESC,
                    O_ORDERDATE
                LIMIT 100;
                """;
    }

    private static String q19() {
        return """
                SELECT
                    SUM(L_EXTENDEDPRICE * (1 - L_DISCOUNT)) AS REVENUE
                FROM
                    LINEITEM,
                    PART
                WHERE
                    (
                        P_PARTKEY = L_PARTKEY
                        AND P_BRAND = 'Brand#12'
                        AND P_CONTAINER IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
                        AND L_QUANTITY >= 1 AND L_QUANTITY <= 1 + 10
                        AND P_SIZE BETWEEN 1 AND 5
                        AND L_SHIPMODE IN ('AIR', 'AIR REG')
                        AND L_SHIPINSTRUCT = 'DELIVER IN PERSON'
                    )
                    OR (
                        P_PARTKEY = L_PARTKEY
                        AND P_BRAND = 'Brand#23'
                        AND P_CONTAINER IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
                        AND L_QUANTITY >= 10 AND L_QUANTITY <= 10 + 10
                        AND P_SIZE BETWEEN 1 AND 10
                        AND L_SHIPMODE IN ('AIR', 'AIR REG')
                        AND L_SHIPINSTRUCT = 'DELIVER IN PERSON'
                    )
                    OR (
                        P_PARTKEY = L_PARTKEY
                        AND P_BRAND = 'Brand#34'
                        AND P_CONTAINER IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
                        AND L_QUANTITY >= 20 AND L_QUANTITY <= 20 + 10
                        AND P_SIZE BETWEEN 1 AND 15
                        AND L_SHIPMODE IN ('AIR', 'AIR REG')
                        AND L_SHIPINSTRUCT = 'DELIVER IN PERSON'
                    );
                """;
    }

    private static String q20() {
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
                        FROM PARTSUPP
                        WHERE PS_PARTKEY IN (
                            SELECT P_PARTKEY FROM PART WHERE P_NAME LIKE 'forest%'
                        )
                        AND PS_AVAILQTY > (
                            SELECT 0.5 * SUM(L_QUANTITY)
                            FROM LINEITEM
                            WHERE L_PARTKEY = PS_PARTKEY
                            AND L_SUPPKEY = PS_SUPPKEY
                            AND L_SHIPDATE >= DATE '1994-01-01'
                            AND L_SHIPDATE < DATE '1995-01-01'
                        )
                    )
                    AND S_NATIONKEY = N_NATIONKEY
                    AND N_NAME = 'CANADA'
                ORDER BY
                    S_NAME;
                """;
    }

    private static String q21() {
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
                    AND EXISTS (
                        SELECT * FROM LINEITEM L2
                        WHERE L2.L_ORDERKEY = L1.L_ORDERKEY
                        AND L2.L_SUPPKEY <> L1.L_SUPPKEY
                    )
                    AND NOT EXISTS (
                        SELECT * FROM LINEITEM L3
                        WHERE L3.L_ORDERKEY = L1.L_ORDERKEY
                        AND L3.L_SUPPKEY <> L1.L_SUPPKEY
                        AND L3.L_RECEIPTDATE > L3.L_COMMITDATE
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

    private static String q22() {
        return """
                SELECT
                    CNTRYCODE,
                    COUNT(*) AS NUMCUST,
                    SUM(C_ACCTBAL) AS TOTACCTBAL
                FROM (
                    SELECT
                        SUBSTR(C_PHONE, 1, 2) AS CNTRYCODE,
                        C_ACCTBAL
                    FROM
                        CUSTOMER
                    WHERE
                        SUBSTR(C_PHONE, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17')
                        AND C_ACCTBAL > (
                            SELECT AVG(C_ACCTBAL)
                            FROM CUSTOMER
                            WHERE C_ACCTBAL > 0.00
                            AND SUBSTR(C_PHONE, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17')
                        )
                        AND C_CUSTKEY NOT IN (
                            SELECT O_CUSTKEY FROM ORDERS
                        )
                ) CUSTOMERS
                GROUP BY
                    CNTRYCODE
                ORDER BY
                    CNTRYCODE;
                """;
    }
}
