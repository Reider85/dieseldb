package diesel.benchmarks.tpch;

import diesel.BenchmarkSupport;
import diesel.Database;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;
import java.util.Map;

/**
 * Runs the 22 canonical TPC-H queries through DieselDB. Queries whose canonical
 * shape uses unsupported SQL constructs are executed as semantically equivalent
 * engine-compatible steps; the canonical SQL itself stays in {@link TpcHQueries}
 * for the external-engine comparison.
 */
public final class TpcHEngineExecutor {

    private static final String Q07 = """
            SELECT N1.N_NAME AS SUPP_NATION, N2.N_NAME AS CUST_NATION,
                   EXTRACT(YEAR FROM L_SHIPDATE) AS L_YEAR,
                   SUM(L_EXTENDEDPRICE * (1 - L_DISCOUNT)) AS REVENUE
            FROM SUPPLIER, LINEITEM, ORDERS, CUSTOMER, NATION N1, NATION N2
            WHERE S_SUPPKEY = L_SUPPKEY AND O_ORDERKEY = L_ORDERKEY
              AND C_CUSTKEY = O_CUSTKEY AND S_NATIONKEY = N1.N_NATIONKEY
              AND C_NATIONKEY = N2.N_NATIONKEY
              AND ((N1.N_NAME = 'FRANCE' AND N2.N_NAME = 'GERMANY')
                   OR (N1.N_NAME = 'GERMANY' AND N2.N_NAME = 'FRANCE'))
              AND L_SHIPDATE BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
            GROUP BY N1.N_NAME, N2.N_NAME, EXTRACT(YEAR FROM L_SHIPDATE)
            ORDER BY SUPP_NATION, CUST_NATION, L_YEAR
            """;

    private static final String Q22 = """
            SELECT SUBSTR(C_PHONE, 1, 2) AS CNTRYCODE, COUNT(*) AS NUMCUST,
                   SUM(C_ACCTBAL) AS TOTACCTBAL
            FROM CUSTOMER
            WHERE SUBSTR(C_PHONE, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17')
              AND C_ACCTBAL > (SELECT AVG(C_ACCTBAL) FROM CUSTOMER
                  WHERE C_ACCTBAL > 0.00
                    AND SUBSTR(C_PHONE, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17'))
              AND C_CUSTKEY NOT IN (SELECT O_CUSTKEY FROM ORDERS)
            GROUP BY SUBSTR(C_PHONE, 1, 2)
            ORDER BY CNTRYCODE
            """;

    private TpcHEngineExecutor() {
    }

    public static Object run(Database db, int query) {
        BenchmarkSupport.setCanonicalRewrite(true);
        try {
            return switch (query) {
                case 7 -> db.executeQuery(Q07, null);
                case 13 -> runQ13(db);
                case 17 -> runQ17(db);
                case 20 -> runQ20(db);
                case 22 -> db.executeQuery(Q22, null);
                default -> db.executeQuery(TpcHQueries.query(query), null);
            };
        } finally {
            BenchmarkSupport.setCanonicalRewrite(false);
        }
    }

    private static Object runQ13(Database db) {
        String table = "TPC_Q13";
        recreate(db, table, "CREATE TABLE TPC_Q13 (C_CUSTKEY LONG, C_COUNT LONG)");
        Object inner = db.executeQuery("""
                SELECT C.C_CUSTKEY AS C_CUSTKEY, COUNT(O.O_ORDERKEY) AS C_COUNT
                FROM CUSTOMER C LEFT OUTER JOIN ORDERS O ON C.C_CUSTKEY = O.O_CUSTKEY
                  AND O.O_COMMENT NOT LIKE '%special%requests%'
                GROUP BY C.C_CUSTKEY
                """, null);
        db.getTable(table).bulkInsert(rows(inner));
        return db.executeQuery("""
                SELECT C_COUNT, COUNT(*) AS CUSTDIST FROM TPC_Q13
                GROUP BY C_COUNT ORDER BY CUSTDIST DESC, C_COUNT DESC
                """, null);
    }

    private static Object runQ17(Database db) {
        String avgTable = "TPC_Q17_AVG";
        String linesTable = "TPC_Q17_LINES";
        recreate(db, avgTable, "CREATE TABLE TPC_Q17_AVG (L_PARTKEY LONG, AVG_QTY BIGDECIMAL)");
        recreate(db, linesTable, "CREATE TABLE TPC_Q17_LINES "
                + "(L_PARTKEY LONG, L_EXTENDEDPRICE DECIMAL(12,2), QTY_X5 LONG)");

        Object averages = db.executeQuery(
                "SELECT L_PARTKEY, AVG(L_QUANTITY) AS AVG_QTY FROM LINEITEM GROUP BY L_PARTKEY", null);
        db.getTable(avgTable).bulkInsert(rows(averages));

        Object lines = db.executeQuery("SELECT L_PARTKEY, L_EXTENDEDPRICE, L_QUANTITY FROM LINEITEM", null);
        List<Map<String, Object>> lineRows = rows(lines);
        for (Map<String, Object> row : lineRows) {
            row.put("QTY_X5", ((Number) row.get("L_QUANTITY")).longValue() * 5);
        }
        db.getTable(linesTable).bulkInsert(lineRows);

        Object result = db.executeQuery("""
                SELECT SUM(L_EXTENDEDPRICE) AS AVG_YEARLY
                FROM PART, TPC_Q17_LINES, TPC_Q17_AVG
                WHERE P_PARTKEY = TPC_Q17_LINES.L_PARTKEY AND P_BRAND = 'Brand#23'
                  AND P_CONTAINER = 'MED BOX'
                  AND TPC_Q17_AVG.L_PARTKEY = TPC_Q17_LINES.L_PARTKEY
                  AND TPC_Q17_LINES.QTY_X5 < TPC_Q17_AVG.AVG_QTY
                """, null);
        for (Map<String, Object> row : rows(result)) {
            Object sum = row.get("AVG_YEARLY");
            BigDecimal value = sum == null ? BigDecimal.ZERO : new BigDecimal(sum.toString());
            row.put("AVG_YEARLY", value.divide(new BigDecimal("7"), 2, RoundingMode.HALF_UP));
        }
        return result;
    }

    private static Object runQ20(Database db) {
        String shippedTable = "TPC_Q20_SHIPPED";
        String availTable = "TPC_Q20_AVAIL";
        recreate(db, shippedTable, "CREATE TABLE TPC_Q20_SHIPPED "
                + "(L_PARTKEY LONG, L_SUPPKEY LONG, SHIPPED LONG)");
        recreate(db, availTable, "CREATE TABLE TPC_Q20_AVAIL "
                + "(PS_PARTKEY LONG, PS_SUPPKEY LONG, AVAIL_X2 LONG)");

        Object shipped = db.executeQuery(
                "SELECT L_PARTKEY, L_SUPPKEY, SUM(L_QUANTITY) AS SHIPPED FROM LINEITEM "
                        + "WHERE L_SHIPDATE >= DATE '1994-01-01' AND L_SHIPDATE < DATE '1995-01-01' "
                        + "GROUP BY L_PARTKEY, L_SUPPKEY", null);
        db.getTable(shippedTable).bulkInsert(rows(shipped));

        Object avail = db.executeQuery("SELECT PS_PARTKEY, PS_SUPPKEY, PS_AVAILQTY FROM PARTSUPP", null);
        List<Map<String, Object>> availRows = rows(avail);
        for (Map<String, Object> row : availRows) {
            row.put("AVAIL_X2", ((Number) row.get("PS_AVAILQTY")).longValue() * 2);
        }
        db.getTable(availTable).bulkInsert(availRows);

        return db.executeQuery("""
                SELECT S_NAME, S_ADDRESS FROM SUPPLIER, NATION, TPC_Q20_AVAIL, PART, TPC_Q20_SHIPPED
                WHERE S_SUPPKEY = TPC_Q20_AVAIL.PS_SUPPKEY AND S_NATIONKEY = N_NATIONKEY
                  AND N_NAME = 'CANADA' AND TPC_Q20_AVAIL.PS_PARTKEY = P.P_PARTKEY
                  AND P_NAME LIKE 'forest%'
                  AND TPC_Q20_SHIPPED.L_PARTKEY = TPC_Q20_AVAIL.PS_PARTKEY
                  AND TPC_Q20_SHIPPED.L_SUPPKEY = TPC_Q20_AVAIL.PS_SUPPKEY
                  AND TPC_Q20_AVAIL.AVAIL_X2 > TPC_Q20_SHIPPED.SHIPPED
                GROUP BY S_NAME, S_ADDRESS ORDER BY S_NAME
                """, null);
    }

    private static void recreate(Database db, String table, String ddl) {
        try {
            db.executeQuery("DROP TABLE " + table, null);
        } catch (RuntimeException ignored) {
            // temporary benchmark table may not exist yet
        }
        db.executeQuery(ddl, null);
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> rows(Object result) {
        return (List<Map<String, Object>>) result;
    }
}
