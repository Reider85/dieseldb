package diesel.benchmarks.compare;

import diesel.benchmarks.tpch.TpcHQueries;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class ExternalQueryVariantsTest {

    private static String normalized(String sql) {
        return sql.replaceAll("\\s+", " ").toLowerCase(Locale.ROOT).trim();
    }

    @Test
    void clickHouseRewritesCorrelatedQueriesWithoutOuterReferences() {
        String q2 = normalized(ExternalQueryVariants.sql("clickhouse", 2));
        assertTrue(q2.contains("group by ps_partkey"));
        assertTrue(q2.contains("min_ps.min_cost"));
        assertFalse(q2.contains("select min(ps_supplycost)"));
        assertFalse(q2.contains("interval"));

        String q4 = normalized(ExternalQueryVariants.sql("clickhouse", 4));
        assertTrue(q4.contains("o_orderkey in ( select l_orderkey from lineitem where l_commitdate < l_receiptdate )"));
        assertFalse(q4.contains("exists"));
        assertFalse(q4.contains("interval"));

        String q17 = normalized(ExternalQueryVariants.sql("clickhouse", 17));
        assertTrue(q17.contains("group by l_partkey"));
        assertTrue(q17.contains("avg_lineitem.avg_qty"));
        assertFalse(q17.contains("where l_partkey = p_partkey"));
        assertFalse(q17.contains("interval"));

        String q20 = normalized(ExternalQueryVariants.sql("clickhouse", 20));
        assertTrue(q20.contains("group by l_partkey, l_suppkey"));
        assertTrue(q20.contains("0.5 * sum(l_quantity) as half_qty"));
        assertFalse(q20.contains("where l_partkey = ps_partkey"));
        assertFalse(q20.contains("interval"));

        String q21 = normalized(ExternalQueryVariants.sql("clickhouse", 21));
        assertTrue(q21.contains("having count(distinct l_suppkey) > 1"));
        assertFalse(q21.contains("exists"));
        assertFalse(q21.contains("interval"));
    }

    @Test
    void otherDialectsKeepTheirConversions() {
        assertEquals(TpcHQueries.query(2), ExternalQueryVariants.sql("postgresql16", 2));
        assertTrue(ExternalQueryVariants.sql("mysql8", 1)
                .contains("DATE_SUB(DATE '1998-12-01', INTERVAL 90 DAY)"));
        assertTrue(ExternalQueryVariants.sql("clickhouse", 1)
                .contains("subtractDays(toDate('1998-12-01'), 90)"));
    }
}
